# Tomato Live — order dispatch and live tracking backend

Order API, an asynchronous dispatch worker, rider location ingestion, and a
realtime tracking gateway. One Go binary, three roles, Postgres + Redis.

- **Live demo:** https://tomato-live-0v8f.onrender.com/app — one click starts a
  real delivery: the page creates a paid order, four riders poll for offers,
  one accepts, and its position streams onto the map over SSE
- **Live API:** https://tomato-live-0v8f.onrender.com
- **API docs:** https://tomato-live-0v8f.onrender.com/docs (Swagger UI over [`openapi.yaml`](internal/app/openapi_embed.yaml))
- **Health:** https://tomato-live-0v8f.onrender.com/health
- **Realtime:** SSE at `GET /api/orders/:id/track`
- **Design notes:** [ARCHITECTURE.md](ARCHITECTURE.md) — diagram, data model, trade-offs, failure modes

> Hosted on Render's free tier, which sleeps after 15 minutes idle: the first
> request may take ~30s to wake the service. `EVAL_MODE` is on, so the test
> hooks under `/api/eval/*` are reachable.

---

## The three walkthrough questions, answered first

### 1. How do you prevent double assignment?

Assignment is never decided in the HTTP request and never decided in
application memory. It is decided by Postgres, in one transaction, with three
conditional `UPDATE`s that must each affect exactly one row
([`dispatch.go`](internal/app/dispatch.go)):

```sql
-- (1) claim the offer: fails if expired, declined, or already decided
UPDATE offers SET status='ACCEPTED', decided_at=now()
 WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > now()
 RETURNING order_id;                       -- 0 rows -> 409 OFFER_EXPIRED

-- (2) take a capacity slot: fails if the rider filled up meanwhile
UPDATE riders SET active_orders = active_orders + 1
 WHERE id=$1 AND active_orders < capacity; -- 0 rows -> 409 RIDER_AT_CAPACITY

-- (3) attach the rider: fails if anyone else got there first
UPDATE orders SET rider_id=$2, dispatch_state='ASSIGNED', assigned_at=now()
 WHERE id=$1 AND rider_id IS NULL AND status='READY';
                                           -- 0 rows -> 409 ORDER_ALREADY_ASSIGNED
```

Step (3) is the guarantee. Postgres takes a row lock on the order, so of *N*
concurrent accepts exactly one transaction can observe `rider_id IS NULL`. Every
other transaction sees the committed write, affects zero rows, and the whole
transaction rolls back — including the capacity increment from step (2). There
is no window in which two riders are both told yes.

Four defences stack on top of each other, deliberately redundant:

| Layer | Mechanism | What it buys |
|---|---|---|
| 1 | Only the worker creates offers; HTTP just enqueues an order id | No assignment logic races with request handling |
| 2 | `SETNX lock:dispatch:<order>` for 15s | Two workers don't waste effort on one order (optimisation only) |
| 3 | `offers_one_pending_per_order` and `offers_one_pending_per_rider`, partial unique indexes | A second *live* offer for one order, or to one rider, is physically impossible |
| 4 | The three conditional updates above, plus `CHECK (active_orders <= capacity)` | Correctness, even if layers 1–3 all fail |

Layer 4 alone is sufficient; the rest reduce contention. The invariants are
asserted continuously — `GET /api/eval/stats` reports
`orders_with_two_accepted_offers`, `riders_over_capacity`, and
`rider_counter_drift`, and the integration tests fail if any is non-zero.

### 2. What happens when a rider accepts after the timeout?

They get `409 OFFER_EXPIRED` and nothing changes.

An offer carries `expires_at = now() + 30s`. A sweeper runs every second
(`expireOffersLoop`) and flips lapsed offers to `EXPIRED`, emits `offer_expired`
on the order's event stream, and pushes the order id straight back onto the
dispatch queue, which moves it to the next nearest rider.

A late accept therefore fails for one of two reasons, and both are the same
conditional `UPDATE`:

- the sweeper already marked it `EXPIRED`, so `status='PENDING'` does not match;
- the sweeper has not run yet, but `expires_at > now()` is false.

The window between "expired in wall-clock terms" and "marked expired in the
database" is closed by the `expires_at > now()` predicate, so there is no
sub-second hole where a stale accept could win. If the order has already been
accepted by the next rider, the response is still a 409 — the message does not
leak which rider took it.

Riders can also `POST .../offers/:offerId/decline` (an extra beyond the required
contract), which moves dispatch on immediately instead of burning the full 30
seconds.

### 3. How do location writes scale?

At 50,000 orders a day with riders pinging every 5 seconds, the write rate is
driven by fleet size, not order count: 5,000 riders is ~1,000 writes/second.

**No ping touches Postgres synchronously.** Each `POST /api/riders/:id/location`
is one Redis pipeline — a single round trip:

```
GEOADD riders:geo          <lng> <lat> <rider_id>   -- latest position, O(log N)
SET    rider:online:<id>   <ts> EX 60               -- presence; the TTL *is* the offline rule
RPUSH  riders:pingbuffer   <compact json>           -- history, drained asynchronously
SMEMBERS rider:orders:<id>                          -- who to notify, no DB query
```

The durable history is written by the worker in batches: `LPOP` up to 500
buffered pings every 2 seconds and `COPY` them into `rider_pings`, plus one
batched `UPDATE` per rider to refresh the Postgres mirror. That turns 1,000
writes/second into roughly two statements per second, and `COPY` is the cheapest
bulk path Postgres has.

Reads are equally cheap: the nearest-rider query is a single
`GEOSEARCH ... BYRADIUS ... ASC`, which is `O(N+log M)` over the geo index
rather than a table scan, and it returns candidates already sorted by distance.
Only the survivors of that search are checked against Postgres for capacity.

Offline detection needs no scan at all on the hot path. The presence key expires
60 seconds after the last ping, so a silent rider simply stops being eligible. A
10-second reconciler then updates the Postgres mirror, releases any offer the
vanished rider was sitting on, and removes them from the geo index.

Where it goes next, if the fleet grows past one Redis: shard the geo index by
city or geohash prefix (`riders:geo:{bng-1}`), which is a key-naming change
rather than a redesign, and partition `rider_pings` by day with a retention
policy — nothing reads pings older than the current delivery except analytics.

---

## Architecture

```
                    ┌──────────────────────────────────────────┐
  customer app ───► │  Order API        POST /api/orders        │
  restaurant   ───► │  (chi, stateless) POST /api/orders/:id/status
  rider app    ───► │                   POST /api/riders/:id/location
                    └───────┬───────────────────────┬──────────┘
                            │ enqueue order id      │ GEOADD + presence + ping buffer
                            ▼                       ▼
                    ┌───────────────┐        ┌──────────────┐
                    │ Redis list    │        │ Redis GEO    │
                    │ dispatch:queue│        │ riders:geo   │
                    │ + delayed ZSET│        │ rider:online │
                    └───────┬───────┘        └──────┬───────┘
                            │ BLPOP                 │ GEOSEARCH (nearest, sorted)
                            ▼                       │
                    ┌───────────────────────────────┴──────────┐
                    │  Dispatch worker (goroutines)            │
                    │   • offer to nearest eligible rider      │
                    │   • 1s sweeper expires 30s offers        │
                    │   • 2s flusher: pings -> COPY -> Postgres│
                    │   • 10s offline reconciler               │
                    │   • 15s ETA refresh                      │
                    └───────┬──────────────────────────────────┘
                            │ conditional UPDATEs (the source of truth)
                            ▼
                    ┌──────────────────┐      ┌─────────────────────────┐
                    │   Postgres       │      │ Redis pub/sub           │
                    │ orders, offers,  │─────►│ events:order:<id>       │
                    │ riders, events   │      └───────────┬─────────────┘
                    └──────────────────┘                  │ PSUBSCRIBE per instance
                                                          ▼
                                            SSE  GET /api/orders/:id/track
```

One deployable, three roles via `ROLE=api|worker|all`. Because every event goes
through Redis pub/sub and each instance holds one `PSUBSCRIBE`, a customer
connected to instance B sees location pings written on instance A — so the API
scales horizontally without sticky sessions.

### Why these choices

| Decision | Reason | Cost |
|---|---|---|
| Postgres as the dispatch arbiter, not Redis Lua | Conditional `UPDATE` + row locks is the part I can prove correct and defend; a Lua script would be faster but the invariant would live in my head | ~1ms per accept |
| Redis for geo and presence | `GEOSEARCH` is the right data structure, and a TTL expresses "silent for 60s" exactly | Another dependency |
| Pings buffered, never written inline | 1,000 writes/s of history would dominate the database for data nothing reads in real time | Up to 2s of history lag (positions themselves are live in Redis) |
| Sequential offers, one rider at a time | Matches the brief, and broadcast-then-first-wins makes "never more than capacity" much harder to hold | Slower worst case than a broadcast |
| SSE rather than WebSocket for tracking | Tracking is one-directional; SSE reconnects itself and survives proxies | No client→server channel on that route |
| Schema applied at boot, no migration tool | One-step deploy; every statement is `IF NOT EXISTS` | Needs real migrations before a second deploy environment |

---

## Test logins

There is no seeded user list, because the brief's own test hook mints
credentials on demand. One call returns working tokens for every role:

```bash
curl -X POST https://tomato-live-0v8f.onrender.com/api/eval/actors \
  -H 'content-type: application/json' \
  -d '{"riders":3,"restaurants":1,"customers":1,
       "near":{"lat":12.9716,"lng":77.5946},"rider_capacity":2}'
```

The response carries a JWT per actor, valid for 7 days:

```json
{"riders":     [{"id":"...","token":"eyJ...","capacity":2}],
 "restaurants":[{"id":"...","token":"eyJ..."}],
 "customers":  [{"id":"...","token":"eyJ..."}]}
```

Use it as `Authorization: Bearer <token>`. An admin token, for
`GET /api/admin/delays` and cross-order reads:

```bash
curl -X POST https://tomato-live-0v8f.onrender.com/api/eval/admin-token
```

Real accounts work too, if you would rather exercise the normal path:

```bash
curl -X POST https://tomato-live-0v8f.onrender.com/api/auth/register \
  -H 'content-type: application/json' \
  -d '{"email":"you@example.com","password":"supersecret1","role":"customer","name":"You"}'
# then POST /api/auth/login with the same credentials
```

Riders created through `/api/eval/actors` start online with a position near the
given point, so dispatch can reach them without waiting for a first ping.

## Feature status

| | Feature | Status |
|---|---|---|
| M1 | Auth, 4 roles, validation, one error format | Done |
| M2 | Order state machine, idempotent creation | Done |
| M3 | Redis GEO locations, batched writes, 60s offline | Done |
| M4 | Async dispatch, 30s offers, race-safe assignment | Done |
| M5 | SSE tracking with a live ETA | Done |
| M6 | Signed webhook, idempotent, gates acceptance | Done |
| M7 | Grounded support answers, delay classification | Done, deterministic (see below) |
| G1 | Integration tests for dispatch races | Done |
| G2 | Simulator, 300 orders / 100 riders | Done |
| Bonus | Rate limiting | Done |
| Bonus | Order batching | **Not done** — schema column and rule defined, routing not wired |
| Bonus | Surge-aware assignment | **Not done** |
| — | Frontend | Minimal live-tracking demo at `/app` |
| — | Migrations | **Not done** — schema applied at boot instead |

M7 runs without an LLM: intent detection plus templated answers built from the
same tool results a model would receive. This was a deliberate trade — no API
key was available for the deployment, and a grounded template cannot invent a
status, whereas a model under rate limiting can fail outright. The tool layer
is unchanged, so swapping a model in is a composer change rather than a
rewrite.

## AI usage log

This project was built in a single ~3 hour session using **Claude Code**
(Claude Opus 5), pair-programming style: I set the architecture and the
trade-offs, Claude wrote the implementation, and every claim below was verified
by running it rather than by reading the code.

| Area | How AI was used |
|---|---|
| Requirements | Interrogated the brief for ambiguities before any code — payment/acceptance ordering, cancellation rules, offer fan-out, SSE auth — and chose defaults for each |
| Implementation | Wrote the Go service, schema, OpenAPI spec, tests and simulator |
| Debugging | Found and fixed four bugs that only appeared under load, listed below |
| Docs | Drafted this README and ARCHITECTURE.md |

Bugs the AI introduced and then caught by running the system, rather than by
inspection — recorded here because they are the honest part of the story:

1. **Connection-pool deadlock.** The losing accept path ran a diagnostic query
   on the pool while its own transaction still held a connection. Under 25
   concurrent accepts every connection was held by a transaction waiting for
   one that could never be returned; the process wedged and the health check
   reported both databases down although the network was fine.
2. **Eval hook too slow.** 420 actors meant ~520 sequential round trips, over
   40 seconds against an out-of-region database, so the load test timed out
   before placing an order. Replaced with `COPY`: 1.1 seconds.
3. **Lost transaction commit.** The patch for (2) deleted its own `COMMIT`, so
   the hook answered 201 with tokens for rows the deferred rollback discarded.
4. **Docker base image below the module's minimum.** `go.mod` requires Go 1.26
   via `go-redis` and `x/crypto`; the image was pinned to 1.24 and the first
   deploy failed.

No AI service is called at runtime. `POST /api/support/ask` is deterministic
(see Feature status).

## Running it

### Locally

```bash
cp .env.example .env     # fill in DATABASE_URL and REDIS_URL
make run
```

Postgres and Redis come from [Neon](https://neon.tech) and
[Upstash](https://upstash.com) — the same URLs are used locally and in
production, so there is no "works on my machine" gap. The schema is applied
automatically at startup.

### Tests

```bash
make test        # integration tests; skipped unless TEST_DATABASE_URL is set
```

### Load simulator (G2)

```bash
make sim                                   # 300 orders, 100 riders, 2 minutes
BASE=https://<your-deploy> make sim
```

Run against the deployed service (Render Singapore, co-located with Neon):

```
orders placed   : 300        offers accepted : 231
orders paid     : 300        delivered       : 205
orders ready    : 300        transport errors:   0
duration        : 2m3s       still queued    :  69

invariants: orders_with_two_accepted_offers 0
            riders_over_capacity            0
            rider_counter_drift             0
```

The same run driven from a laptop in India against the same databases accepted
only 106 offers in the window. The difference is entirely network distance:
co-locating the service with Postgres cut the per-dispatch round trip enough to
more than double throughput, which is why `region: singapore` is pinned in
`render.yaml`.

The orders still queued when the window closed are arithmetic rather than
failure: 100 riders at capacity 2 is 200 concurrent slots for 300 orders, and
each simulated delivery occupies its rider for 8–17 seconds. Nothing was
dropped, nothing was double-assigned, and `dispatch_failed` was zero.

It creates actors through the eval hook, places orders, settles each with a
correctly signed webhook, walks them to `READY`, then runs every rider as a
goroutine pinging every 5 seconds and racing for offers — including a 10% chance
of ignoring an offer so the timeout path gets exercised. It exits non-zero if
any invariant is broken.

---

## API

Full reference at `/docs`. The required contract:

| Method | Path | Role | Notes |
|---|---|---|---|
| `POST` | `/api/orders` | customer | `Idempotency-Key` header required |
| `POST` | `/api/orders/:id/status` | restaurant / rider / admin | legal transitions only |
| `POST` | `/api/riders/:id/location` | rider | one ping or an array of up to 100 |
| `POST` | `/api/riders/:id/offers/:offerId/accept` | rider | 409 when late or lost |
| `GET` | `/api/orders/:id` | owner | includes `status`, `total`, live `eta_minutes` |
| `GET` | `/api/orders/:id/track` | owner | **SSE** |
| `GET` | `/docs` | — | OpenAPI |

Plus: `POST /api/auth/register`, `POST /api/auth/login`, `GET /api/me`,
`GET /api/orders`, `GET /api/orders/:id/events`,
`POST /api/riders/:id/offers/:offerId/decline`, `GET /api/riders/:id`,
`POST /api/payments/intents`, `POST /api/support/ask`,
`POST /api/support/classify`, `GET /api/admin/delays`.

Test hooks, enabled by `EVAL_MODE=true` (on in this deployment):
`POST /api/eval/actors`, `GET /api/riders/:id/offers`,
`POST /api/eval/admin-token`, `GET /api/eval/stats`.

### Auth

JWT bearer tokens, four roles. The SSE route also accepts `?token=<jwt>`,
because the browser `EventSource` API cannot set headers.

### Errors

One shape, everywhere:

```json
{"error":{"code":"ORDER_INVALID_TRANSITION","message":"cannot move an order from PLACED to READY","details":[],"request_id":"b3f2…"}}
```

Codes include `VALIDATION_FAILED`, `UNAUTHENTICATED`, `FORBIDDEN`, `NOT_FOUND`,
`ORDER_INVALID_TRANSITION`, `PAYMENT_REQUIRED`, `IDEMPOTENCY_KEY_REUSED`,
`OFFER_EXPIRED`, `RIDER_AT_CAPACITY`, `ORDER_ALREADY_ASSIGNED`,
`WEBHOOK_SIGNATURE_INVALID`, `WEBHOOK_TIMESTAMP_OUT_OF_TOLERANCE`,
`RATE_LIMITED`.

### State machine

```
PLACED ──(payment.succeeded, or restaurant)──► ACCEPTED ──► READY ──► PICKED_UP ──► DELIVERED
   │                                              │           │
   └──────────── CANCELLED ◄──────────────────────┘           └── admin only
                 (customer or restaurant)                         (never after PICKED_UP)
```

- `ACCEPTED` requires `payment_status = PAID`, so an unpaid order cannot be
  accepted (409 `PAYMENT_REQUIRED`). A successful payment also performs the
  `PLACED → ACCEPTED` transition itself, so either order of operations works.
- Re-sending the status an order already has is a successful no-op, so a client
  retrying after a dropped response is not punished.
- `READY` is the dispatch trigger.

### Realtime events

`GET /api/orders/:id/track` is `text/event-stream`. Each frame is a named event
plus JSON: `snapshot` (on connect, so a late client is immediately correct),
`status_changed`, `offer_created`, `offer_expired`, `rider_assigned`,
`rider_location`, `eta_updated`, `dispatch_failed`, `stream_closed`. A
`: heartbeat` comment every 15 seconds keeps proxies from dropping the socket.

```bash
curl -N "$BASE/api/orders/$ORDER_ID/track?token=$CUSTOMER_TOKEN"
```

**ETA** is deliberately explainable rather than clever: remaining prep time,
plus rider→restaurant, plus restaurant→dropoff before pickup; rider→dropoff
after it. Distance is great-circle × 1.3 for road winding, divided by the
rider's own recent average speed (last 12 pings, clamped to 5–60 km/h, falling
back to 18 km/h). It is re-emitted only when it moves by a minute or more, so a
5-second ping cadence doesn't flood the stream, and a 15-second ticker refreshes
in-flight orders so a stalled rider produces a *rising* ETA rather than a
frozen one.

### Payments

```
X-Signature: t=<unix seconds>,v1=<hex HMAC-SHA256(secret, "<t>.<raw body>")>
```

Verified against the **raw bytes**, in constant time (`hmac.Equal`), before the
body is parsed. Rejected if the timestamp is outside ±300s (replay), if the
header is malformed, or if it carries more than one `v1`. `event_id` is a
primary key, so applying the same event twice is a no-op that reports
`"duplicate": true`. An amount that doesn't match the order total is recorded,
flags the order `MISMATCH`, and never advances it — while still returning 200 so
the provider stops retrying.

```bash
./scripts/sign-webhook.sh "$BASE" "$ORDER_ID" 419
```

### AI support

`POST /api/support/ask` answers "where is my order?" and "why is it late?" from
tool calls against real order data: `get_order`, `get_rider_position`,
`get_eta`, `get_order_timeline`, `get_dispatch_state`. The response carries
`grounded_on` — every tool call and its result — so the grounding is auditable.

Status strings are copied from the database and never generated: there is no
code path in which a status word reaches the response without having been read
from `orders.status`. Running without an LLM (`mode:
"deterministic_tool_grounded"`) makes that structural rather than a matter of
prompt discipline, and means the endpoint cannot fail because a third party is
down or rate-limited. The tool layer is the same one a model would drive, so
swapping in a model is a composer change, not a rewrite.

Delay classification for ops is `POST /api/support/classify` and
`GET /api/admin/delays`, over a fixed taxonomy: `PAYMENT_PENDING`,
`RESTAURANT_NOT_RESPONDING`, `RESTAURANT_SLOW`, `AWAITING_RIDER`,
`RIDER_NOT_ACCEPTING`, `NO_RIDER_AVAILABLE`, `RIDER_EN_ROUTE_TO_RESTAURANT`,
`LONG_DISTANCE`, `RIDER_STUCK`, `BATCHED_DETOUR`, `ON_TRACK`. Each branch is a
measurable condition on order facts, not a guess.

---

## Requirement checklist

| | Requirement | Where |
|---|---|---|
| M1 | Auth, 4 roles, validation, one error format | [`auth.go`](internal/app/auth.go), [`errors.go`](internal/app/errors.go) |
| M2 | State machine, idempotent creation | [`orders.go`](internal/app/orders.go) |
| M3 | Redis GEO, batched writes, 60s offline | [`locations.go`](internal/app/locations.go) |
| M4 | Async dispatch, 30s offers, race-safe | [`dispatch.go`](internal/app/dispatch.go) |
| M5 | SSE tracking with updating ETA | [`realtime.go`](internal/app/realtime.go) |
| M6 | Signed webhook, idempotent, gates acceptance | [`payments.go`](internal/app/payments.go) |
| M7 | Grounded support answers, delay classification | [`support.go`](internal/app/support.go) |
| G1 | Dispatch race integration tests | [`integration_test.go`](internal/app/integration_test.go) |
| G2 | 300-order / 100-rider simulator | [`cmd/simulator`](cmd/simulator/main.go) |
| Bonus | Rate limiting (Redis fixed window, eval tokens exempt) | [`router.go`](internal/app/router.go) |

## Dispatch throughput, observed

One worker drains the queue sequentially, and each dispatch does a handful of
database round trips. Against a database in another region (~80ms RTT) that is
roughly 2–3 orders/second, which clears the brief's load comfortably but means
a large backlog starves newly-ready orders: during testing, 191 queued orders
kept cycling (offer → 30s expiry → requeue) and a fresh order waited behind
them.

The fix is the one the design already allows: run several `ROLE=worker`
instances. They compete on `BLPOP`, so each order is still handled once, and
correctness does not depend on how many there are — the conditional UPDATEs
hold regardless. Co-locating the service with the database removes most of the
per-dispatch latency as well.

## Known gaps

Stated plainly rather than hidden: the schema is applied at boot instead of
through versioned migrations; order batching has a schema column and a defined
rule but the routing logic is not wired up; surge-aware assignment is not
implemented; and there is no frontend — the API is the deliverable.
