# Architecture

## The shape of the problem

50,000 orders a day in one city is not a throughput problem — it averages under
one order per second. The load is concentrated in three places:

1. **Location writes.** Riders ping every 5 seconds regardless of order volume.
   A 5,000-rider fleet is ~1,000 writes/second, two orders of magnitude above
   the order rate. This dominates everything.
2. **Dispatch correctness under contention.** When an order is ready, several
   workers and several riders may act on it at the same instant. Being wrong
   here means a customer's food is handed to two riders, or none.
3. **Fan-out.** Every customer watching an order wants a position update every
   5 seconds for the life of the delivery.

The design optimises for correctness in (2) and cheapness in (1) and (3).

## Components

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

One binary, three roles selected by `ROLE`:

| `ROLE` | Runs |
|---|---|
| `api` | HTTP server and SSE gateway |
| `worker` | dispatch loop, offer expiry, ping flusher, offline reconciler, ETA ticker |
| `all` | both — the default, and what the free-tier deployment uses |

The API is stateless. Every event travels through Redis pub/sub and each
instance holds one `PSUBSCRIBE events:order:*`, so a customer connected to
instance B receives pings written on instance A. No sticky sessions.

## Data model

```
users ──┬──< restaurants ──< orders >── riders
        └──< orders (as customer)          │
                 │                          │
                 ├──< order_events          └──< rider_pings
                 ├──< offers >──────────────────┘
                 └──< idempotency_keys

payment_events (standalone, keyed by provider event id)
```

| Table | Holds | Notable constraints |
|---|---|---|
| `users` | identity and role | `role IN (customer, restaurant, rider, admin)` |
| `restaurants` | location, average prep time | — |
| `riders` | capacity, `active_orders`, presence mirror, last position | **`CHECK (active_orders <= capacity)`** |
| `orders` | status, total, items, dropoff, assigned rider, dispatch state | `status` enumerated by CHECK |
| `offers` | one dispatch attempt: order × rider × 30s window | **two partial unique indexes** (below) |
| `order_events` | append-only timeline, feeds support and audit | — |
| `rider_pings` | position history, written in batches | indexed `(rider_id, recorded_at DESC)` |
| `idempotency_keys` | stored response per `(key, user_id)` | PK is the concurrency lock |
| `payment_events` | every webhook received | `event_id` PK gives replay protection |

The three indexes that carry correctness rather than performance:

```sql
CREATE UNIQUE INDEX offers_one_pending_per_order ON offers (order_id) WHERE status='PENDING';
CREATE UNIQUE INDEX offers_one_pending_per_rider ON offers (rider_id) WHERE status='PENDING';
CREATE UNIQUE INDEX offers_order_rider_unique    ON offers (order_id, rider_id);
```

An order can have at most one live offer, a rider can hold at most one live
offer, and a rider is never offered the same order twice.

### What lives in Redis, and why it is safe to lose

| Key | Purpose | If Redis is wiped |
|---|---|---|
| `riders:geo` | GEO set of latest positions | rebuilt by the next ping from each rider |
| `rider:online:<id>` | presence, TTL 60s | riders look offline until they ping again |
| `dispatch:queue`, `dispatch:delayed` | work to do | orders stuck `READY` until re-enqueued |
| `riders:pingbuffer` | history awaiting flush | at most 2 seconds of position history |
| `rider:orders:<id>` | which orders a rider carries | rebuilt on next accept |
| `events:order:*` | pub/sub | in-flight events only |

No money, no assignment and no order state lives in Redis. Postgres is the only
source of truth; Redis is an index and a transport.

## Request flows

### Placing an order

```
POST /api/orders  (Idempotency-Key required)
  └─ INSERT INTO idempotency_keys ... ON CONFLICT DO UPDATE RETURNING
       ├─ stored response exists  -> replay it verbatim, Idempotent-Replay: true
       ├─ same key, different body -> 409 IDEMPOTENCY_KEY_REUSED
       └─ fresh                    -> INSERT order (PLACED), store the response
```

The `(key, user_id)` primary key is the mutex. Two concurrent requests with one
key race to insert; the loser reads the winner's row. The total is computed
server-side from the items — never taken from the client.

### Payment, then acceptance

```
POST /api/payments/webhook
  └─ verify HMAC over "<t>.<raw body>" in constant time
     ├─ timestamp outside ±300s        -> 400 (replay)
     ├─ signature mismatch             -> 400 (forgery)
     ├─ event_id already present       -> 200 {"duplicate": true}
     ├─ amount ≠ order total           -> 200, order flagged MISMATCH, not advanced
     └─ valid                          -> payment_status=PAID, PLACED -> ACCEPTED
```

Verification happens against the **raw bytes** before parsing, so altering the
amount invalidates the signature. The restaurant cannot accept an unpaid order
(409 `PAYMENT_REQUIRED`), and because the webhook performs the transition
itself, either ordering of operations converges to the same state.

### Dispatch

```
status -> READY  ──► RPUSH dispatch:queue <order_id>   (HTTP returns immediately)

worker: BLPOP dispatch:queue
  ├─ SETNX lock:dispatch:<order> 15s     (contention reduction, not correctness)
  ├─ skip unless status=READY and rider_id IS NULL and no live offer
  ├─ GEOSEARCH riders:geo BYRADIUS {3km, 6km, 10km} ASC
  ├─ drop riders whose rider:online:<id> key has expired  (the 60s rule)
  ├─ one SQL filter: under capacity, no live offer, never offered this order
  └─ INSERT offer (30s expiry) for the nearest survivor; publish offer_created

sweeper, every 1s:
  UPDATE offers SET status='EXPIRED' WHERE status='PENDING' AND expires_at <= now()
    RETURNING ... ──► re-enqueue each order  (this is "move to the next rider")
```

### Acceptance — the critical section

One transaction, three conditional updates, each of which must affect exactly
one row:

```sql
BEGIN;
  UPDATE offers SET status='ACCEPTED'
   WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > now()
   RETURNING order_id;                        -- 0 rows -> 409 OFFER_EXPIRED

  UPDATE riders SET active_orders = active_orders + 1
   WHERE id=$2 AND active_orders < capacity;  -- 0 rows -> 409 RIDER_AT_CAPACITY

  UPDATE orders SET rider_id=$2, dispatch_state='ASSIGNED'
   WHERE id=$3 AND rider_id IS NULL AND status='READY';
                                              -- 0 rows -> 409 ORDER_ALREADY_ASSIGNED
COMMIT;
```

The third statement is the guarantee. Postgres takes a row lock on the order,
so of *N* concurrent accepts exactly one transaction can observe
`rider_id IS NULL`; the others see the committed write, affect zero rows, and
roll back entirely — including the capacity increment taken a line earlier.

**A rider accepting after the timeout** fails on the first statement, for one of
two reasons: the sweeper already marked the offer `EXPIRED`, or it has not run
yet but `expires_at > now()` is false. The predicate closes the gap between real
expiry and bookkeeping, so there is no sub-second window where a stale accept
can win.

### Location ingestion

One Redis pipeline per ping, no synchronous Postgres write:

```
GEOADD   riders:geo <lng> <lat> <rider_id>      -- O(log N)
SET      rider:online:<id> <ts> EX 60           -- presence; the TTL *is* the offline rule
RPUSH    riders:pingbuffer <compact json>       -- history, drained later
SMEMBERS rider:orders:<id>                      -- who to notify, no DB query
```

The worker drains the buffer every 2 seconds, `COPY`s up to 500 rows into
`rider_pings`, and issues one batched `UPDATE` per rider to refresh the
Postgres mirror. 1,000 writes/second becomes roughly two statements per second.

Offline detection costs nothing on the hot path: the presence key simply
expires, and dispatch skips riders whose key is gone. A 10-second reconciler
then updates the Postgres mirror, releases any offer the vanished rider held,
and removes them from the geo index.

### Tracking and ETA

`GET /api/orders/:id/track` is SSE. On connect the client receives a `snapshot`
so a late subscriber is immediately correct, then `status_changed`,
`offer_created`, `offer_expired`, `rider_assigned`, `rider_location`,
`eta_updated`, `dispatch_failed` and finally `stream_closed`. A `: heartbeat`
comment every 15 seconds keeps proxies from dropping the connection.

ETA is deliberately explainable:

```
before pickup: remaining prep + (rider -> restaurant) + (restaurant -> dropoff)
after pickup:  (rider -> dropoff)

distance = haversine × 1.3 (road winding)
speed    = mean of the rider's last 12 reported speeds, clamped 5–60 km/h,
           default 18 km/h
```

It is re-emitted only when it moves by a minute or more, so a 5-second ping
cadence does not flood the stream, and a 15-second ticker refreshes in-flight
orders so a stalled rider produces a *rising* ETA rather than a frozen one.

## Trade-offs

| Decision | Why | What it costs |
|---|---|---|
| **Postgres arbitrates assignment**, not Redis Lua | A conditional `UPDATE` under a row lock is provable and reviewable; a Lua script would be faster but the invariant would live in one person's head | ~1ms per accept |
| **Redis for geo and presence** | `GEOSEARCH` is the correct data structure, and a TTL expresses "silent for 60 seconds" exactly, with no sweeper on the read path | one more dependency |
| **Pings buffered, never written inline** | 1,000 writes/s of history would dominate the database for data nothing reads in real time | ≤2s of history lag; live positions are always current in Redis |
| **Sequential offers**, one rider at a time | Matches the brief, and a broadcast-then-first-wins scheme makes "never exceed capacity" much harder to hold | slower worst case than broadcast |
| **SSE, not WebSocket**, for tracking | Tracking is one-directional; SSE auto-reconnects and survives proxies | no client→server channel on that route |
| **Deterministic AI support** | Status strings are copied from tool results, so inventing one is structurally impossible rather than a matter of prompt discipline; the endpoint cannot fail because a vendor is down | reads as less impressive than a model making the calls |
| **Schema applied at boot** | One-step deploy; every statement is `IF NOT EXISTS` | needs real migrations before a second environment |
| **Soft capacity counter on `riders`** | Avoids counting orders on every dispatch decision | needs the `CHECK` constraint and a drift check to stay honest |

## Failure modes

| Failure | Behaviour |
|---|---|
| Rider goes silent mid-delivery | presence expires in 60s; excluded from new offers; `GET /api/orders/:id` and the SSE stream keep serving the last known position; ETA keeps rising |
| Rider accepts after the window | 409 `OFFER_EXPIRED`; the order has already moved to the next rider |
| Two workers pick the same order | the Redis lock usually prevents it; if not, the partial unique index rejects the second offer and that worker moves on |
| No rider within 10km | retried with backoff up to 12 attempts, then `dispatch_state='FAILED'` and a `dispatch_failed` event for ops; the order itself stays `READY` and is never silently dropped |
| Webhook replayed | `event_id` primary key makes it a no-op reporting `duplicate: true` |
| Postgres cold or briefly unavailable at boot | five retries with backoff before the process gives up |
| Redis wiped | no order state lost; positions and presence rebuild from the next ping |

## Scaling path

Measured during development: a single worker sustains 2–3 dispatches/second
against an out-of-region database, and 231 of 300 orders were assigned within a
two-minute window when the service was co-located with Postgres in Singapore —
against 106 for the identical run driven from a laptop in India. Network
distance, not the algorithm, was the limiting factor.

In order of what I would do next:

1. **More workers.** `ROLE=worker` instances compete on `BLPOP`, so each order
   is handled once and correctness is unaffected by the count — the conditional
   updates hold regardless.
2. **Co-locate** the service with Postgres, worth roughly 2× here.
3. **Shard the geo index** by city or geohash prefix (`riders:geo:{bng-1}`) —
   a key-naming change, not a redesign.
4. **Partition `rider_pings`** by day with a retention policy; nothing reads
   pings older than the current delivery except analytics.
5. **Replace the offers table's hot path** with `LISTEN/NOTIFY` or a stream, if
   the 1-second expiry sweep ever becomes the bottleneck.
