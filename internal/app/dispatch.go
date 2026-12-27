package app

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

// Assignment is decided by Postgres: conditional UPDATEs plus partial unique indexes.
const dispatchDelayedQ = "dispatch:delayed"

func (a *App) enqueueDispatch(ctx context.Context, orderID string) {
	if err := a.RDB.RPush(ctx, dispatchQ, orderID).Err(); err != nil {
		slog.Error("could not enqueue dispatch", "order", orderID, "err", err)
	}
}

// enqueueDispatchFront puts an order at the head of the queue. Used only by the
// demo scenario, so a visitor is not stuck behind a load-test backlog.
func (a *App) enqueueDispatchFront(ctx context.Context, orderID string) {
	if err := a.RDB.LPush(ctx, dispatchQ, orderID).Err(); err != nil {
		slog.Error("could not enqueue dispatch", "order", orderID, "err", err)
	}
}

func (a *App) enqueueDispatchAfter(ctx context.Context, orderID string, d time.Duration) {
	score := float64(time.Now().Add(d).UnixMilli())
	if err := a.RDB.ZAdd(ctx, dispatchDelayedQ, redis.Z{Score: score, Member: orderID}).Err(); err != nil {
		slog.Error("could not schedule dispatch", "order", orderID, "err", err)
	}
}

// RunWorker starts the dispatch loop plus its helper loops.
func (a *App) RunWorker(ctx context.Context) {
	slog.Info("dispatch worker started",
		"offer_ttl", a.Cfg.OfferTTL, "radii_m", a.Cfg.SearchRadii, "max_tries", a.Cfg.MaxOfferTries)
	go a.expireOffersLoop(ctx)
	go a.promoteDelayedLoop(ctx)
	go a.flushPings(ctx)
	go a.markOfflineRiders(ctx)
	go a.etaTickLoop(ctx)

	for ctx.Err() == nil {
		res, err := a.RDB.BLPop(ctx, 2*time.Second, dispatchQ).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		if err != nil {
			if ctx.Err() != nil {
				return
			}
			slog.Warn("dispatch queue read failed", "err", err)
			time.Sleep(500 * time.Millisecond)
			continue
		}
		if len(res) == 2 {
			a.dispatchOrder(ctx, res[1])
		}
	}
}

// promoteDelayedLoop moves scheduled retries back onto the live queue.
func (a *App) promoteDelayedLoop(ctx context.Context) {
	ticker := time.NewTicker(500 * time.Millisecond)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			now := float64(time.Now().UnixMilli())
			ids, err := a.RDB.ZRangeByScore(ctx, dispatchDelayedQ, &redis.ZRangeBy{
				Min: "0", Max: formatFloat(now), Count: 200,
			}).Result()
			if err != nil || len(ids) == 0 {
				continue
			}
			for _, id := range ids {
				// Only the worker that wins the ZREM gets to requeue it.
				if removed, err := a.RDB.ZRem(ctx, dispatchDelayedQ, id).Result(); err == nil && removed == 1 {
					a.enqueueDispatch(ctx, id)
				}
			}
		}
	}
}

func (a *App) expireOffersLoop(ctx context.Context) {
	ticker := time.NewTicker(time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rows, err := a.DB.Query(ctx,
				`UPDATE offers SET status='EXPIRED', decided_at=now()
				 WHERE status='PENDING' AND expires_at <= now()
				 RETURNING id, order_id, rider_id`)
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("offer expiry sweep failed", "err", err)
				}
				continue
			}
			type expired struct{ offer, order, rider uuid.UUID }
			var batch []expired
			for rows.Next() {
				var e expired
				if err := rows.Scan(&e.offer, &e.order, &e.rider); err == nil {
					batch = append(batch, e)
				}
			}
			rows.Close()

			for _, e := range batch {
				slog.Info("offer expired", "offer", e.offer, "order", e.order, "rider", e.rider)
				a.publishOrderEvent(ctx, e.order.String(), "offer_expired", map[string]any{
					"offer_id": e.offer.String(), "rider_id": e.rider.String(),
				})
				a.enqueueDispatch(ctx, e.order.String())
			}
		}
	}
}

type candidate struct {
	ID        uuid.UUID
	DistanceM float64
}

// dispatchOrder offers one order to the single nearest eligible rider.
func (a *App) dispatchOrder(ctx context.Context, orderIDStr string) {
	orderID, err := uuid.Parse(orderIDStr)
	if err != nil {
		return
	}

	lockKey := "lock:dispatch:" + orderIDStr
	got, err := a.RDB.SetNX(ctx, lockKey, "1", 15*time.Second).Result()
	if err == nil && !got {
		return
	}
	defer a.RDB.Del(ctx, lockKey)

	var (
		status     string
		riderID    *uuid.UUID
		restLat    float64
		restLng    float64
		attempts   int
		dispatchSt string
	)
	err = a.DB.QueryRow(ctx,
		`SELECT o.status, o.rider_id, r.lat, r.lng, o.dispatch_attempts, o.dispatch_state
		 FROM orders o JOIN restaurants r ON r.id = o.restaurant_id
		 WHERE o.id=$1`, orderID).
		Scan(&status, &riderID, &restLat, &restLng, &attempts, &dispatchSt)
	if err != nil {
		if !errors.Is(err, pgx.ErrNoRows) {
			slog.Warn("dispatch load failed", "order", orderID, "err", err)
		}
		return
	}
	// Nothing to do unless the food is waiting and nobody has it.
	if status != string(StatusReady) || riderID != nil {
		return
	}

	// If a live offer is already out, wait for it to be accepted or expire.
	var liveOffers int
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*) FROM offers WHERE order_id=$1 AND status='PENDING' AND expires_at > now()`,
		orderID).Scan(&liveOffers)
	if liveOffers > 0 {
		return
	}

	if attempts >= a.Cfg.MaxOfferTries {
		_, _ = a.DB.Exec(ctx, `UPDATE orders SET dispatch_state='FAILED', updated_at=now() WHERE id=$1`, orderID)
		a.publishOrderEvent(ctx, orderIDStr, "dispatch_failed", map[string]any{
			"attempts": attempts, "reason": "NO_RIDER_AVAILABLE",
		})
		slog.Warn("dispatch gave up", "order", orderID, "attempts", attempts)
		return
	}

	// Widen the search as attempts pile up: 3km, then 6km, then 10km.
	radius := a.Cfg.SearchRadii[min(attempts/3, len(a.Cfg.SearchRadii)-1)]

	cands, err := a.nearestAvailableRiders(ctx, orderID, restLat, restLng, radius, 15)
	if err != nil {
		slog.Warn("rider search failed", "order", orderID, "err", err)
		a.enqueueDispatchAfter(ctx, orderIDStr, 2*time.Second)
		return
	}
	if len(cands) == 0 {
		_, _ = a.DB.Exec(ctx,
			`UPDATE orders SET dispatch_attempts = dispatch_attempts + 1, updated_at=now() WHERE id=$1`, orderID)
		a.enqueueDispatchAfter(ctx, orderIDStr, 3*time.Second)
		return
	}

	for _, c := range cands {
		offerID := uuid.New()
		expires := time.Now().Add(a.Cfg.OfferTTL)
		_, err := a.DB.Exec(ctx,
			`INSERT INTO offers (id, order_id, rider_id, status, distance_m, expires_at)
			 VALUES ($1,$2,$3,'PENDING',$4,$5)`,
			offerID, orderID, c.ID, c.DistanceM, expires)
		if err != nil {
			slog.Debug("offer insert lost a race", "order", orderID, "rider", c.ID, "err", err)
			continue
		}

		_, _ = a.DB.Exec(ctx,
			`UPDATE orders SET dispatch_attempts = dispatch_attempts + 1,
			    dispatch_state='SEARCHING', updated_at=now() WHERE id=$1`, orderID)
		_, _ = a.DB.Exec(ctx,
			`INSERT INTO order_events (order_id, type, data)
			 VALUES ($1,'offer_created',$2)`,
			orderID, mustJSON(map[string]any{
				"offer_id": offerID.String(), "rider_id": c.ID.String(),
				"distance_m": round2(c.DistanceM), "expires_at": expires,
			}))

		a.publishOrderEvent(ctx, orderIDStr, "offer_created", map[string]any{
			"offer_id": offerID.String(), "rider_id": c.ID.String(),
			"distance_m": round2(c.DistanceM), "expires_at": expires,
		})
		slog.Info("offer created", "order", orderID, "rider", c.ID,
			"distance_m", int(c.DistanceM), "expires_in", a.Cfg.OfferTTL)
		return
	}

	// Every candidate was taken between the search and the insert.
	a.enqueueDispatchAfter(ctx, orderIDStr, time.Second)
}

func (a *App) nearestAvailableRiders(ctx context.Context, orderID uuid.UUID,
	lat, lng, radiusM float64, limit int) ([]candidate, error) {

	geo, err := a.RDB.GeoSearchLocation(ctx, geoKey, &redis.GeoSearchLocationQuery{
		GeoSearchQuery: redis.GeoSearchQuery{
			Longitude:  lng,
			Latitude:   lat,
			Radius:     radiusM,
			RadiusUnit: "m",
			Sort:       "ASC",
			Count:      limit * 20, // over-fetch: many will be busy or offline
		},
		WithCoord: true,
		WithDist:  true,
	}).Result()
	if err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}
	if len(geo) == 0 {
		return nil, nil
	}

	ids := make([]string, 0, len(geo))
	dist := make(map[string]float64, len(geo))
	onlinePipe := a.RDB.Pipeline()
	checks := make(map[string]*redis.IntCmd, len(geo))
	for _, g := range geo {
		ids = append(ids, g.Name)
		dist[g.Name] = g.Dist
		checks[g.Name] = onlinePipe.Exists(ctx, onlineKey(g.Name))
	}
	if _, err := onlinePipe.Exec(ctx); err != nil && !errors.Is(err, redis.Nil) {
		return nil, err
	}

	// A rider whose presence key expired has been silent for 60s: offline (M3).
	live := make([]string, 0, len(ids))
	for _, id := range ids {
		if cmd, ok := checks[id]; ok && cmd.Val() == 1 {
			live = append(live, id)
		}
	}
	if len(live) == 0 {
		return nil, nil
	}

	rows, err := a.DB.Query(ctx,
		`SELECT r.id
		   FROM riders r
		  WHERE r.id = ANY($1::uuid[])
		    AND r.active_orders < r.capacity
		    AND NOT EXISTS (
		          SELECT 1 FROM offers o
		           WHERE o.rider_id = r.id AND o.status='PENDING' AND o.expires_at > now())
		    AND NOT EXISTS (
		          SELECT 1 FROM offers o
		           WHERE o.rider_id = r.id AND o.order_id = $2)`,
		live, orderID)
	if err != nil {
		return nil, err
	}
	defer rows.Close()

	var out []candidate
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err != nil {
			continue
		}
		out = append(out, candidate{ID: id, DistanceM: dist[id.String()]})
	}
	// Restore nearest-first ordering lost by the SQL round trip.
	for i := 1; i < len(out); i++ {
		for j := i; j > 0 && out[j].DistanceM < out[j-1].DistanceM; j-- {
			out[j], out[j-1] = out[j-1], out[j]
		}
	}
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// ---- accept / decline --------------------------------------------------------

func (a *App) handleAcceptOffer(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	ctx := r.Context()

	riderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("rider id must be a uuid"))
		return
	}
	offerID, err := uuid.Parse(chi.URLParam(r, "offerId"))
	if err != nil {
		writeErr(w, r, errBadRequest("offer id must be a uuid"))
		return
	}
	if p.Role == RoleRider && p.ProfileID != riderID {
		writeErr(w, r, errForbidden("a rider may only accept their own offers"))
		return
	}

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	// (1) Claim the offer: zero rows means expired or already decided.
	var orderID uuid.UUID
	err = tx.QueryRow(ctx,
		`UPDATE offers SET status='ACCEPTED', decided_at=now()
		  WHERE id=$1 AND rider_id=$2 AND status='PENDING' AND expires_at > now()
		  RETURNING order_id`, offerID, riderID).Scan(&orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		// Distinguish "never yours / no such offer" from "too late". Query on
		// the same transaction: taking a second pooled connection while this
		// one is held would deadlock the pool under concurrent accepts.
		var st string
		qerr := tx.QueryRow(ctx, `SELECT status FROM offers WHERE id=$1 AND rider_id=$2`,
			offerID, riderID).Scan(&st)
		if errors.Is(qerr, pgx.ErrNoRows) {
			writeErr(w, r, errNotFound("offer"))
			return
		}
		writeErr(w, r, errConflict("OFFER_EXPIRED",
			"this offer is no longer available (status "+st+"); it has already moved to another rider"))
		return
	}
	if err != nil {
		writeErr(w, r, errInternal("could not claim offer"))
		return
	}

	// (2) Take a capacity slot. Fails if the rider filled up in the meantime.
	ct, err := tx.Exec(ctx,
		`UPDATE riders SET active_orders = active_orders + 1
		  WHERE id=$1 AND active_orders < capacity`, riderID)
	if err != nil {
		writeErr(w, r, errInternal("could not reserve rider capacity"))
		return
	}
	if ct.RowsAffected() != 1 {
		writeErr(w, r, errConflict("RIDER_AT_CAPACITY",
			"you are already carrying as many orders as your capacity allows"))
		return
	}

	// (3) rider_id IS NULL is the real guard against double assignment.
	ct, err = tx.Exec(ctx,
		`UPDATE orders SET rider_id=$2, dispatch_state='ASSIGNED', assigned_at=now(), updated_at=now()
		  WHERE id=$1 AND rider_id IS NULL AND status='READY'`, orderID, riderID)
	if err != nil {
		writeErr(w, r, errInternal("could not assign order"))
		return
	}
	if ct.RowsAffected() != 1 {
		writeErr(w, r, errConflict("ORDER_ALREADY_ASSIGNED",
			"another rider already took this order"))
		return
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (order_id, type, actor_id, actor_role, data)
		 VALUES ($1,'offer_accepted',$2,'rider',$3)`,
		orderID, p.UserID, mustJSON(map[string]any{
			"offer_id": offerID.String(), "rider_id": riderID.String(),
		})); err != nil {
		writeErr(w, r, errInternal("could not record acceptance"))
		return
	}

	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errConflict("ORDER_ALREADY_ASSIGNED", "another rider already took this order"))
		return
	}

	_ = a.RDB.SAdd(ctx, riderOrdersKey(riderID.String()), orderID.String()).Err()

	a.publishOrderEvent(ctx, orderID.String(), "rider_assigned", map[string]any{
		"rider_id": riderID.String(), "offer_id": offerID.String(),
	})
	slog.Info("offer accepted", "order", orderID, "rider", riderID)

	o, err := a.getOrder(ctx, orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "offer_id": offerID.String(), "order": o,
	})
}

func (a *App) handleDeclineOffer(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	riderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("rider id must be a uuid"))
		return
	}
	offerID, err := uuid.Parse(chi.URLParam(r, "offerId"))
	if err != nil {
		writeErr(w, r, errBadRequest("offer id must be a uuid"))
		return
	}
	if p.Role == RoleRider && p.ProfileID != riderID {
		writeErr(w, r, errForbidden("a rider may only decline their own offers"))
		return
	}

	var orderID uuid.UUID
	err = a.DB.QueryRow(r.Context(),
		`UPDATE offers SET status='DECLINED', decided_at=now()
		  WHERE id=$1 AND rider_id=$2 AND status='PENDING'
		  RETURNING order_id`, offerID, riderID).Scan(&orderID)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, r, errConflict("OFFER_EXPIRED", "this offer is no longer open"))
		return
	}
	if err != nil {
		writeErr(w, r, errInternal("could not decline offer"))
		return
	}
	a.enqueueDispatch(r.Context(), orderID.String())
	writeJSON(w, http.StatusOK, map[string]any{"ok": true, "offer_id": offerID.String()})
}

func formatFloat(f float64) string {
	return strconvFormat(f)
}
