package app

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

type locationReq struct {
	Lat        float64    `json:"lat"`
	Lng        float64    `json:"lng"`
	SpeedKMH   *float64   `json:"speed_kmh,omitempty"`
	Heading    *float64   `json:"heading,omitempty"`
	RecordedAt *time.Time `json:"recorded_at,omitempty"`
}

type bufferedPing struct {
	RiderID  string   `json:"r"`
	Lat      float64  `json:"la"`
	Lng      float64  `json:"ln"`
	SpeedKMH *float64 `json:"s,omitempty"`
	Heading  *float64 `json:"h,omitempty"`
	At       int64    `json:"t"`
}

func (a *App) handleRiderLocation(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	ctx := r.Context()

	riderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("rider id must be a uuid"))
		return
	}
	if p.Role == RoleRider && p.ProfileID != riderID {
		writeErr(w, r, errForbidden("a rider may only report their own location"))
		return
	}

	raw, err := readBody(r)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	var pings []locationReq
	if len(raw) > 0 && raw[0] == '[' {
		if err := json.Unmarshal(raw, &pings); err != nil {
			writeErr(w, r, errBadRequest("request body is not a valid array of pings", err.Error()))
			return
		}
	} else {
		var one locationReq
		if err := json.Unmarshal(raw, &one); err != nil {
			writeErr(w, r, errBadRequest("request body is not valid JSON", err.Error()))
			return
		}
		pings = []locationReq{one}
	}
	if len(pings) == 0 || len(pings) > 100 {
		writeErr(w, r, errBadRequest("send between 1 and 100 pings per request"))
		return
	}
	v := &validator{}
	for i, pg := range pings {
		v.latlng(pg.Lat, pg.Lng, "pings["+itoa(i)+"]")
	}
	if err := v.err(); err != nil {
		writeErr(w, r, err)
		return
	}

	last := pings[len(pings)-1]
	now := time.Now()

	// One Redis pipeline, zero synchronous Postgres writes.
	pipe := a.RDB.Pipeline()
	pipe.GeoAdd(ctx, geoKey, &redis.GeoLocation{
		Name: riderID.String(), Latitude: last.Lat, Longitude: last.Lng,
	})
	pipe.Set(ctx, onlineKey(riderID.String()), now.UnixMilli(), a.Cfg.OfflineAfter)
	for _, pg := range pings {
		at := now
		if pg.RecordedAt != nil {
			at = *pg.RecordedAt
		}
		pipe.RPush(ctx, pingBufKey, mustJSON(bufferedPing{
			RiderID: riderID.String(), Lat: pg.Lat, Lng: pg.Lng,
			SpeedKMH: pg.SpeedKMH, Heading: pg.Heading, At: at.UnixMilli(),
		}))
	}
	activeCmd := pipe.SMembers(ctx, riderOrdersKey(riderID.String()))
	if _, err := pipe.Exec(ctx); err != nil {
		writeErr(w, r, errInternal("could not store location"))
		return
	}

	for _, orderID := range activeCmd.Val() {
		a.publishOrderEvent(ctx, orderID, "rider_location", map[string]any{
			"rider_id": riderID.String(),
			"lat":      last.Lat,
			"lng":      last.Lng,
			"speed_kmh": func() any {
				if last.SpeedKMH != nil {
					return *last.SpeedKMH
				}
				return nil
			}(),
		})
		a.pushETA(ctx, orderID, last.Lat, last.Lng)
	}

	writeJSON(w, http.StatusAccepted, map[string]any{
		"ok": true, "rider_id": riderID.String(), "accepted": len(pings),
		"online_for_seconds": int(a.Cfg.OfflineAfter.Seconds()),
	})
}

func riderOrdersKey(riderID string) string { return "rider:orders:" + riderID }

func readBody(r *http.Request) ([]byte, error) {
	if r.Body == nil {
		return nil, errBadRequest("request body is required")
	}
	b, err := io.ReadAll(http.MaxBytesReader(nil, r.Body, 1<<20))
	if err != nil {
		return nil, errBadRequest("could not read request body", err.Error())
	}
	if len(b) == 0 {
		return nil, errBadRequest("request body is required")
	}
	return b, nil
}

func (a *App) flushPings(ctx context.Context) {
	ticker := time.NewTicker(2 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			if err := a.flushPingsOnce(ctx); err != nil && ctx.Err() == nil {
				slog.Warn("ping flush failed", "err", err)
			}
		}
	}
}

func (a *App) flushPingsOnce(ctx context.Context) error {
	const batch = 500
	raws, err := a.RDB.LPopCount(ctx, pingBufKey, batch).Result()
	if errors.Is(err, redis.Nil) || len(raws) == 0 {
		return nil
	}
	if err != nil {
		return err
	}

	rows := make([][]any, 0, len(raws))
	// Last position per rider in this batch, to refresh the riders table once.
	latest := map[string]bufferedPing{}
	for _, raw := range raws {
		var bp bufferedPing
		if err := json.Unmarshal([]byte(raw), &bp); err != nil {
			continue
		}
		rows = append(rows, []any{
			bp.RiderID, bp.Lat, bp.Lng, bp.SpeedKMH, bp.Heading,
			time.UnixMilli(bp.At).UTC(),
		})
		if prev, ok := latest[bp.RiderID]; !ok || bp.At >= prev.At {
			latest[bp.RiderID] = bp
		}
	}
	if len(rows) == 0 {
		return nil
	}

	if _, err := a.DB.CopyFrom(ctx,
		pgx.Identifier{"rider_pings"},
		[]string{"rider_id", "lat", "lng", "speed_kmh", "heading", "recorded_at"},
		pgx.CopyFromRows(rows)); err != nil {
		return err
	}

	bt := &pgx.Batch{}
	for id, bp := range latest {
		bt.Queue(`UPDATE riders SET lat=$2, lng=$3, last_seen_at=$4, status='ONLINE' WHERE id=$1`,
			id, bp.Lat, bp.Lng, time.UnixMilli(bp.At).UTC())
	}
	if err := a.DB.SendBatch(ctx, bt).Close(); err != nil {
		return err
	}
	slog.Debug("flushed pings", "rows", len(rows), "riders", len(latest))
	return nil
}

func (a *App) markOfflineRiders(ctx context.Context) {
	ticker := time.NewTicker(10 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			cutoff := time.Now().Add(-a.Cfg.OfflineAfter)
			rows, err := a.DB.Query(ctx,
				`UPDATE riders SET status='OFFLINE'
				 WHERE status='ONLINE' AND (last_seen_at IS NULL OR last_seen_at < $1)
				 RETURNING id`, cutoff)
			if err != nil {
				if ctx.Err() == nil {
					slog.Warn("offline sweep failed", "err", err)
				}
				continue
			}
			var ids []uuid.UUID
			for rows.Next() {
				var id uuid.UUID
				if err := rows.Scan(&id); err == nil {
					ids = append(ids, id)
				}
			}
			rows.Close()
			for _, id := range ids {
				// A rider who went dark must not sit on a live offer.
				if _, err := a.DB.Exec(ctx,
					`UPDATE offers SET status='EXPIRED', decided_at=now()
					 WHERE rider_id=$1 AND status='PENDING'`, id); err != nil {
					slog.Warn("could not expire offers of offline rider", "rider", id, "err", err)
				}
				_ = a.RDB.ZRem(ctx, geoKey, id.String()).Err()
				slog.Info("rider went offline", "rider", id)
			}

			a.pruneGeoIndex(ctx)
		}
	}
}

// ---- rider reads -------------------------------------------------------------

func (a *App) handleRiderOffers(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	riderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("rider id must be a uuid"))
		return
	}
	if p.Role == RoleRider && p.ProfileID != riderID {
		writeErr(w, r, errForbidden("a rider may only read their own offers"))
		return
	}

	rows, err := a.DB.Query(r.Context(),
		`SELECT id, order_id, expires_at, distance_m
		 FROM offers
		 WHERE rider_id=$1 AND status='PENDING' AND expires_at > now()
		 ORDER BY created_at`, riderID)
	if err != nil {
		writeErr(w, r, errInternal("could not load offers"))
		return
	}
	defer rows.Close()

	// Shape is fixed by the brief: {"offers":[{"offer_id","order_id"}]}
	type offerOut struct {
		OfferID   string    `json:"offer_id"`
		OrderID   string    `json:"order_id"`
		ExpiresAt time.Time `json:"expires_at"`
		DistanceM *float64  `json:"distance_m,omitempty"`
	}
	out := []offerOut{}
	for rows.Next() {
		var (
			o   offerOut
			oid uuid.UUID
			ord uuid.UUID
		)
		if err := rows.Scan(&oid, &ord, &o.ExpiresAt, &o.DistanceM); err != nil {
			writeErr(w, r, errInternal("could not read offers"))
			return
		}
		o.OfferID = oid.String()
		o.OrderID = ord.String()
		out = append(out, o)
	}
	writeJSON(w, http.StatusOK, map[string]any{"offers": out})
}

func (a *App) handleRiderMe(w http.ResponseWriter, r *http.Request) {
	riderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("rider id must be a uuid"))
		return
	}
	var (
		name     string
		capacity int
		active   int
		status   string
		lastSeen *time.Time
		lat, lng *float64
	)
	err = a.DB.QueryRow(r.Context(),
		`SELECT name, capacity, active_orders, status, last_seen_at, lat, lng
		 FROM riders WHERE id=$1`, riderID).
		Scan(&name, &capacity, &active, &status, &lastSeen, &lat, &lng)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, r, errNotFound("rider"))
		return
	}
	if err != nil {
		writeErr(w, r, errInternal("could not load rider"))
		return
	}
	// Redis presence is the source of truth for "online right now".
	online, _ := a.RDB.Exists(r.Context(), onlineKey(riderID.String())).Result()
	writeJSON(w, http.StatusOK, map[string]any{
		"id": riderID.String(), "name": name, "capacity": capacity,
		"active_orders": active, "status": status, "online": online == 1,
		"last_seen_at": lastSeen, "lat": lat, "lng": lng,
		"has_free_capacity": active < capacity,
	})
}

// pruneGeoIndex drops riders that are offline from the geo set. Without this
// the index only ever grows: a nearest-rider search then returns a page full
// of riders who went home, and dispatch finds no candidates even though live
// riders are nearby.
func (a *App) pruneGeoIndex(ctx context.Context) {
	indexed, err := a.RDB.ZCard(ctx, geoKey).Result()
	if err != nil || indexed == 0 {
		return
	}
	rows, err := a.DB.Query(ctx,
		`SELECT id FROM riders WHERE status='OFFLINE' LIMIT 2000`)
	if err != nil {
		slog.Warn("geo prune query failed", "err", err)
		return
	}
	defer rows.Close()

	var stale []any
	for rows.Next() {
		var id uuid.UUID
		if err := rows.Scan(&id); err == nil {
			stale = append(stale, id.String())
		}
	}
	if len(stale) == 0 {
		return
	}
	// ZREM on a non-member is a no-op, so this is safe to run repeatedly.
	removed, err := a.RDB.ZRem(ctx, geoKey, stale...).Result()
	if err != nil {
		slog.Warn("geo prune failed", "err", err, "candidates", len(stale))
		return
	}
	if removed > 0 {
		slog.Info("pruned offline riders from geo index", "removed", removed, "remaining", indexed-removed)
	}
}
