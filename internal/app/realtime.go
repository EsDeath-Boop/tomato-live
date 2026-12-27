package app

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Event struct {
	Type    string         `json:"type"`
	OrderID string         `json:"order_id"`
	Data    map[string]any `json:"data,omitempty"`
	TS      time.Time      `json:"ts"`
}

type subscriber struct {
	ch chan Event
}

type Hub struct {
	app *App
	mu  sync.RWMutex
	// orderID -> set of subscribers
	subs map[string]map[*subscriber]struct{}
}

func newHub(a *App) *Hub {
	return &Hub{app: a, subs: make(map[string]map[*subscriber]struct{})}
}

func (h *Hub) add(orderID string, s *subscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.subs[orderID] == nil {
		h.subs[orderID] = make(map[*subscriber]struct{})
	}
	h.subs[orderID][s] = struct{}{}
}

func (h *Hub) remove(orderID string, s *subscriber) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if set, ok := h.subs[orderID]; ok {
		delete(set, s)
		if len(set) == 0 {
			delete(h.subs, orderID)
		}
	}
}

func (h *Hub) deliver(e Event) {
	h.mu.RLock()
	defer h.mu.RUnlock()
	for s := range h.subs[e.OrderID] {
		select {
		case s.ch <- e:
		default:
		}
	}
}

func (h *Hub) count() int {
	h.mu.RLock()
	defer h.mu.RUnlock()
	n := 0
	for _, set := range h.subs {
		n += len(set)
	}
	return n
}

// Run keeps the Redis subscription alive for this instance.
func (h *Hub) Run(ctx context.Context) {
	ps := h.app.RDB.PSubscribe(ctx, "events:order:*")
	defer ps.Close()
	ch := ps.Channel()
	slog.Info("realtime hub subscribed")
	for {
		select {
		case <-ctx.Done():
			return
		case msg, ok := <-ch:
			if !ok {
				return
			}
			var e Event
			if err := json.Unmarshal([]byte(msg.Payload), &e); err != nil {
				continue
			}
			if e.OrderID == "" {
				e.OrderID = strings.TrimPrefix(msg.Channel, "events:order:")
			}
			h.deliver(e)
		}
	}
}

func (a *App) publishOrderEvent(ctx context.Context, orderID, typ string, data map[string]any) {
	e := Event{Type: typ, OrderID: orderID, Data: data, TS: time.Now().UTC()}
	payload, err := json.Marshal(e)
	if err != nil {
		return
	}
	if err := a.RDB.Publish(ctx, orderChannel(orderID), payload).Err(); err != nil {
		slog.Debug("publish failed", "order", orderID, "type", typ, "err", err)
	}
}

// ---- SSE ---------------------------------------------------------------------

func (a *App) handleTrackSSE(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	ctx := r.Context()

	orderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("order id must be a uuid"))
		return
	}
	o, err := a.getOrder(ctx, orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	if !canView(p, o) {
		writeErr(w, r, errNotFound("order"))
		return
	}

	flusher, ok := w.(http.Flusher)
	if !ok {
		writeErr(w, r, errInternal("streaming is not supported by this server"))
		return
	}

	w.Header().Set("Content-Type", "text/event-stream")
	w.Header().Set("Cache-Control", "no-cache, no-transform")
	w.Header().Set("Connection", "keep-alive")
	w.Header().Set("X-Accel-Buffering", "no") // defeat proxy buffering
	w.WriteHeader(http.StatusOK)

	sub := &subscriber{ch: make(chan Event, 64)}
	a.Hub.add(o.ID, sub)
	defer a.Hub.remove(o.ID, sub)

	send := func(e Event) bool {
		payload, err := json.Marshal(e)
		if err != nil {
			return true
		}
		if _, err := fmt.Fprintf(w, "event: %s\ndata: %s\n\n", e.Type, payload); err != nil {
			return false
		}
		flusher.Flush()
		return true
	}

	// Opening snapshot, so a client that connects late is immediately correct.
	snapshot := map[string]any{
		"status": o.Status, "payment_status": o.PaymentStatus,
		"rider_id": o.RiderID, "total": o.Total,
		"dropoff": o.Dropoff, "dispatch_state": o.DispatchState,
	}
	if o.RiderID != nil {
		if lat, lng, ok := a.riderPosition(ctx, *o.RiderID); ok {
			snapshot["rider_location"] = map[string]any{"lat": lat, "lng": lng}
		}
	}
	if eta := a.estimateETA(ctx, o); eta != nil {
		snapshot["eta_minutes"] = *eta
	}
	if !send(Event{Type: "snapshot", OrderID: o.ID, Data: snapshot, TS: time.Now().UTC()}) {
		return
	}

	heartbeat := time.NewTicker(15 * time.Second)
	defer heartbeat.Stop()

	for {
		select {
		case <-ctx.Done():
			return
		case e := <-sub.ch:
			if !send(e) {
				return
			}
			if e.Type == "status_changed" {
				if s, _ := e.Data["status"].(string); s == string(StatusDelivered) || s == string(StatusCancelled) {
					// Terminal state: say goodbye and close the stream.
					_ = send(Event{Type: "stream_closed", OrderID: o.ID,
						Data: map[string]any{"reason": s}, TS: time.Now().UTC()})
					return
				}
			}
		case <-heartbeat.C:
			// Comment frame: keeps proxies and load balancers from timing out.
			if _, err := fmt.Fprint(w, ": heartbeat\n\n"); err != nil {
				return
			}
			flusher.Flush()
		}
	}
}

func (a *App) riderPosition(ctx context.Context, riderID string) (float64, float64, bool) {
	pos, err := a.RDB.GeoPos(ctx, geoKey, riderID).Result()
	if err != nil || len(pos) == 0 || pos[0] == nil {
		return 0, 0, false
	}
	return pos[0].Latitude, pos[0].Longitude, true
}

// ---- ETA -----------------------------------------------------------------------

func (a *App) estimateETA(ctx context.Context, o Order) *float64 {
	if o.Status == string(StatusDelivered) || o.Status == string(StatusCancelled) {
		return nil
	}

	var (
		restLat, restLng float64
		prepMinutes      int
	)
	if err := a.DB.QueryRow(ctx,
		`SELECT r.lat, r.lng, r.avg_prep_minutes FROM restaurants r
		  JOIN orders o ON o.restaurant_id = r.id WHERE o.id=$1`, o.ID).
		Scan(&restLat, &restLng, &prepMinutes); err != nil {
		return nil
	}

	speed := a.riderSpeedKMH(ctx, o.RiderID)
	const winding = 1.3

	legMinutes := func(fromLat, fromLng, toLat, toLng float64) float64 {
		d := haversineM(fromLat, fromLng, toLat, toLng) * winding
		return (d / 1000) / speed * 60
	}

	var minutes float64
	switch Status(o.Status) {
	case StatusPlaced, StatusAccepted:
		// Food is not cooked yet; no rider to measure from.
		remainingPrep := float64(prepMinutes)
		if o.ReadyAt == nil && !o.CreatedAt.IsZero() {
			elapsed := time.Since(o.CreatedAt).Minutes()
			remainingPrep = maxF(float64(prepMinutes)-elapsed, 1)
		}
		minutes = remainingPrep + legMinutes(restLat, restLng, o.Dropoff.Lat, o.Dropoff.Lng) + 2
	case StatusReady:
		if o.RiderID == nil {
			// Waiting for a rider: quote travel plus a nominal wait.
			minutes = legMinutes(restLat, restLng, o.Dropoff.Lat, o.Dropoff.Lng) + 5
			break
		}
		rl, rg, ok := a.riderPosition(ctx, *o.RiderID)
		if !ok {
			minutes = legMinutes(restLat, restLng, o.Dropoff.Lat, o.Dropoff.Lng) + 5
			break
		}
		minutes = legMinutes(rl, rg, restLat, restLng) + 2 +
			legMinutes(restLat, restLng, o.Dropoff.Lat, o.Dropoff.Lng)
	case StatusPickedUp:
		if o.RiderID == nil {
			return nil
		}
		rl, rg, ok := a.riderPosition(ctx, *o.RiderID)
		if !ok {
			minutes = legMinutes(restLat, restLng, o.Dropoff.Lat, o.Dropoff.Lng)
			break
		}
		minutes = legMinutes(rl, rg, o.Dropoff.Lat, o.Dropoff.Lng)
	default:
		return nil
	}

	m := round2(maxF(minutes, 1))
	return &m
}

func (a *App) riderSpeedKMH(ctx context.Context, riderID *string) float64 {
	fallback := a.Cfg.AvgSpeedKMH
	if riderID == nil {
		return fallback
	}
	var avg *float64
	err := a.DB.QueryRow(ctx,
		`SELECT avg(speed_kmh) FROM (
		    SELECT speed_kmh FROM rider_pings
		     WHERE rider_id=$1 AND speed_kmh IS NOT NULL AND speed_kmh > 0
		     ORDER BY recorded_at DESC LIMIT 12) s`, *riderID).Scan(&avg)
	if err != nil || avg == nil || *avg <= 1 {
		return fallback
	}
	// Clamp: a GPS glitch must not promise delivery in 20 seconds.
	return clamp(*avg, 5, 60)
}

func (a *App) pushETA(ctx context.Context, orderID string, riderLat, riderLng float64) {
	oid, err := uuid.Parse(orderID)
	if err != nil {
		return
	}
	o, err := a.getOrder(ctx, oid)
	if err != nil {
		return
	}
	eta := a.estimateETA(ctx, o)
	if eta == nil {
		return
	}
	key := fmt.Sprintf(etaCacheFmt, orderID)
	prevRaw, _ := a.RDB.Get(ctx, key).Result()
	prev, convErr := strconv.ParseFloat(prevRaw, 64)
	changed := convErr != nil || absF(prev-*eta) >= 1.0
	if !changed {
		return
	}
	_ = a.RDB.Set(ctx, key, strconv.FormatFloat(*eta, 'f', 2, 64), 30*time.Minute).Err()
	a.publishOrderEvent(ctx, orderID, "eta_updated", map[string]any{
		"eta_minutes": *eta,
		"status":      o.Status,
	})
}

func (a *App) etaTickLoop(ctx context.Context) {
	ticker := time.NewTicker(15 * time.Second)
	defer ticker.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-ticker.C:
			rows, err := a.DB.Query(ctx,
				`SELECT id FROM orders
				  WHERE status IN ('PLACED','ACCEPTED','READY','PICKED_UP')
				  ORDER BY updated_at DESC LIMIT 500`)
			if err != nil {
				continue
			}
			var ids []string
			for rows.Next() {
				var id uuid.UUID
				if err := rows.Scan(&id); err == nil {
					ids = append(ids, id.String())
				}
			}
			rows.Close()
			for _, id := range ids {
				a.pushETA(ctx, id, 0, 0)
			}
		}
	}
}

func maxF(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func absF(f float64) float64 {
	if f < 0 {
		return -f
	}
	return f
}

func clamp(f, lo, hi float64) float64 {
	if f < lo {
		return lo
	}
	if f > hi {
		return hi
	}
	return f
}

func strconvFormat(f float64) string { return strconv.FormatFloat(f, 'f', 0, 64) }

// ensure pgx is referenced even if future refactors drop its direct use here
var _ = pgx.ErrNoRows
var _ = errors.Is
