package app

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/google/uuid"
)

type toolCall struct {
	Tool   string         `json:"tool"`
	Args   map[string]any `json:"args"`
	Result map[string]any `json:"result"`
}

type askReq struct {
	OrderID  string `json:"order_id"`
	Question string `json:"question"`
}

type askResp struct {
	Answer      string         `json:"answer"`
	OrderID     string         `json:"order_id"`
	Status      string         `json:"status"`
	ETAMinutes  *float64       `json:"eta_minutes,omitempty"`
	DelayReason *string        `json:"delay_reason,omitempty"`
	Intent      string         `json:"intent"`
	Mode        string         `json:"mode"`
	GroundedOn  []toolCall     `json:"grounded_on"`
	Facts       map[string]any `json:"facts"`
}

// ---- tools -------------------------------------------------------------------

func (a *App) toolGetOrder(ctx context.Context, orderID uuid.UUID) (Order, toolCall, error) {
	o, err := a.getOrder(ctx, orderID)
	tc := toolCall{Tool: "get_order", Args: map[string]any{"order_id": orderID.String()}}
	if err != nil {
		tc.Result = map[string]any{"error": "not_found"}
		return Order{}, tc, err
	}
	tc.Result = map[string]any{
		"status": o.Status, "payment_status": o.PaymentStatus, "total": o.Total,
		"rider_id": o.RiderID, "dispatch_state": o.DispatchState,
		"created_at": o.CreatedAt, "ready_at": o.ReadyAt,
		"picked_up_at": o.PickedUpAt, "delivered_at": o.DeliveredAt,
	}
	return o, tc, nil
}

func (a *App) toolRiderPosition(ctx context.Context, o Order) (toolCall, *float64) {
	tc := toolCall{Tool: "get_rider_position", Args: map[string]any{"order_id": o.ID}}
	if o.RiderID == nil {
		tc.Result = map[string]any{"assigned": false}
		return tc, nil
	}
	lat, lng, ok := a.riderPosition(ctx, *o.RiderID)
	if !ok {
		tc.Result = map[string]any{"assigned": true, "rider_id": *o.RiderID, "position_known": false}
		return tc, nil
	}
	distance := haversineM(lat, lng, o.Dropoff.Lat, o.Dropoff.Lng)
	km := round2(distance / 1000)
	tc.Result = map[string]any{
		"assigned": true, "rider_id": *o.RiderID, "position_known": true,
		"lat": lat, "lng": lng, "distance_to_dropoff_km": km,
	}
	return tc, &km
}

func (a *App) toolETA(ctx context.Context, o Order) (toolCall, *float64) {
	eta := a.estimateETA(ctx, o)
	tc := toolCall{Tool: "get_eta", Args: map[string]any{"order_id": o.ID}}
	if eta == nil {
		tc.Result = map[string]any{"eta_minutes": nil, "reason": "order is in a terminal state"}
		return tc, nil
	}
	tc.Result = map[string]any{"eta_minutes": *eta}
	return tc, eta
}

func (a *App) toolTimeline(ctx context.Context, o Order) (toolCall, []timelineEvent) {
	events, err := a.orderTimeline(ctx, uuid.MustParse(o.ID))
	tc := toolCall{Tool: "get_order_timeline", Args: map[string]any{"order_id": o.ID}}
	if err != nil {
		tc.Result = map[string]any{"error": "unavailable"}
		return tc, nil
	}
	summary := make([]map[string]any, 0, len(events))
	for _, e := range events {
		summary = append(summary, map[string]any{"type": e.Type, "to_status": e.ToStatus, "at": e.At})
	}
	tc.Result = map[string]any{"event_count": len(events), "events": summary}
	return tc, events
}

func (a *App) toolDispatchState(ctx context.Context, o Order) toolCall {
	tc := toolCall{Tool: "get_dispatch_state", Args: map[string]any{"order_id": o.ID}}
	var (
		attempts int
		pending  int
		expired  int
	)
	_ = a.DB.QueryRow(ctx, `SELECT dispatch_attempts FROM orders WHERE id=$1`, o.ID).Scan(&attempts)
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE status='PENDING'), count(*) FILTER (WHERE status='EXPIRED')
		   FROM offers WHERE order_id=$1`, o.ID).Scan(&pending, &expired)
	tc.Result = map[string]any{
		"dispatch_state": o.DispatchState, "offer_attempts": attempts,
		"pending_offers": pending, "expired_offers": expired,
	}
	return tc
}

// ---- intent ---------------------------------------------------------------------

func detectIntent(q string) string {
	s := strings.ToLower(q)
	switch {
	case strings.Contains(s, "why") && (strings.Contains(s, "late") || strings.Contains(s, "delay") ||
		strings.Contains(s, "slow") || strings.Contains(s, "taking")):
		return "why_late"
	case strings.Contains(s, "late") || strings.Contains(s, "delay") || strings.Contains(s, "taking so long"):
		return "why_late"
	case strings.Contains(s, "cancel"):
		return "cancellation"
	case strings.Contains(s, "refund") || strings.Contains(s, "payment") || strings.Contains(s, "charged"):
		return "payment"
	case strings.Contains(s, "when") || strings.Contains(s, "eta") || strings.Contains(s, "how long"):
		return "eta"
	default:
		return "where_is_my_order"
	}
}

// ---- delay classification (ops) ---------------------------------------------------

type delayVerdict struct {
	Reason     string  `json:"reason"`
	Detail     string  `json:"detail"`
	Confidence float64 `json:"confidence"`
	LateBy     float64 `json:"late_by_minutes"`
}

func (a *App) classifyDelay(ctx context.Context, o Order) delayVerdict {
	now := time.Now()
	age := now.Sub(o.CreatedAt).Minutes()

	var attempts, expiredOffers int
	_ = a.DB.QueryRow(ctx,
		`SELECT o.dispatch_attempts,
		        (SELECT count(*) FROM offers f WHERE f.order_id=o.id AND f.status='EXPIRED')
		   FROM orders o WHERE o.id=$1`, o.ID).Scan(&attempts, &expiredOffers)

	// Expected total time: prep plus travel, from the ETA model.
	expected := 35.0
	lateBy := round2(maxF(age-expected, 0))

	switch Status(o.Status) {
	case StatusPlaced:
		if o.PaymentStatus != "PAID" {
			return delayVerdict{"PAYMENT_PENDING",
				"The order has not been paid yet, so the restaurant has not accepted it.", 0.95, lateBy}
		}
		return delayVerdict{"RESTAURANT_NOT_RESPONDING",
			fmt.Sprintf("Paid %.0f minutes ago but the restaurant has not accepted the order yet.", age),
			0.8, lateBy}
	case StatusAccepted:
		return delayVerdict{"RESTAURANT_SLOW",
			fmt.Sprintf("The restaurant accepted the order but the food has not been marked ready after %.0f minutes.", age),
			0.85, lateBy}
	case StatusReady:
		if o.RiderID == nil {
			if o.DispatchState == "FAILED" {
				return delayVerdict{"NO_RIDER_AVAILABLE",
					fmt.Sprintf("Dispatch tried %d riders and none accepted, so the order is waiting for a rider to come free.", attempts),
					0.9, lateBy}
			}
			if expiredOffers > 0 {
				return delayVerdict{"RIDER_NOT_ACCEPTING",
					fmt.Sprintf("%d rider(s) let the offer time out; the order is being offered to the next nearest rider.", expiredOffers),
					0.85, lateBy}
			}
			return delayVerdict{"AWAITING_RIDER",
				"The food is ready and the order is being matched to the nearest available rider.", 0.8, lateBy}
		}
		return delayVerdict{"RIDER_EN_ROUTE_TO_RESTAURANT",
			"A rider has accepted and is on the way to collect the order.", 0.8, lateBy}
	case StatusPickedUp:
		_, km := a.toolRiderPosition(ctx, o)
		if km != nil && *km > 6 {
			return delayVerdict{"LONG_DISTANCE",
				fmt.Sprintf("The rider still has %.1f km to cover to the delivery address.", *km), 0.75, lateBy}
		}
		if o.PickedUpAt != nil && now.Sub(*o.PickedUpAt).Minutes() > 25 {
			return delayVerdict{"RIDER_STUCK",
				fmt.Sprintf("The rider collected the order %.0f minutes ago and has not completed the drop yet.", now.Sub(*o.PickedUpAt).Minutes()),
				0.7, lateBy}
		}
		if o.BatchID != nil {
			return delayVerdict{"BATCHED_DETOUR",
				"This order shares a route with another delivery, which adds a short detour.", 0.6, lateBy}
		}
		return delayVerdict{"ON_TRACK",
			"The rider has the order and is on the way to the delivery address.", 0.8, lateBy}
	case StatusDelivered:
		return delayVerdict{"DELIVERED", "The order has already been delivered.", 1, 0}
	case StatusCancelled:
		return delayVerdict{"CANCELLED", "The order was cancelled.", 1, 0}
	}
	return delayVerdict{"UNKNOWN", "No delay signal could be derived from this order.", 0.3, lateBy}
}

// ---- handlers ----------------------------------------------------------------------

func (a *App) handleSupportAsk(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	ctx := r.Context()

	var req askReq
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	req.Question = strings.TrimSpace(req.Question)
	orderID, err := uuid.Parse(strings.TrimSpace(req.OrderID))
	if err != nil {
		writeErr(w, r, errBadRequest("order_id must be a uuid"))
		return
	}
	if req.Question == "" {
		writeErr(w, r, errBadRequest("question is required"))
		return
	}
	if len(req.Question) > 500 {
		writeErr(w, r, errBadRequest("question must be at most 500 characters"))
		return
	}

	o, orderTC, err := a.toolGetOrder(ctx, orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	// A customer may only ask about their own order.
	if !canView(p, o) {
		writeErr(w, r, errNotFound("order"))
		return
	}

	intent := detectIntent(req.Question)
	calls := []toolCall{orderTC}

	posTC, distanceKM := a.toolRiderPosition(ctx, o)
	calls = append(calls, posTC)

	etaTC, eta := a.toolETA(ctx, o)
	calls = append(calls, etaTC)

	var verdict *delayVerdict
	if intent == "why_late" || intent == "eta" {
		calls = append(calls, a.toolDispatchState(ctx, o))
		v := a.classifyDelay(ctx, o)
		verdict = &v
	}
	if intent == "cancellation" || intent == "payment" {
		tc, _ := a.toolTimeline(ctx, o)
		calls = append(calls, tc)
	}

	answer := composeAnswer(intent, o, eta, distanceKM, verdict)

	resp := askResp{
		Answer:     answer,
		OrderID:    o.ID,
		Status:     o.Status, // straight from the database, never generated
		ETAMinutes: eta,
		Intent:     intent,
		Mode:       "deterministic_tool_grounded",
		GroundedOn: calls,
		Facts: map[string]any{
			"status":         o.Status,
			"payment_status": o.PaymentStatus,
			"rider_assigned": o.RiderID != nil,
			"dispatch_state": o.DispatchState,
			"total":          o.Total,
		},
	}
	if verdict != nil {
		reason := verdict.Reason
		resp.DelayReason = &reason
	}
	writeJSON(w, http.StatusOK, resp)
}

func composeAnswer(intent string, o Order, eta *float64, distanceKM *float64, v *delayVerdict) string {
	var b strings.Builder

	humanStatus := map[Status]string{
		StatusPlaced:    "placed and waiting for the restaurant",
		StatusAccepted:  "accepted by the restaurant and being prepared",
		StatusReady:     "ready at the restaurant",
		StatusPickedUp:  "picked up and on the way to you",
		StatusDelivered: "delivered",
		StatusCancelled: "cancelled",
	}[Status(o.Status)]

	switch intent {
	case "why_late":
		fmt.Fprintf(&b, "Order %s is currently %s (status %s). ", shortID(o.ID), humanStatus, o.Status)
		if v != nil {
			b.WriteString(v.Detail + " ")
			if v.LateBy > 0 {
				fmt.Fprintf(&b, "That puts it about %.0f minutes past the usual delivery time. ", v.LateBy)
			}
		}
		if eta != nil {
			fmt.Fprintf(&b, "The current estimate is %.0f more minutes.", *eta)
		}
	case "eta":
		if eta != nil {
			fmt.Fprintf(&b, "Order %s is %s (status %s) and should arrive in about %.0f minutes.",
				shortID(o.ID), humanStatus, o.Status, *eta)
		} else {
			fmt.Fprintf(&b, "Order %s is %s (status %s), so there is no delivery estimate left.",
				shortID(o.ID), humanStatus, o.Status)
		}
	case "payment":
		fmt.Fprintf(&b, "Order %s has a total of %.2f and its payment status is %s. The order itself is %s (status %s).",
			shortID(o.ID), o.Total, o.PaymentStatus, humanStatus, o.Status)
	case "cancellation":
		if o.Status == string(StatusCancelled) {
			reason := "no reason was recorded"
			if o.CancelReason != nil && *o.CancelReason != "" {
				reason = *o.CancelReason
			}
			fmt.Fprintf(&b, "Order %s was cancelled (%s).", shortID(o.ID), reason)
		} else {
			fmt.Fprintf(&b, "Order %s has not been cancelled; it is %s (status %s).",
				shortID(o.ID), humanStatus, o.Status)
		}
	default: // where_is_my_order
		fmt.Fprintf(&b, "Order %s is %s (status %s). ", shortID(o.ID), humanStatus, o.Status)
		switch Status(o.Status) {
		case StatusPickedUp:
			if distanceKM != nil {
				fmt.Fprintf(&b, "The rider is %.1f km from the delivery address. ", *distanceKM)
			}
		case StatusReady:
			if o.RiderID == nil {
				b.WriteString("The food is ready and a rider is being assigned. ")
			} else {
				b.WriteString("A rider has accepted it and is heading to the restaurant. ")
			}
		}
		if eta != nil {
			fmt.Fprintf(&b, "Estimated arrival in about %.0f minutes.", *eta)
		}
	}
	return strings.TrimSpace(b.String())
}

func shortID(id string) string {
	if len(id) >= 8 {
		return id[:8]
	}
	return id
}

// handleSupportClassify is the ops-facing side of M7.
func (a *App) handleSupportClassify(w http.ResponseWriter, r *http.Request) {
	var req struct {
		OrderID string `json:"order_id"`
	}
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	orderID, err := uuid.Parse(strings.TrimSpace(req.OrderID))
	if err != nil {
		writeErr(w, r, errBadRequest("order_id must be a uuid"))
		return
	}
	o, err := a.getOrder(r.Context(), orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	v := a.classifyDelay(r.Context(), o)
	writeJSON(w, http.StatusOK, map[string]any{
		"order_id": o.ID, "status": o.Status, "classification": v,
	})
}

func (a *App) handleDelayReport(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	rows, err := a.DB.Query(ctx,
		`SELECT `+orderCols+` FROM orders o
		  WHERE o.status IN ('PLACED','ACCEPTED','READY','PICKED_UP')
		    AND o.created_at < now() - interval '20 minutes'
		  ORDER BY o.created_at LIMIT 200`)
	if err != nil {
		writeErr(w, r, errInternal("could not load late orders"))
		return
	}
	defer rows.Close()

	byReason := map[string][]map[string]any{}
	total := 0
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			continue
		}
		v := a.classifyDelay(ctx, o)
		byReason[v.Reason] = append(byReason[v.Reason], map[string]any{
			"order_id": o.ID, "status": o.Status,
			"late_by_minutes": v.LateBy, "detail": v.Detail,
		})
		total++
	}
	counts := map[string]int{}
	for k, v := range byReason {
		counts[k] = len(v)
	}
	writeJSON(w, http.StatusOK, map[string]any{
		"late_orders": total, "counts": counts, "orders_by_reason": byReason,
		"generated_at": time.Now().UTC(),
	})
}
