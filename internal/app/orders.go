package app

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type Status string

const (
	StatusPlaced    Status = "PLACED"
	StatusAccepted  Status = "ACCEPTED"
	StatusReady     Status = "READY"
	StatusPickedUp  Status = "PICKED_UP"
	StatusDelivered Status = "DELIVERED"
	StatusCancelled Status = "CANCELLED"
)

// The whole state machine: anything absent here is rejected with 409.
var transitions = map[Status]map[Status][]Role{
	StatusPlaced: {
		StatusAccepted:  {RoleRestaurant},
		StatusCancelled: {RoleCustomer, RoleRestaurant},
	},
	StatusAccepted: {
		StatusReady:     {RoleRestaurant},
		StatusCancelled: {RoleCustomer, RoleRestaurant},
	},
	StatusReady: {
		StatusPickedUp:  {RoleRider},
		StatusCancelled: {}, // admin only
	},
	StatusPickedUp: {
		StatusDelivered: {RoleRider},
	},
	StatusDelivered: {},
	StatusCancelled: {},
}

func validStatus(s string) bool {
	switch Status(s) {
	case StatusPlaced, StatusAccepted, StatusReady, StatusPickedUp, StatusDelivered, StatusCancelled:
		return true
	}
	return false
}

type Order struct {
	ID            string          `json:"id"`
	Status        string          `json:"status"`
	Total         float64         `json:"total"`
	CustomerID    string          `json:"customer_id"`
	RestaurantID  string          `json:"restaurant_id"`
	RiderID       *string         `json:"rider_id"`
	PaymentStatus string          `json:"payment_status"`
	Items         json.RawMessage `json:"items"`
	Dropoff       LatLng          `json:"dropoff"`
	Address       string          `json:"dropoff_address,omitempty"`
	DispatchState string          `json:"dispatch_state"`
	CancelReason  *string         `json:"cancel_reason,omitempty"`
	BatchID       *string         `json:"batch_id,omitempty"`
	ETAMinutes    *float64        `json:"eta_minutes,omitempty"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
	ReadyAt       *time.Time      `json:"ready_at,omitempty"`
	PickedUpAt    *time.Time      `json:"picked_up_at,omitempty"`
	DeliveredAt   *time.Time      `json:"delivered_at,omitempty"`
}

type LatLng struct {
	Lat float64 `json:"lat"`
	Lng float64 `json:"lng"`
}

const orderCols = `o.id, o.status, o.total, o.customer_id, o.restaurant_id, o.rider_id,
	o.payment_status, o.items, o.dropoff_lat, o.dropoff_lng, o.dropoff_address,
	o.dispatch_state, o.cancel_reason, o.batch_id,
	o.created_at, o.updated_at, o.ready_at, o.picked_up_at, o.delivered_at`

type rowScanner interface {
	Scan(dest ...any) error
}

func scanOrder(row rowScanner) (Order, error) {
	var (
		o        Order
		riderID  *uuid.UUID
		batchID  *uuid.UUID
		custID   uuid.UUID
		restID   uuid.UUID
		id       uuid.UUID
		itemsRaw []byte
	)
	err := row.Scan(&id, &o.Status, &o.Total, &custID, &restID, &riderID,
		&o.PaymentStatus, &itemsRaw, &o.Dropoff.Lat, &o.Dropoff.Lng, &o.Address,
		&o.DispatchState, &o.CancelReason, &batchID,
		&o.CreatedAt, &o.UpdatedAt, &o.ReadyAt, &o.PickedUpAt, &o.DeliveredAt)
	if err != nil {
		return Order{}, err
	}
	o.ID = id.String()
	o.CustomerID = custID.String()
	o.RestaurantID = restID.String()
	if riderID != nil {
		s := riderID.String()
		o.RiderID = &s
	}
	if batchID != nil {
		s := batchID.String()
		o.BatchID = &s
	}
	if len(itemsRaw) == 0 {
		itemsRaw = []byte("[]")
	}
	o.Items = json.RawMessage(itemsRaw)
	return o, nil
}

func (a *App) getOrder(ctx context.Context, id uuid.UUID) (Order, error) {
	row := a.DB.QueryRow(ctx, `SELECT `+orderCols+` FROM orders o WHERE o.id=$1`, id)
	o, err := scanOrder(row)
	if errors.Is(err, pgx.ErrNoRows) {
		return Order{}, errNotFound("order")
	}
	if err != nil {
		return Order{}, errInternal("could not load order")
	}
	return o, nil
}

// canView keeps one customer from reading another customer's order.
func canView(p Principal, o Order) bool {
	switch p.Role {
	case RoleAdmin:
		return true
	case RoleCustomer:
		return o.CustomerID == p.UserID.String()
	case RoleRestaurant:
		return o.RestaurantID == p.ProfileID.String()
	case RoleRider:
		return o.RiderID != nil && *o.RiderID == p.ProfileID.String()
	}
	return false
}

// ---- create ----------------------------------------------------------------

type createOrderReq struct {
	RestaurantID string      `json:"restaurant_id"`
	Items        []orderItem `json:"items"`
	Dropoff      LatLng      `json:"dropoff"`
	Address      string      `json:"dropoff_address"`
}

type orderItem struct {
	Name     string  `json:"name"`
	Qty      int     `json:"qty"`
	Price    float64 `json:"price"`
	Subtotal float64 `json:"subtotal,omitempty"`
}

func (a *App) handleCreateOrder(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	ctx := r.Context()

	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, 1<<20))
	if err != nil {
		writeErr(w, r, errBadRequest("could not read request body"))
		return
	}

	idemKey := strings.TrimSpace(r.Header.Get("Idempotency-Key"))
	if idemKey == "" {
		writeErr(w, r, errBadRequest("Idempotency-Key header is required"))
		return
	}
	if len(idemKey) > 255 {
		writeErr(w, r, errBadRequest("Idempotency-Key must be at most 255 characters"))
		return
	}

	var req createOrderReq
	if err := json.Unmarshal(raw, &req); err != nil {
		writeErr(w, r, errBadRequest("request body is not valid JSON", err.Error()))
		return
	}

	restID, err := uuid.Parse(strings.TrimSpace(req.RestaurantID))
	v := &validator{}
	v.check(err == nil, "restaurant_id must be a uuid")
	v.check(len(req.Items) > 0, "items must contain at least one line")
	for i, it := range req.Items {
		v.check(strings.TrimSpace(it.Name) != "", "items["+itoa(i)+"].name is required")
		v.check(it.Qty > 0, "items["+itoa(i)+"].qty must be greater than 0")
		v.check(it.Price >= 0, "items["+itoa(i)+"].price must not be negative")
	}
	v.latlng(req.Dropoff.Lat, req.Dropoff.Lng, "dropoff")
	if err := v.err(); err != nil {
		writeErr(w, r, err)
		return
	}

	// The total is computed here, never taken from the client.
	var total float64
	for i := range req.Items {
		req.Items[i].Subtotal = round2(float64(req.Items[i].Qty) * req.Items[i].Price)
		total += req.Items[i].Subtotal
	}
	total = round2(total)

	sum := sha256.Sum256(raw)
	reqHash := hex.EncodeToString(sum[:])

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	var (
		existingHash   string
		existingStatus *int
		existingBody   []byte
	)
	err = tx.QueryRow(ctx,
		`INSERT INTO idempotency_keys (key, user_id, request_hash)
		 VALUES ($1,$2,$3)
		 ON CONFLICT (key, user_id) DO UPDATE SET key = idempotency_keys.key
		 RETURNING request_hash, status_code, response_body`,
		idemKey, p.UserID, reqHash).Scan(&existingHash, &existingStatus, &existingBody)
	if err != nil {
		writeErr(w, r, errInternal("could not reserve idempotency key"))
		return
	}

	if existingHash != reqHash {
		writeErr(w, r, errConflict("IDEMPOTENCY_KEY_REUSED",
			"this Idempotency-Key was already used with a different request body"))
		return
	}
	if existingStatus != nil && len(existingBody) > 0 {
		// Settled duplicate: replay the original response byte for byte.
		_ = tx.Rollback(ctx)
		w.Header().Set("Idempotent-Replay", "true")
		w.Header().Set("Content-Type", "application/json; charset=utf-8")
		w.WriteHeader(*existingStatus)
		_, _ = w.Write(existingBody)
		return
	}

	var restExists bool
	if err := tx.QueryRow(ctx, `SELECT true FROM restaurants WHERE id=$1`, restID).Scan(&restExists); err != nil {
		writeErr(w, r, errNotFound("restaurant"))
		return
	}

	itemsJSON, _ := json.Marshal(req.Items)
	orderID := uuid.New()
	row := tx.QueryRow(ctx,
		`INSERT INTO orders (id, customer_id, restaurant_id, status, total, items,
			dropoff_lat, dropoff_lng, dropoff_address)
		 VALUES ($1,$2,$3,'PLACED',$4,$5,$6,$7,$8)
		 RETURNING `+strings.ReplaceAll(orderCols, "o.", ""),
		orderID, p.UserID, restID, total, itemsJSON,
		req.Dropoff.Lat, req.Dropoff.Lng, req.Address)
	order, err := scanOrder(row)
	if err != nil {
		writeErr(w, r, errInternal("could not create order"))
		return
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (order_id, type, to_status, actor_id, actor_role, data)
		 VALUES ($1,'order.created','PLACED',$2,$3,$4)`,
		orderID, p.UserID, p.Role, mustJSON(map[string]any{"total": total})); err != nil {
		writeErr(w, r, errInternal("could not record order event"))
		return
	}

	body, _ := json.Marshal(order)
	if _, err := tx.Exec(ctx,
		`UPDATE idempotency_keys SET status_code=$1, response_body=$2, order_id=$3
		 WHERE key=$4 AND user_id=$5`,
		http.StatusCreated, body, orderID, idemKey, p.UserID); err != nil {
		writeErr(w, r, errInternal("could not store idempotent response"))
		return
	}

	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errInternal("could not commit order"))
		return
	}

	a.publishOrderEvent(ctx, order.ID, "status_changed", map[string]any{
		"status": order.Status, "total": order.Total, "payment_status": order.PaymentStatus,
	})
	writeJSON(w, http.StatusCreated, order)
}

// ---- status transitions -----------------------------------------------------

type statusReq struct {
	Status string `json:"status"`
	Reason string `json:"reason,omitempty"`
}

func (a *App) handleOrderStatus(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	ctx := r.Context()

	orderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("order id must be a uuid"))
		return
	}
	var req statusReq
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	req.Status = strings.ToUpper(strings.TrimSpace(req.Status))
	if !validStatus(req.Status) {
		writeErr(w, r, errBadRequest("status must be one of PLACED, ACCEPTED, READY, PICKED_UP, DELIVERED, CANCELLED"))
		return
	}
	next := Status(req.Status)

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	// Lock the row so two concurrent transitions cannot both read PLACED.
	var (
		cur        Status
		custID     uuid.UUID
		restID     uuid.UUID
		riderID    *uuid.UUID
		payStatus  string
		dispatchSt string
	)
	err = tx.QueryRow(ctx,
		`SELECT status, customer_id, restaurant_id, rider_id, payment_status, dispatch_state
		 FROM orders WHERE id=$1 FOR UPDATE`, orderID).
		Scan(&cur, &custID, &restID, &riderID, &payStatus, &dispatchSt)
	if errors.Is(err, pgx.ErrNoRows) {
		writeErr(w, r, errNotFound("order"))
		return
	}
	if err != nil {
		writeErr(w, r, errInternal("could not load order"))
		return
	}

	// Actor must own this order in the first place.
	switch p.Role {
	case RoleCustomer:
		if custID != p.UserID {
			writeErr(w, r, errForbidden("this order belongs to another customer"))
			return
		}
	case RoleRestaurant:
		if restID != p.ProfileID {
			writeErr(w, r, errForbidden("this order belongs to another restaurant"))
			return
		}
	case RoleRider:
		if riderID == nil || *riderID != p.ProfileID {
			writeErr(w, r, errForbidden("this order is not assigned to you"))
			return
		}
	}

	if cur == next {
		_ = tx.Rollback(ctx)
		o, err := a.getOrder(ctx, orderID)
		if err != nil {
			writeErr(w, r, err)
			return
		}
		writeJSON(w, http.StatusOK, o)
		return
	}

	allowedRoles, ok := transitions[cur][next]
	if !ok {
		writeErr(w, r, errConflict("ORDER_INVALID_TRANSITION",
			"cannot move an order from "+string(cur)+" to "+string(next)))
		return
	}
	if p.Role != RoleAdmin {
		permitted := false
		for _, role := range allowedRoles {
			if role == p.Role {
				permitted = true
			}
		}
		if !permitted {
			writeErr(w, r, errForbidden("role "+string(p.Role)+" may not move an order from "+
				string(cur)+" to "+string(next)))
			return
		}
	}

	// Payment gate (M6): an order is only accepted once money has landed.
	if next == StatusAccepted && payStatus != "PAID" {
		writeErr(w, r, errConflict("PAYMENT_REQUIRED",
			"order cannot be accepted before payment has succeeded"))
		return
	}

	set := []string{"status=$2", "updated_at=now()"}
	args := []any{orderID, string(next)}
	argN := 3
	switch next {
	case StatusReady:
		set = append(set, "ready_at=now()", "dispatch_state='SEARCHING'")
	case StatusPickedUp:
		set = append(set, "picked_up_at=now()")
	case StatusDelivered:
		set = append(set, "delivered_at=now()")
	case StatusCancelled:
		set = append(set, "cancel_reason=$"+itoa(argN), "dispatch_state='IDLE'")
		args = append(args, nullIfEmpty(req.Reason))
		argN++
	}

	if _, err := tx.Exec(ctx,
		`UPDATE orders SET `+strings.Join(set, ", ")+` WHERE id=$1`, args...); err != nil {
		writeErr(w, r, errInternal("could not update order"))
		return
	}

	// Free the rider's slot when the job ends, and cancel any live offer.
	if next == StatusDelivered || next == StatusCancelled {
		if riderID != nil {
			if _, err := tx.Exec(ctx,
				`UPDATE riders SET active_orders = GREATEST(active_orders - 1, 0) WHERE id=$1`,
				*riderID); err != nil {
				writeErr(w, r, errInternal("could not release rider capacity"))
				return
			}
		}
		if _, err := tx.Exec(ctx,
			`UPDATE offers SET status='CANCELLED', decided_at=now()
			 WHERE order_id=$1 AND status='PENDING'`, orderID); err != nil {
			writeErr(w, r, errInternal("could not cancel open offers"))
			return
		}
	}

	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (order_id, type, from_status, to_status, actor_id, actor_role, data)
		 VALUES ($1,'status_changed',$2,$3,$4,$5,$6)`,
		orderID, string(cur), string(next), p.UserID, p.Role,
		mustJSON(map[string]any{"reason": req.Reason})); err != nil {
		writeErr(w, r, errInternal("could not record order event"))
		return
	}

	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errInternal("could not commit transition"))
		return
	}

	if next == StatusReady {
		a.enqueueDispatch(ctx, orderID.String())
	}

	o, err := a.getOrder(ctx, orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	a.publishOrderEvent(ctx, o.ID, "status_changed", map[string]any{
		"status": o.Status, "from": string(cur), "rider_id": o.RiderID,
	})
	writeJSON(w, http.StatusOK, o)
}

// ---- reads -------------------------------------------------------------------

func (a *App) handleGetOrder(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	orderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("order id must be a uuid"))
		return
	}
	o, err := a.getOrder(r.Context(), orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	if !canView(p, o) {
		writeErr(w, r, errNotFound("order"))
		return
	}
	if eta := a.estimateETA(r.Context(), o); eta != nil {
		o.ETAMinutes = eta
	}
	writeJSON(w, http.StatusOK, o)
}

func (a *App) handleListOrders(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	var (
		rows pgx.Rows
		err  error
	)
	q := `SELECT ` + orderCols + ` FROM orders o WHERE `
	switch p.Role {
	case RoleCustomer:
		rows, err = a.DB.Query(r.Context(), q+`o.customer_id=$1 ORDER BY o.created_at DESC LIMIT 100`, p.UserID)
	case RoleRestaurant:
		rows, err = a.DB.Query(r.Context(), q+`o.restaurant_id=$1 ORDER BY o.created_at DESC LIMIT 100`, p.ProfileID)
	case RoleRider:
		rows, err = a.DB.Query(r.Context(), q+`o.rider_id=$1 ORDER BY o.created_at DESC LIMIT 100`, p.ProfileID)
	default:
		rows, err = a.DB.Query(r.Context(), `SELECT `+orderCols+` FROM orders o ORDER BY o.created_at DESC LIMIT 200`)
	}
	if err != nil {
		writeErr(w, r, errInternal("could not list orders"))
		return
	}
	defer rows.Close()

	out := []Order{}
	for rows.Next() {
		o, err := scanOrder(rows)
		if err != nil {
			writeErr(w, r, errInternal("could not read orders"))
			return
		}
		out = append(out, o)
	}
	writeJSON(w, http.StatusOK, map[string]any{"orders": out})
}

func (a *App) handleOrderEvents(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
	orderID, err := uuid.Parse(chi.URLParam(r, "id"))
	if err != nil {
		writeErr(w, r, errBadRequest("order id must be a uuid"))
		return
	}
	o, err := a.getOrder(r.Context(), orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	if !canView(p, o) {
		writeErr(w, r, errNotFound("order"))
		return
	}
	events, err := a.orderTimeline(r.Context(), orderID)
	if err != nil {
		writeErr(w, r, err)
		return
	}
	writeJSON(w, http.StatusOK, map[string]any{"order_id": o.ID, "events": events})
}

type timelineEvent struct {
	Type       string          `json:"type"`
	FromStatus *string         `json:"from_status,omitempty"`
	ToStatus   *string         `json:"to_status,omitempty"`
	Data       json.RawMessage `json:"data,omitempty"`
	At         time.Time       `json:"at"`
}

func (a *App) orderTimeline(ctx context.Context, orderID uuid.UUID) ([]timelineEvent, error) {
	rows, err := a.DB.Query(ctx,
		`SELECT type, from_status, to_status, data, created_at
		 FROM order_events WHERE order_id=$1 ORDER BY id`, orderID)
	if err != nil {
		return nil, errInternal("could not load order timeline")
	}
	defer rows.Close()
	out := []timelineEvent{}
	for rows.Next() {
		var e timelineEvent
		var data []byte
		if err := rows.Scan(&e.Type, &e.FromStatus, &e.ToStatus, &data, &e.At); err != nil {
			return nil, errInternal("could not read order timeline")
		}
		e.Data = json.RawMessage(data)
		out = append(out, e)
	}
	return out, nil
}
