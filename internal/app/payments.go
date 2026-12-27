package app

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

type webhookPayload struct {
	ID   string `json:"id"`
	Type string `json:"type"`
	Data struct {
		OrderID string  `json:"order_id"`
		Amount  float64 `json:"amount"`
	} `json:"data"`
}

func (a *App) handlePaymentWebhook(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	raw, err := readBody(r)
	if err != nil {
		writeErr(w, r, err)
		return
	}

	ts, sig, perr := parseSignatureHeader(r.Header.Get("X-Signature"))
	if perr != nil {
		writeErr(w, r, perr)
		return
	}

	// Freshness first: a replayed body has a perfectly valid signature.
	age := time.Since(time.Unix(ts, 0))
	if age > a.Cfg.WebhookToleran || age < -a.Cfg.WebhookToleran {
		writeErr(w, r, errf(http.StatusBadRequest, "WEBHOOK_TIMESTAMP_OUT_OF_TOLERANCE",
			"signature timestamp is outside the accepted window"))
		return
	}

	// Signed over the raw bytes, so a changed amount breaks the signature.
	mac := hmac.New(sha256.New, []byte(a.Cfg.WebhookSecret))
	mac.Write([]byte(strconv.FormatInt(ts, 10)))
	mac.Write([]byte("."))
	mac.Write(raw)
	expected := mac.Sum(nil)

	given, derr := hex.DecodeString(sig)
	if derr != nil || !hmac.Equal(expected, given) {
		slog.Warn("rejected webhook with bad signature", "remote", r.RemoteAddr)
		writeErr(w, r, errf(http.StatusBadRequest, "WEBHOOK_SIGNATURE_INVALID",
			"signature does not match the request body"))
		return
	}

	var p webhookPayload
	if err := json.Unmarshal(raw, &p); err != nil {
		writeErr(w, r, errBadRequest("webhook body is not valid JSON", err.Error()))
		return
	}
	if strings.TrimSpace(p.ID) == "" {
		writeErr(w, r, errBadRequest("webhook body must include an id"))
		return
	}

	// Idempotency: first writer wins, everyone else is told it is already done.
	ct, err := a.DB.Exec(ctx,
		`INSERT INTO payment_events (event_id, order_id, type, amount, outcome, raw)
		 VALUES ($1, NULLIF($2,'')::uuid, $3, $4, 'RECEIVED', $5)
		 ON CONFLICT (event_id) DO NOTHING`,
		p.ID, p.Data.OrderID, p.Type, p.Data.Amount, raw)
	if err != nil {
		writeErr(w, r, errInternal("could not record payment event"))
		return
	}
	if ct.RowsAffected() == 0 {
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true, "event_id": p.ID, "duplicate": true,
			"message": "event was already processed",
		})
		return
	}

	if p.Type != "payment.succeeded" {
		_, _ = a.DB.Exec(ctx, `UPDATE payment_events SET outcome='IGNORED' WHERE event_id=$1`, p.ID)
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": true, "event_id": p.ID, "handled": false,
			"message": "event type is not handled",
		})
		return
	}

	orderID, err := uuid.Parse(strings.TrimSpace(p.Data.OrderID))
	if err != nil {
		_, _ = a.DB.Exec(ctx, `UPDATE payment_events SET outcome='BAD_ORDER_ID' WHERE event_id=$1`, p.ID)
		writeErr(w, r, errBadRequest("data.order_id must be a uuid"))
		return
	}

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	var (
		status    string
		payStatus string
		total     float64
	)
	err = tx.QueryRow(ctx,
		`SELECT status, payment_status, total FROM orders WHERE id=$1 FOR UPDATE`, orderID).
		Scan(&status, &payStatus, &total)
	if errors.Is(err, pgx.ErrNoRows) {
		// Release the connection before touching the pool again.
		_ = tx.Rollback(ctx)
		_, _ = a.DB.Exec(ctx, `UPDATE payment_events SET outcome='ORDER_NOT_FOUND' WHERE event_id=$1`, p.ID)
		writeErr(w, r, errNotFound("order"))
		return
	}
	if err != nil {
		writeErr(w, r, errInternal("could not load order"))
		return
	}

	if round2(p.Data.Amount) != round2(total) {
		_, _ = tx.Exec(ctx, `UPDATE orders SET payment_status='MISMATCH', updated_at=now() WHERE id=$1`, orderID)
		_, _ = tx.Exec(ctx,
			`INSERT INTO order_events (order_id, type, data) VALUES ($1,'payment_amount_mismatch',$2)`,
			orderID, mustJSON(map[string]any{"paid": p.Data.Amount, "expected": total, "event_id": p.ID}))
		_ = tx.Commit(ctx)
		_, _ = a.DB.Exec(ctx, `UPDATE payment_events SET outcome='AMOUNT_MISMATCH' WHERE event_id=$1`, p.ID)
		writeJSON(w, http.StatusOK, map[string]any{
			"ok": false, "event_id": p.ID, "reason": "AMOUNT_MISMATCH",
			"expected": total, "paid": p.Data.Amount,
		})
		return
	}

	newStatus := status
	if status == string(StatusPlaced) {
		newStatus = string(StatusAccepted)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE orders SET payment_status='PAID', status=$2, updated_at=now() WHERE id=$1`,
		orderID, newStatus); err != nil {
		writeErr(w, r, errInternal("could not mark order paid"))
		return
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (order_id, type, from_status, to_status, data)
		 VALUES ($1,'payment_succeeded',$2,$3,$4)`,
		orderID, status, newStatus,
		mustJSON(map[string]any{"amount": p.Data.Amount, "event_id": p.ID})); err != nil {
		writeErr(w, r, errInternal("could not record payment event"))
		return
	}
	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errInternal("could not commit payment"))
		return
	}

	_, _ = a.DB.Exec(ctx, `UPDATE payment_events SET outcome='APPLIED' WHERE event_id=$1`, p.ID)
	a.publishOrderEvent(ctx, orderID.String(), "status_changed", map[string]any{
		"status": newStatus, "from": status, "payment_status": "PAID",
	})
	slog.Info("payment applied", "order", orderID, "event", p.ID, "status", newStatus)

	writeJSON(w, http.StatusOK, map[string]any{
		"ok": true, "event_id": p.ID, "order_id": orderID.String(), "status": newStatus,
	})
}

// parseSignatureHeader reads "t=<unix>,v1=<hex>" in any field order.
func parseSignatureHeader(h string) (int64, string, error) {
	h = strings.TrimSpace(h)
	if h == "" {
		return 0, "", errf(http.StatusBadRequest, "WEBHOOK_SIGNATURE_MISSING",
			"X-Signature header is required")
	}
	var (
		tsRaw string
		v1    string
		seen  int
	)
	for _, part := range strings.Split(h, ",") {
		kv := strings.SplitN(strings.TrimSpace(part), "=", 2)
		if len(kv) != 2 {
			continue
		}
		switch strings.TrimSpace(kv[0]) {
		case "t":
			tsRaw = strings.TrimSpace(kv[1])
			seen++
		case "v1":
			if v1 != "" {
				return 0, "", errf(http.StatusBadRequest, "WEBHOOK_SIGNATURE_MALFORMED",
					"X-Signature must carry exactly one v1 value")
			}
			v1 = strings.TrimSpace(kv[1])
			seen++
		}
	}
	if tsRaw == "" || v1 == "" || seen < 2 {
		return 0, "", errf(http.StatusBadRequest, "WEBHOOK_SIGNATURE_MALFORMED",
			"X-Signature must look like t=<unix seconds>,v1=<hex>")
	}
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil {
		return 0, "", errf(http.StatusBadRequest, "WEBHOOK_SIGNATURE_MALFORMED",
			"signature timestamp is not an integer")
	}
	return ts, v1, nil
}

func (a *App) handleCreatePaymentIntent(w http.ResponseWriter, r *http.Request) {
	p := mustPrincipal(r)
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
	if !canView(p, o) {
		writeErr(w, r, errNotFound("order"))
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{
		"payment_intent_id": "pi_" + randomHex(12),
		"order_id":          o.ID,
		"amount":            o.Total,
		"status":            "requires_payment",
		"note":              "mock provider: POST a signed event to /api/payments/webhook to settle",
	})
}
