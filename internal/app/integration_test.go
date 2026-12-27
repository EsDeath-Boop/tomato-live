package app_test

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/EsDeath-Boop/tomato-live/internal/app"
)

const webhookSecret = "whsec_aiopen_r2_test"

type harness struct {
	t      *testing.T
	srv    *httptest.Server
	cancel context.CancelFunc
}

func newHarness(t *testing.T) *harness {
	t.Helper()
	dbURL := os.Getenv("TEST_DATABASE_URL")
	if dbURL == "" {
		t.Skip("TEST_DATABASE_URL not set; skipping integration test")
	}
	redisURL := os.Getenv("TEST_REDIS_URL")
	if redisURL == "" {
		t.Skip("TEST_REDIS_URL not set; skipping integration test")
	}

	cfg := app.LoadConfig()
	cfg.DatabaseURL = dbURL
	cfg.RedisURL = redisURL
	cfg.EvalMode = true
	cfg.RateLimit = false
	cfg.WebhookSecret = webhookSecret
	cfg.OfferTTL = 30 * time.Second

	ctx, cancel := context.WithCancel(context.Background())
	a, err := app.New(ctx, cfg)
	if err != nil {
		cancel()
		t.Fatalf("app.New: %v", err)
	}
	go a.Hub.Run(ctx)
	go a.RunWorker(ctx)

	srv := httptest.NewServer(a.Router())
	h := &harness{t: t, srv: srv, cancel: cancel}
	t.Cleanup(func() {
		srv.Close()
		cancel()
		time.Sleep(100 * time.Millisecond)
		a.Close()
	})
	return h
}

func (h *harness) do(method, path, token string, body any, headers map[string]string) (int, []byte) {
	h.t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, _ := json.Marshal(body)
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, h.srv.URL+path, rdr)
	if err != nil {
		h.t.Fatalf("request: %v", err)
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("do: %v", err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

type actors struct {
	Riders []struct {
		ID       string `json:"id"`
		Token    string `json:"token"`
		Capacity int    `json:"capacity"`
	} `json:"riders"`
	Restaurants []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"restaurants"`
	Customers []struct {
		ID    string `json:"id"`
		Token string `json:"token"`
	} `json:"customers"`
}

func (h *harness) actors(riders, restaurants, customers, capacity int) actors {
	h.t.Helper()
	code, body := h.do(http.MethodPost, "/api/eval/actors", "", map[string]any{
		"riders": riders, "restaurants": restaurants, "customers": customers,
		"near":           map[string]float64{"lat": 12.9716, "lng": 77.5946},
		"rider_capacity": capacity,
	}, nil)
	if code != http.StatusCreated {
		h.t.Fatalf("eval/actors: %d %s", code, body)
	}
	var a actors
	if err := json.Unmarshal(body, &a); err != nil {
		h.t.Fatalf("decode actors: %v", err)
	}
	return a
}

type orderResp struct {
	ID            string  `json:"id"`
	Status        string  `json:"status"`
	Total         float64 `json:"total"`
	RiderID       *string `json:"rider_id"`
	PaymentStatus string  `json:"payment_status"`
}

func (h *harness) placeOrder(custToken, restID, idemKey string) orderResp {
	h.t.Helper()
	code, body := h.do(http.MethodPost, "/api/orders", custToken, map[string]any{
		"restaurant_id": restID,
		"items":         []map[string]any{{"name": "Pizza", "qty": 1, "price": 250}},
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	}, map[string]string{"Idempotency-Key": idemKey})
	if code != http.StatusCreated {
		h.t.Fatalf("create order: %d %s", code, body)
	}
	var o orderResp
	if err := json.Unmarshal(body, &o); err != nil {
		h.t.Fatalf("decode order: %v", err)
	}
	return o
}

func (h *harness) pay(orderID string, amount float64) {
	h.t.Helper()
	code, body := h.signedWebhook("evt_"+randSuffix(), orderID, amount, time.Now())
	if code != http.StatusOK {
		h.t.Fatalf("webhook: %d %s", code, body)
	}
}

func (h *harness) signedWebhook(eventID, orderID string, amount float64, at time.Time) (int, []byte) {
	h.t.Helper()
	payload := map[string]any{
		"id": eventID, "type": "payment.succeeded",
		"data": map[string]any{"order_id": orderID, "amount": amount},
	}
	raw, _ := json.Marshal(payload)
	ts := strconv.FormatInt(at.Unix(), 10)
	mac := hmac.New(sha256.New, []byte(webhookSecret))
	mac.Write([]byte(ts + "."))
	mac.Write(raw)
	sig := hex.EncodeToString(mac.Sum(nil))

	req, _ := http.NewRequest(http.MethodPost, h.srv.URL+"/api/payments/webhook", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", "t="+ts+",v1="+sig)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		h.t.Fatalf("webhook post: %v", err)
	}
	defer resp.Body.Close()
	out, _ := io.ReadAll(resp.Body)
	return resp.StatusCode, out
}

func (h *harness) setStatus(orderID, token, status string) (int, []byte) {
	return h.do(http.MethodPost, "/api/orders/"+orderID+"/status", token,
		map[string]any{"status": status}, nil)
}

// waitForOffer polls every rider until one of them has a live offer.
func (h *harness) waitForOffer(a actors, orderID string, timeout time.Duration) (riderIdx int, offerID string) {
	h.t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		for i, r := range a.Riders {
			code, body := h.do(http.MethodGet, "/api/riders/"+r.ID+"/offers", r.Token, nil, nil)
			if code != http.StatusOK {
				continue
			}
			var resp struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				} `json:"offers"`
			}
			_ = json.Unmarshal(body, &resp)
			for _, o := range resp.Offers {
				if o.OrderID == orderID {
					return i, o.OfferID
				}
			}
		}
		time.Sleep(150 * time.Millisecond)
	}
	h.t.Fatalf("no offer appeared for order %s within %s", orderID, timeout)
	return 0, ""
}

func randSuffix() string {
	return strconv.FormatInt(time.Now().UnixNano(), 36)
}

// ---- the tests -----------------------------------------------------------------

func TestOneOfferAcceptedOnce(t *testing.T) {
	h := newHarness(t)
	a := h.actors(5, 1, 1, 2)

	o := h.placeOrder(a.Customers[0].Token, a.Restaurants[0].ID, "idem-"+randSuffix())
	h.pay(o.ID, o.Total)
	if code, body := h.setStatus(o.ID, a.Restaurants[0].Token, "READY"); code != http.StatusOK {
		t.Fatalf("READY: %d %s", code, body)
	}

	riderIdx, offerID := h.waitForOffer(a, o.ID, 20*time.Second)
	rider := a.Riders[riderIdx]

	const attempts = 40
	var ok, conflict int64
	var wg sync.WaitGroup
	gate := make(chan struct{})

	for i := 0; i < attempts; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			<-gate // release every goroutine at the same instant
			code, _ := h.do(http.MethodPost,
				"/api/riders/"+rider.ID+"/offers/"+offerID+"/accept", rider.Token, nil, nil)
			switch code {
			case http.StatusOK:
				atomic.AddInt64(&ok, 1)
			case http.StatusConflict, http.StatusNotFound:
				atomic.AddInt64(&conflict, 1)
			default:
				t.Errorf("unexpected status %d from accept", code)
			}
		}()
	}
	close(gate)
	wg.Wait()

	if ok != 1 {
		t.Fatalf("expected exactly 1 successful accept, got %d (conflicts %d)", ok, conflict)
	}
	if conflict != attempts-1 {
		t.Fatalf("expected %d conflicts, got %d", attempts-1, conflict)
	}

	// The order must name exactly that rider.
	code, body := h.do(http.MethodGet, "/api/orders/"+o.ID, a.Customers[0].Token, nil, nil)
	if code != http.StatusOK {
		t.Fatalf("get order: %d %s", code, body)
	}
	var got orderResp
	_ = json.Unmarshal(body, &got)
	if got.RiderID == nil || *got.RiderID != rider.ID {
		t.Fatalf("order should be assigned to %s, got %v", rider.ID, got.RiderID)
	}

	h.assertInvariants()
}

func TestManyOrdersNoDoubleAssignment(t *testing.T) {
	h := newHarness(t)
	const (
		riders = 10
		orders = 25
		cap    = 2
	)
	a := h.actors(riders, 2, orders, cap)

	var wg sync.WaitGroup
	for i := 0; i < orders; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			cust := a.Customers[i]
			rest := a.Restaurants[i%len(a.Restaurants)]
			o := h.placeOrder(cust.Token, rest.ID, "idem-"+randSuffix()+"-"+strconv.Itoa(i))
			h.pay(o.ID, o.Total)
			h.setStatus(o.ID, rest.Token, "READY")
		}(i)
	}
	wg.Wait()

	// Every rider grabs every offer it sees, as fast as it can.
	deadline := time.Now().Add(25 * time.Second)
	var accepted int64
	var raceWG sync.WaitGroup
	for _, r := range a.Riders {
		raceWG.Add(1)
		go func(id, token string) {
			defer raceWG.Done()
			for time.Now().Before(deadline) {
				code, body := h.do(http.MethodGet, "/api/riders/"+id+"/offers", token, nil, nil)
				if code != http.StatusOK {
					time.Sleep(100 * time.Millisecond)
					continue
				}
				var resp struct {
					Offers []struct {
						OfferID string `json:"offer_id"`
						OrderID string `json:"order_id"`
					} `json:"offers"`
				}
				_ = json.Unmarshal(body, &resp)
				for _, o := range resp.Offers {
					if c, _ := h.do(http.MethodPost,
						"/api/riders/"+id+"/offers/"+o.OfferID+"/accept", token, nil, nil); c == http.StatusOK {
						atomic.AddInt64(&accepted, 1)
						// Deliver so the capacity slot frees up again.
						go func(orderID string) {
							h.setStatus(orderID, token, "PICKED_UP")
							h.setStatus(orderID, token, "DELIVERED")
						}(o.OrderID)
					}
				}
				time.Sleep(120 * time.Millisecond)
			}
		}(r.ID, r.Token)
	}
	raceWG.Wait()

	t.Logf("accepted %d offers across %d riders", accepted, riders)
	h.assertInvariants()
}

func (h *harness) assertInvariants() {
	h.t.Helper()
	code, body := h.do(http.MethodGet, "/api/eval/stats", "", nil, nil)
	if code != http.StatusOK {
		h.t.Fatalf("stats: %d %s", code, body)
	}
	var stats struct {
		Invariants struct {
			DoubleAssigned int  `json:"orders_with_two_accepted_offers"`
			OverCapacity   int  `json:"riders_over_capacity"`
			Drift          int  `json:"rider_counter_drift"`
			AllOK          bool `json:"all_ok"`
		} `json:"invariants"`
	}
	if err := json.Unmarshal(body, &stats); err != nil {
		h.t.Fatalf("decode stats: %v", err)
	}
	if stats.Invariants.DoubleAssigned != 0 {
		h.t.Fatalf("%d order(s) have two accepted offers", stats.Invariants.DoubleAssigned)
	}
	if stats.Invariants.OverCapacity != 0 {
		h.t.Fatalf("%d rider(s) exceed capacity", stats.Invariants.OverCapacity)
	}
	if !stats.Invariants.AllOK {
		h.t.Fatalf("invariants not satisfied: %s", body)
	}
}

func TestIdempotentOrderCreation(t *testing.T) {
	h := newHarness(t)
	a := h.actors(0, 1, 1, 2)
	cust := a.Customers[0]
	rest := a.Restaurants[0]
	key := "idem-" + randSuffix()

	first := h.placeOrder(cust.Token, rest.ID, key)
	second := h.placeOrder(cust.Token, rest.ID, key)
	if first.ID != second.ID {
		t.Fatalf("idempotent create produced two orders: %s and %s", first.ID, second.ID)
	}

	code, body := h.do(http.MethodPost, "/api/orders", cust.Token, map[string]any{
		"restaurant_id": rest.ID,
		"items":         []map[string]any{{"name": "Different", "qty": 9, "price": 11}},
		"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
	}, map[string]string{"Idempotency-Key": key})
	if code != http.StatusConflict {
		t.Fatalf("expected 409 for reused key with a different body, got %d %s", code, body)
	}

	// Concurrent duplicates must also collapse to one order.
	var mu sync.Mutex
	ids := map[string]bool{}
	concurrentKey := "idem-concurrent-" + randSuffix()
	var wg sync.WaitGroup
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func() {
			defer wg.Done()
			code, body := h.do(http.MethodPost, "/api/orders", cust.Token, map[string]any{
				"restaurant_id": rest.ID,
				"items":         []map[string]any{{"name": "Pizza", "qty": 1, "price": 250}},
				"dropoff":       map[string]float64{"lat": 12.98, "lng": 77.60},
			}, map[string]string{"Idempotency-Key": concurrentKey})
			if code != http.StatusCreated {
				return
			}
			var o orderResp
			_ = json.Unmarshal(body, &o)
			mu.Lock()
			ids[o.ID] = true
			mu.Unlock()
		}()
	}
	wg.Wait()
	if len(ids) > 1 {
		t.Fatalf("concurrent duplicates created %d distinct orders", len(ids))
	}
}

func TestStateMachineRejectsIllegalTransitions(t *testing.T) {
	h := newHarness(t)
	a := h.actors(1, 1, 1, 2)
	cust, rest := a.Customers[0], a.Restaurants[0]

	o := h.placeOrder(cust.Token, rest.ID, "idem-"+randSuffix())

	// PLACED -> READY skips ACCEPTED.
	if code, _ := h.setStatus(o.ID, rest.Token, "READY"); code != http.StatusConflict {
		t.Fatalf("PLACED->READY should be 409, got %d", code)
	}
	// PLACED -> DELIVERED is nonsense.
	if code, _ := h.setStatus(o.ID, rest.Token, "DELIVERED"); code != http.StatusConflict &&
		code != http.StatusForbidden {
		t.Fatalf("PLACED->DELIVERED should be refused, got %d", code)
	}
	// Unpaid orders cannot be accepted.
	if code, body := h.setStatus(o.ID, rest.Token, "ACCEPTED"); code != http.StatusConflict {
		t.Fatalf("unpaid ACCEPTED should be 409 PAYMENT_REQUIRED, got %d %s", code, body)
	}

	h.pay(o.ID, o.Total)

	// Payment moved it to ACCEPTED, so re-sending ACCEPTED is a no-op 200.
	if code, body := h.setStatus(o.ID, rest.Token, "ACCEPTED"); code != http.StatusOK {
		t.Fatalf("repeat ACCEPTED should be a 200 no-op, got %d %s", code, body)
	}
	if code, body := h.setStatus(o.ID, rest.Token, "READY"); code != http.StatusOK {
		t.Fatalf("ACCEPTED->READY: %d %s", code, body)
	}
	// A customer may not cancel once the food is ready.
	if code, _ := h.setStatus(o.ID, cust.Token, "CANCELLED"); code == http.StatusOK {
		t.Fatal("customer should not be able to cancel a READY order")
	}
	// The restaurant cannot mark it picked up; only the assigned rider can.
	if code, _ := h.setStatus(o.ID, rest.Token, "PICKED_UP"); code == http.StatusOK {
		t.Fatal("restaurant should not be able to mark an order PICKED_UP")
	}
}

// TestWebhookSecurity covers forged, replayed, malformed and duplicate events.
func TestWebhookSecurity(t *testing.T) {
	h := newHarness(t)
	a := h.actors(0, 1, 1, 2)
	o := h.placeOrder(a.Customers[0].Token, a.Restaurants[0].ID, "idem-"+randSuffix())

	// Forged signature.
	payload := fmt.Sprintf(`{"id":"evt_forged","type":"payment.succeeded","data":{"order_id":%q,"amount":%v}}`,
		o.ID, o.Total)
	req, _ := http.NewRequest(http.MethodPost, h.srv.URL+"/api/payments/webhook",
		bytes.NewReader([]byte(payload)))
	req.Header.Set("X-Signature", "t="+strconv.FormatInt(time.Now().Unix(), 10)+",v1=deadbeef")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatalf("forged webhook: %v", err)
	}
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("forged signature should be 400, got %d", resp.StatusCode)
	}

	// Missing header.
	code, _ := h.do(http.MethodPost, "/api/payments/webhook", "",
		map[string]any{"id": "evt_nosig", "type": "payment.succeeded"}, nil)
	if code != http.StatusBadRequest {
		t.Fatalf("missing signature should be 400, got %d", code)
	}

	// Replay: correctly signed, but the timestamp is an hour old.
	if code, _ := h.signedWebhook("evt_old", o.ID, o.Total, time.Now().Add(-time.Hour)); code != http.StatusBadRequest {
		t.Fatalf("stale timestamp should be 400, got %d", code)
	}

	// Genuine event applies once.
	eventID := "evt_" + randSuffix()
	if code, body := h.signedWebhook(eventID, o.ID, o.Total, time.Now()); code != http.StatusOK {
		t.Fatalf("valid webhook: %d %s", code, body)
	}
	// Exact replay of that same event is a no-op.
	code, body := h.signedWebhook(eventID, o.ID, o.Total, time.Now())
	if code != http.StatusOK {
		t.Fatalf("replayed event should be accepted as duplicate, got %d", code)
	}
	var dup struct {
		Duplicate bool `json:"duplicate"`
	}
	_ = json.Unmarshal(body, &dup)
	if !dup.Duplicate {
		t.Fatalf("replayed event should be flagged as duplicate: %s", body)
	}

	// Wrong amount never advances the order.
	code, body = h.signedWebhook("evt_"+randSuffix(), o.ID, o.Total+100, time.Now())
	if code != http.StatusOK {
		t.Fatalf("amount mismatch should return 200 with ok=false, got %d %s", code, body)
	}
	if !bytes.Contains(body, []byte("AMOUNT_MISMATCH")) {
		t.Fatalf("expected AMOUNT_MISMATCH, got %s", body)
	}
}

func TestSupportAnswersAreGrounded(t *testing.T) {
	h := newHarness(t)
	a := h.actors(1, 1, 1, 2)
	cust, rest := a.Customers[0], a.Restaurants[0]
	o := h.placeOrder(cust.Token, rest.ID, "idem-"+randSuffix())
	h.pay(o.ID, o.Total)

	code, body := h.do(http.MethodPost, "/api/support/ask", cust.Token, map[string]any{
		"order_id": o.ID, "question": "where is my order?",
	}, nil)
	if code != http.StatusOK {
		t.Fatalf("support ask: %d %s", code, body)
	}
	var ans struct {
		Answer     string `json:"answer"`
		Status     string `json:"status"`
		GroundedOn []struct {
			Tool string `json:"tool"`
		} `json:"grounded_on"`
	}
	_ = json.Unmarshal(body, &ans)
	if ans.Status != "ACCEPTED" {
		t.Fatalf("support reported status %q but the order is ACCEPTED", ans.Status)
	}
	if len(ans.GroundedOn) == 0 {
		t.Fatal("answer cites no tool calls")
	}
	if !bytes.Contains([]byte(ans.Answer), []byte("ACCEPTED")) {
		t.Fatalf("answer should state the real status, got %q", ans.Answer)
	}

	// Another customer must not be able to ask about this order.
	other := h.actors(0, 0, 1, 2)
	if code, _ := h.do(http.MethodPost, "/api/support/ask", other.Customers[0].Token, map[string]any{
		"order_id": o.ID, "question": "where is my order?",
	}, nil); code != http.StatusNotFound {
		t.Fatalf("another customer should get 404, got %d", code)
	}
}
