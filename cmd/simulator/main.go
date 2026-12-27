package main

import (
	"bytes"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"os"
	"strconv"
	"sync"
	"sync/atomic"
	"time"
)

var (
	base        = flag.String("base", "http://localhost:8080", "base URL")
	nOrders     = flag.Int("orders", 300, "orders to place")
	nRiders     = flag.Int("riders", 100, "riders to simulate")
	nRestaurant = flag.Int("restaurants", 20, "restaurants to create")
	capacity    = flag.Int("capacity", 2, "rider capacity")
	secret      = flag.String("secret", "whsec_aiopen_r2_test", "payment webhook secret")
	runFor      = flag.Duration("duration", 2*time.Minute, "how long to run")
	centreLat   = flag.Float64("lat", 12.9716, "centre latitude")
	centreLng   = flag.Float64("lng", 77.5946, "centre longitude")
)

var client = &http.Client{Timeout: 20 * time.Second}

type counters struct {
	placed, paid, ready, offered, accepted, rejected, delivered, errors atomic.Int64
}

var c counters

func main() {
	flag.Parse()
	rand.Seed(time.Now().UnixNano())
	start := time.Now()

	log.Printf("creating actors: %d riders, %d restaurants, %d customers",
		*nRiders, *nRestaurant, *nOrders)

	actors := createActors()
	if len(actors.Riders) == 0 || len(actors.Restaurants) == 0 {
		log.Fatal("eval hook returned no actors; is EVAL_MODE enabled?")
	}

	deadline := time.Now().Add(*runFor)
	stop := make(chan struct{})
	var wg sync.WaitGroup

	// Riders: ping every 5 seconds, poll offers, accept, deliver.
	for i, r := range actors.Riders {
		wg.Add(1)
		go func(idx int, rd evalRider) {
			defer wg.Done()
			runRider(rd, stop)
		}(i, r)
	}

	// Customers place orders over the first half of the window.
	var placeWG sync.WaitGroup
	gap := time.Duration(0)
	if *nOrders > 0 {
		gap = (*runFor / 2) / time.Duration(*nOrders)
	}
	for i := 0; i < *nOrders && i < len(actors.Customers); i++ {
		placeWG.Add(1)
		go func(idx int) {
			defer placeWG.Done()
			cust := actors.Customers[idx]
			rest := actors.Restaurants[idx%len(actors.Restaurants)]
			placeAndReady(cust, rest)
		}(i)
		time.Sleep(gap)
	}
	placeWG.Wait()
	log.Printf("all orders placed after %s", time.Since(start).Round(time.Second))

	for time.Now().Before(deadline) {
		time.Sleep(2 * time.Second)
		log.Printf("placed=%d paid=%d ready=%d accepted=%d rejected=%d delivered=%d errors=%d",
			c.placed.Load(), c.paid.Load(), c.ready.Load(), c.accepted.Load(),
			c.rejected.Load(), c.delivered.Load(), c.errors.Load())
	}
	close(stop)
	wg.Wait()

	fmt.Println()
	fmt.Println("=========== run summary ===========")
	fmt.Printf("duration        : %s\n", time.Since(start).Round(time.Second))
	fmt.Printf("orders placed   : %d\n", c.placed.Load())
	fmt.Printf("orders paid     : %d\n", c.paid.Load())
	fmt.Printf("orders ready    : %d\n", c.ready.Load())
	fmt.Printf("offers accepted : %d\n", c.accepted.Load())
	fmt.Printf("accepts refused : %d  (expired or lost the race: expected, not errors)\n", c.rejected.Load())
	fmt.Printf("delivered       : %d\n", c.delivered.Load())
	fmt.Printf("transport errors: %d\n", c.errors.Load())
	fmt.Println()

	var stats map[string]any
	if err := getJSON(*base+"/api/eval/stats", "", &stats); err != nil {
		log.Printf("could not read stats: %v", err)
		return
	}
	pretty, _ := json.MarshalIndent(stats, "", "  ")
	fmt.Println("=========== /api/eval/stats ===========")
	fmt.Println(string(pretty))

	if inv, ok := stats["invariants"].(map[string]any); ok {
		if ok, _ := inv["all_ok"].(bool); ok {
			fmt.Println("\nINVARIANTS HELD: no double assignment, no rider over capacity.")
		} else {
			fmt.Println("\nINVARIANT VIOLATION — see the invariants block above.")
			os.Exit(1)
		}
	}
}

// ---- actors --------------------------------------------------------------------

type evalRider struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}
type evalActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}
type evalResp struct {
	Riders      []evalRider `json:"riders"`
	Restaurants []evalActor `json:"restaurants"`
	Customers   []evalActor `json:"customers"`
}

func createActors() evalResp {
	body := map[string]any{
		"riders": *nRiders, "restaurants": *nRestaurant, "customers": *nOrders,
		"near":           map[string]float64{"lat": *centreLat, "lng": *centreLng},
		"rider_capacity": *capacity,
	}
	var out evalResp
	if err := postJSON(*base+"/api/eval/actors", "", body, nil, &out); err != nil {
		log.Fatalf("create actors: %v", err)
	}
	return out
}

// ---- customer path ----------------------------------------------------------------

func placeAndReady(cust evalActor, rest evalActor) {
	dropLat, dropLng := jitter(*centreLat, *centreLng, 4000)
	body := map[string]any{
		"restaurant_id": rest.ID,
		"items": []map[string]any{
			{"name": "Margherita", "qty": 1, "price": 299},
			{"name": "Coke", "qty": 2, "price": 60},
		},
		"dropoff":         map[string]float64{"lat": dropLat, "lng": dropLng},
		"dropoff_address": "Simulated address",
	}
	var order struct {
		ID     string  `json:"id"`
		Status string  `json:"status"`
		Total  float64 `json:"total"`
	}
	hdr := map[string]string{"Idempotency-Key": "sim-" + cust.ID}
	if err := postJSON(*base+"/api/orders", cust.Token, body, hdr, &order); err != nil {
		c.errors.Add(1)
		return
	}
	c.placed.Add(1)

	if err := sendWebhook(order.ID, order.Total); err != nil {
		c.errors.Add(1)
		return
	}
	c.paid.Add(1)

	// Kitchen finishes after a short prep: this is the dispatch trigger.
	time.Sleep(time.Duration(2+rand.Intn(5)) * time.Second)
	if err := setStatus(order.ID, rest.Token, "READY"); err != nil {
		c.errors.Add(1)
		return
	}
	c.ready.Add(1)
}

func sendWebhook(orderID string, amount float64) error {
	payload := map[string]any{
		"id":   "evt_" + randHex(10),
		"type": "payment.succeeded",
		"data": map[string]any{"order_id": orderID, "amount": amount},
	}
	raw, _ := json.Marshal(payload)
	ts := strconv.FormatInt(time.Now().Unix(), 10)
	mac := hmac.New(sha256.New, []byte(*secret))
	mac.Write([]byte(ts + "."))
	mac.Write(raw)
	sig := hex.EncodeToString(mac.Sum(nil))

	req, _ := http.NewRequest(http.MethodPost, *base+"/api/payments/webhook", bytes.NewReader(raw))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Signature", "t="+ts+",v1="+sig)
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer drain(resp)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook returned %d", resp.StatusCode)
	}
	return nil
}

func setStatus(orderID, token, status string) error {
	return postJSON(*base+"/api/orders/"+orderID+"/status", token,
		map[string]any{"status": status}, nil, nil)
}

// ---- rider path -------------------------------------------------------------------

func runRider(rd evalRider, stop <-chan struct{}) {
	lat, lng := jitter(*centreLat, *centreLng, 2000)
	ping := time.NewTicker(5 * time.Second) // the brief's cadence
	poll := time.NewTicker(1 * time.Second) // check for offers
	defer ping.Stop()
	defer poll.Stop()

	carrying := map[string]bool{}

	for {
		select {
		case <-stop:
			return
		case <-ping.C:
			// Drift roughly 200m between pings, about 40 km/h.
			lat, lng = jitter(lat, lng, 200)
			_ = postJSON(*base+"/api/riders/"+rd.ID+"/location", rd.Token,
				map[string]any{"lat": lat, "lng": lng, "speed_kmh": 18 + rand.Float64()*14}, nil, nil)
		case <-poll.C:
			var offers struct {
				Offers []struct {
					OfferID string `json:"offer_id"`
					OrderID string `json:"order_id"`
				} `json:"offers"`
			}
			if err := getJSON(*base+"/api/riders/"+rd.ID+"/offers", rd.Token, &offers); err != nil {
				continue
			}
			for _, o := range offers.Offers {
				if rand.Float64() < 0.10 {
					continue
				}
				err := postJSON(*base+"/api/riders/"+rd.ID+"/offers/"+o.OfferID+"/accept",
					rd.Token, map[string]any{}, nil, nil)
				if err != nil {
					c.rejected.Add(1)
					continue
				}
				c.accepted.Add(1)
				carrying[o.OrderID] = true
				go completeDelivery(rd, o.OrderID)
			}
		}
	}
}

func completeDelivery(rd evalRider, orderID string) {
	time.Sleep(time.Duration(3+rand.Intn(4)) * time.Second)
	if err := setStatus(orderID, rd.Token, "PICKED_UP"); err != nil {
		return
	}
	time.Sleep(time.Duration(5+rand.Intn(10)) * time.Second)
	if err := setStatus(orderID, rd.Token, "DELIVERED"); err != nil {
		return
	}
	c.delivered.Add(1)
}

// ---- helpers ------------------------------------------------------------------------

func postJSON(url, token string, body any, headers map[string]string, out any) error {
	raw, _ := json.Marshal(body)
	req, err := http.NewRequest(http.MethodPost, url, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	for k, v := range headers {
		req.Header.Set(k, v)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer drain(resp)
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 400))
		return fmt.Errorf("%s -> %d: %s", url, resp.StatusCode, string(b))
	}
	if out != nil {
		return json.NewDecoder(resp.Body).Decode(out)
	}
	return nil
}

func getJSON(url, token string, out any) error {
	req, err := http.NewRequest(http.MethodGet, url, nil)
	if err != nil {
		return err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := client.Do(req)
	if err != nil {
		return err
	}
	defer drain(resp)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s -> %d", url, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func drain(resp *http.Response) {
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 1<<16))
	_ = resp.Body.Close()
}

func jitter(lat, lng, radiusM float64) (float64, float64) {
	r := radiusM * math.Sqrt(rand.Float64())
	t := rand.Float64() * 2 * math.Pi
	return lat + (r*math.Sin(t))/111320.0,
		lng + (r*math.Cos(t))/(111320.0*math.Cos(lat*math.Pi/180))
}

func randHex(n int) string {
	const hexchars = "0123456789abcdef"
	b := make([]byte, n)
	for i := range b {
		b[i] = hexchars[rand.Intn(16)]
	}
	return string(b)
}
