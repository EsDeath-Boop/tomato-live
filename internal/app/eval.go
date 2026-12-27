package app

import (
	"context"
	"math"
	"math/rand"
	"net/http"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/redis/go-redis/v9"
)

type evalActorsReq struct {
	Riders        int     `json:"riders"`
	Restaurants   int     `json:"restaurants"`
	Customers     int     `json:"customers"`
	Near          *LatLng `json:"near"`
	RiderCapacity int     `json:"rider_capacity"`
}

type evalRider struct {
	ID       string `json:"id"`
	Token    string `json:"token"`
	Capacity int    `json:"capacity"`
}

type evalActor struct {
	ID    string `json:"id"`
	Token string `json:"token"`
}

type evalActorsResp struct {
	Riders      []evalRider `json:"riders"`
	Restaurants []evalActor `json:"restaurants"`
	Customers   []evalActor `json:"customers"`
}

// Default centre if "near" is omitted: central Bengaluru.
var defaultNear = LatLng{Lat: 12.9716, Lng: 77.5946}

func (a *App) handleEvalActors(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	var req evalActorsReq
	if err := decodeJSON(r, &req); err != nil {
		writeErr(w, r, err)
		return
	}
	near := defaultNear
	if req.Near != nil {
		near = *req.Near
	}
	v := &validator{}
	v.check(req.Riders >= 0 && req.Riders <= 2000, "riders must be between 0 and 2000")
	v.check(req.Restaurants >= 0 && req.Restaurants <= 2000, "restaurants must be between 0 and 2000")
	v.check(req.Customers >= 0 && req.Customers <= 5000, "customers must be between 0 and 5000")
	if req.Near != nil {
		v.latlng(near.Lat, near.Lng, "near")
	}
	if err := v.err(); err != nil {
		writeErr(w, r, err)
		return
	}
	capacity := req.RiderCapacity
	if capacity <= 0 {
		capacity = 2
	}

	const tokenTTL = 7 * 24 * time.Hour
	resp := evalActorsResp{
		Riders:      []evalRider{},
		Restaurants: []evalActor{},
		Customers:   []evalActor{},
	}

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	batchSuffix := randomHex(4)
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))

	// Bulk-loaded with COPY: one round trip per table instead of one per actor,
	// which matters when a load test asks for hundreds at once.
	userRows := make([][]any, 0, req.Riders+req.Restaurants+req.Customers)
	riderRows := make([][]any, 0, req.Riders)
	restRows := make([][]any, 0, req.Restaurants)
	geoLocs := make([]*redis.GeoLocation, 0, req.Riders)
	onlinePipe := a.RDB.Pipeline()
	now := time.Now()

	for i := 0; i < req.Riders; i++ {
		userID, riderID := uuid.New(), uuid.New()
		name := "Eval Rider " + itoa(i)
		userRows = append(userRows, []any{userID,
			"rider-" + batchSuffix + "-" + itoa(i) + "@eval.tomato.live", "", "rider", name, now})
		lat, lng := jitter(rng, near, 2000)
		riderRows = append(riderRows, []any{riderID, userID, name, capacity, 0, "ONLINE", now, lat, lng, now})

		token, err := a.issueToken(userID, RoleRider, riderID, true, tokenTTL)
		if err != nil {
			writeErr(w, r, errInternal("could not issue rider token"))
			return
		}
		resp.Riders = append(resp.Riders, evalRider{ID: riderID.String(), Token: token, Capacity: capacity})
		geoLocs = append(geoLocs, &redis.GeoLocation{Name: riderID.String(), Latitude: lat, Longitude: lng})
		onlinePipe.Set(ctx, onlineKey(riderID.String()), now.UnixMilli(), a.Cfg.OfflineAfter)
	}

	for i := 0; i < req.Restaurants; i++ {
		userID, restID := uuid.New(), uuid.New()
		name := "Eval Restaurant " + itoa(i)
		userRows = append(userRows, []any{userID,
			"restaurant-" + batchSuffix + "-" + itoa(i) + "@eval.tomato.live", "", "restaurant", name, now})
		lat, lng := jitter(rng, near, 1500)
		restRows = append(restRows, []any{restID, userID, name, lat, lng, 10, now})

		token, err := a.issueToken(userID, RoleRestaurant, restID, true, tokenTTL)
		if err != nil {
			writeErr(w, r, errInternal("could not issue restaurant token"))
			return
		}
		resp.Restaurants = append(resp.Restaurants, evalActor{ID: restID.String(), Token: token})
	}

	for i := 0; i < req.Customers; i++ {
		userID := uuid.New()
		userRows = append(userRows, []any{userID,
			"customer-" + batchSuffix + "-" + itoa(i) + "@eval.tomato.live", "", "customer",
			"Eval Customer " + itoa(i), now})

		token, err := a.issueToken(userID, RoleCustomer, uuid.Nil, true, tokenTTL)
		if err != nil {
			writeErr(w, r, errInternal("could not issue customer token"))
			return
		}
		resp.Customers = append(resp.Customers, evalActor{ID: userID.String(), Token: token})
	}

	if len(userRows) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"users"},
			[]string{"id", "email", "password_hash", "role", "name", "created_at"},
			pgx.CopyFromRows(userRows)); err != nil {
			writeErr(w, r, errInternal("could not create users"))
			return
		}
	}
	if len(restRows) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"restaurants"},
			[]string{"id", "user_id", "name", "lat", "lng", "avg_prep_minutes", "created_at"},
			pgx.CopyFromRows(restRows)); err != nil {
			writeErr(w, r, errInternal("could not create restaurants"))
			return
		}
	}
	if len(riderRows) > 0 {
		if _, err := tx.CopyFrom(ctx, pgx.Identifier{"riders"},
			[]string{"id", "user_id", "name", "capacity", "active_orders", "status",
				"last_seen_at", "lat", "lng", "created_at"},
			pgx.CopyFromRows(riderRows)); err != nil {
			writeErr(w, r, errInternal("could not create riders"))
			return
		}
	}

	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errInternal("could not commit actors"))
		return
	}

	if len(geoLocs) > 0 {
		if err := a.RDB.GeoAdd(ctx, geoKey, geoLocs...).Err(); err != nil {
			writeErr(w, r, errInternal("could not seed rider positions"))
			return
		}
		if _, err := onlinePipe.Exec(ctx); err != nil {
			writeErr(w, r, errInternal("could not seed rider presence"))
			return
		}
	}

	writeJSON(w, http.StatusCreated, resp)
}

// jitter places a point uniformly inside a disc of the given radius.
func jitter(rng *rand.Rand, centre LatLng, radiusM float64) (float64, float64) {
	r := radiusM * math.Sqrt(rng.Float64())
	theta := rng.Float64() * 2 * math.Pi
	dLat := (r * math.Sin(theta)) / 111320.0
	dLng := (r * math.Cos(theta)) / (111320.0 * math.Cos(centre.Lat*math.Pi/180))
	return centre.Lat + dLat, centre.Lng + dLng
}

func (a *App) handleEvalAdminToken(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	userID := uuid.New()
	email := "admin-" + randomHex(4) + "@eval.tomato.live"
	if _, err := a.DB.Exec(ctx,
		`INSERT INTO users (id, email, role, name) VALUES ($1,$2,'admin','Eval Admin')`,
		userID, email); err != nil {
		writeErr(w, r, errInternal("could not create admin"))
		return
	}
	token, err := a.issueToken(userID, RoleAdmin, uuid.Nil, true, 7*24*time.Hour)
	if err != nil {
		writeErr(w, r, errInternal("could not issue admin token"))
		return
	}
	writeJSON(w, http.StatusCreated, map[string]any{"id": userID.String(), "token": token})
}

func (a *App) handleEvalStats(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	out := map[string]any{}

	var orders, assigned, delivered, cancelled, dispatchFailed int
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*),
		        count(*) FILTER (WHERE rider_id IS NOT NULL),
		        count(*) FILTER (WHERE status='DELIVERED'),
		        count(*) FILTER (WHERE status='CANCELLED'),
		        count(*) FILTER (WHERE dispatch_state='FAILED')
		   FROM orders`).Scan(&orders, &assigned, &delivered, &cancelled, &dispatchFailed)

	// Invariant 1: no order has more than one accepted offer.
	var doubleAssigned int
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*) FROM (
		   SELECT order_id FROM offers WHERE status='ACCEPTED'
		    GROUP BY order_id HAVING count(*) > 1) x`).Scan(&doubleAssigned)

	// Invariant 2: no rider carries more than their capacity.
	var overCapacity int
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*) FROM riders WHERE active_orders > capacity`).Scan(&overCapacity)

	// Invariant 3: the rider counter matches the live orders actually held.
	var counterDrift int
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*) FROM riders r
		  WHERE r.active_orders <> (
		    SELECT count(*) FROM orders o
		     WHERE o.rider_id = r.id AND o.status IN ('READY','PICKED_UP'))`).Scan(&counterDrift)

	var riders, online int
	_ = a.DB.QueryRow(ctx,
		`SELECT count(*), count(*) FILTER (WHERE status='ONLINE') FROM riders`).Scan(&riders, &online)

	queued, _ := a.RDB.LLen(ctx, dispatchQ).Result()
	delayed, _ := a.RDB.ZCard(ctx, dispatchDelayedQ).Result()
	geoRiders, _ := a.RDB.ZCard(ctx, geoKey).Result()
	pingBacklog, _ := a.RDB.LLen(ctx, pingBufKey).Result()

	out["orders"] = map[string]any{
		"total": orders, "assigned": assigned, "delivered": delivered,
		"cancelled": cancelled, "dispatch_failed": dispatchFailed,
	}
	out["riders"] = map[string]any{"total": riders, "online_in_db": online, "in_geo_index": geoRiders}
	out["queues"] = map[string]any{
		"dispatch_ready": queued, "dispatch_delayed": delayed, "ping_backlog": pingBacklog,
	}
	out["invariants"] = map[string]any{
		"orders_with_two_accepted_offers": doubleAssigned,
		"riders_over_capacity":            overCapacity,
		"rider_counter_drift":             counterDrift,
		"all_ok":                          doubleAssigned == 0 && overCapacity == 0 && counterDrift == 0,
	}
	out["sse_subscribers"] = a.Hub.count()
	writeJSON(w, http.StatusOK, out)
}

var _ = context.Background

type scenarioResp struct {
	OrderID       string      `json:"order_id"`
	CustomerToken string      `json:"customer_token"`
	Restaurant    LatLng      `json:"restaurant"`
	Dropoff       LatLng      `json:"dropoff"`
	Riders        []evalRider `json:"riders"`
	Total         float64     `json:"total"`
}

// handleEvalScenario builds a ready-to-watch delivery: actors, a paid order,
// and the kitchen finishing. It exists so the demo page never needs the
// webhook secret in client-side code.
func (a *App) handleEvalScenario(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()
	var req struct {
		Near   *LatLng `json:"near"`
		Riders int     `json:"riders"`
	}
	_ = decodeJSON(r, &req)
	near := defaultNear
	if req.Near != nil {
		near = *req.Near
	}
	riders := req.Riders
	if riders <= 0 || riders > 20 {
		riders = 4
	}

	const ttl = 24 * time.Hour
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	suffix := randomHex(4)
	now := time.Now()

	tx, err := a.DB.Begin(ctx)
	if err != nil {
		writeErr(w, r, errInternal("could not start transaction"))
		return
	}
	defer tx.Rollback(ctx)

	custID := uuid.New()
	if _, err := tx.Exec(ctx,
		`INSERT INTO users (id,email,role,name) VALUES ($1,$2,'customer','Demo Customer')`,
		custID, "demo-cust-"+suffix+"@eval.tomato.live"); err != nil {
		writeErr(w, r, errInternal("could not create customer"))
		return
	}
	restUser, restID := uuid.New(), uuid.New()
	rLat, rLng := jitter(rng, near, 600)
	if _, err := tx.Exec(ctx,
		`INSERT INTO users (id,email,role,name) VALUES ($1,$2,'restaurant','Demo Kitchen')`,
		restUser, "demo-rest-"+suffix+"@eval.tomato.live"); err != nil {
		writeErr(w, r, errInternal("could not create restaurant user"))
		return
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO restaurants (id,user_id,name,lat,lng) VALUES ($1,$2,'Demo Kitchen',$3,$4)`,
		restID, restUser, rLat, rLng); err != nil {
		writeErr(w, r, errInternal("could not create restaurant"))
		return
	}

	out := scenarioResp{Restaurant: LatLng{rLat, rLng}, Riders: []evalRider{}}
	geo := make([]*redis.GeoLocation, 0, riders)
	pipe := a.RDB.Pipeline()
	for i := 0; i < riders; i++ {
		uID, rID := uuid.New(), uuid.New()
		if _, err := tx.Exec(ctx,
			`INSERT INTO users (id,email,role,name) VALUES ($1,$2,'rider',$3)`,
			uID, "demo-rider-"+suffix+"-"+itoa(i)+"@eval.tomato.live", "Rider "+itoa(i+1)); err != nil {
			writeErr(w, r, errInternal("could not create rider user"))
			return
		}
		lat, lng := jitter(rng, near, 1800)
		if _, err := tx.Exec(ctx,
			`INSERT INTO riders (id,user_id,name,capacity,status,last_seen_at,lat,lng)
			 VALUES ($1,$2,$3,2,'ONLINE',now(),$4,$5)`,
			rID, uID, "Rider "+itoa(i+1), lat, lng); err != nil {
			writeErr(w, r, errInternal("could not create rider"))
			return
		}
		tok, err := a.issueToken(uID, RoleRider, rID, true, ttl)
		if err != nil {
			writeErr(w, r, errInternal("could not issue rider token"))
			return
		}
		out.Riders = append(out.Riders, evalRider{ID: rID.String(), Token: tok, Capacity: 2})
		geo = append(geo, &redis.GeoLocation{Name: rID.String(), Latitude: lat, Longitude: lng})
		pipe.Set(ctx, onlineKey(rID.String()), now.UnixMilli(), a.Cfg.OfflineAfter)
	}

	dLat, dLng := jitter(rng, near, 3000)
	orderID := uuid.New()
	total := 559.0
	items := `[{"name":"Margherita","qty":1,"price":499,"subtotal":499},{"name":"Coke","qty":1,"price":60,"subtotal":60}]`
	if _, err := tx.Exec(ctx,
		`INSERT INTO orders (id,customer_id,restaurant_id,status,total,items,
			payment_status,dropoff_lat,dropoff_lng,dropoff_address,ready_at,dispatch_state)
		 VALUES ($1,$2,$3,'READY',$4,$5::jsonb,'PAID',$6,$7,'Demo drop point',now(),'SEARCHING')`,
		orderID, custID, restID, total, items, dLat, dLng); err != nil {
		writeErr(w, r, errInternal("could not create order"))
		return
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO order_events (order_id,type,to_status,data)
		 VALUES ($1,'order.created','PLACED','{"demo":true}'::jsonb),
		        ($1,'payment_succeeded','ACCEPTED','{"demo":true}'::jsonb),
		        ($1,'status_changed','READY','{"demo":true}'::jsonb)`, orderID); err != nil {
		writeErr(w, r, errInternal("could not record events"))
		return
	}
	if err := tx.Commit(ctx); err != nil {
		writeErr(w, r, errInternal("could not commit scenario"))
		return
	}

	if len(geo) > 0 {
		_ = a.RDB.GeoAdd(ctx, geoKey, geo...).Err()
		_, _ = pipe.Exec(ctx)
	}

	custTok, err := a.issueToken(custID, RoleCustomer, uuid.Nil, true, ttl)
	if err != nil {
		writeErr(w, r, errInternal("could not issue customer token"))
		return
	}
	out.OrderID = orderID.String()
	out.CustomerToken = custTok
	out.Dropoff = LatLng{dLat, dLng}
	out.Total = total

	a.enqueueDispatchFront(ctx, orderID.String())
	writeJSON(w, http.StatusCreated, out)
}

// handleEvalReset cancels unassigned test orders and empties the dispatch
// queue, so a load-test backlog does not starve later runs. Only orders
// belonging to generated eval accounts are touched.
func (a *App) handleEvalReset(w http.ResponseWriter, r *http.Request) {
	ctx := r.Context()

	tag, err := a.DB.Exec(ctx,
		`UPDATE orders o SET status='CANCELLED', dispatch_state='IDLE',
		        cancel_reason='eval reset', updated_at=now()
		  WHERE o.rider_id IS NULL
		    AND o.status IN ('PLACED','ACCEPTED','READY')
		    AND EXISTS (SELECT 1 FROM users u
		                 WHERE u.id = o.customer_id
		                   AND u.email LIKE '%@eval.tomato.live')`)
	if err != nil {
		writeErr(w, r, errInternal("could not cancel stale orders"))
		return
	}
	cancelled := tag.RowsAffected()

	offers, err := a.DB.Exec(ctx,
		`UPDATE offers SET status='CANCELLED', decided_at=now()
		  WHERE status='PENDING'
		    AND order_id IN (SELECT id FROM orders WHERE status='CANCELLED')`)
	if err != nil {
		writeErr(w, r, errInternal("could not cancel stale offers"))
		return
	}

	queued, _ := a.RDB.Del(ctx, dispatchQ, dispatchDelayedQ).Result()

	// Rebuild the geo index from the riders Postgres still calls online, so a
	// reset cannot leave stale members behind whatever state Redis was in.
	dropped, _ := a.RDB.Del(ctx, geoKey).Result()
	grows, err := a.DB.Query(ctx,
		`SELECT id, lat, lng FROM riders
		  WHERE status='ONLINE' AND lat IS NOT NULL AND lng IS NOT NULL`)
	var readded int
	if err == nil {
		var locs []*redis.GeoLocation
		for grows.Next() {
			var id uuid.UUID
			var lat, lng float64
			if err := grows.Scan(&id, &lat, &lng); err == nil {
				locs = append(locs, &redis.GeoLocation{Name: id.String(), Latitude: lat, Longitude: lng})
			}
		}
		grows.Close()
		if len(locs) > 0 {
			if err := a.RDB.GeoAdd(ctx, geoKey, locs...).Err(); err == nil {
				readded = len(locs)
			}
		}
	}

	writeJSON(w, http.StatusOK, map[string]any{
		"orders_cancelled": cancelled,
		"offers_cancelled": offers.RowsAffected(),
		"queues_cleared":   queued,
		"geo_index_reset":  dropped,
		"geo_riders":       readded,
	})
}
