package app

import (
	"context"
	"log/slog"
	"net/http"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	"github.com/google/uuid"
)

func (a *App) Router() http.Handler {
	r := chi.NewRouter()

	r.Use(a.withRequestID)
	r.Use(a.withRecovery)
	r.Use(a.withLogging)
	r.Use(withCORS)

	r.Get("/health", a.handleHealth)
	r.Get("/", func(w http.ResponseWriter, r *http.Request) {
		writeJSON(w, http.StatusOK, map[string]any{
			"service": "tomato-live",
			"demo":    "/app",
			"docs":    "/docs",
			"health":  "/health",
		})
	})

	// OpenAPI
	r.Get("/app", handleApp)
	r.Get("/docs", handleDocsUI)
	r.Get("/openapi.yaml", handleOpenAPISpec)
	r.Get("/openapi.json", handleOpenAPISpec)

	r.Route("/api", func(api chi.Router) {
		// Public
		api.Group(func(pub chi.Router) {
			pub.Use(a.rateLimit("auth", 60, time.Minute))
			pub.Post("/auth/register", a.handleRegister)
			pub.Post("/auth/login", a.handleLogin)
		})

		// The provider authenticates with an HMAC signature, not a JWT.
		api.Post("/payments/webhook", a.handlePaymentWebhook)

		// Test hooks, gated by EVAL_MODE.
		if a.Cfg.EvalMode {
			api.Route("/eval", func(ev chi.Router) {
				ev.Post("/actors", a.handleEvalActors)
				ev.Post("/admin-token", a.handleEvalAdminToken)
				ev.Get("/stats", a.handleEvalStats)
				ev.Post("/scenario", a.handleEvalScenario)
				ev.Post("/reset", a.handleEvalReset)
			})
			slog.Warn("EVAL_MODE is on: /api/eval/* test hooks are reachable")
		}

		// Authenticated
		api.Group(func(priv chi.Router) {
			priv.Use(a.requireAuth)
			priv.Use(a.rateLimit("api", 6000, time.Minute))

			priv.Get("/me", a.handleMe)

			priv.Route("/orders", func(o chi.Router) {
				o.With(requireRole(RoleCustomer)).Post("/", a.handleCreateOrder)
				o.Get("/", a.handleListOrders)
				o.Get("/{id}", a.handleGetOrder)
				o.Get("/{id}/events", a.handleOrderEvents)
				o.Get("/{id}/track", a.handleTrackSSE)
				o.Post("/{id}/status", a.handleOrderStatus)
			})

			priv.Route("/riders/{id}", func(rd chi.Router) {
				rd.With(requireRole(RoleRider)).Post("/location", a.handleRiderLocation)
				rd.With(requireRole(RoleRider)).Get("/offers", a.handleRiderOffers)
				rd.With(requireRole(RoleRider)).Post("/offers/{offerId}/accept", a.handleAcceptOffer)
				rd.With(requireRole(RoleRider)).Post("/offers/{offerId}/decline", a.handleDeclineOffer)
				rd.Get("/", a.handleRiderMe)
			})

			priv.Post("/payments/intents", a.handleCreatePaymentIntent)

			priv.Route("/support", func(s chi.Router) {
				s.Post("/ask", a.handleSupportAsk)
				s.With(requireRole(RoleRestaurant)).Post("/classify", a.handleSupportClassify)
			})

			priv.With(requireRole(RoleAdmin)).Get("/admin/delays", a.handleDelayReport)
		})
	})

	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		writeErr(w, r, errNotFound("route "+r.Method+" "+r.URL.Path))
	})
	r.MethodNotAllowed(func(w http.ResponseWriter, r *http.Request) {
		writeErr(w, r, errf(http.StatusMethodNotAllowed, "METHOD_NOT_ALLOWED",
			r.Method+" is not allowed on "+r.URL.Path))
	})

	return r
}

func (a *App) handleHealth(w http.ResponseWriter, r *http.Request) {
	ctx, cancel := context.WithTimeout(r.Context(), 3*time.Second)
	defer cancel()

	out := map[string]any{
		"status":    "ok",
		"uptime_s":  int(time.Since(a.start).Seconds()),
		"role":      a.Cfg.Role,
		"eval_mode": a.Cfg.EvalMode,
	}
	code := http.StatusOK
	if err := a.DB.Ping(ctx); err != nil {
		out["postgres"] = "down"
		out["status"] = "degraded"
		code = http.StatusServiceUnavailable
	} else {
		out["postgres"] = "up"
	}
	if err := a.RDB.Ping(ctx).Err(); err != nil {
		out["redis"] = "down"
		out["status"] = "degraded"
		code = http.StatusServiceUnavailable
	} else {
		out["redis"] = "up"
	}
	writeJSON(w, code, out)
}

// ---- middleware ----------------------------------------------------------------

func (a *App) withRequestID(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id := r.Header.Get("X-Request-Id")
		if id == "" {
			id = uuid.NewString()
		}
		w.Header().Set("X-Request-Id", id)
		next.ServeHTTP(w, r.WithContext(context.WithValue(r.Context(), ctxRequestID, id)))
	})
}

func (a *App) withRecovery(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		defer func() {
			if rec := recover(); rec != nil {
				slog.Error("panic recovered", "err", rec, "path", r.URL.Path,
					"request_id", requestID(r.Context()))
				writeErr(w, r, errInternal("something went wrong"))
			}
		}()
		next.ServeHTTP(w, r)
	})
}

type statusWriter struct {
	http.ResponseWriter
	status int
}

func (s *statusWriter) WriteHeader(code int) {
	s.status = code
	s.ResponseWriter.WriteHeader(code)
}

// Flush keeps SSE working through the logging wrapper.
func (s *statusWriter) Flush() {
	if f, ok := s.ResponseWriter.(http.Flusher); ok {
		f.Flush()
	}
}

func (a *App) withLogging(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		start := time.Now()
		sw := &statusWriter{ResponseWriter: w, status: 200}
		next.ServeHTTP(sw, r)
		// Location pings are high volume and uninteresting when they succeed.
		if sw.status < 400 && strings.HasSuffix(r.URL.Path, "/location") {
			return
		}
		slog.Info("request",
			"method", r.Method, "path", r.URL.Path, "status", sw.status,
			"ms", time.Since(start).Milliseconds(), "request_id", requestID(r.Context()))
	})
}

func withCORS(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Access-Control-Allow-Origin", "*")
		w.Header().Set("Access-Control-Allow-Headers",
			"Authorization, Content-Type, Idempotency-Key, X-Signature, X-Request-Id")
		w.Header().Set("Access-Control-Allow-Methods", "GET, POST, PATCH, DELETE, OPTIONS")
		w.Header().Set("Access-Control-Expose-Headers", "X-Request-Id, Idempotent-Replay")
		if r.Method == http.MethodOptions {
			w.WriteHeader(http.StatusNoContent)
			return
		}
		next.ServeHTTP(w, r)
	})
}

func (a *App) rateLimit(bucket string, limit int, window time.Duration) func(http.Handler) http.Handler {
	return func(next http.Handler) http.Handler {
		return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !a.Cfg.RateLimit {
				next.ServeHTTP(w, r)
				return
			}
			if p, ok := principalFrom(r.Context()); ok && (p.Eval || p.Role == RoleAdmin) {
				next.ServeHTTP(w, r)
				return
			}

			id := clientKey(r)
			key := "rl:" + bucket + ":" + id
			pipe := a.RDB.Pipeline()
			incr := pipe.Incr(r.Context(), key)
			pipe.Expire(r.Context(), key, window)
			if _, err := pipe.Exec(r.Context()); err != nil {
				// Never fail a request because the limiter is unavailable.
				next.ServeHTTP(w, r)
				return
			}
			if n := incr.Val(); n > int64(limit) {
				w.Header().Set("Retry-After", itoa(int(window.Seconds())))
				writeErr(w, r, errf(http.StatusTooManyRequests, "RATE_LIMITED",
					"too many requests, slow down"))
				return
			}
			next.ServeHTTP(w, r)
		})
	}
}

func clientKey(r *http.Request) string {
	if p, ok := principalFrom(r.Context()); ok {
		return p.UserID.String()
	}
	if fwd := r.Header.Get("X-Forwarded-For"); fwd != "" {
		return strings.TrimSpace(strings.Split(fwd, ",")[0])
	}
	host := r.RemoteAddr
	if i := strings.LastIndex(host, ":"); i > 0 {
		host = host[:i]
	}
	return host
}
