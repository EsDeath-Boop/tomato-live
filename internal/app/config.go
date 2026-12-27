package app

import (
	"os"
	"strconv"
	"strings"
	"time"
)

type Config struct {
	Port          string
	DatabaseURL   string
	RedisURL      string
	JWTSecret     string
	WebhookSecret string

	// Role lets one image run as api, worker, or both (default).
	Role string

	EvalMode  bool
	RateLimit bool

	// Dispatch tuning.
	OfferTTL       time.Duration // how long a rider has to accept
	SearchRadii    []float64     // metres, tried in order
	MaxOfferTries  int
	OfflineAfter   time.Duration // silence before a rider is considered offline
	WebhookToleran time.Duration // max clock skew accepted on a webhook

	// ETA tuning.
	AvgSpeedKMH float64

	EnableBatching bool
}

func LoadConfig() Config {
	c := Config{
		Port:           env("PORT", "8080"),
		DatabaseURL:    env("DATABASE_URL", ""),
		RedisURL:       env("REDIS_URL", ""),
		JWTSecret:      env("JWT_SECRET", "dev-insecure-secret-change-me"),
		WebhookSecret:  env("PAYMENT_WEBHOOK_SECRET", "whsec_aiopen_r2_test"),
		Role:           strings.ToLower(env("ROLE", "all")),
		EvalMode:       envBool("EVAL_MODE", true),
		RateLimit:      envBool("RATE_LIMIT_ENABLED", true),
		OfferTTL:       time.Duration(envInt("OFFER_TTL_SECONDS", 30)) * time.Second,
		MaxOfferTries:  envInt("MAX_OFFER_TRIES", 12),
		OfflineAfter:   time.Duration(envInt("RIDER_OFFLINE_AFTER_SECONDS", 60)) * time.Second,
		WebhookToleran: time.Duration(envInt("WEBHOOK_TOLERANCE_SECONDS", 300)) * time.Second,
		AvgSpeedKMH:    envFloat("AVG_SPEED_KMH", 18),
		EnableBatching: envBool("ENABLE_BATCHING", true),
	}
	c.SearchRadii = envFloats("DISPATCH_RADII_M", []float64{3000, 6000, 10000})
	return c
}

// RunsAPI and RunsWorker let one image run as api, worker, or both.
func (c Config) RunsAPI() bool    { return c.Role == "all" || c.Role == "api" }
func (c Config) RunsWorker() bool { return c.Role == "all" || c.Role == "worker" }

func env(k, def string) string {
	if v := strings.TrimSpace(os.Getenv(k)); v != "" {
		return v
	}
	return def
}

func envBool(k string, def bool) bool {
	v := strings.ToLower(env(k, ""))
	switch v {
	case "1", "true", "yes", "on":
		return true
	case "0", "false", "no", "off":
		return false
	}
	return def
}

func envInt(k string, def int) int {
	if n, err := strconv.Atoi(env(k, "")); err == nil {
		return n
	}
	return def
}

func envFloat(k string, def float64) float64 {
	if f, err := strconv.ParseFloat(env(k, ""), 64); err == nil {
		return f
	}
	return def
}

func envFloats(k string, def []float64) []float64 {
	raw := env(k, "")
	if raw == "" {
		return def
	}
	var out []float64
	for _, part := range strings.Split(raw, ",") {
		if f, err := strconv.ParseFloat(strings.TrimSpace(part), 64); err == nil {
			out = append(out, f)
		}
	}
	if len(out) == 0 {
		return def
	}
	return out
}
