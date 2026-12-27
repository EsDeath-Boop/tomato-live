package app

import (
	"context"
	_ "embed"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/redis/go-redis/v9"
)

//go:embed schema_embed.sql
var schemaSQL string

type App struct {
	Cfg   Config
	DB    *pgxpool.Pool
	RDB   *redis.Client
	Hub   *Hub
	start time.Time
}

func New(ctx context.Context, cfg Config) (*App, error) {
	if cfg.DatabaseURL == "" {
		return nil, fmt.Errorf("DATABASE_URL is required")
	}
	if cfg.RedisURL == "" {
		return nil, fmt.Errorf("REDIS_URL is required")
	}

	pgCfg, err := pgxpool.ParseConfig(cfg.DatabaseURL)
	if err != nil {
		return nil, fmt.Errorf("parse DATABASE_URL: %w", err)
	}
	pgCfg.MaxConns = int32(envInt("PG_MAX_CONNS", 20))
	pgCfg.MinConns = 2
	pgCfg.MaxConnIdleTime = 2 * time.Minute
	pgCfg.MaxConnLifetime = 30 * time.Minute
	pgCfg.ConnConfig.ConnectTimeout = 20 * time.Second

	// Opt-in: resolve the database host through a public resolver when the
	// local one refuses it. Unset in production.
	if dns := env("DNS_FALLBACK", ""); dns != "" {
		fallback := &net.Resolver{
			PreferGo: true,
			Dial: func(ctx context.Context, network, _ string) (net.Conn, error) {
				return (&net.Dialer{Timeout: 5 * time.Second}).DialContext(ctx, "udp", dns)
			},
		}
		pgCfg.ConnConfig.LookupFunc = func(ctx context.Context, host string) ([]string, error) {
			if addrs, err := net.DefaultResolver.LookupHost(ctx, host); err == nil && len(addrs) > 0 {
				return addrs, nil
			}
			return fallback.LookupHost(ctx, host)
		}
	}

	pool, err := pgxpool.NewWithConfig(ctx, pgCfg)
	if err != nil {
		return nil, fmt.Errorf("connect postgres: %w", err)
	}
	// Retry: a serverless Postgres may be cold, and on a fresh deploy the
	// database can still be waking when the process starts.
	if err := pingWithRetry(ctx, "postgres", func(c context.Context) error {
		return pool.Ping(c)
	}); err != nil {
		return nil, err
	}

	rOpt, err := redis.ParseURL(cfg.RedisURL)
	if err != nil {
		return nil, fmt.Errorf("parse REDIS_URL: %w", err)
	}
	rOpt.PoolSize = envInt("REDIS_POOL_SIZE", 20)
	rdb := redis.NewClient(rOpt)
	if err := pingWithRetry(ctx, "redis", func(c context.Context) error {
		return rdb.Ping(c).Err()
	}); err != nil {
		return nil, err
	}

	a := &App{Cfg: cfg, DB: pool, RDB: rdb, start: time.Now()}
	a.Hub = newHub(a)

	if err := a.migrate(ctx); err != nil {
		return nil, fmt.Errorf("migrate: %w", err)
	}
	return a, nil
}

// pingWithRetry waits for a dependency, with backoff, instead of dying on a
// cold start.
func pingWithRetry(ctx context.Context, name string, ping func(context.Context) error) error {
	const attempts = 5
	var last error
	for i := 1; i <= attempts; i++ {
		c, cancel := context.WithTimeout(ctx, 20*time.Second)
		last = ping(c)
		cancel()
		if last == nil {
			return nil
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		wait := time.Duration(i) * 2 * time.Second
		slog.Warn("dependency not ready, retrying", "dep", name, "attempt", i, "err", last, "wait", wait)
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(wait):
		}
	}
	return fmt.Errorf("ping %s after %d attempts: %w", name, attempts, last)
}

func (a *App) migrate(ctx context.Context) error {
	if strings.TrimSpace(schemaSQL) == "" {
		return fmt.Errorf("embedded schema is empty")
	}
	if _, err := a.DB.Exec(ctx, schemaSQL); err != nil {
		return err
	}
	slog.Info("schema applied")
	return nil
}

func (a *App) Close() {
	if a.DB != nil {
		a.DB.Close()
	}
	if a.RDB != nil {
		_ = a.RDB.Close()
	}
}

// ---- Redis key helpers -----------------------------------------------------

const (
	geoKey       = "riders:geo"        // GEO set of every rider's latest position
	dispatchQ    = "dispatch:queue"    // list of order ids waiting for a rider
	pubOrderFmt  = "events:order:%s"   // pub/sub channel per order, for SSE fan-out
	onlineFmt    = "rider:online:%s"   // TTL key, presence heartbeat
	etaCacheFmt  = "order:eta:%s"      // last emitted ETA, to throttle events
	rateLimitFmt = "rl:%s:%s"          // rate limiter bucket
	pingBufKey   = "riders:pingbuffer" // batched pings awaiting a Postgres flush
	lockFmt      = "lock:%s"           // generic short-lived mutex
)

func onlineKey(riderID string) string    { return fmt.Sprintf(onlineFmt, riderID) }
func orderChannel(orderID string) string { return fmt.Sprintf(pubOrderFmt, orderID) }
