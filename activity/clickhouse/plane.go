package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/jackc/pgx/v5/pgxpool"
)

// Default SignalPlane supervision timings: Start waits at most planeBootWait on
// initial connect, then a background loop pings every planeCheckEvery while up
// and retries with exponential backoff (planeRetryMin..planeRetryMax) while down.
const (
	planeBootWait   = 2 * time.Second
	planeCheckEvery = 15 * time.Second
	planeCheckWait  = 5 * time.Second
	planeRetryMin   = time.Second
	planeRetryMax   = time.Minute
)

// PlaneOption configures NewSignalPlane.
type PlaneOption func(*SignalPlane)

// WithPlaneLogger overrides the logger used for state transitions (default slog.Default()).
func WithPlaneLogger(log *slog.Logger) PlaneOption {
	return func(p *SignalPlane) {
		if log != nil {
			p.log = log
		}
	}
}

// WithPlaneConn supplies a caller-owned ClickHouse connection. SignalPlane
// never closes a borrowed connection on Close.
func WithPlaneConn(conn Conn) PlaneOption {
	return func(p *SignalPlane) {
		p.hostConn = conn
	}
}

// WithPlanePostgres supplies the PostgreSQL ledger pool so SignalPlane runs
// Migrate on connect unless WithPlaneSkipMigrations(true) is set.
func WithPlanePostgres(pool *pgxpool.Pool) PlaneOption {
	return func(p *SignalPlane) {
		p.pgPool = pool
	}
}

// WithPlaneSkipMigrations disables DDL migrations on connect so SignalPlane
// only runs read-only Ping + CheckSchema.
func WithPlaneSkipMigrations(skip bool) PlaneOption {
	return func(p *SignalPlane) {
		p.skipMigrations = skip
	}
}

// WithPlaneStandaloneMigrate runs MigrateStandalone on connect when no
// PostgreSQL ledger pool is supplied and SkipMigrations is false.
func WithPlaneStandaloneMigrate(enable bool) PlaneOption {
	return func(p *SignalPlane) {
		p.standaloneMigrate = enable
	}
}

// WithPlaneTimings overrides the boot wait, health check interval, and retry
// backoff bounds (primarily for fast deterministic tests).
func WithPlaneTimings(bootWait, checkEvery, retryMin, retryMax time.Duration) PlaneOption {
	return func(p *SignalPlane) {
		if bootWait > 0 {
			p.bootWait = bootWait
		}
		if checkEvery > 0 {
			p.checkEvery = checkEvery
		}
		if retryMin > 0 {
			p.retryMin = retryMin
		}
		if retryMax > 0 {
			p.retryMax = retryMax
		}
	}
}

// WithPlaneConnect overrides the connection/validation callback (for tests).
func WithPlaneConnect(fn func(context.Context) (Conn, error)) PlaneOption {
	return func(p *SignalPlane) {
		p.customConnect = fn
	}
}

// SignalPlane supervises a ClickHouse activity connection in the background so
// ClickHouse outages never crash or stall the host application. Callers read
// Store() lock-free (receiving nil while ClickHouse is down) and Ready() for
// health checks without sending extra queries to ClickHouse.
type SignalPlane struct {
	cfg               Config
	log               *slog.Logger
	hostConn          Conn
	pgPool            *pgxpool.Pool
	skipMigrations    bool
	standaloneMigrate bool
	customConnect     func(context.Context) (Conn, error)

	bootWait   time.Duration
	checkEvery time.Duration
	checkWait  time.Duration
	retryMin   time.Duration
	retryMax   time.Duration

	store atomic.Pointer[Store]

	mu    sync.Mutex
	conn  Conn
	own   driver.Conn
	err   error
	stop  context.CancelFunc
	done  chan struct{}
	alive bool
}

// NewSignalPlane constructs an unstarted SignalPlane for cfg. Call Start to
// attempt the initial connection and begin background supervision.
func NewSignalPlane(cfg Config, opts ...PlaneOption) *SignalPlane {
	p := &SignalPlane{
		cfg:        cfg,
		log:        slog.Default(),
		bootWait:   planeBootWait,
		checkEvery: planeCheckEvery,
		checkWait:  planeCheckWait,
		retryMin:   planeRetryMin,
		retryMax:   planeRetryMax,
		err:        errors.New("clickhouse: signal plane is not open yet"),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(p)
		}
	}
	return p
}

// Start attempts one connection bounded by bootWait (2s default), then launches
// the background health/reconnect loop until Close is called. Idempotent.
func (p *SignalPlane) Start(ctx context.Context) {
	if p == nil {
		return
	}
	if ctx == nil {
		ctx = context.Background()
	}
	p.mu.Lock()
	if p.stop != nil {
		p.mu.Unlock()
		return
	}
	p.mu.Unlock()

	first, cancel := context.WithTimeout(ctx, p.bootWait)
	p.attempt(first, false)
	cancel()

	runCtx, stop := context.WithCancel(context.WithoutCancel(ctx))
	done := make(chan struct{})
	p.mu.Lock()
	if p.stop != nil {
		p.mu.Unlock()
		stop()
		return
	}
	p.stop = stop
	p.done = done
	p.mu.Unlock()

	go p.run(runCtx, done)
}

// Store returns the live *Store, or nil while ClickHouse is unavailable.
func (p *SignalPlane) Store() *Store {
	if p == nil {
		return nil
	}
	return p.store.Load()
}

// Ready reports the supervisor's last-known health without querying ClickHouse.
func (p *SignalPlane) Ready(_ context.Context) error {
	if p == nil {
		return ErrDown
	}
	p.mu.Lock()
	conn, err := p.conn, p.err
	p.mu.Unlock()
	if conn == nil {
		if err != nil {
			return fmt.Errorf("clickhouse: signal plane is down: %w", err)
		}
		return ErrDown
	}
	return nil
}

// Close stops the background supervisor, clears Store(), and closes any
// ClickHouse connection opened by SignalPlane itself.
func (p *SignalPlane) Close() error {
	if p == nil {
		return nil
	}
	p.mu.Lock()
	stop := p.stop
	done := p.done
	p.stop = nil
	p.done = nil
	p.mu.Unlock()

	if stop != nil {
		stop()
		<-done
	}
	p.store.Store(nil)

	p.mu.Lock()
	p.conn = nil
	p.alive = false
	own := p.own
	p.own = nil
	p.mu.Unlock()

	if own != nil {
		return own.Close()
	}
	return nil
}

func (p *SignalPlane) run(ctx context.Context, done chan struct{}) {
	defer close(done)
	wait := p.retryMin
	for {
		conn := p.currentConn()
		delay := wait
		if conn != nil {
			delay = p.checkEvery
		}
		timer := time.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
			return
		case <-timer.C:
		}
		switch {
		case conn != nil:
			if err := p.ping(ctx, conn); err != nil && ctx.Err() == nil {
				p.fail(err)
				wait = p.retryMin
			}
		case p.attempt(ctx, true):
			wait = p.retryMin
		default:
			wait = min(2*wait, p.retryMax)
		}
	}
}

func (p *SignalPlane) currentConn() Conn {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.conn
}

func (p *SignalPlane) attempt(ctx context.Context, background bool) bool {
	conn, err := p.connect(ctx)
	if err != nil && errors.Is(ctx.Err(), context.Canceled) {
		return false
	}
	var st *Store
	if err == nil {
		st, err = NewStore(conn, p.cfg.Database, StoreOptions{Cluster: p.cfg.Cluster})
	}
	p.mu.Lock()
	if err != nil {
		if p.err != nil && p.err.Error() == err.Error() {
			p.log.Debug("user-intelligence: ClickHouse signal plane is still down", "err", err)
		} else {
			p.log.Warn("user-intelligence: ClickHouse signal plane is down; signals disabled while retrying", "err", err)
		}
		p.conn = nil
		p.err = err
		p.alive = false
		p.mu.Unlock()
		p.store.Store(nil)
		return false
	}
	wasDown := !p.alive
	p.conn = conn
	p.err = nil
	p.alive = true
	p.mu.Unlock()

	p.store.Store(st)
	if wasDown && background {
		p.log.Info("user-intelligence: ClickHouse signal plane is back; signals enabled")
	}
	return true
}

func (p *SignalPlane) fail(err error) {
	p.mu.Lock()
	p.conn = nil
	p.err = err
	p.alive = false
	p.mu.Unlock()
	p.store.Store(nil)
	p.log.Warn("user-intelligence: ClickHouse signal plane stopped answering; signals disabled while retrying", "err", err)
}

func (p *SignalPlane) connect(ctx context.Context) (Conn, error) {
	if p.customConnect != nil {
		return p.customConnect(ctx)
	}
	if !p.skipMigrations && p.pgPool != nil && p.cfg.Addr != "" {
		if err := Migrate(ctx, p.pgPool, p.cfg); err != nil {
			return nil, err
		}
	}
	conn := p.hostConn
	if conn == nil {
		p.mu.Lock()
		own := p.own
		p.mu.Unlock()
		if own == nil {
			opened, err := Open(p.cfg)
			if err != nil {
				return nil, err
			}
			p.mu.Lock()
			if p.own == nil {
				p.own = opened
			} else {
				_ = opened.Close()
			}
			own = p.own
			p.mu.Unlock()
		}
		conn = own
	}
	if !p.skipMigrations && p.pgPool == nil && p.standaloneMigrate {
		if err := MigrateStandalone(ctx, conn, p.cfg.Database, p.cfg.Cluster, p.cfg.isReplicated()); err != nil {
			return nil, err
		}
	}
	if err := p.ping(ctx, conn); err != nil {
		return nil, fmt.Errorf("clickhouse: ping: %w", err)
	}
	if err := CheckSchema(ctx, conn, p.cfg.Database); err != nil {
		return nil, fmt.Errorf("clickhouse: schema check failed: %w", err)
	}
	return conn, nil
}

func (p *SignalPlane) ping(ctx context.Context, conn Conn) error {
	ctx, cancel := context.WithTimeout(ctx, p.checkWait)
	defer cancel()
	if pinger, ok := conn.(interface{ Ping(context.Context) error }); ok {
		return pinger.Ping(ctx)
	}
	return conn.Exec(ctx, "SELECT 1")
}
