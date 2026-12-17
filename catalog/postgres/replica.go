package postgres

import (
	"context"
	"errors"
	"io"
	"net"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
)

const replicaFallbackCooldown = 30 * time.Second

// isReplicaFallbackError reports whether err is a transient read-replica
// connectivity, recovery, cancellation/timeout, or closed-pool error that
// warrants retrying a pure read-only query against the primary pool with a
// short cooldown. Permanent PGroonga index errors are excluded so they remain
// owned strictly by pgroongaForcePrimary.
func isReplicaFallbackError(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, pgx.ErrNoRows) || errors.Is(err, catalog.ErrInvalid) {
		return false
	}
	if isPGroongaError(err) {
		return false
	}

	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) {
		switch pgErr.Code {
		case "40001", // serialization_failure / hot standby recovery conflict
			"57P01", // admin_shutdown
			"57P02", // crash_shutdown
			"57P03", // cannot_connect_now (starting up / recovery)
			"57014", // query_canceled (statement timeout / recovery conflict)
			"53300": // too_many_connections
			return true
		}
		if strings.HasPrefix(pgErr.Code, "08") {
			return true
		}
		return false
	}

	if errors.Is(err, io.EOF) ||
		errors.Is(err, io.ErrUnexpectedEOF) ||
		errors.Is(err, net.ErrClosed) ||
		errors.Is(err, pgconn.ErrConnClosed) ||
		errors.Is(err, syscall.ECONNREFUSED) ||
		errors.Is(err, syscall.ECONNRESET) ||
		errors.Is(err, syscall.EPIPE) ||
		errors.Is(err, syscall.ETIMEDOUT) ||
		errors.Is(err, syscall.EHOSTUNREACH) ||
		errors.Is(err, syscall.ENETUNREACH) {
		return true
	}

	var connectErr *pgconn.ConnectError
	if errors.As(err, &connectErr) {
		return true
	}
	var netErr net.Error
	if errors.As(err, &netErr) {
		return true
	}
	if pgconn.SafeToRetry(err) || pgconn.Timeout(err) {
		return true
	}

	lower := strings.ToLower(err.Error())
	for _, marker := range []string{
		"closed pool",
		"pool is closed",
		"conn closed",
		"connection closed",
		"connection refused",
		"connection reset",
		"broken pipe",
		"unexpected eof",
		"failed to connect",
		"cannot connect now",
		"conflict with recovery",
	} {
		if strings.Contains(lower, marker) {
			return true
		}
	}
	return false
}

func shouldFallbackToPrimary(ctx context.Context, err error) bool {
	if err == nil || ctx.Err() != nil {
		return false
	}
	return isReplicaFallbackError(err) || errors.Is(err, context.DeadlineExceeded)
}

func (s *Store) hasDistinctReadPool() bool {
	return s.readPool != nil && s.readPool != s.pool
}

func (s *Store) replicaInCooldown() bool {
	until := s.replicaCooldownUntil.Load()
	return until > 0 && s.now().UnixNano() < until
}

func (s *Store) tripReplicaCooldown() {
	until := s.now().Add(replicaFallbackCooldown).UnixNano()
	for {
		cur := s.replicaCooldownUntil.Load()
		if cur >= until {
			return
		}
		if s.replicaCooldownUntil.CompareAndSwap(cur, until) {
			return
		}
	}
}

func (s *Store) preferredReadPool() *pgxpool.Pool {
	if !s.hasDistinctReadPool() || s.replicaInCooldown() {
		return s.pool
	}
	return s.readPool
}

// withReadFallback executes fn against the preferred read pool (replica unless
// in transient cooldown) and retries once against s.pool on transient replica
// errors while tripping a short cooldown.
func withReadFallback[T any](ctx context.Context, s *Store, fn func(pool *pgxpool.Pool) (T, error)) (T, error) {
	pool := s.preferredReadPool()
	val, err := fn(pool)
	if err == nil || pool == s.pool || !shouldFallbackToPrimary(ctx, err) {
		return val, err
	}
	s.tripReplicaCooldown()
	return fn(s.pool)
}
