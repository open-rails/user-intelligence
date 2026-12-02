package river

import (
	"context"
	"crypto/rand"
	"encoding/binary"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// requireSameDatabase checks that the worker pool can observe transaction
// advisory locks held on the producer pool. Pool aliases and different roles
// can share a database, and equal connection settings can resolve elsewhere.
func requireSameDatabase(ctx context.Context, producer, worker *pgxpool.Pool) (err error) {
	if ctx == nil {
		return errors.New("notify delivery: database identity check requires a context")
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if producer == nil || worker == nil {
		return errors.New("notify delivery: River binding needs both PostgreSQL pools")
	}
	if producer == worker {
		return nil
	}
	tx, err := producer.Begin(ctx)
	if err != nil {
		return err
	}
	defer func() {
		cleanup, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if rollbackErr := tx.Rollback(cleanup); rollbackErr != nil {
			err = errors.Join(err, fmt.Errorf("release River database witness: %w", rollbackErr))
		}
	}()

	var nonce [16]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	var keys [4]int32
	for i := range keys {
		keys[i] = int32(binary.BigEndian.Uint32(nonce[i*4:]) & 0x7fffffff)
	}
	if keys[0] == keys[2] && keys[1] == keys[3] {
		keys[3] ^= 1
	}
	var pid int32
	var first, second bool
	if err := tx.QueryRow(ctx, `
		SELECT pg_catalog.pg_backend_pid(), pg_catalog.pg_try_advisory_xact_lock($1::integer, $2::integer),
		       pg_catalog.pg_try_advisory_xact_lock($3::integer, $4::integer)`,
		keys[0], keys[1], keys[2], keys[3]).Scan(&pid, &first, &second); err != nil {
		return err
	}
	if !first || !second {
		return errors.New("notify delivery: River database witness keys are already held")
	}

	var same bool
	if err := worker.QueryRow(ctx, `
		SELECT pg_catalog.count(*) = 2 FROM pg_catalog.pg_locks
		WHERE locktype = 'advisory' AND pid = $1::integer AND granted AND mode = 'ExclusiveLock' AND objsubid = 2
		  AND database = (SELECT oid FROM pg_catalog.pg_database WHERE datname = pg_catalog.current_database())
		  AND ((classid = $2::bigint::pg_catalog.oid AND objid = $3::bigint::pg_catalog.oid)
		    OR (classid = $4::bigint::pg_catalog.oid AND objid = $5::bigint::pg_catalog.oid))`,
		pid, int64(keys[0]), int64(keys[1]), int64(keys[2]), int64(keys[3])).Scan(&same); err != nil {
		return err
	}
	if !same {
		return errors.New("notify delivery: producer and worker need the same PostgreSQL database")
	}
	return ctx.Err()
}
