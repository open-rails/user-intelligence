package postgres

import (
	"context"
	"time"

	"github.com/jackc/pgx/v5"
)

type Claim uint8

const (
	Stale Claim = iota
	Claimed
	Capped
)

type Attempt struct {
	Receipt
	Address string
	Now     time.Time
	Since   time.Time
	Limit   int64
}

// Claim serializes admission per subject and increments the attempt number
// only when the observed receipt is still current. A retry may claim a
// sending receipt after the host's queue has ended the previous attempt.
// The host decides how to settle a capped receipt, in the same transaction.
func (s Store) Claim(ctx context.Context, tx pgx.Tx, a Attempt) (Claim, error) {
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('delivery_receipts:' || "+
		"$1::text || ':' || $2::uuid::text || ':' || $3::uuid::text, 0))", s.table, a.ScopeID, a.SubjectID); err != nil {
		return Stale, err
	}
	var count int64
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+s.table+" WHERE scope_id=$1 AND subject_id=$2 AND id<>$3 "+
		"AND ((status='sent' AND sent_at>$4) OR (status='sending' AND updated_at>$4))",
		a.ScopeID, a.SubjectID, a.ID, a.Since).Scan(&count); err != nil {
		return Stale, err
	}
	if count >= a.Limit {
		return Capped, nil
	}
	tag, err := tx.Exec(ctx, "UPDATE "+s.table+" SET status='sending',attempts=attempts+1,address=$4,"+
		"last_error_code=NULL,updated_at=$5 WHERE scope_id=$1 AND id=$2 AND attempts=$3 AND status IN ('queued','sending')",
		a.ScopeID, a.ID, a.Attempts, a.Address, a.Now)
	if err != nil || tag.RowsAffected() == 0 {
		return Stale, err
	}
	return Claimed, nil
}

type Settlement struct {
	Receipt
	Status        string
	LastErrorCode *string
	SentAt        *time.Time
	Now           time.Time
}

// Settle records the outcome only while the observed attempt still owns
// the receipt. The host chooses terminal policy statuses and retry timing.
func (s Store) Settle(ctx context.Context, q DBTX, v Settlement) (bool, error) {
	tag, err := q.Exec(ctx, "UPDATE "+s.table+" SET status=$4,last_error_code=$5,sent_at=$6,updated_at=$7 "+
		"WHERE scope_id=$1 AND id=$2 AND attempts=$3 AND status IN ('queued','sending')",
		v.ScopeID, v.ID, v.Attempts, v.Status, v.LastErrorCode, v.SentAt, v.Now)
	return tag.RowsAffected() == 1, err
}

// Delete removes the receipt only while the observed attempt still owns it,
// for a host policy that keeps no receipt for an outcome.
func (s Store) Delete(ctx context.Context, q DBTX, r Receipt) (bool, error) {
	tag, err := q.Exec(ctx, "DELETE FROM "+s.table+" WHERE scope_id=$1 AND id=$2 "+
		"AND attempts=$3 AND status IN ('queued','sending')", r.ScopeID, r.ID, r.Attempts)
	return tag.RowsAffected() == 1, err
}
