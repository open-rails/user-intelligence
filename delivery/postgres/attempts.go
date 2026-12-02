package postgres

import (
	"context"
	"fmt"
	"regexp"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
)

// errorCode is the table's last_error_code CHECK.
var errorCode = regexp.MustCompile(`^[a-z][a-z0-9_]{0,63}$`)

// Claim is the result of claiming an attempt.
type Claim uint8

const (
	Stale   Claim = iota // another attempt owns the receipt, or it is final
	Claimed              // this attempt owns the receipt, now Sending
	Capped               // the subject reached its send cap; the receipt is unchanged
)

// Attempt is one try at sending a receipt.
type Attempt struct {
	Address string    // where this attempt sends
	Now     time.Time // the attempt's time
	Since   time.Time // start of the subject's rate window
	Limit   int64     // sends allowed per subject in the window
}

// Claim serializes admission per subject and marks r Sending with the next
// attempt number, only while r's observed attempt is still current. A retry
// may claim a Sending receipt after the host's queue ended the previous
// attempt. The host settles a Capped receipt in the same transaction.
func (s Store) Claim(ctx context.Context, tx pgx.Tx, r Receipt, a Attempt) (Claim, error) {
	if len(a.Address) < 1 || len(a.Address) > 320 {
		return Stale, fmt.Errorf("delivery receipt: address must be 1-320 bytes")
	}
	if _, err := tx.Exec(ctx, "SELECT pg_advisory_xact_lock(hashtextextended('delivery_receipts:' || "+
		"$1::text || ':' || $2::uuid::text || ':' || $3::uuid::text, 0))", s.table, r.ScopeID, r.SubjectID); err != nil {
		return Stale, err
	}
	var count int64
	if err := tx.QueryRow(ctx, "SELECT count(*) FROM "+s.table+" WHERE scope_id=$1 AND subject_id=$2 AND id<>$3 "+
		"AND ((status='sent' AND sent_at>$4) OR (status='sending' AND updated_at>$4))",
		r.ScopeID, r.SubjectID, r.ID, a.Since).Scan(&count); err != nil {
		return Stale, err
	}
	if count >= a.Limit {
		return Capped, nil
	}
	tag, err := tx.Exec(ctx, "UPDATE "+s.table+" SET status='sending',attempts=attempts+1,address=$4,"+
		"last_error_code=NULL,updated_at=$5 WHERE scope_id=$1 AND id=$2 AND attempts=$3 AND status IN ('queued','sending')",
		r.ScopeID, r.ID, r.Attempts, a.Address, a.Now)
	if err != nil || tag.RowsAffected() == 0 {
		return Stale, err
	}
	return Claimed, nil
}

// Settlement is the outcome of a receipt's current attempt.
type Settlement struct {
	Status    Status     // Queued to retry, or a final status; never Sending
	ErrorCode string     // why it did not send, stored as last_error_code; empty for none
	SentAt    *time.Time // when the transport accepted it; set exactly for Sent
	Now       time.Time
}

// Settle records v only while r's observed attempt still owns the receipt and
// reports whether it did. The host chooses final statuses and retry timing.
func (s Store) Settle(ctx context.Context, q DBTX, r Receipt, v Settlement) (bool, error) {
	if v.Status == Sending || !slices.Contains(Statuses(), v.Status) || (v.Status == Sent) != (v.SentAt != nil) {
		return false, fmt.Errorf("delivery receipt: cannot settle as %q", v.Status)
	}
	if v.ErrorCode != "" && !errorCode.MatchString(v.ErrorCode) {
		return false, fmt.Errorf("delivery receipt: error code %q must match %s", v.ErrorCode, errorCode)
	}
	tag, err := q.Exec(ctx, "UPDATE "+s.table+" SET status=$4,last_error_code=NULLIF($5,''),sent_at=$6,updated_at=$7 "+
		"WHERE scope_id=$1 AND id=$2 AND attempts=$3 AND status IN ('queued','sending')",
		r.ScopeID, r.ID, r.Attempts, v.Status, v.ErrorCode, v.SentAt, v.Now)
	return tag.RowsAffected() == 1, err
}
