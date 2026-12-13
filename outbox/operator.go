package outbox

import (
	"context"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
)

// MaxOperatorBatchSize bounds explicit ID lists passed to Release and Discard.
const MaxOperatorBatchSize = 500

// ReleaseFilter optionally narrows Outbox.ReleaseAll within a scope.
type ReleaseFilter struct {
	Channel  string    `json:"channel,omitempty"`
	Category string    `json:"category,omitempty"`
	UserID   string    `json:"user_id,omitempty"`
	Since    time.Time `json:"since,omitempty"`
	Before   time.Time `json:"before,omitempty"`
	// Limit optionally caps how many held rows are released (oldest first).
	// Zero releases every matching held row in the scope.
	Limit int `json:"limit,omitempty"`
}

func (o *Outbox) resolveScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		scope = o.cfg.Scope
	}
	if !validScope(scope) {
		return "", fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	return scope, nil
}

func normalizeDeliveryIDs(ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, fmt.Errorf("%w: ids must be non-empty", ErrInvalid)
	}
	if len(ids) > MaxOperatorBatchSize {
		return nil, fmt.Errorf("%w: at most %d ids are allowed", ErrInvalid, MaxOperatorBatchSize)
	}
	out := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		parsed, err := uuid.Parse(id)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid delivery id %q", ErrInvalid, raw)
		}
		canon := parsed.String()
		if _, dup := seen[canon]; dup {
			continue
		}
		seen[canon] = struct{}{}
		out = append(out, canon)
	}
	return out, nil
}

// Release atomically transitions matching held rows in scope to status='queued'
// with due_at=now and wakes the worker. Rows not in status='held' or outside
// scope are left untouched.
func (o *Outbox) Release(ctx context.Context, scope string, ids []string) (int64, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return 0, err
	}
	normIDs, err := normalizeDeliveryIDs(ids)
	if err != nil {
		return 0, err
	}
	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	tag, err := o.cfg.Pool.Exec(ctx,
		`UPDATE `+o.table+`
SET status='queued',due_at=$1,updated_at=$1
WHERE scope=$2 AND id = ANY($3::uuid[]) AND status='held' AND NOT sensitive`,
		now, scope, normIDs,
	)
	if err != nil {
		return 0, fmt.Errorf("outbox: release deliveries: %w", err)
	}
	if tag.RowsAffected() > 0 {
		o.poke()
	}
	return tag.RowsAffected(), nil
}

// ReleaseAll atomically transitions held rows matching filter in scope to
// status='queued' with due_at=now and wakes the worker.
func (o *Outbox) ReleaseAll(ctx context.Context, scope string, filter ReleaseFilter) (int64, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return 0, err
	}
	ch := strings.TrimSpace(filter.Channel)
	if ch != "" && !ValidChannel(ch) {
		return 0, fmt.Errorf("%w: channel must be email, sms, or discord_dm", ErrInvalid)
	}
	cat := strings.TrimSpace(filter.Category)
	if cat != "" && (len(cat) > 128 || strings.ContainsRune(cat, 0)) {
		return 0, fmt.Errorf("%w: invalid category", ErrInvalid)
	}
	uid := canonicalUserID(filter.UserID)
	var since, before time.Time
	if !filter.Since.IsZero() {
		since = filter.Since.UTC()
	}
	if !filter.Before.IsZero() {
		before = filter.Before.UTC()
	}
	if !since.IsZero() && !before.IsZero() && !since.Before(before) {
		return 0, fmt.Errorf("%w: since must precede before", ErrInvalid)
	}
	if filter.Limit < 0 {
		return 0, fmt.Errorf("%w: limit must be >= 0", ErrInvalid)
	}

	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	args := []any{now, scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$2 AND status='held' AND NOT sensitive`
	if ch != "" {
		where += ` AND channel=` + arg(ch)
	}
	if cat != "" {
		where += ` AND category=` + arg(cat)
	}
	if uid != "" {
		where += ` AND user_id=` + arg(uid)
	}
	if !since.IsZero() {
		where += ` AND created_at>=` + arg(since)
	}
	if !before.IsZero() {
		where += ` AND created_at<` + arg(before)
	}

	var query string
	if filter.Limit > 0 {
		query = `UPDATE ` + o.table + `
SET status='queued',due_at=$1,updated_at=$1
WHERE (scope,id) IN (
	SELECT scope,id FROM ` + o.table + `
	WHERE ` + where + `
	ORDER BY created_at ASC,id ASC
	LIMIT ` + arg(filter.Limit) + `
	FOR UPDATE SKIP LOCKED
)`
	} else {
		query = `UPDATE ` + o.table + `
SET status='queued',due_at=$1,updated_at=$1
WHERE ` + where
	}

	tag, err := o.cfg.Pool.Exec(ctx, query, args...)
	if err != nil {
		return 0, fmt.Errorf("outbox: release all deliveries: %w", err)
	}
	if tag.RowsAffected() > 0 {
		o.poke()
	}
	return tag.RowsAffected(), nil
}

// Discard atomically transitions matching held or queued rows in scope to
// status='discarded' with due_at=NULL and error=reason. Already sending or
// terminal rows are left untouched.
func (o *Outbox) Discard(ctx context.Context, scope string, ids []string, reason string) (int64, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return 0, err
	}
	normIDs, err := normalizeDeliveryIDs(ids)
	if err != nil {
		return 0, err
	}
	var errPtr *string
	if strings.TrimSpace(reason) != "" {
		s := boundedText(reason)
		errPtr = &s
	}
	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	tag, err := o.cfg.Pool.Exec(ctx,
		`UPDATE `+o.table+`
SET status='discarded',due_at=NULL,error=$1,updated_at=$2
WHERE scope=$3 AND id = ANY($4::uuid[]) AND status IN ('held','queued')`,
		errPtr, now, scope, normIDs,
	)
	if err != nil {
		return 0, fmt.Errorf("outbox: discard deliveries: %w", err)
	}
	return tag.RowsAffected(), nil
}
