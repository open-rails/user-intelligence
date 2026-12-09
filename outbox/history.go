package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
)

// Record is one message on one channel, as the outbox keeps it. A sensitive
// one has no Address or content.
type Record struct {
	ID             string
	MessageID      string
	UserID         string
	Channel        string
	Category       string
	Classification string
	Sensitive      bool
	Address        string
	Title          string
	Body           string
	Fields         []message.Field
	Link           *message.Link
	Locale         string
	// Status is queued, sending, sent, failed, suppressed, suppressed_holdout, or aborted.
	Status   string
	Attempts int
	// Error is why the last attempt failed or was suppressed; empty after a send.
	Error      string
	SentAt     *time.Time
	OpenedAt   *time.Time
	OpenCount  int
	ClickedAt  *time.Time
	ClickCount int
	CreatedAt  time.Time
}

// ListOptions select one user's records, newest first.
type ListOptions struct {
	UserID string
	// Before, when set, lists records created before it.
	Before time.Time
	// Limit is 1-100; 0 is 20.
	Limit int
}

// List is a user's messages in this outbox's scope, newest first.
func (o *Outbox) List(ctx context.Context, opts ListOptions) ([]Record, error) {
	if o.cfg.Scope == "" {
		return nil, errors.New("outbox: a scope is required")
	}
	if strings.TrimSpace(opts.UserID) == "" {
		return nil, errors.New("outbox: a user ID is required")
	}
	if opts.Limit == 0 {
		opts.Limit = 20
	}
	if opts.Limit < 1 || opts.Limit > 100 {
		return nil, errors.New("outbox: limit is 1-100")
	}
	var before *time.Time
	if !opts.Before.IsZero() {
		before = &opts.Before
	}
	rows, err := o.cfg.Pool.Query(ctx, `SELECT id::text,coalesce(message_id,''),user_id,channel,category,classification,sensitive,coalesce(address,''),content,
status,attempts,coalesce(error,''),sent_at,opened_at,open_count,clicked_at,click_count,created_at FROM `+o.table+`
WHERE scope=$1 AND user_id=$2 AND ($3::timestamptz IS NULL OR created_at<$3) ORDER BY created_at DESC,id DESC LIMIT $4`,
		o.cfg.Scope, canonicalUserID(opts.UserID), before, opts.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Record, error) {
		var r Record
		var data []byte
		err := row.Scan(&r.ID, &r.MessageID, &r.UserID, &r.Channel, &r.Category, &r.Classification, &r.Sensitive, &r.Address, &data,
			&r.Status, &r.Attempts, &r.Error, &r.SentAt, &r.OpenedAt, &r.OpenCount, &r.ClickedAt, &r.ClickCount, &r.CreatedAt)
		if err == nil && data != nil {
			var c content
			if err = json.Unmarshal(data, &c); err == nil {
				r.Title, r.Body, r.Fields, r.Link, r.Locale = c.Title, c.Body, c.Fields, c.Link, c.Locale
			}
		}
		return r, err
	})
}

// EraseUser deletes a user's messages and suppression rows in this outbox's
// scope, queued ones included, in a single transaction. Call it in the host's
// account erasure.
func (o *Outbox) EraseUser(ctx context.Context, userID string) error {
	if o.cfg.Scope == "" {
		return errors.New("outbox: a scope is required")
	}
	return pgx.BeginFunc(ctx, o.cfg.Pool, func(tx pgx.Tx) error {
		return o.EraseUserTx(ctx, tx, o.cfg.Scope, userID)
	})
}

// EraseUserTx deletes a user's messages and suppression rows in scope in the
// caller's transaction, queued ones included, so account erasure removes inbox,
// feedback, outbox, and suppression records atomically.
func (o *Outbox) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	if tx == nil {
		return errors.New("outbox: a transaction is required")
	}
	if !validScope(scope) {
		return errors.New("outbox: a scope is required")
	}
	uid := canonicalUserID(userID)
	if uid == "" {
		return errors.New("outbox: a user ID is required")
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+o.table+` WHERE scope=$1 AND user_id=$2`, scope, uid); err != nil {
		return err
	}
	_, err := tx.Exec(ctx, `DELETE FROM `+o.suppressions+` WHERE scope=$1 AND user_id=$2`, scope, uid)
	return err
}

// EraseAddress deletes the messages and hashed suppression rows addressed to
// address in this outbox's scope, such as those sent before the person had an
// account, in a single transaction.
func (o *Outbox) EraseAddress(ctx context.Context, address string) error {
	if o.cfg.Scope == "" {
		return errors.New("outbox: a scope is required")
	}
	return pgx.BeginFunc(ctx, o.cfg.Pool, func(tx pgx.Tx) error {
		return o.EraseAddressTx(ctx, tx, o.cfg.Scope, address)
	})
}

// EraseAddressTx deletes the messages and hashed suppression rows addressed to
// address in scope in the caller's transaction, such as address-only rows sent
// before the person had an account.
func (o *Outbox) EraseAddressTx(ctx context.Context, tx pgx.Tx, scope, address string) error {
	if tx == nil {
		return errors.New("outbox: a transaction is required")
	}
	if !validScope(scope) {
		return errors.New("outbox: a scope is required")
	}
	addr := strings.TrimSpace(address)
	if addr == "" {
		return errors.New("outbox: an address is required")
	}
	addrs := []string{addr}
	if lower := strings.ToLower(addr); lower != addr {
		addrs = append(addrs, lower)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+o.table+` WHERE scope=$1 AND address = ANY($2::text[])`, scope, addrs); err != nil {
		return err
	}
	hashes := make([][]byte, 0, 3)
	for _, ch := range []string{ChannelEmail, ChannelSMS, ChannelDiscordDM} {
		if h := HashDestination(scope, ch, addr); len(h) == 32 {
			hashes = append(hashes, h)
		}
	}
	if len(hashes) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM `+o.suppressions+` WHERE scope=$1 AND destination_hash = ANY($2::bytea[])`, scope, hashes); err != nil {
			return err
		}
	}
	return nil
}
