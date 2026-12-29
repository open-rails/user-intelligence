package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/internal/cursor"
)

// Record is one message on one channel, as the outbox keeps it. A sensitive
// one has no Address or content.
type Record struct {
	ID             string          `json:"id"`
	MessageID      string          `json:"message_id,omitempty"`
	UserID         string          `json:"user_id,omitempty"`
	ThreadID       string          `json:"thread_id,omitempty"`
	InReplyTo      string          `json:"in_reply_to,omitempty"`
	AuthorKind     string          `json:"author_kind,omitempty"`
	AuthorID       string          `json:"author_id,omitempty"`
	Channel        string          `json:"channel"`
	Category       string          `json:"category"`
	Classification string          `json:"classification"`
	Sensitive      bool            `json:"sensitive"`
	Address        string          `json:"address,omitempty"`
	Title          string          `json:"title,omitempty"`
	Body           string          `json:"body,omitempty"`
	Fields         []message.Field `json:"fields,omitempty"`
	Link           *message.Link   `json:"link,omitempty"`
	Locale         string          `json:"locale,omitempty"`
	// Status is queued, sending, sent, failed, suppressed, suppressed_holdout, aborted, held, or discarded.
	Status   string `json:"status"`
	Attempts int    `json:"attempts"`
	// Error is why the last attempt failed or was suppressed; empty after a send.
	Error      string     `json:"error,omitempty"`
	SentAt     *time.Time `json:"sent_at,omitempty"`
	OpenedAt   *time.Time `json:"opened_at,omitempty"`
	OpenCount  int        `json:"open_count"`
	ClickedAt  *time.Time `json:"clicked_at,omitempty"`
	ClickCount int        `json:"click_count"`
	CreatedAt  time.Time  `json:"created_at"`
}

// ListOptions select one user's records, newest first.
type ListOptions struct {
	UserID string
	// Before, when set, lists records created before it.
	Before time.Time
	// Limit is 1-100; 0 is 20.
	Limit int
}

// ListDeliveriesOptions filters Outbox.ListDeliveries (newest first: created_at DESC, id DESC).
type ListDeliveriesOptions struct {
	UserID   string
	Channel  string
	Category string
	Status   string
	Since    time.Time
	Before   time.Time
	// Limit is 1-100; 0 defaults to 20.
	Limit  int
	Cursor string
}

// DeliveryPage is one newest-first cursor-paginated page of outreach deliveries.
// Items is always non-nil; HasMore is true iff NextCursor is non-empty.
type DeliveryPage struct {
	Items      []Record `json:"items"`
	NextCursor string   `json:"next_cursor"`
	HasMore    bool     `json:"has_more"`
}

func validDeliveryStatus(st string) bool {
	switch st {
	case StatusQueued, StatusSending, StatusSent, StatusFailed, StatusSuppressed, StatusSuppressedHoldout, StatusAborted, StatusHeld, StatusDiscarded:
		return true
	default:
		return false
	}
}

func scanRecord(row pgx.Row) (Record, error) {
	var r Record
	var data []byte
	err := row.Scan(&r.ID, &r.MessageID, &r.UserID, &r.ThreadID, &r.InReplyTo, &r.AuthorKind, &r.AuthorID,
		&r.Channel, &r.Category, &r.Classification, &r.Sensitive, &r.Address, &data,
		&r.Status, &r.Attempts, &r.Error, &r.SentAt, &r.OpenedAt, &r.OpenCount, &r.ClickedAt, &r.ClickCount, &r.CreatedAt)
	if err == nil {
		r.CreatedAt = r.CreatedAt.UTC()
		if r.SentAt != nil {
			t := r.SentAt.UTC()
			r.SentAt = &t
		}
		if r.OpenedAt != nil {
			t := r.OpenedAt.UTC()
			r.OpenedAt = &t
		}
		if r.ClickedAt != nil {
			t := r.ClickedAt.UTC()
			r.ClickedAt = &t
		}
		if data != nil {
			var c content
			if err = json.Unmarshal(data, &c); err == nil {
				r.Title, r.Body, r.Fields, r.Link, r.Locale = c.Title, c.Body, c.Fields, c.Link, c.Locale
			}
		}
	}
	return r, err
}

// ListDeliveries returns a newest-first cursor-paginated page of delivery
// records in this outbox's scope using a composite (created_at, id) keyset cursor.
func (o *Outbox) ListDeliveries(ctx context.Context, opts ListDeliveriesOptions) (DeliveryPage, error) {
	page := DeliveryPage{Items: []Record{}}
	if !validScope(o.cfg.Scope) {
		return page, fmt.Errorf("%w: a scope is required", ErrInvalid)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = 20
	}
	if limit < 1 || limit > 100 {
		return page, fmt.Errorf("%w: limit must be 1-100", ErrInvalid)
	}
	uid := canonicalUserID(opts.UserID)
	ch := strings.TrimSpace(opts.Channel)
	if ch != "" && !ValidChannel(ch) {
		return page, fmt.Errorf("%w: channel must be email, sms, or discord_dm", ErrInvalid)
	}
	cat := strings.TrimSpace(opts.Category)
	if cat != "" && (len(cat) > 128 || strings.ContainsRune(cat, 0)) {
		return page, fmt.Errorf("%w: invalid category", ErrInvalid)
	}
	st := strings.TrimSpace(opts.Status)
	if st != "" && !validDeliveryStatus(st) {
		return page, fmt.Errorf("%w: invalid status %q", ErrInvalid, st)
	}
	var since, before time.Time
	if !opts.Since.IsZero() {
		since = opts.Since.UTC()
	}
	if !opts.Before.IsZero() {
		before = opts.Before.UTC()
	}
	if !since.IsZero() && !before.IsZero() && !since.Before(before) {
		return page, fmt.Errorf("%w: since must precede before", ErrInvalid)
	}

	filter := cursor.Fingerprint(uid, ch, cat, st, since, before)

	var cur *cursor.Keyset
	if rawCur := strings.TrimSpace(opts.Cursor); rawCur != "" {
		c, derr := cursor.Decode(rawCur, o.cfg.Scope, filter, 0, true)
		if derr != nil {
			return page, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		cur = &c
	}

	args := []any{o.cfg.Scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	if uid != "" {
		where += ` AND user_id=` + arg(uid)
	}
	if ch != "" {
		where += ` AND channel=` + arg(ch)
	}
	if cat != "" {
		where += ` AND category=` + arg(cat)
	}
	if st != "" {
		where += ` AND status=` + arg(st)
	}
	if !since.IsZero() {
		where += ` AND created_at>=` + arg(since)
	}
	if !before.IsZero() {
		where += ` AND created_at<` + arg(before)
	}
	if cur != nil {
		where += ` AND (created_at, id) < (` + arg(cur.At) + `::timestamptz, ` + arg(cur.ID) + `::uuid)`
	}

	rows, err := o.readPool.Query(ctx,
		`SELECT id::text,coalesce(message_id,''),coalesce(user_id,''),coalesce(thread_id::text,''),coalesce(in_reply_to,''),author_kind,coalesce(author_id,''),
channel,category,classification,sensitive,coalesce(address,''),content,
status,attempts,coalesce(error,''),sent_at,opened_at,open_count,clicked_at,click_count,created_at FROM `+o.table+`
WHERE `+where+` ORDER BY created_at DESC,id DESC LIMIT `+arg(limit+1),
		args...,
	)
	if err != nil {
		return page, fmt.Errorf("outbox: list deliveries: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (Record, error) {
		return scanRecord(row)
	})
	if err != nil {
		return page, fmt.Errorf("outbox: list deliveries scan: %w", err)
	}
	if len(items) > limit {
		items = items[:limit]
		last := items[limit-1]
		page.NextCursor = cursor.Encode(o.cfg.Scope, filter, last.CreatedAt, last.ID)
		page.HasMore = true
	}
	if items == nil {
		items = []Record{}
	}
	page.Items = items
	return page, nil
}

// List is a user's messages in this outbox's scope, newest first.
func (o *Outbox) List(ctx context.Context, opts ListOptions) ([]Record, error) {
	if strings.TrimSpace(opts.UserID) == "" {
		return nil, fmt.Errorf("%w: a user ID is required", ErrInvalid)
	}
	page, err := o.ListDeliveries(ctx, ListDeliveriesOptions{
		UserID: opts.UserID,
		Before: opts.Before,
		Limit:  opts.Limit,
	})
	if err != nil {
		return nil, err
	}
	return page.Items, nil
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

// EraseUserTx deletes a user's messages, suppression rows, and inbound reply
// rows in scope in the caller's transaction, queued ones included, so account
// erasure removes inbox, feedback, outbox, inbound replies, and suppression
// records atomically. Messages in the user's threads that name no user, such as
// mail from an address nobody recognized yet, go with them.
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
	if err := o.lockUser(ctx, tx, scope, uid); err != nil {
		return err
	}
	threads, err := o.hasThreads(ctx, tx)
	if err != nil {
		return err
	}
	var deletes []string
	if threads {
		// The unnamed rows first: the user's own say which threads are theirs.
		for _, table := range []string{o.table, o.inbound} {
			deletes = append(deletes, `DELETE FROM `+table+` WHERE scope=$1 AND user_id IS NULL AND thread_id IN (
	SELECT thread_id FROM `+o.table+` WHERE scope=$1 AND user_id=$2 AND thread_id IS NOT NULL
	UNION SELECT thread_id FROM `+o.inbound+` WHERE scope=$1 AND user_id=$2)`)
		}
		deletes = append(deletes, `DELETE FROM `+o.inbound+` WHERE scope=$1 AND user_id=$2`)
	}
	for _, sql := range append(deletes,
		`DELETE FROM `+o.table+` WHERE scope=$1 AND user_id=$2`,
		`DELETE FROM `+o.suppressions+` WHERE scope=$1 AND user_id=$2`) {
		if _, err := tx.Exec(ctx, sql, scope, uid); err != nil {
			return err
		}
	}
	return nil
}

// hasThreads reports whether the schema has run migration 0006. Erasure must
// work before it has: a host that turned sending off erases what an earlier
// release recorded without migrating, and a rollout erases while it migrates.
func (o *Outbox) hasThreads(ctx context.Context, tx pgx.Tx) (bool, error) {
	var exists bool
	if err := tx.QueryRow(ctx, `SELECT to_regclass($1) IS NOT NULL`, o.inbound).Scan(&exists); err != nil {
		return false, fmt.Errorf("outbox: look up inbound messages table: %w", err)
	}
	return exists, nil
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
	bareAddr := addr
	if parsed, perr := mail.ParseAddress(addr); perr == nil && parsed != nil && strings.TrimSpace(parsed.Address) != "" {
		bareAddr = strings.TrimSpace(parsed.Address)
	}
	lowerBare := strings.ToLower(bareAddr)
	addrSet := map[string]struct{}{}
	var addrs []string
	for _, cand := range []string{addr, strings.ToLower(addr), bareAddr, lowerBare} {
		if cand == "" {
			continue
		}
		if _, dup := addrSet[cand]; dup {
			continue
		}
		addrSet[cand] = struct{}{}
		addrs = append(addrs, cand)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+o.table+` WHERE scope=$1 AND address = ANY($2::text[])`, scope, addrs); err != nil {
		return err
	}
	threads, err := o.hasThreads(ctx, tx)
	if err != nil {
		return err
	}
	if threads {
		if _, err := tx.Exec(ctx,
			`DELETE FROM `+o.inbound+`
WHERE scope=$1
  AND lower(coalesce(btrim(substring(from_address FROM '<([^<>]+)>')), from_address)) = $2`,
			scope, lowerBare,
		); err != nil {
			return err
		}
	}
	hashes := make([][]byte, 0, 6)
	for _, ch := range []string{ChannelEmail, ChannelSMS, ChannelDiscordDM} {
		if h := HashDestination(scope, ch, bareAddr); len(h) == 32 {
			hashes = append(hashes, h)
		}
		if bareAddr != addr {
			if h := HashDestination(scope, ch, addr); len(h) == 32 {
				hashes = append(hashes, h)
			}
		}
	}
	if len(hashes) > 0 {
		if _, err := tx.Exec(ctx, `DELETE FROM `+o.suppressions+` WHERE scope=$1 AND destination_hash = ANY($2::bytea[])`, scope, hashes); err != nil {
			return err
		}
	}
	return nil
}
