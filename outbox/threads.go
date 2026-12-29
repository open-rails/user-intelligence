package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/internal/cursor"
)

type domainError struct {
	msg    string
	target error
}

func (e domainError) Error() string   { return e.msg }
func (e domainError) Is(t error) bool { return t == e.target }

// ErrThreadNotFound indicates no outbound or inbound messages exist for the
// requested thread ID in scope. Matches errors.Is(err, ErrNotFound).
var ErrThreadNotFound error = domainError{msg: "outbox: thread not found", target: ErrNotFound}

// Message directions, author kinds, sort orders, and category-dedupe reasons.
const (
	DirectionOutbound = "outbound"
	DirectionInbound  = "inbound"

	AuthorKindSystem = "system"
	AuthorKindHuman  = "human"
	AuthorKindLLM    = "llm"

	OrderDesc = "desc"
	OrderAsc  = "asc"

	// ReasonAlreadyNotifiedCategory is returned in DispatchResult.Reason when
	// OncePerCategory suppresses a duplicate send for (scope, user_id, category).
	ReasonAlreadyNotifiedCategory = "already_notified_category"

	// MaxCheckNotifiedCategoryBatchSize bounds userIDs passed to CheckNotifiedCategory.
	MaxCheckNotifiedCategoryBatchSize = 1000

	maxAuthorIDBytes = 255
)

var categoryRe = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)*$`)

// ValidCategory reports whether category is a valid outbox category identifier:
// 1-128 ASCII bytes of dot-separated lowercase alphanumeric/underscore/hyphen
// segments, each starting with a lowercase letter (for example
// "openrails.receipt", "security-notice-2026-01", or
// "billing-migration-2026").
func ValidCategory(category string) bool {
	return len(category) > 0 && len(category) <= 128 && categoryRe.MatchString(category)
}

// ValidAuthorKind reports whether kind is one of "system", "human", or "llm".
func ValidAuthorKind(kind string) bool {
	switch kind {
	case AuthorKindSystem, AuthorKindHuman, AuthorKindLLM:
		return true
	default:
		return false
	}
}

func validateOutboxMessage(m message.Message) error {
	if !ValidCategory(m.Category) {
		return fmt.Errorf("%w: invalid category %q", ErrInvalid, m.Category)
	}
	probe := m
	probe.Category = strings.ReplaceAll(m.Category, "-", "_")
	return probe.Validate()
}

// sendViaTransport hands m to sender. message.Message allows no hyphen in a
// category, so a message.Sender gets each as an underscore; only this
// package's own SMSSender and DiscordDMSender adapters get the category as it
// was recorded.
func sendViaTransport(ctx context.Context, sender message.Sender, m message.Message) error {
	switch sender.(type) {
	case *smsSenderAdapter, *discordDMSenderAdapter:
	default:
		m.Category = strings.ReplaceAll(m.Category, "-", "_")
	}
	return sender.Send(ctx, m)
}

func newUUIDv7() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

// inTx runs fn in a READ COMMITTED transaction, so each statement after an
// advisory lock sees what the lock's last holder committed.
func (o *Outbox) inTx(ctx context.Context, fn func(pgx.Tx) error) error {
	return pgx.BeginTxFunc(ctx, o.cfg.Pool, pgx.TxOptions{IsoLevel: pgx.ReadCommitted}, fn)
}

// lock takes a transaction-scoped advisory lock on what the parts name in this
// schema. Locks are taken in the order category, thread, user.
func (o *Outbox) lock(ctx context.Context, tx pgx.Tx, parts ...string) error {
	sum := sha256.Sum256([]byte("outbox\x00" + o.rawSchema + "\x00" + strings.Join(parts, "\x00")))
	if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1::bigint)`, int64(binary.BigEndian.Uint64(sum[:8]))); err != nil {
		return fmt.Errorf("outbox: lock %s: %w", parts[0], err)
	}
	return nil
}

func (o *Outbox) lockCategory(ctx context.Context, tx pgx.Tx, scope, userID, category string) error {
	return o.lock(ctx, tx, "category", scope, userID, category)
}

func (o *Outbox) lockUser(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	return o.lock(ctx, tx, "user", scope, userID)
}

// threadState is what a thread holds. Its owner is the one user its messages
// name, empty while none does.
type threadState struct {
	exists          bool
	owner, category string
}

func (o *Outbox) readThread(ctx context.Context, q queryRower, scope, threadID string) (threadState, error) {
	var st threadState
	err := q.QueryRow(ctx,
		`SELECT count(*)>0, coalesce(max(user_id),''),
	coalesce((array_agg(category ORDER BY source, at DESC) FILTER (WHERE category IS NOT NULL))[1],'')
FROM (
	SELECT user_id, category, 0 AS source, created_at AS at FROM `+o.table+` WHERE scope=$1 AND thread_id=$2::uuid
	UNION ALL
	SELECT user_id, category, 1, received_at FROM `+o.inbound+` WHERE scope=$1 AND thread_id=$2::uuid
) m`,
		scope, threadID,
	).Scan(&st.exists, &st.owner, &st.category)
	if err != nil {
		return threadState{}, fmt.Errorf("outbox: read thread: %w", err)
	}
	return st, nil
}

// lockThread serializes writers to one thread, and with its owner's erasure
// (or userID's, while the thread has no owner), and returns what it holds.
func (o *Outbox) lockThread(ctx context.Context, tx pgx.Tx, scope, threadID, userID string) (threadState, error) {
	if err := o.lock(ctx, tx, "thread", scope, threadID); err != nil {
		return threadState{}, err
	}
	st, err := o.readThread(ctx, tx, scope, threadID)
	if err != nil {
		return threadState{}, err
	}
	if st.owner != "" {
		userID = st.owner
	}
	if !st.exists || userID == "" {
		return st, nil
	}
	if err := o.lockUser(ctx, tx, scope, userID); err != nil {
		return threadState{}, err
	}
	return o.readThread(ctx, tx, scope, threadID)
}

// claimThread gives a thread's messages that name no user to its owner, so
// the owner's history and erasure cover them.
func (o *Outbox) claimThread(ctx context.Context, tx pgx.Tx, scope, threadID, userID string) error {
	for _, table := range []string{o.table, o.inbound} {
		if _, err := tx.Exec(ctx,
			`UPDATE `+table+` SET user_id=$3 WHERE scope=$1 AND thread_id=$2::uuid AND user_id IS NULL`,
			scope, threadID, userID,
		); err != nil {
			return fmt.Errorf("outbox: claim thread: %w", err)
		}
	}
	return nil
}

// CategoryReceipt summarizes a user's active or sent delivery for a category.
type CategoryReceipt struct {
	DeliveryID string     `json:"delivery_id"`
	ThreadID   string     `json:"thread_id,omitempty"`
	Channel    string     `json:"channel"`
	Status     string     `json:"status"`
	SentAt     *time.Time `json:"sent_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// CheckNotifiedCategory returns a map of canonical user IDs (from userIDs) that
// already have an active or sent outbox record (status IN queued, sending, sent,
// held) for (scope, category). Failed, aborted, suppressed, and discarded rows
// are excluded so retries remain eligible. Uses ReadPool when configured.
func (o *Outbox) CheckNotifiedCategory(ctx context.Context, scope, category string, userIDs []string) (map[string]CategoryReceipt, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return nil, err
	}
	category = strings.TrimSpace(category)
	if !ValidCategory(category) {
		return nil, fmt.Errorf("%w: invalid category %q", ErrInvalid, category)
	}
	if len(userIDs) == 0 || len(userIDs) > MaxCheckNotifiedCategoryBatchSize {
		return nil, fmt.Errorf("%w: user_ids must contain 1-%d entries", ErrInvalid, MaxCheckNotifiedCategoryBatchSize)
	}
	normUIDs := make([]string, 0, len(userIDs))
	seen := make(map[string]struct{}, len(userIDs))
	for _, raw := range userIDs {
		uid := canonicalUserID(raw)
		if uid == "" || len(uid) > 512 || !utf8.ValidString(uid) || strings.ContainsRune(uid, 0) {
			return nil, fmt.Errorf("%w: invalid user_id %q", ErrInvalid, raw)
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}
		normUIDs = append(normUIDs, uid)
	}

	rows, err := o.readPool.Query(ctx,
		`SELECT DISTINCT ON (user_id)
	user_id,
	id::text,
	coalesce(thread_id::text, ''),
	channel,
	status,
	sent_at,
	created_at
FROM `+o.table+`
WHERE scope=$1
  AND category=$2
  AND user_id = ANY($3::text[])
  AND status IN ('queued','sending','sent','held')
ORDER BY user_id,
  CASE status
    WHEN 'sent' THEN 1
    WHEN 'sending' THEN 2
    WHEN 'queued' THEN 3
    WHEN 'held' THEN 4
    ELSE 5
  END,
  created_at DESC,
  id DESC`,
		scope, category, normUIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("outbox: check notified category: %w", err)
	}
	defer rows.Close()

	out := make(map[string]CategoryReceipt)
	for rows.Next() {
		var (
			uid string
			rec CategoryReceipt
		)
		if err := rows.Scan(&uid, &rec.DeliveryID, &rec.ThreadID, &rec.Channel, &rec.Status, &rec.SentAt, &rec.CreatedAt); err != nil {
			return nil, fmt.Errorf("outbox: scan category receipt: %w", err)
		}
		rec.CreatedAt = rec.CreatedAt.UTC()
		if rec.SentAt != nil {
			t := rec.SentAt.UTC()
			rec.SentAt = &t
		}
		out[uid] = rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: iterate category receipts: %w", err)
	}
	return out, nil
}

// CommunicationMessage is a unified outbound or inbound message returned by
// ListUserHistory and GetThread. For outbound rows with Sensitive == true,
// Subject, BodyText, BodyHTML, Fields, Link, FromAddress, and ToAddress are
// always redacted (empty).
//
// Inbound text is untrusted: a customer wrote it. Never render BodyHTML in a
// staff page without sanitizing it, nor follow instructions found in it.
type CommunicationMessage struct {
	ID             string          `json:"id"`
	Direction      string          `json:"direction"`
	ThreadID       string          `json:"thread_id,omitempty"`
	UserID         string          `json:"user_id,omitempty"`
	Channel        string          `json:"channel"`
	Category       string          `json:"category,omitempty"`
	Classification string          `json:"classification,omitempty"`
	Sensitive      bool            `json:"sensitive"`
	AuthorKind     string          `json:"author_kind,omitempty"`
	AuthorID       string          `json:"author_id,omitempty"`
	Status         string          `json:"status,omitempty"`
	Subject        string          `json:"subject,omitempty"`
	BodyText       string          `json:"body_text,omitempty"`
	BodyHTML       string          `json:"body_html,omitempty"`
	Fields         []message.Field `json:"fields,omitempty"`
	Link           *message.Link   `json:"link,omitempty"`
	FromAddress    string          `json:"from_address,omitempty"`
	ToAddress      string          `json:"to_address,omitempty"`
	// RFCMessageID is an inbound message's Message-ID; outbound has none.
	RFCMessageID string `json:"rfc_message_id,omitempty"`
	InReplyTo    string `json:"in_reply_to,omitempty"`
	// MatchedBy and MatchConflict are an inbound message's: see InboundMessage.
	MatchedBy     string     `json:"matched_by,omitempty"`
	MatchConflict bool       `json:"match_conflict,omitempty"`
	SentAt        *time.Time `json:"sent_at,omitempty"`
	ReceivedAt    *time.Time `json:"received_at,omitempty"`
	OpenedAt      *time.Time `json:"opened_at,omitempty"`
	ClickedAt     *time.Time `json:"clicked_at,omitempty"`
	CreatedAt     time.Time  `json:"created_at"`
}

// ListUserHistoryOptions filters Outbox.ListUserHistory.
type ListUserHistoryOptions struct {
	// Scope optionally overrides the Outbox's configured Scope.
	Scope     string
	UserID    string
	ThreadID  string
	Category  string
	Channel   string
	Direction string // "", "outbound", or "inbound"
	Since     time.Time
	Before    time.Time
	// Limit is 1-100; 0 defaults to 20.
	Limit  int
	Cursor string
	// Order is "desc" (default, newest first) or "asc" (oldest first).
	Order string
}

// UserHistoryPage is one cursor-paginated page of unified outbound and inbound
// communication history for a user.
type UserHistoryPage struct {
	Items      []CommunicationMessage `json:"items"`
	NextCursor string                 `json:"next_cursor"`
	HasMore    bool                   `json:"has_more"`
}

// GetThreadOptions selects one page of a thread.
type GetThreadOptions struct {
	// Scope optionally overrides the Outbox's configured Scope.
	Scope    string
	ThreadID string
	// Limit is 1-100; 0 defaults to 20.
	Limit  int
	Cursor string
	// Order is "asc" (default, oldest first) or "desc" (newest first).
	Order string
}

// Thread is one page of a bidirectional conversation chain combining outbound
// outbox deliveries and inbound replies sharing ThreadID.
type Thread struct {
	ThreadID   string                 `json:"thread_id"`
	UserID     string                 `json:"user_id,omitempty"`
	Category   string                 `json:"category,omitempty"`
	Messages   []CommunicationMessage `json:"messages"`
	NextCursor string                 `json:"next_cursor"`
	HasMore    bool                   `json:"has_more"`
}

type scannedCommRow struct {
	msg    CommunicationMessage
	sortAt time.Time
}

func scanCommunicationRow(row pgx.Row) (scannedCommRow, error) {
	var (
		out     scannedCommRow
		outAddr string
		rawJSON []byte
		inbFrom string
		inbTo   string
		inbSubj string
		inbText string
		inbHTML string
		m       = &out.msg
	)
	err := row.Scan(
		&m.Direction,
		&m.ID,
		&m.ThreadID,
		&m.UserID,
		&m.Channel,
		&m.Category,
		&m.Classification,
		&m.Sensitive,
		&m.AuthorKind,
		&m.AuthorID,
		&m.Status,
		&outAddr,
		&rawJSON,
		&inbFrom,
		&inbTo,
		&inbSubj,
		&inbText,
		&inbHTML,
		&m.RFCMessageID,
		&m.InReplyTo,
		&m.MatchedBy,
		&m.MatchConflict,
		&m.SentAt,
		&m.ReceivedAt,
		&m.OpenedAt,
		&m.ClickedAt,
		&m.CreatedAt,
		&out.sortAt,
	)
	if err != nil {
		return scannedCommRow{}, err
	}
	m.CreatedAt = m.CreatedAt.UTC()
	out.sortAt = out.sortAt.UTC()
	if m.SentAt != nil {
		t := m.SentAt.UTC()
		m.SentAt = &t
	}
	if m.ReceivedAt != nil {
		t := m.ReceivedAt.UTC()
		m.ReceivedAt = &t
	}
	if m.OpenedAt != nil {
		t := m.OpenedAt.UTC()
		m.OpenedAt = &t
	}
	if m.ClickedAt != nil {
		t := m.ClickedAt.UTC()
		m.ClickedAt = &t
	}
	if m.Direction == DirectionOutbound {
		if !m.Sensitive {
			m.ToAddress = outAddr
			if len(rawJSON) > 0 {
				var c content
				if uerr := json.Unmarshal(rawJSON, &c); uerr == nil {
					m.Subject = c.Title
					m.BodyText = c.Body
					m.Fields = c.Fields
					m.Link = c.Link
					if c.From != nil {
						m.FromAddress = c.From.Email
					}
				}
			}
		} else {
			// Defense-in-depth: never expose sensitive content or addresses.
			m.Subject = ""
			m.BodyText = ""
			m.BodyHTML = ""
			m.Fields = nil
			m.Link = nil
			m.FromAddress = ""
			m.ToAddress = ""
		}
	} else {
		m.FromAddress = inbFrom
		m.ToAddress = inbTo
		m.Subject = inbSubj
		m.BodyText = inbText
		m.BodyHTML = inbHTML
	}
	return out, nil
}

const commOutboundSelectPrefix = `SELECT
	'outbound'::text AS direction,
	id,
	coalesce(thread_id::text, '') AS thread_id,
	coalesce(user_id, '') AS user_id,
	channel,
	category,
	classification,
	sensitive,
	author_kind,
	coalesce(author_id, '') AS author_id,
	status,
	CASE WHEN sensitive THEN '' ELSE coalesce(address, '') END AS out_address,
	CASE WHEN sensitive THEN NULL ELSE content END AS out_content,
	''::text AS inb_from,
	''::text AS inb_to,
	''::text AS inb_subject,
	''::text AS inb_body_text,
	''::text AS inb_body_html,
	''::text AS rfc_message_id,
	coalesce(in_reply_to, '') AS in_reply_to,
	''::text AS matched_by,
	false AS match_conflict,
	sent_at,
	NULL::timestamptz AS received_at,
	opened_at,
	clicked_at,
	created_at,
	created_at AS sort_at
FROM `

const commInboundSelectPrefix = `SELECT
	'inbound'::text AS direction,
	id,
	coalesce(thread_id::text, '') AS thread_id,
	coalesce(user_id, '') AS user_id,
	'email'::text AS channel,
	coalesce(category, '') AS category,
	''::text AS classification,
	false AS sensitive,
	''::text AS author_kind,
	''::text AS author_id,
	'received'::text AS status,
	''::text AS out_address,
	NULL::jsonb AS out_content,
	coalesce(from_address, '') AS inb_from,
	coalesce(to_address, '') AS inb_to,
	coalesce(subject, '') AS inb_subject,
	coalesce(body_text, '') AS inb_body_text,
	coalesce(body_html, '') AS inb_body_html,
	coalesce(rfc_message_id, '') AS rfc_message_id,
	coalesce(in_reply_to, '') AS in_reply_to,
	matched_by,
	match_conflict,
	NULL::timestamptz AS sent_at,
	received_at,
	NULL::timestamptz AS opened_at,
	NULL::timestamptz AS clicked_at,
	created_at,
	received_at AS sort_at
FROM `

const commOuterSelectCols = `direction, id::text, thread_id, user_id, channel, category, classification, sensitive,
author_kind, author_id, status, out_address, out_content, inb_from, inb_to, inb_subject, inb_body_text, inb_body_html,
rfc_message_id, in_reply_to, matched_by, match_conflict, sent_at, received_at, opened_at, clicked_at, created_at, sort_at`

// messageQuery selects a page of merged outbound and inbound messages, by
// user, thread or both.
type messageQuery struct {
	kind, scope                                    string
	userID, threadID, category, channel, direction string
	since, before                                  time.Time
	limit                                          int
	cursor, order                                  string
}

func parseThreadID(raw string) (string, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return "", nil
	}
	parsed, err := uuid.Parse(raw)
	if err != nil {
		return "", fmt.Errorf("%w: invalid thread_id %q", ErrInvalid, raw)
	}
	return parsed.String(), nil
}

func (o *Outbox) listMessages(ctx context.Context, q messageQuery) (items []CommunicationMessage, next string, err error) {
	items = []CommunicationMessage{}
	if q.order != OrderDesc && q.order != OrderAsc {
		return items, "", fmt.Errorf("%w: order must be desc or asc", ErrInvalid)
	}
	if q.limit == 0 {
		q.limit = 20
	}
	if q.limit < 1 || q.limit > 100 {
		return items, "", fmt.Errorf("%w: limit must be 1-100", ErrInvalid)
	}
	filter := cursor.Fingerprint(q.kind, q.userID, q.threadID, q.category, q.channel, q.direction, q.order, q.since, q.before)
	var cur *cursor.Keyset
	if raw := strings.TrimSpace(q.cursor); raw != "" {
		c, derr := cursor.Decode(raw, q.scope, filter, 0, true)
		if derr != nil {
			return items, "", fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		cur = &c
	}

	args := []any{q.scope}
	where := `scope=$1`
	cond := func(expr string, vals ...any) string {
		for _, v := range vals {
			args = append(args, v)
			expr = strings.Replace(expr, "?", "$"+strconv.Itoa(len(args)), 1)
		}
		return expr
	}
	if q.userID != "" {
		where += cond(` AND user_id=?`, q.userID)
	}
	if q.threadID != "" {
		where += cond(` AND thread_id=?::uuid`, q.threadID)
	}
	if q.category != "" {
		where += cond(` AND category=?`, q.category)
	}
	// {at} is each table's own order column; each arm is a whole page of it.
	if !q.since.IsZero() {
		where += cond(` AND {at}>=?`, q.since)
	}
	if !q.before.IsZero() {
		where += cond(` AND {at}<?`, q.before)
	}
	op, dir := "<", "DESC"
	if q.order == OrderAsc {
		op, dir = ">", "ASC"
	}
	if cur != nil {
		where += cond(` AND ({at}, id) `+op+` (?::timestamptz, ?::uuid)`, cur.At, cur.ID)
	}
	tail := ` ORDER BY {at} ` + dir + `, id ` + dir + ` LIMIT ` + strconv.Itoa(q.limit+1)
	arm := func(prefix, table, at, extra string) string {
		return `(` + prefix + table + ` WHERE ` + strings.ReplaceAll(where+extra+tail, "{at}", at) + `)`
	}
	var arms []string
	if q.direction != DirectionInbound {
		var extra string
		if q.channel != "" {
			extra = cond(` AND channel=?`, q.channel)
		}
		arms = append(arms, arm(commOutboundSelectPrefix, o.table, "created_at", extra))
	}
	if q.direction != DirectionOutbound && (q.channel == "" || q.channel == ChannelEmail) {
		arms = append(arms, arm(commInboundSelectPrefix, o.inbound, "received_at", ""))
	}
	if len(arms) == 0 {
		return items, "", nil
	}

	rows, err := o.readPool.Query(ctx, `SELECT `+commOuterSelectCols+` FROM (`+strings.Join(arms, ` UNION ALL `)+`) AS combined
ORDER BY sort_at `+dir+`, id `+dir+` LIMIT `+strconv.Itoa(q.limit+1), args...)
	if err != nil {
		return items, "", fmt.Errorf("outbox: list messages: %w", err)
	}
	scanned, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (scannedCommRow, error) {
		return scanCommunicationRow(row)
	})
	if err != nil {
		return items, "", fmt.Errorf("outbox: scan messages: %w", err)
	}
	if len(scanned) > q.limit {
		scanned = scanned[:q.limit]
		last := scanned[q.limit-1]
		next = cursor.Encode(q.scope, filter, last.sortAt, last.msg.ID)
	}
	for _, s := range scanned {
		items = append(items, s.msg)
	}
	return items, next, nil
}

// ListUserHistory returns a cursor-paginated unified page of outbound deliveries
// and inbound customer replies for one user in scope. Sensitive outbound rows
// never expose subject, body, fields, link, or addresses. Uses ReadPool when configured.
func (o *Outbox) ListUserHistory(ctx context.Context, opts ListUserHistoryOptions) (UserHistoryPage, error) {
	page := UserHistoryPage{Items: []CommunicationMessage{}}
	scope, err := o.resolveScope(opts.Scope)
	if err != nil {
		return page, err
	}
	uid := canonicalUserID(opts.UserID)
	if uid == "" || len(uid) > 512 || !utf8.ValidString(uid) || strings.ContainsRune(uid, 0) {
		return page, fmt.Errorf("%w: user_id is required", ErrInvalid)
	}
	tid, err := parseThreadID(opts.ThreadID)
	if err != nil {
		return page, err
	}
	cat := strings.TrimSpace(opts.Category)
	if cat != "" && (len(cat) > 128 || !utf8.ValidString(cat) || strings.ContainsRune(cat, 0)) {
		return page, fmt.Errorf("%w: invalid category", ErrInvalid)
	}
	ch := strings.ToLower(strings.TrimSpace(opts.Channel))
	if ch != "" && !ValidChannel(ch) {
		return page, fmt.Errorf("%w: channel must be email, sms, or discord_dm", ErrInvalid)
	}
	dir := strings.ToLower(strings.TrimSpace(opts.Direction))
	if dir != "" && dir != DirectionOutbound && dir != DirectionInbound {
		return page, fmt.Errorf("%w: direction must be outbound or inbound", ErrInvalid)
	}
	q := messageQuery{kind: "user_history", scope: scope, userID: uid, threadID: tid, category: cat, channel: ch, direction: dir,
		limit: opts.Limit, cursor: opts.Cursor, order: orderOr(opts.Order, OrderDesc)}
	if !opts.Since.IsZero() {
		q.since = opts.Since.UTC()
	}
	if !opts.Before.IsZero() {
		q.before = opts.Before.UTC()
	}
	if !q.since.IsZero() && !q.before.IsZero() && !q.since.Before(q.before) {
		return page, fmt.Errorf("%w: since must precede before", ErrInvalid)
	}
	page.Items, page.NextCursor, err = o.listMessages(ctx, q)
	page.HasMore = page.NextCursor != ""
	return page, err
}

func orderOr(raw, def string) string {
	if v := strings.ToLower(strings.TrimSpace(raw)); v != "" {
		return v
	}
	return def
}

// GetThread returns a cursor-paginated page of one bidirectional email thread,
// oldest first by default, combining outbound outbox rows and inbound customer
// replies sharing (scope, ThreadID). Returns ErrThreadNotFound when the thread
// has no messages in scope. Sensitive outbound rows never expose subject, body,
// fields, link, or addresses. Uses ReadPool when configured.
func (o *Outbox) GetThread(ctx context.Context, opts GetThreadOptions) (Thread, error) {
	scope, err := o.resolveScope(opts.Scope)
	if err != nil {
		return Thread{}, err
	}
	tid, err := parseThreadID(opts.ThreadID)
	if err != nil {
		return Thread{}, err
	}
	if tid == "" {
		return Thread{}, fmt.Errorf("%w: thread_id is required", ErrInvalid)
	}
	th := Thread{ThreadID: tid}
	th.Messages, th.NextCursor, err = o.listMessages(ctx, messageQuery{kind: "thread", scope: scope, threadID: tid,
		limit: opts.Limit, cursor: opts.Cursor, order: orderOr(opts.Order, OrderAsc)})
	if err != nil {
		return Thread{}, err
	}
	th.HasMore = th.NextCursor != ""
	if len(th.Messages) == 0 {
		return Thread{}, fmt.Errorf("%w: %s", ErrThreadNotFound, tid)
	}
	for _, m := range th.Messages {
		if th.UserID == "" {
			th.UserID = m.UserID
		}
		if th.Category == "" {
			th.Category = m.Category
		}
	}
	return th, nil
}
