package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync/atomic"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/notify"
)

// Config binds a store to one tenant scope in a migrated schema.
type Config struct {
	Schema, Scope string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
	// AppID, when set, is the trusted presentation boundary: reads and writes
	// see tenant-wide items and this app's only.
	AppID string
	// Directory reports recipients' account state when a batch is applied. Nil
	// treats every recipient as active; erasure is always enforced.
	Directory notify.Directory
	// QuietUpdates keeps a notice's read state when a newer publication
	// replaces its content. By default the update marks it unread again, in
	// case its recipient missed the change. Neither makes a new notification.
	QuietUpdates bool
	// Prepare, when set, runs with the validated, bound mutations before
	// Apply begins its transaction (or before ApplyTx takes its row locks).
	// Its returned context is passed to the applying transaction and Changed,
	// so external reads such as Contacts happen without holding row locks.
	// Its error refuses the batch.
	Prepare func(ctx context.Context, mutations []notify.Mutation) (context.Context, error)
	// Changed, when set, runs in the applying transaction after each batch
	// that showed or withdrew a notice, such as to send it. Its error refuses
	// the batch.
	Changed func(ctx context.Context, tx pgx.Tx, changes []Change) error
	// AlertOnSeverity identifies a publication that can alert once during an
	// active cycle, including on an update. It runs under the recipient lock.
	AlertOnSeverity func(origin notify.OriginScope, kind, severity string) bool
	// OnMarketingTx, when set, runs inside SetMarketing / SetMarketingTx in
	// the same transaction after marketing consent is updated.
	OnMarketingTx func(ctx context.Context, tx pgx.Tx, userID string, optedIn bool) error
}

// Change is a notice a batch showed anew, withdrew, or updated to its first
// severity that alerts in this cycle.
type Change struct {
	// Item is the notice as stored: its ID, recipient, origin, kind, data and
	// ProducerSequence. A withdrawal carries the identity alone.
	Item notify.Item
	// Withdrawn is a shown notice the batch withdrew. Otherwise the batch
	// showed the notice or updated it to its first alerting severity.
	Withdrawn bool
	// Marketing is whether the recipient opted in to marketing
	// (Store.SetMarketing), read under the batch's lock.
	Marketing bool
	// DiscordUserID is the recipient's linked Discord user snowflake
	// (Store.SetDiscordUserID), read under the batch's lock.
	DiscordUserID string
}

// Store retains notices and actionable items. Scope and recipients are data
// isolation boundaries; authorization remains with the host.
type Store struct {
	pool                           *pgxpool.Pool
	readPool                       *pgxpool.Pool
	schemaName                     string
	scope, appID                   string
	directory                      notify.Directory
	quietUpdates                   bool
	prepare                        func(context.Context, []notify.Mutation) (context.Context, error)
	changed                        func(context.Context, pgx.Tx, []Change) error
	alertOnSeverity                func(notify.OriginScope, string, string) bool
	onMarketingTx                  func(context.Context, pgx.Tx, string, bool) error
	table, recipients, appErasures string
	hasDiscord                     atomic.Bool
}

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	name, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	if pool == nil || !validName(cfg.Scope) || cfg.AppID != "" && !validName(cfg.AppID) {
		return nil, fmt.Errorf("%w: pool and scope required", hnotify.ErrInvalid)
	}
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = pool
	}
	return &Store{pool: pool, readPool: readPool, schemaName: cfg.Schema, scope: cfg.Scope, appID: cfg.AppID, directory: cfg.Directory, quietUpdates: cfg.QuietUpdates, prepare: cfg.Prepare, changed: cfg.Changed, alertOnSeverity: cfg.AlertOnSeverity, onMarketingTx: cfg.OnMarketingTx,
		table: name + `.notifications`, recipients: name + `.notification_recipients`, appErasures: name + `.notification_app_erasures`}, nil
}

func validName(v string) bool {
	return strings.TrimSpace(v) != "" && len(v) <= 512 && !strings.ContainsRune(v, 0)
}

const columns = `id,audience,recipient,source,source_scope,source_id,kind,data,created_at,read_at,status,severity,resolved_at,updated_at,revision,action_requested,source_subject,dismissed_at,visibility,app_id,producer_revision,withdrawn`

func scan(row pgx.Row) (notify.Item, error) {
	var n notify.Item
	err := row.Scan(&n.ID, &n.Recipient.Audience, &n.Recipient.ID, &n.Origin.System, &n.Origin.Scope, &n.Origin.ID, &n.Kind, &n.Data, &n.CreatedAt, &n.ReadAt, &n.Status, &n.Severity, &n.ResolvedAt, &n.UpdatedAt, &n.Revision, &n.ActionRequested, &n.Origin.Subject, &n.DismissedAt, &n.Visibility, &n.AppID, &n.ProducerSequence, &n.Withdrawn)
	if errors.Is(err, pgx.ErrNoRows) {
		return n, notify.ErrNotFound
	}
	return n, err
}

// held is a locked recipient's state.
type held struct {
	erased, marketing bool
	discordUserID     string
}

// hasDiscordColumnTx reports whether migration 0003_recipient_channels has
// added notification_recipients.discord_user_id in s.schemaName. It caches
// true atomically so migrated schemas pay zero extra queries while pre-0003
// schemas (such as rolling upgrades from 0001/0002) continue working cleanly.
func (s *Store) hasDiscordColumnTx(ctx context.Context, tx pgx.Tx) (bool, error) {
	if s.hasDiscord.Load() {
		return true, nil
	}
	var ok bool
	err := tx.QueryRow(ctx,
		`SELECT EXISTS(
			SELECT 1
			FROM pg_catalog.pg_attribute a
			JOIN pg_catalog.pg_class c ON c.oid = a.attrelid
			JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace
			WHERE n.nspname = $1 AND c.relname = 'notification_recipients' AND a.attname = 'discord_user_id' AND NOT a.attisdropped
		)`, s.schemaName).Scan(&ok)
	if err != nil {
		return false, err
	}
	if ok {
		s.hasDiscord.Store(true)
	}
	return ok, nil
}

// lock takes a real row lock on a canonical recipient, so an older
// repeatable-read snapshot fails with a serialization error when erasure
// changed the row after its snapshot. An advisory lock cannot do that.
func (s *Store) lock(ctx context.Context, tx pgx.Tx, r notify.Recipient) (h held, err error) {
	if _, err = tx.Exec(ctx, `INSERT INTO `+s.recipients+`(scope,audience,recipient) VALUES($1,$2,$3) ON CONFLICT DO NOTHING`, s.scope, r.Audience, r.ID); err != nil {
		return h, err
	}
	hasDiscord, err := s.hasDiscordColumnTx(ctx, tx)
	if err != nil {
		return h, err
	}
	if hasDiscord {
		err = tx.QueryRow(ctx, `SELECT erased_at IS NOT NULL,marketing,coalesce(discord_user_id,'') FROM `+s.recipients+` WHERE scope=$1 AND audience=$2 AND recipient=$3 FOR UPDATE`, s.scope, r.Audience, r.ID).Scan(&h.erased, &h.marketing, &h.discordUserID)
		return h, err
	}
	err = tx.QueryRow(ctx, `SELECT erased_at IS NOT NULL,marketing FROM `+s.recipients+` WHERE scope=$1 AND audience=$2 AND recipient=$3 FOR UPDATE`, s.scope, r.Audience, r.ID).Scan(&h.erased, &h.marketing)
	return h, err
}

// SetMarketing records whether a user opted in to marketing notices, and
// when that last changed. Opting in an erased user is notify.ErrRecipientErased;
// opting one out does nothing.
func (s *Store) SetMarketing(ctx context.Context, userID string, optedIn bool) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return s.SetMarketingTx(ctx, tx, userID, optedIn)
	})
}

// SetMarketingTx records marketing consent inside tx. Opting in an erased user
// is notify.ErrRecipientErased; opting one out does nothing.
func (s *Store) SetMarketingTx(ctx context.Context, tx pgx.Tx, userID string, optedIn bool) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	r, err := notify.ValidateRecipient(notify.User(userID))
	if err != nil {
		return err
	}
	h, err := s.lock(ctx, tx, r)
	switch {
	case err != nil:
		return err
	case h.erased && optedIn:
		return notify.ErrRecipientErased
	case h.erased:
		return nil
	}
	if _, err = tx.Exec(ctx, `UPDATE `+s.recipients+` SET marketing=$4,marketing_set_at=clock_timestamp()
WHERE scope=$1 AND audience=$2 AND recipient=$3 AND (marketing<>$4 OR marketing_set_at IS NULL)`, s.scope, r.Audience, r.ID, optedIn); err != nil {
		return err
	}
	if s.onMarketingTx != nil {
		if err := s.onMarketingTx(ctx, tx, r.ID, optedIn); err != nil {
			return err
		}
	}
	return nil
}

// Marketing is a user's marketing consent; zero until SetMarketing.
func (s *Store) Marketing(ctx context.Context, userID string) (notify.Consent, error) {
	var c notify.Consent
	r, err := notify.ValidateRecipient(notify.User(userID))
	if err != nil {
		return c, err
	}
	err = s.readPool.QueryRow(ctx, `SELECT marketing,marketing_set_at FROM `+s.recipients+` WHERE scope=$1 AND audience=$2 AND recipient=$3`,
		s.scope, r.Audience, r.ID).Scan(&c.OptedIn, &c.SetAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, nil
	}
	return c, err
}

// MarketingTx reads a user's marketing consent inside tx.
func (s *Store) MarketingTx(ctx context.Context, tx pgx.Tx, userID string) (notify.Consent, error) {
	var c notify.Consent
	if tx == nil {
		return c, fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	r, err := notify.ValidateRecipient(notify.User(userID))
	if err != nil {
		return c, err
	}
	err = tx.QueryRow(ctx, `SELECT marketing,marketing_set_at FROM `+s.recipients+` WHERE scope=$1 AND audience=$2 AND recipient=$3`,
		s.scope, r.Audience, r.ID).Scan(&c.OptedIn, &c.SetAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return c, nil
	}
	return c, err
}

func validDiscordSnowflake(id string) bool {
	if len(id) < 17 || len(id) > 22 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] < '0' || id[i] > '9' {
			return false
		}
	}
	return true
}

// SetDiscordUserID links (or clears when empty) a user's 17-22 digit Discord
// user snowflake on notification_recipients. Setting a non-empty snowflake on
// an erased user returns notify.ErrRecipientErased.
func (s *Store) SetDiscordUserID(ctx context.Context, userID, discordUserID string) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return s.SetDiscordUserIDTx(ctx, tx, userID, discordUserID)
	})
}

// SetDiscordUserIDTx links (or clears when empty) a user's Discord user
// snowflake inside tx.
func (s *Store) SetDiscordUserIDTx(ctx context.Context, tx pgx.Tx, userID, discordUserID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	r, err := notify.ValidateRecipient(notify.User(userID))
	if err != nil {
		return err
	}
	snowflake := strings.TrimSpace(discordUserID)
	var val *string
	if snowflake != "" {
		if !validDiscordSnowflake(snowflake) {
			return fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", hnotify.ErrInvalid)
		}
		val = &snowflake
	}
	h, err := s.lock(ctx, tx, r)
	switch {
	case err != nil:
		return err
	case h.erased && val != nil:
		return notify.ErrRecipientErased
	case h.erased:
		return nil
	}
	_, err = tx.Exec(ctx, `UPDATE `+s.recipients+` SET discord_user_id=$4 WHERE scope=$1 AND audience=$2 AND recipient=$3`,
		s.scope, r.Audience, r.ID, val)
	return err
}

// DiscordUserID returns a user's linked Discord user snowflake, or "" if none.
func (s *Store) DiscordUserID(ctx context.Context, userID string) (string, error) {
	r, err := notify.ValidateRecipient(notify.User(userID))
	if err != nil {
		return "", err
	}
	var snowflake string
	err = s.readPool.QueryRow(ctx, `SELECT coalesce(discord_user_id,'') FROM `+s.recipients+` WHERE scope=$1 AND audience=$2 AND recipient=$3`,
		s.scope, r.Audience, r.ID).Scan(&snowflake)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return snowflake, err
}

// DiscordUserIDTx returns a user's linked Discord user snowflake inside tx, or "" if none.
func (s *Store) DiscordUserIDTx(ctx context.Context, tx pgx.Tx, userID string) (string, error) {
	if tx == nil {
		return "", fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	r, err := notify.ValidateRecipient(notify.User(userID))
	if err != nil {
		return "", err
	}
	var snowflake string
	err = tx.QueryRow(ctx, `SELECT coalesce(discord_user_id,'') FROM `+s.recipients+` WHERE scope=$1 AND audience=$2 AND recipient=$3`,
		s.scope, r.Audience, r.ID).Scan(&snowflake)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	return snowflake, err
}

type cursor struct {
	Scope      string
	Recipients string
	AppID      string
	Unread     bool
	Status     *notify.Status
	Dismissed  bool
	At         time.Time
	ID         string
}

// List reads one authorized recipient's inbox, newest first. Restart scans from
// an empty cursor to discover late commits; cursors are not delivery watermarks.
func (s *Store) List(ctx context.Context, r notify.Recipient, o notify.ListOptions) (notify.Page, error) {
	return s.ListRecipients(ctx, []notify.Recipient{r}, o)
}

// ListRecipients reads only the recipients the host authorized for this request.
// Filtering happens in SQL before pagination, so an unlinked recipient consumes
// no page slots. Empty recipients returns an empty page. Cursors bind the
// normalized recipient set and filters; restart paging after access changes.
func (s *Store) ListRecipients(ctx context.Context, recipients []notify.Recipient, o notify.ListOptions) (notify.Page, error) {
	out := notify.Page{Items: []notify.Item{}}
	audiences, ids, key, err := recipientSet(recipients)
	if err != nil {
		return out, err
	}
	if o.Limit < 0 || o.Limit > 100 {
		return out, fmt.Errorf("%w: limit must be 0-100", hnotify.ErrInvalid)
	}
	if o.Limit == 0 {
		o.Limit = 20
	}
	if o.Status != nil && !validStatus(*o.Status) {
		return out, fmt.Errorf("%w: status", hnotify.ErrInvalid)
	}
	var c cursor
	if o.Cursor != "" {
		if len(o.Cursor) > 4096 {
			return out, fmt.Errorf("%w: cursor", hnotify.ErrInvalid)
		}
		b, err := base64.RawURLEncoding.DecodeString(o.Cursor)
		if err != nil || json.Unmarshal(b, &c) != nil || c.Scope != s.scope || c.Recipients != key || c.AppID != s.appID || c.Unread != o.UnreadOnly || c.Dismissed != o.Dismissed || !sameStatus(c.Status, o.Status) || c.At.IsZero() || c.ID == "" {
			return out, fmt.Errorf("%w: cursor", hnotify.ErrInvalid)
		}
	}
	if len(ids) == 0 {
		return out, nil
	}
	query, args := s.listRecipientsQuery(audiences, ids, o, c)
	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return out, fmt.Errorf("notify: list: %w", err)
	}
	defer rows.Close()
	for rows.Next() {
		n, err := scan(rows)
		if err != nil {
			return out, err
		}
		out.Items = append(out.Items, n)
	}
	if err = rows.Err(); err != nil {
		return out, err
	}
	if len(out.Items) > o.Limit {
		out.Items = out.Items[:o.Limit]
		last := out.Items[len(out.Items)-1]
		b, _ := json.Marshal(cursor{Scope: s.scope, Recipients: key, AppID: s.appID, Unread: o.UnreadOnly, Status: o.Status, Dismissed: o.Dismissed, At: last.CreatedAt, ID: last.ID})
		out.NextCursor = base64.RawURLEncoding.EncodeToString(b)
		out.HasMore = true
	}
	return out, nil
}

func (s *Store) listRecipientsQuery(audiences, ids []string, o notify.ListOptions, c cursor) (string, []any) {
	// Only the active filters reach SQL as literal predicates so Postgres can
	// match the partial notifications_unread_idx and notifications_visible_idx
	// indexes even under generic plans.
	args := []any{s.scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	if len(ids) == 1 {
		where += ` AND audience=` + arg(audiences[0]) + ` AND recipient=` + arg(ids[0])
	} else {
		where += ` AND (audience,recipient) IN (SELECT * FROM unnest(` + arg(audiences) + `::text[],` + arg(ids) + `::uuid[]))`
	}
	if o.UnreadOnly {
		where += ` AND read_at IS NULL`
	}
	if o.Status != nil {
		where += ` AND status=` + arg(*o.Status)
	}
	if o.Cursor != "" {
		where += ` AND (created_at,id)<(` + arg(c.At) + `::timestamptz,` + arg(c.ID) + `)`
	}
	if o.Dismissed {
		where += ` AND dismissed_at IS NOT NULL`
	} else {
		where += ` AND dismissed_at IS NULL`
	}
	where += ` AND NOT withdrawn`
	if s.appID != "" {
		where += ` AND (visibility='tenant' OR app_id=` + arg(s.appID) + `)`
	}
	query := `SELECT ` + columns + ` FROM ` + s.table + ` WHERE ` + where + ` ORDER BY created_at DESC,id DESC LIMIT ` + arg(o.Limit+1)
	return query, args
}

// canonical returns the distinct canonical recipients in lock order.
func canonical(in []notify.Recipient) ([]notify.Recipient, error) {
	out := make([]notify.Recipient, 0, len(in))
	for _, r := range in {
		r, err := notify.ValidateRecipient(r)
		if err != nil {
			return nil, err
		}
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b notify.Recipient) int {
		if c := strings.Compare(string(a.Audience), string(b.Audience)); c != 0 {
			return c
		}
		return strings.Compare(a.ID, b.ID)
	})
	return slices.Compact(out), nil
}

func recipientSet(in []notify.Recipient) ([]string, []string, string, error) {
	if len(in) > 10000 {
		return nil, nil, "", fmt.Errorf("%w: at most 10000 authorized recipients", hnotify.ErrInvalid)
	}
	rs, err := canonical(in)
	if err != nil {
		return nil, nil, "", err
	}
	audiences, ids := make([]string, 0, len(rs)), make([]string, 0, len(rs))
	for _, r := range rs {
		audiences = append(audiences, string(r.Audience))
		ids = append(ids, r.ID)
	}
	b, _ := json.Marshal(rs)
	digest := sha256.Sum256(b)
	return audiences, ids, fmt.Sprintf("%x", digest), nil
}

func sameStatus(a, b *notify.Status) bool {
	return a == nil && b == nil || a != nil && b != nil && *a == *b
}
func validStatus(v notify.Status) bool {
	return v == notify.StatusNotice || v == notify.StatusOpen || v == notify.StatusResolved || v == notify.StatusDismissed
}

// Transition changes workflow state under optimistic concurrency. The caller
// must perform/authorize any domain action first, or use TransitionTx in the
// same transaction as that action. General notices cannot become work items.
func (s *Store) Transition(ctx context.Context, r notify.Recipient, id string, revision int64, status notify.Status) (notify.Item, error) {
	var out notify.Item
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) (err error) {
		out, err = s.TransitionTx(ctx, tx, r, id, revision, status)
		return err
	})
	return out, err
}

// TransitionTx joins a host's transaction; reading and resolving remain separate.
func (s *Store) TransitionTx(ctx context.Context, tx pgx.Tx, r notify.Recipient, id string, revision int64, status notify.Status) (notify.Item, error) {
	r, err := notify.ValidateRecipient(r)
	if err != nil {
		return notify.Item{}, err
	}
	if tx == nil || revision < 1 || status == notify.StatusNotice || !validStatus(status) {
		return notify.Item{}, fmt.Errorf("%w: workflow transition", hnotify.ErrInvalid)
	}
	h, err := s.lock(ctx, tx, r)
	if err != nil {
		return notify.Item{}, err
	}
	if h.erased {
		return notify.Item{}, notify.ErrRecipientErased
	}
	current, err := scan(tx.QueryRow(ctx, `SELECT `+columns+` FROM `+s.table+` WHERE scope=$1 AND audience=$2 AND recipient=$3 AND id=$4 `+s.readFilter(5)+` FOR UPDATE`, s.scope, r.Audience, r.ID, id, s.appID))
	if err != nil {
		return current, err
	}
	if current.Revision != revision {
		return notify.Item{}, hnotify.ErrConflict
	}
	if current.Status == notify.StatusNotice {
		return notify.Item{}, fmt.Errorf("%w: general notice has no workflow", hnotify.ErrInvalid)
	}
	if current.Status == status {
		return current, nil
	}
	return scan(tx.QueryRow(ctx, `UPDATE `+s.table+` SET status=$5,resolved_at=CASE WHEN $5='open' THEN NULL ELSE clock_timestamp() END,updated_at=clock_timestamp(),revision=revision+1 WHERE scope=$1 AND audience=$2 AND recipient=$3 AND id=$4 RETURNING `+columns, s.scope, r.Audience, r.ID, id, status))
}

// CheckNotErasedTx locks r's recipient row in tx and returns
// notify.ErrRecipientErased if r has been permanently erased in this scope.
func (s *Store) CheckNotErasedTx(ctx context.Context, tx pgx.Tx, r notify.Recipient) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	r, err := notify.ValidateRecipient(r)
	if err != nil {
		return err
	}
	h, err := s.lock(ctx, tx, r)
	if err != nil {
		return err
	}
	if h.erased {
		return notify.ErrRecipientErased
	}
	return nil
}

// EraseRecipient deletes an inbox, clears marketing consent and permanently
// fences delayed publications. This is account erasure, not the operation for
// dismissing one item.
func (s *Store) EraseRecipient(ctx context.Context, r notify.Recipient) error {
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error { return s.EraseRecipientTx(ctx, tx, r) })
}

// EraseRecipientTx joins account erasure in the host's transaction.
func (s *Store) EraseRecipientTx(ctx context.Context, tx pgx.Tx, r notify.Recipient) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	r, err := notify.ValidateRecipient(r)
	if err != nil {
		return err
	}
	if _, err := s.lock(ctx, tx, r); err != nil {
		return err
	}
	hasDiscord, err := s.hasDiscordColumnTx(ctx, tx)
	if err != nil {
		return err
	}
	if hasDiscord {
		if _, err := tx.Exec(ctx, `UPDATE `+s.recipients+` SET erased_at=coalesce(erased_at,clock_timestamp()),marketing=false,marketing_set_at=NULL,discord_user_id=NULL
WHERE scope=$1 AND audience=$2 AND recipient=$3`, s.scope, r.Audience, r.ID); err != nil {
			return err
		}
	} else {
		if _, err := tx.Exec(ctx, `UPDATE `+s.recipients+` SET erased_at=coalesce(erased_at,clock_timestamp()),marketing=false,marketing_set_at=NULL
WHERE scope=$1 AND audience=$2 AND recipient=$3`, s.scope, r.Audience, r.ID); err != nil {
			return err
		}
	}
	_, err = tx.Exec(ctx, `DELETE FROM `+s.table+` WHERE scope=$1 AND audience=$2 AND recipient=$3`, s.scope, r.Audience, r.ID)
	return err
}
