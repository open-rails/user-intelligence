package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/profiles"
)

// Message classifications stored on outbox rows.
const (
	ClassificationTransactional = "transactional"
	ClassificationMarketing     = "marketing"
	ClassificationOutreach      = "outreach"

	// FieldClassification is the optional message.FieldData key selecting an
	// outbox row's classification ("transactional", "marketing", or "outreach").
	// Stripped from stored content JSON before persisting.
	FieldClassification = "classification"
)

// Outbox row statuses.
const (
	StatusQueued            = "queued"
	StatusSending           = "sending"
	StatusSent              = "sent"
	StatusFailed            = "failed"
	StatusSuppressed        = "suppressed"
	StatusSuppressedHoldout = "suppressed_holdout"
	StatusAborted           = "aborted"
	StatusHeld              = "held"
	StatusDiscarded         = "discarded"
)

// Suppression reasons persisted in the unified suppressions ledger.
const (
	ReasonUnsubscribe     = "unsubscribe"
	ReasonHardBounce      = "hard_bounce"
	ReasonSpamComplaint   = "spam_complaint"
	ReasonSMSStop         = "sms_stop"
	ReasonDiscordDMClosed = "discord_dm_closed"
	ReasonManual          = "manual"

	MaxSuppressionSourceBytes = 128
	DefaultSuppressionsLimit  = 50
	MaxSuppressionsLimit      = 500
)

// ProfileReader reads a customer's profile to enforce per-channel opt-in
// consent on marketing and outreach deliveries. *profiles/postgres.Store
// satisfies ProfileReader directly.
type ProfileReader interface {
	Get(ctx context.Context, scope, userID string) (profiles.Profile, error)
}

// Suppression is one PII-minimized entry in the suppressions ledger.
type Suppression struct {
	ID              string     `json:"id"`
	Scope           string     `json:"scope"`
	Channel         string     `json:"channel"`
	UserID          string     `json:"user_id,omitempty"`
	DestinationHash string     `json:"destination_hash,omitempty"`
	Reason          string     `json:"reason"`
	Source          string     `json:"source,omitempty"`
	CreatedAt       time.Time  `json:"created_at"`
	LiftedAt        *time.Time `json:"lifted_at,omitempty"`
}

// ListSuppressionsOptions filters Outbox.ListSuppressions.
type ListSuppressionsOptions struct {
	Channel       string
	UserID        string
	Reason        string
	IncludeLifted bool
	Limit         int
}

// WithClassification returns a copy of m tagged with classification
// (ClassificationTransactional, ClassificationMarketing, or ClassificationOutreach).
func WithClassification(m message.Message, classification string) message.Message {
	fields := make([]message.Field, 0, len(m.Fields)+1)
	for _, f := range m.Fields {
		if f.Type == message.FieldData && f.Key == FieldClassification {
			continue
		}
		fields = append(fields, f)
	}
	if cls := strings.ToLower(strings.TrimSpace(classification)); cls != "" {
		fields = append(fields, message.Field{
			Key:   FieldClassification,
			Value: cls,
			Type:  message.FieldData,
		})
	}
	m.Fields = fields
	return m
}

// ValidChannel reports whether ch is a supported outbox delivery channel.
func ValidChannel(ch string) bool {
	switch ch {
	case ChannelEmail, ChannelSMS, ChannelDiscordDM:
		return true
	default:
		return false
	}
}

// ValidClassification reports whether c is a supported message classification.
func ValidClassification(c string) bool {
	switch c {
	case ClassificationTransactional, ClassificationMarketing, ClassificationOutreach:
		return true
	default:
		return false
	}
}

// ValidSuppressionReason reports whether r is a supported suppression reason.
func ValidSuppressionReason(r string) bool {
	switch r {
	case ReasonUnsubscribe, ReasonHardBounce, ReasonSpamComplaint, ReasonSMSStop, ReasonDiscordDMClosed, ReasonManual:
		return true
	default:
		return false
	}
}

// NormalizeDestination canonicalizes an address before hashing: lowercased/trimmed
// email, trimmed E.164 phone, or trimmed Discord snowflake.
func NormalizeDestination(channel, raw string) string {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return ""
	}
	switch channel {
	case ChannelEmail:
		return strings.ToLower(raw)
	case ChannelSMS, ChannelDiscordDM:
		return raw
	default:
		return strings.ToLower(raw)
	}
}

// HashDestination returns the scoped 32-byte SHA-256 digest of a normalized
// destination address: SHA-256(scope + "\x00" + channel + "\x00" + norm).
// Returns nil when scope, channel, or normalized destination is empty.
func HashDestination(scope, channel, raw string) []byte {
	scope = strings.TrimSpace(scope)
	channel = strings.TrimSpace(channel)
	norm := NormalizeDestination(channel, raw)
	if scope == "" || channel == "" || norm == "" {
		return nil
	}
	h := sha256.New()
	_, _ = h.Write([]byte(scope))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(channel))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(norm))
	return h.Sum(nil)
}

// SuppressionBlocks evaluates the delivery enforcement matrix for an active
// suppression reason:
//   - transactional + sensitive=true (OTP/reset): only blocked by discord_dm_closed.
//   - transactional + sensitive=false: blocked by hard_bounce, spam_complaint,
//     and discord_dm_closed; bypasses unsubscribe, sms_stop, and manual.
//   - marketing / outreach: blocked by all active suppression reasons.
func SuppressionBlocks(classification string, sensitive bool, reason string) bool {
	if classification == "" {
		classification = ClassificationTransactional
	}
	switch classification {
	case ClassificationTransactional:
		if sensitive {
			return reason == ReasonDiscordDMClosed
		}
		switch reason {
		case ReasonHardBounce, ReasonSpamComplaint, ReasonDiscordDMClosed:
			return true
		default:
			return false
		}
	case ClassificationMarketing, ClassificationOutreach:
		return ValidSuppressionReason(reason)
	default:
		return true
	}
}

// Suppress records an active suppression in scope in its own transaction.
func (o *Outbox) Suppress(ctx context.Context, scope, channel, userID, address, reason, source string) error {
	return pgx.BeginFunc(ctx, o.cfg.Pool, func(tx pgx.Tx) error {
		return o.SuppressTx(ctx, tx, scope, channel, userID, address, reason, source)
	})
}

// SuppressTx idempotently inserts an active suppression for (userID, address)
// on channel in scope inside tx. At least one of userID or address is required.
// Raw addresses are hashed via HashDestination and never stored in plaintext.
func (o *Outbox) SuppressTx(ctx context.Context, tx pgx.Tx, scope, channel, userID, address, reason, source string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction is required", ErrInvalid)
	}
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	channel = strings.TrimSpace(channel)
	if !ValidChannel(channel) {
		return fmt.Errorf("%w: invalid channel %q", ErrInvalid, channel)
	}
	reason = strings.TrimSpace(reason)
	if !ValidSuppressionReason(reason) {
		return fmt.Errorf("%w: invalid suppression reason %q", ErrInvalid, reason)
	}
	source = strings.TrimSpace(source)
	if len(source) > MaxSuppressionSourceBytes || !utf8.ValidString(source) || strings.ContainsRune(source, 0) {
		return fmt.Errorf("%w: source must be <= %d valid UTF-8 bytes", ErrInvalid, MaxSuppressionSourceBytes)
	}
	uid := canonicalUserID(userID)
	destHash := HashDestination(scope, channel, address)
	if uid == "" && len(destHash) == 0 {
		return fmt.Errorf("%w: userID or address is required", ErrInvalid)
	}

	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	var uidArg *string
	if uid != "" {
		uidArg = &uid
	}

	tag, err := tx.Exec(ctx,
		`INSERT INTO `+o.suppressions+` (scope,channel,user_id,destination_hash,reason,source,created_at)
VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT DO NOTHING`,
		scope, channel, uidArg, destHash, reason, source, now,
	)
	if err != nil {
		return fmt.Errorf("outbox: suppress: %w", err)
	}
	if tag.RowsAffected() > 0 || uid == "" || len(destHash) == 0 {
		return nil
	}

	// Both userID and destinationHash were supplied and one of the partial unique
	// indexes already had an active row; ensure the other key is also covered.
	var hasUser bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM `+o.suppressions+` WHERE scope=$1 AND channel=$2 AND user_id=$3 AND reason=$4 AND lifted_at IS NULL)`,
		scope, channel, uid, reason,
	).Scan(&hasUser); err != nil {
		return fmt.Errorf("outbox: check user suppression: %w", err)
	}
	if !hasUser {
		if _, err := tx.Exec(ctx,
			`INSERT INTO `+o.suppressions+` (scope,channel,user_id,destination_hash,reason,source,created_at)
VALUES ($1,$2,$3,NULL,$4,$5,$6)
ON CONFLICT DO NOTHING`,
			scope, channel, uid, reason, source, now,
		); err != nil {
			return fmt.Errorf("outbox: suppress user: %w", err)
		}
	}

	var hasDest bool
	if err := tx.QueryRow(ctx,
		`SELECT EXISTS(SELECT 1 FROM `+o.suppressions+` WHERE scope=$1 AND channel=$2 AND destination_hash=$3 AND reason=$4 AND lifted_at IS NULL)`,
		scope, channel, destHash, reason,
	).Scan(&hasDest); err != nil {
		return fmt.Errorf("outbox: check destination suppression: %w", err)
	}
	if !hasDest {
		if _, err := tx.Exec(ctx,
			`INSERT INTO `+o.suppressions+` (scope,channel,user_id,destination_hash,reason,source,created_at)
VALUES ($1,$2,NULL,$3,$4,$5,$6)
ON CONFLICT DO NOTHING`,
			scope, channel, destHash, reason, source, now,
		); err != nil {
			return fmt.Errorf("outbox: suppress destination: %w", err)
		}
	}
	return nil
}

// LiftSuppression marks matching active suppressions as lifted in its own
// transaction and returns how many rows were lifted.
func (o *Outbox) LiftSuppression(ctx context.Context, scope, channel, userID, address, reason string) (int64, error) {
	var lifted int64
	err := pgx.BeginFunc(ctx, o.cfg.Pool, func(tx pgx.Tx) error {
		var lerr error
		lifted, lerr = o.LiftSuppressionTx(ctx, tx, scope, channel, userID, address, reason)
		return lerr
	})
	return lifted, err
}

// LiftSuppressionTx marks matching active suppressions as lifted inside tx.
// When reason is empty, all active suppressions matching (scope, channel,
// userID/address) are lifted; otherwise only matching reason rows are lifted.
func (o *Outbox) LiftSuppressionTx(ctx context.Context, tx pgx.Tx, scope, channel, userID, address, reason string) (int64, error) {
	if tx == nil {
		return 0, fmt.Errorf("%w: transaction is required", ErrInvalid)
	}
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return 0, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	channel = strings.TrimSpace(channel)
	if !ValidChannel(channel) {
		return 0, fmt.Errorf("%w: invalid channel %q", ErrInvalid, channel)
	}
	reason = strings.TrimSpace(reason)
	if reason != "" && !ValidSuppressionReason(reason) {
		return 0, fmt.Errorf("%w: invalid suppression reason %q", ErrInvalid, reason)
	}
	uid := canonicalUserID(userID)
	destHash := HashDestination(scope, channel, address)
	if uid == "" && len(destHash) == 0 {
		return 0, fmt.Errorf("%w: userID or address is required", ErrInvalid)
	}

	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	args := []any{now, scope, channel}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	where := `scope=$2 AND channel=$3 AND lifted_at IS NULL`
	if reason != "" {
		where += ` AND reason=` + arg(reason)
	}
	switch {
	case uid != "" && len(destHash) > 0:
		where += ` AND (user_id=` + arg(uid) + ` OR destination_hash=` + arg(destHash) + `)`
	case uid != "":
		where += ` AND user_id=` + arg(uid)
	default:
		where += ` AND destination_hash=` + arg(destHash)
	}

	tag, err := tx.Exec(ctx, `UPDATE `+o.suppressions+` SET lifted_at=$1 WHERE `+where, args...)
	if err != nil {
		return 0, fmt.Errorf("outbox: lift suppression: %w", err)
	}
	return tag.RowsAffected(), nil
}

// IsSuppressed evaluates whether delivering a message on channel in scope to
// (userID, address) is blocked by the suppression ledger or (for marketing /
// outreach sends when Config.Profiles is wired) by missing channel opt-in
// consent. Returns (true, reason, nil) when blocked.
func (o *Outbox) IsSuppressed(ctx context.Context, scope, channel, classification string, sensitive bool, userID, address string) (bool, string, error) {
	suppressed, reason, _, _, err := o.isSuppressedWithProfile(ctx, scope, channel, classification, sensitive, userID, address)
	return suppressed, reason, err
}

// isSuppressedWithProfile performs the same evaluation as IsSuppressed and also
// returns the already-loaded customer profile (if fetched for consent checks)
// so deliver() can reuse it for outreach/quiet-hours guardrails without a
// second Profiles.Get round trip.
func (o *Outbox) isSuppressedWithProfile(ctx context.Context, scope, channel, classification string, sensitive bool, userID, address string) (bool, string, profiles.Profile, bool, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return false, "", profiles.Profile{}, false, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	channel = strings.TrimSpace(channel)
	if !ValidChannel(channel) {
		return false, "", profiles.Profile{}, false, fmt.Errorf("%w: invalid channel %q", ErrInvalid, channel)
	}
	if classification = strings.TrimSpace(classification); classification == "" {
		classification = ClassificationTransactional
	}
	if !ValidClassification(classification) {
		return false, "", profiles.Profile{}, false, fmt.Errorf("%w: invalid classification %q", ErrInvalid, classification)
	}

	uid := canonicalUserID(userID)
	destHash := HashDestination(scope, channel, address)

	if uid != "" || len(destHash) > 0 {
		args := []any{scope, channel}
		arg := func(v any) string {
			args = append(args, v)
			return "$" + strconv.Itoa(len(args))
		}
		var match string
		switch {
		case uid != "" && len(destHash) > 0:
			match = `(user_id=` + arg(uid) + ` OR destination_hash=` + arg(destHash) + `)`
		case uid != "":
			match = `user_id=` + arg(uid)
		default:
			match = `destination_hash=` + arg(destHash)
		}
		rows, err := o.cfg.Pool.Query(ctx,
			`SELECT reason FROM `+o.suppressions+`
WHERE scope=$1 AND channel=$2 AND lifted_at IS NULL AND `+match+`
ORDER BY CASE reason
	WHEN 'spam_complaint' THEN 1
	WHEN 'hard_bounce' THEN 2
	WHEN 'discord_dm_closed' THEN 3
	WHEN 'sms_stop' THEN 4
	WHEN 'unsubscribe' THEN 5
	ELSE 6
END, created_at DESC`,
			args...,
		)
		if err != nil {
			return false, "", profiles.Profile{}, false, fmt.Errorf("outbox: check suppressions: %w", err)
		}
		defer rows.Close()
		for rows.Next() {
			var reason string
			if err := rows.Scan(&reason); err != nil {
				return false, "", profiles.Profile{}, false, fmt.Errorf("outbox: scan suppression: %w", err)
			}
			if SuppressionBlocks(classification, sensitive, reason) {
				return true, reason, profiles.Profile{}, false, nil
			}
		}
		if err := rows.Err(); err != nil {
			return false, "", profiles.Profile{}, false, fmt.Errorf("outbox: iterate suppressions: %w", err)
		}
	}

	if (classification == ClassificationMarketing || classification == ClassificationOutreach) && o.cfg.Profiles != nil && uid != "" {
		p, err := o.cfg.Profiles.Get(ctx, scope, uid)
		if errors.Is(err, profiles.ErrNotFound) {
			return true, profiles.ReasonNotOptedIn, profiles.Profile{}, false, nil
		}
		if err != nil {
			return false, "", profiles.Profile{}, false, fmt.Errorf("outbox: read profile consent: %w", err)
		}
		if p.ErasedAt != nil {
			return true, profiles.ReasonErased, p, true, nil
		}
		switch channel {
		case ChannelEmail:
			if !p.Consent.EmailMarketing {
				return true, profiles.ReasonChannelNotOptedIn, p, true, nil
			}
		case ChannelSMS:
			if !p.Consent.SMSMarketing {
				return true, profiles.ReasonChannelNotOptedIn, p, true, nil
			}
		case ChannelDiscordDM:
			if !p.Consent.DiscordDM {
				return true, profiles.ReasonChannelNotOptedIn, p, true, nil
			}
		}
		return false, "", p, true, nil
	}

	return false, "", profiles.Profile{}, false, nil
}

// ListSuppressions returns suppression ledger rows for scope ordered newest first.
func (o *Outbox) ListSuppressions(ctx context.Context, scope string, opts ListSuppressionsOptions) ([]Suppression, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return nil, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	ch := strings.TrimSpace(opts.Channel)
	if ch != "" && !ValidChannel(ch) {
		return nil, fmt.Errorf("%w: invalid channel %q", ErrInvalid, ch)
	}
	reason := strings.TrimSpace(opts.Reason)
	if reason != "" && !ValidSuppressionReason(reason) {
		return nil, fmt.Errorf("%w: invalid suppression reason %q", ErrInvalid, reason)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = DefaultSuppressionsLimit
	}
	if limit < 1 || limit > MaxSuppressionsLimit {
		return nil, fmt.Errorf("%w: limit must be 1-%d", ErrInvalid, MaxSuppressionsLimit)
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	if !opts.IncludeLifted {
		where += ` AND lifted_at IS NULL`
	}
	if ch != "" {
		where += ` AND channel=` + arg(ch)
	}
	if uid := canonicalUserID(opts.UserID); uid != "" {
		where += ` AND user_id=` + arg(uid)
	}
	if reason != "" {
		where += ` AND reason=` + arg(reason)
	}
	limitArg := arg(limit)

	rows, err := o.readPool.Query(ctx,
		`SELECT id::text,scope,channel,coalesce(user_id,''),destination_hash,reason,source,created_at,lifted_at
FROM `+o.suppressions+`
WHERE `+where+`
ORDER BY created_at DESC, id DESC
LIMIT `+limitArg,
		args...,
	)
	if err != nil {
		return nil, fmt.Errorf("outbox: list suppressions: %w", err)
	}
	defer rows.Close()

	out := []Suppression{}
	for rows.Next() {
		var s Suppression
		var hash []byte
		if err := rows.Scan(&s.ID, &s.Scope, &s.Channel, &s.UserID, &hash, &s.Reason, &s.Source, &s.CreatedAt, &s.LiftedAt); err != nil {
			return nil, fmt.Errorf("outbox: scan suppression: %w", err)
		}
		s.CreatedAt = s.CreatedAt.UTC()
		if s.LiftedAt != nil {
			t := s.LiftedAt.UTC()
			s.LiftedAt = &t
		}
		if len(hash) > 0 {
			s.DestinationHash = hex.EncodeToString(hash)
		}
		out = append(out, s)
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: list suppressions rows: %w", err)
	}
	return out, nil
}

// CancelQueuedTx terminally settles queued outbox rows matching (scope, channel,
// userID/address, classifications) as status='suppressed' with due_at=NULL
// inside tx. When classifications is empty, defaults to marketing and outreach.
func (o *Outbox) CancelQueuedTx(ctx context.Context, tx pgx.Tx, scope, channel, userID, address string, classifications []string, reason string) (int64, error) {
	if tx == nil {
		return 0, fmt.Errorf("%w: transaction is required", ErrInvalid)
	}
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return 0, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	channel = strings.TrimSpace(channel)
	if !ValidChannel(channel) {
		return 0, fmt.Errorf("%w: invalid channel %q", ErrInvalid, channel)
	}
	uid := canonicalUserID(userID)
	addr := strings.TrimSpace(address)
	if uid == "" && addr == "" {
		return 0, fmt.Errorf("%w: userID or address is required", ErrInvalid)
	}
	if len(classifications) == 0 {
		classifications = []string{ClassificationMarketing, ClassificationOutreach}
	}
	for _, cls := range classifications {
		if !ValidClassification(cls) {
			return 0, fmt.Errorf("%w: invalid classification %q", ErrInvalid, cls)
		}
	}
	if strings.TrimSpace(reason) == "" {
		reason = StatusSuppressed
	}
	errText := boundedText(reason)
	now := o.cfg.Now().UTC().Truncate(time.Microsecond)

	args := []any{errText, now, scope, channel, classifications}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	var target string
	addrCond := func(raw string) string {
		if channel == ChannelEmail {
			return `lower(address)=` + arg(strings.ToLower(raw))
		}
		return `address=` + arg(raw)
	}
	switch {
	case uid != "" && addr != "":
		target = `(user_id=` + arg(uid) + ` OR ` + addrCond(addr) + `)`
	case uid != "":
		target = `user_id=` + arg(uid)
	default:
		target = addrCond(addr)
	}

	tag, err := tx.Exec(ctx,
		`UPDATE `+o.table+`
SET status='suppressed',due_at=NULL,error=$1,updated_at=$2
WHERE scope=$3 AND channel=$4 AND status IN ('queued','held') AND classification = ANY($5::text[]) AND `+target,
		args...,
	)
	if err != nil {
		return 0, fmt.Errorf("outbox: cancel queued: %w", err)
	}
	return tag.RowsAffected(), nil
}
