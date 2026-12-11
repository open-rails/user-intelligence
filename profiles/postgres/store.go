// Package postgres stores unified customer profiles on a host-owned PostgreSQL
// pool. Hosts migrate explicitly before use; this package never owns the host's
// pool.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/profiles"
)

// SegmentEventResolver resolves matching canonical user UUIDs for SegmentQuery
// HasEvent / NotEvent filters from an external event store (such as ClickHouse
// activity) instead of querying PostgreSQL behavior_events directly.
type SegmentEventResolver interface {
	SubjectsMatchingEvent(ctx context.Context, scope string, filter profiles.SegmentEventFilter, now time.Time) ([]string, error)
}

// SegmentEventResolverFunc adapts a function to SegmentEventResolver.
type SegmentEventResolverFunc func(ctx context.Context, scope string, filter profiles.SegmentEventFilter, now time.Time) ([]string, error)

// SubjectsMatchingEvent calls f(ctx, scope, filter, now).
func (f SegmentEventResolverFunc) SubjectsMatchingEvent(ctx context.Context, scope string, filter profiles.SegmentEventFilter, now time.Time) ([]string, error) {
	return f(ctx, scope, filter, now)
}

// Config binds a profiles store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
	// OnConsentTx, when set, runs inside SetConsent / SetConsentTx in the same
	// PostgreSQL transaction after the profile's consent columns are updated.
	// Hosts use it to keep notification_recipients.marketing and outbox
	// suppressions atomically synchronized with profile consent.
	OnConsentTx func(ctx context.Context, tx pgx.Tx, scope, userID string, c profiles.Consent) error
	// EventResolver optionally resolves SegmentQuery HasEvent / NotEvent
	// cohorts from an external event store (e.g. ClickHouse activity). When
	// nil, QuerySegments falls back to PostgreSQL behavior_events.
	EventResolver SegmentEventResolver
}

// Store persists and queries customer profiles across scopes in one PostgreSQL schema.
type Store struct {
	pool          *pgxpool.Pool
	readPool      *pgxpool.Pool
	profiles      string
	now           func() time.Time
	onConsentTx   func(context.Context, pgx.Tx, string, string, profiles.Consent) error
	eventResolver SegmentEventResolver
}

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", profiles.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = pool
	}
	return &Store{
		pool:          pool,
		readPool:      readPool,
		profiles:      schema + `.profiles`,
		now:           now,
		onConsentTx:   cfg.OnConsentTx,
		eventResolver: cfg.EventResolver,
	}, nil
}

const profileSelectCols = `scope,user_id::text,traits,billing_status,billing_plan_key,billing_active,billing_updated_at,consent_email_marketing,consent_sms_marketing,consent_discord_dm,consent_proactive_outreach,consent_topics,consented_at,consent_source,timezone,coalesce(merged_into_user_id::text,''),last_proactive_at,proactive_send_times,created_at,updated_at,erased_at`

func scanProfile(row pgx.Row, proactiveCutoff time.Time) (profiles.Profile, error) {
	var p profiles.Profile
	var traitsRaw, topicsRaw []byte
	var sendTimes []time.Time
	err := row.Scan(
		&p.Scope,
		&p.UserID,
		&traitsRaw,
		&p.Billing.Status,
		&p.Billing.PlanKey,
		&p.Billing.Active,
		&p.Billing.UpdatedAt,
		&p.Consent.EmailMarketing,
		&p.Consent.SMSMarketing,
		&p.Consent.DiscordDM,
		&p.Consent.ProactiveOutreach,
		&topicsRaw,
		&p.Consent.ConsentedAt,
		&p.Consent.ConsentSource,
		&p.Timezone,
		&p.MergedIntoUserID,
		&p.LastProactiveAt,
		&sendTimes,
		&p.CreatedAt,
		&p.UpdatedAt,
		&p.ErasedAt,
	)
	if err != nil {
		return profiles.Profile{}, err
	}
	for _, ts := range sendTimes {
		if !ts.Before(proactiveCutoff) {
			p.ProactiveCount30d++
		}
	}
	p.CreatedAt = p.CreatedAt.UTC()
	p.UpdatedAt = p.UpdatedAt.UTC()
	if p.Billing.UpdatedAt != nil {
		ts := p.Billing.UpdatedAt.UTC()
		p.Billing.UpdatedAt = &ts
	}
	if p.Consent.ConsentedAt != nil {
		ts := p.Consent.ConsentedAt.UTC()
		p.Consent.ConsentedAt = &ts
	}
	if p.LastProactiveAt != nil {
		ts := p.LastProactiveAt.UTC()
		p.LastProactiveAt = &ts
	}
	if p.ErasedAt != nil {
		ts := p.ErasedAt.UTC()
		p.ErasedAt = &ts
	}
	if len(traitsRaw) > 0 {
		var m map[string]any
		if err := json.Unmarshal(traitsRaw, &m); err != nil {
			return profiles.Profile{}, err
		}
		if len(m) > 0 {
			p.Traits = m
		}
	}
	if len(topicsRaw) > 0 {
		var m map[string]bool
		if err := json.Unmarshal(topicsRaw, &m); err != nil {
			return profiles.Profile{}, err
		}
		if len(m) > 0 {
			p.Consent.Topics = m
		}
	}
	return p, nil
}

// Upsert atomically applies any combination of traits, billing, consent, and
// timezone updates to a customer profile in one INSERT ... ON CONFLICT DO UPDATE
// statement. Returns profiles.ErrErased if the user's profile was previously
// erased.
func (s *Store) Upsert(ctx context.Context, scope, userID string, in profiles.UpsertInput) (profiles.Profile, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}

	var patchJSON []byte
	if in.Traits != nil {
		clean, verr := profiles.ValidateTraits(in.Traits)
		if verr != nil {
			return profiles.Profile{}, verr
		}
		patchJSON = []byte("{}")
		if len(clean) > 0 {
			patchJSON, verr = json.Marshal(clean)
			if verr != nil {
				return profiles.Profile{}, fmt.Errorf("%w: marshal traits: %w", profiles.ErrInvalid, verr)
			}
		}
	}

	var billing profiles.Billing
	if in.Billing != nil {
		billing, err = profiles.ValidateBilling(*in.Billing)
		if err != nil {
			return profiles.Profile{}, err
		}
	}

	var consent profiles.Consent
	var topicsJSON []byte
	if in.Consent != nil {
		consent, err = profiles.ValidateConsent(*in.Consent)
		if err != nil {
			return profiles.Profile{}, err
		}
		topicsJSON = []byte("{}")
		if len(consent.Topics) > 0 {
			topicsJSON, err = json.Marshal(consent.Topics)
			if err != nil {
				return profiles.Profile{}, fmt.Errorf("%w: marshal consent topics: %w", profiles.ErrInvalid, err)
			}
		}
	}

	var cleanTZ string
	if in.Timezone != nil {
		cleanTZ, err = profiles.ValidateTimezone(*in.Timezone)
		if err != nil {
			return profiles.Profile{}, err
		}
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-profiles.ProactiveWindow)

	args := []any{scope, uid, now}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	cols := []string{"scope", "user_id", "created_at", "updated_at"}
	vals := []string{"$1", "$2", "$3", "$3"}
	updates := []string{"updated_at = $3"}

	if in.Traits != nil {
		pArg := arg(patchJSON)
		cols = append(cols, "traits")
		vals = append(vals, "jsonb_strip_nulls("+pArg+"::jsonb)")
		updates = append(updates, "traits = jsonb_strip_nulls("+s.profiles+".traits || "+pArg+"::jsonb)")
	}
	if in.Billing != nil {
		billingUpdatedAt := now
		if billing.UpdatedAt != nil {
			billingUpdatedAt = *billing.UpdatedAt
		}
		cols = append(cols, "billing_status", "billing_plan_key", "billing_active", "billing_updated_at")
		vals = append(vals, arg(billing.Status), arg(billing.PlanKey), arg(billing.Active), arg(billingUpdatedAt))
		updates = append(updates,
			"billing_status = EXCLUDED.billing_status",
			"billing_plan_key = EXCLUDED.billing_plan_key",
			"billing_active = EXCLUDED.billing_active",
			"billing_updated_at = EXCLUDED.billing_updated_at",
		)
	}
	if in.Consent != nil {
		consentedAt := now
		if consent.ConsentedAt != nil {
			consentedAt = *consent.ConsentedAt
		}
		cols = append(cols,
			"consent_email_marketing", "consent_sms_marketing", "consent_discord_dm",
			"consent_proactive_outreach", "consent_topics", "consented_at", "consent_source",
		)
		vals = append(vals,
			arg(consent.EmailMarketing), arg(consent.SMSMarketing), arg(consent.DiscordDM),
			arg(consent.ProactiveOutreach), arg(topicsJSON)+"::jsonb", arg(consentedAt), arg(consent.ConsentSource),
		)
		updates = append(updates,
			"consent_email_marketing = EXCLUDED.consent_email_marketing",
			"consent_sms_marketing = EXCLUDED.consent_sms_marketing",
			"consent_discord_dm = EXCLUDED.consent_discord_dm",
			"consent_proactive_outreach = EXCLUDED.consent_proactive_outreach",
			"consent_topics = EXCLUDED.consent_topics",
			"consented_at = EXCLUDED.consented_at",
			"consent_source = EXCLUDED.consent_source",
		)
	}
	if in.Timezone != nil {
		cols = append(cols, "timezone")
		vals = append(vals, arg(cleanTZ))
		updates = append(updates, "timezone = EXCLUDED.timezone")
	}

	query := `INSERT INTO ` + s.profiles + ` (` + strings.Join(cols, `,`) + `)
VALUES (` + strings.Join(vals, `,`) + `)
ON CONFLICT (scope, user_id) DO UPDATE SET
	` + strings.Join(updates, ",\n\t") + `
WHERE ` + s.profiles + `.erased_at IS NULL
RETURNING ` + profileSelectCols

	execOne := func(row pgx.Row) (profiles.Profile, error) {
		p, qerr := scanProfile(row, cutoff)
		if errors.Is(qerr, pgx.ErrNoRows) {
			return profiles.Profile{}, profiles.ErrErased
		}
		if qerr != nil {
			var pgErr *pgconn.PgError
			if in.Traits != nil && errors.As(qerr, &pgErr) && pgErr.Code == "23514" {
				return profiles.Profile{}, fmt.Errorf("%w: merged traits exceed %d bytes", profiles.ErrInvalid, profiles.MaxTraitsBytes)
			}
			return profiles.Profile{}, fmt.Errorf("profiles: upsert: %w", qerr)
		}
		if in.Traits != nil && len(p.Traits) > 0 {
			raw, mErr := json.Marshal(p.Traits)
			if mErr != nil {
				return profiles.Profile{}, fmt.Errorf("%w: marshal merged traits: %w", profiles.ErrInvalid, mErr)
			}
			if len(raw) > profiles.MaxTraitsBytes {
				return profiles.Profile{}, fmt.Errorf("%w: merged traits exceed %d bytes", profiles.ErrInvalid, profiles.MaxTraitsBytes)
			}
		}
		return p, nil
	}

	needTx := in.Traits != nil || (in.Consent != nil && s.onConsentTx != nil)
	if !needTx {
		return execOne(s.pool.QueryRow(ctx, query, args...))
	}

	var out profiles.Profile
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		p, qerr := execOne(tx.QueryRow(ctx, query, args...))
		if qerr != nil {
			return qerr
		}
		if in.Consent != nil && s.onConsentTx != nil {
			if cerr := s.onConsentTx(ctx, tx, scope, uid, p.Consent); cerr != nil {
				return cerr
			}
		}
		out = p
		return nil
	})
	if err != nil {
		return profiles.Profile{}, err
	}
	return out, nil
}

// UpsertTraits merges validated non-PII traits into the customer's profile in
// scope (setting a trait value to nil removes that key). Returns profiles.ErrErased
// if the user's profile was previously erased.
func (s *Store) UpsertTraits(ctx context.Context, scope, userID string, traits map[string]any) (profiles.Profile, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	clean, err := profiles.ValidateTraits(traits)
	if err != nil {
		return profiles.Profile{}, err
	}
	patchJSON := []byte("{}")
	if len(clean) > 0 {
		patchJSON, err = json.Marshal(clean)
		if err != nil {
			return profiles.Profile{}, fmt.Errorf("%w: marshal traits: %w", profiles.ErrInvalid, err)
		}
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-profiles.ProactiveWindow)

	var out profiles.Profile
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		p, err := scanProfile(tx.QueryRow(ctx,
			`INSERT INTO `+s.profiles+` (scope,user_id,traits,created_at,updated_at)
VALUES ($1,$2,jsonb_strip_nulls($3::jsonb),$4,$4)
ON CONFLICT (scope, user_id) DO UPDATE SET
	traits = jsonb_strip_nulls(`+s.profiles+`.traits || $3::jsonb),
	updated_at = $4
WHERE `+s.profiles+`.erased_at IS NULL
RETURNING `+profileSelectCols,
			scope, uid, patchJSON, now,
		), cutoff)
		if errors.Is(err, pgx.ErrNoRows) {
			return profiles.ErrErased
		}
		if err != nil {
			var pgErr *pgconn.PgError
			if errors.As(err, &pgErr) && pgErr.Code == "23514" {
				return fmt.Errorf("%w: merged traits exceed %d bytes", profiles.ErrInvalid, profiles.MaxTraitsBytes)
			}
			return fmt.Errorf("profiles: upsert traits: %w", err)
		}
		if len(p.Traits) > 0 {
			raw, mErr := json.Marshal(p.Traits)
			if mErr != nil {
				return fmt.Errorf("%w: marshal merged traits: %w", profiles.ErrInvalid, mErr)
			}
			if len(raw) > profiles.MaxTraitsBytes {
				return fmt.Errorf("%w: merged traits exceed %d bytes", profiles.ErrInvalid, profiles.MaxTraitsBytes)
			}
		}
		out = p
		return nil
	})
	if err != nil {
		return profiles.Profile{}, err
	}
	return out, nil
}

// UpdateBilling updates the customer's billing snapshot in scope.
// Returns profiles.ErrErased if the user's profile was previously erased.
func (s *Store) UpdateBilling(ctx context.Context, scope, userID string, b profiles.Billing) (profiles.Profile, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	b, err = profiles.ValidateBilling(b)
	if err != nil {
		return profiles.Profile{}, err
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-profiles.ProactiveWindow)
	billingUpdatedAt := now
	if b.UpdatedAt != nil {
		billingUpdatedAt = *b.UpdatedAt
	}

	p, err := scanProfile(s.pool.QueryRow(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,billing_status,billing_plan_key,billing_active,billing_updated_at,created_at,updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7,$7)
ON CONFLICT (scope, user_id) DO UPDATE SET
	billing_status = EXCLUDED.billing_status,
	billing_plan_key = EXCLUDED.billing_plan_key,
	billing_active = EXCLUDED.billing_active,
	billing_updated_at = EXCLUDED.billing_updated_at,
	updated_at = $7
WHERE `+s.profiles+`.erased_at IS NULL
RETURNING `+profileSelectCols,
		scope, uid, b.Status, b.PlanKey, b.Active, billingUpdatedAt, now,
	), cutoff)
	if errors.Is(err, pgx.ErrNoRows) {
		return profiles.Profile{}, profiles.ErrErased
	}
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("profiles: update billing: %w", err)
	}
	return p, nil
}

// SetConsent replaces the customer's per-channel and per-topic opt-in consent
// flags in scope inside a transaction (invoking Config.OnConsentTx if set).
// Returns profiles.ErrErased if the user's profile was erased.
func (s *Store) SetConsent(ctx context.Context, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	var out profiles.Profile
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var serr error
		out, serr = s.SetConsentTx(ctx, tx, scope, userID, c)
		return serr
	})
	if err != nil {
		return profiles.Profile{}, err
	}
	return out, nil
}

// SetConsentTx replaces the customer's per-channel and per-topic opt-in consent
// flags in scope inside tx and invokes Config.OnConsentTx if set.
// Returns profiles.ErrErased if the user's profile was erased.
func (s *Store) SetConsentTx(ctx context.Context, tx pgx.Tx, scope, userID string, c profiles.Consent) (profiles.Profile, error) {
	if tx == nil {
		return profiles.Profile{}, fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	c, err = profiles.ValidateConsent(c)
	if err != nil {
		return profiles.Profile{}, err
	}
	topicsJSON := []byte("{}")
	if len(c.Topics) > 0 {
		topicsJSON, err = json.Marshal(c.Topics)
		if err != nil {
			return profiles.Profile{}, fmt.Errorf("%w: marshal consent topics: %w", profiles.ErrInvalid, err)
		}
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-profiles.ProactiveWindow)
	consentedAt := now
	if c.ConsentedAt != nil {
		consentedAt = *c.ConsentedAt
	}

	p, err := scanProfile(tx.QueryRow(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,consent_email_marketing,consent_sms_marketing,consent_discord_dm,consent_proactive_outreach,consent_topics,consented_at,consent_source,created_at,updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7::jsonb,$8,$9,$10,$10)
ON CONFLICT (scope, user_id) DO UPDATE SET
	consent_email_marketing = EXCLUDED.consent_email_marketing,
	consent_sms_marketing = EXCLUDED.consent_sms_marketing,
	consent_discord_dm = EXCLUDED.consent_discord_dm,
	consent_proactive_outreach = EXCLUDED.consent_proactive_outreach,
	consent_topics = EXCLUDED.consent_topics,
	consented_at = EXCLUDED.consented_at,
	consent_source = EXCLUDED.consent_source,
	updated_at = $10
WHERE `+s.profiles+`.erased_at IS NULL
RETURNING `+profileSelectCols,
		scope, uid, c.EmailMarketing, c.SMSMarketing, c.DiscordDM, c.ProactiveOutreach, topicsJSON, consentedAt, c.ConsentSource, now,
	), cutoff)
	if errors.Is(err, pgx.ErrNoRows) {
		return profiles.Profile{}, profiles.ErrErased
	}
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("profiles: set consent: %w", err)
	}
	if s.onConsentTx != nil {
		if err := s.onConsentTx(ctx, tx, scope, uid, p.Consent); err != nil {
			return profiles.Profile{}, err
		}
	}
	return p, nil
}

// RevokeChannelConsentTx clears one channel's marketing/opt-in consent flag
// ("email", "sms", or "discord_dm") inside tx without creating a phantom
// profile or failing on an erased user.
func (s *Store) RevokeChannelConsentTx(ctx context.Context, tx pgx.Tx, scope, userID, channel, source string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return err
	}
	var col string
	switch strings.ToLower(strings.TrimSpace(channel)) {
	case "email":
		col = "consent_email_marketing"
	case "sms":
		col = "consent_sms_marketing"
	case "discord_dm":
		col = "consent_discord_dm"
	default:
		return fmt.Errorf("%w: invalid channel %q", profiles.ErrInvalid, channel)
	}
	source = strings.TrimSpace(source)
	if len(source) > profiles.MaxConsentSourceBytes || !utf8.ValidString(source) || strings.ContainsRune(source, 0) {
		return fmt.Errorf("%w: consent_source must be <= %d valid UTF-8 bytes", profiles.ErrInvalid, profiles.MaxConsentSourceBytes)
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	if _, err := tx.Exec(ctx,
		`UPDATE `+s.profiles+` SET `+col+`=false, consent_source=$3, updated_at=$4
WHERE scope=$1 AND user_id=$2 AND erased_at IS NULL`,
		scope, uid, source, now,
	); err != nil {
		return fmt.Errorf("profiles: revoke channel consent: %w", err)
	}
	return nil
}

// SetTimezone validates and updates the customer's IANA timezone in scope.
// Passing an empty string clears the stored timezone. Returns profiles.ErrErased
// if the user's profile was previously erased.
func (s *Store) SetTimezone(ctx context.Context, scope, userID, tz string) (profiles.Profile, error) {
	var out profiles.Profile
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		var serr error
		out, serr = s.SetTimezoneTx(ctx, tx, scope, userID, tz)
		return serr
	})
	if err != nil {
		return profiles.Profile{}, err
	}
	return out, nil
}

// SetTimezoneTx validates and updates the customer's IANA timezone in scope
// inside tx. Returns profiles.ErrErased if the user's profile was erased.
func (s *Store) SetTimezoneTx(ctx context.Context, tx pgx.Tx, scope, userID, tz string) (profiles.Profile, error) {
	if tx == nil {
		return profiles.Profile{}, fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	cleanTZ, err := profiles.ValidateTimezone(tz)
	if err != nil {
		return profiles.Profile{}, err
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	cutoff := now.Add(-profiles.ProactiveWindow)

	p, err := scanProfile(tx.QueryRow(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,timezone,created_at,updated_at
) VALUES ($1,$2,$3,$4,$4)
ON CONFLICT (scope, user_id) DO UPDATE SET
	timezone = EXCLUDED.timezone,
	updated_at = $4
WHERE `+s.profiles+`.erased_at IS NULL
RETURNING `+profileSelectCols,
		scope, uid, cleanTZ, now,
	), cutoff)
	if errors.Is(err, pgx.ErrNoRows) {
		return profiles.Profile{}, profiles.ErrErased
	}
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("profiles: set timezone: %w", err)
	}
	return p, nil
}

// RecordProactiveSend records a proactive outreach send timestamp and updates
// last_proactive_at and the rolling 30-day counter. Returns profiles.ErrErased
// if the user's profile was previously erased.
func (s *Store) RecordProactiveSend(ctx context.Context, scope, userID string, sentAt time.Time) (profiles.Profile, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	if sentAt.IsZero() {
		sentAt = now
	} else {
		sentAt = sentAt.UTC().Truncate(time.Microsecond)
	}
	ref := now
	if sentAt.After(ref) {
		ref = sentAt
	}
	cutoff := ref.Add(-profiles.ProactiveWindow)

	p, err := scanProfile(s.pool.QueryRow(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,last_proactive_at,proactive_count_30d,proactive_send_times,created_at,updated_at
) VALUES (
	$1,$2,$3::timestamptz,
	CASE WHEN $3::timestamptz >= $5::timestamptz THEN 1 ELSE 0 END,
	CASE WHEN $3::timestamptz >= $5::timestamptz THEN ARRAY[$3::timestamptz] ELSE '{}'::timestamptz[] END,
	$4,$4
)
ON CONFLICT (scope, user_id) DO UPDATE SET
	last_proactive_at = GREATEST(coalesce(`+s.profiles+`.last_proactive_at, $3::timestamptz), $3::timestamptz),
	proactive_send_times = coalesce((
		SELECT array_agg(ts ORDER BY ts)
		FROM unnest(array_append(`+s.profiles+`.proactive_send_times, $3::timestamptz)) AS ts
		WHERE ts >= $5::timestamptz
	), '{}'::timestamptz[]),
	proactive_count_30d = coalesce((
		SELECT count(*)::int
		FROM unnest(array_append(`+s.profiles+`.proactive_send_times, $3::timestamptz)) AS ts
		WHERE ts >= $5::timestamptz
	), 0),
	updated_at = $4
WHERE `+s.profiles+`.erased_at IS NULL
RETURNING `+profileSelectCols,
		scope, uid, sentAt, now, cutoff,
	), cutoff)
	if errors.Is(err, pgx.ErrNoRows) {
		return profiles.Profile{}, profiles.ErrErased
	}
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("profiles: record proactive send: %w", err)
	}
	return p, nil
}

// Get loads one customer profile in scope. Returns profiles.ErrNotFound if no
// row exists.
func (s *Store) Get(ctx context.Context, scope, userID string) (profiles.Profile, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	cutoff := s.now().UTC().Truncate(time.Microsecond).Add(-profiles.ProactiveWindow)

	p, err := scanProfile(s.readPool.QueryRow(ctx,
		`SELECT `+profileSelectCols+` FROM `+s.profiles+` WHERE scope=$1 AND user_id=$2`,
		scope, uid,
	), cutoff)
	if errors.Is(err, pgx.ErrNoRows) {
		return profiles.Profile{}, profiles.ErrNotFound
	}
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("profiles: get: %w", err)
	}
	return p, nil
}

// GetTx loads one customer profile in scope inside tx. Returns
// profiles.ErrNotFound if no row exists.
func (s *Store) GetTx(ctx context.Context, tx pgx.Tx, scope, userID string) (profiles.Profile, error) {
	if tx == nil {
		return profiles.Profile{}, fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return profiles.Profile{}, err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return profiles.Profile{}, err
	}
	cutoff := s.now().UTC().Truncate(time.Microsecond).Add(-profiles.ProactiveWindow)

	p, err := scanProfile(tx.QueryRow(ctx,
		`SELECT `+profileSelectCols+` FROM `+s.profiles+` WHERE scope=$1 AND user_id=$2`,
		scope, uid,
	), cutoff)
	if errors.Is(err, pgx.ErrNoRows) {
		return profiles.Profile{}, profiles.ErrNotFound
	}
	if err != nil {
		return profiles.Profile{}, fmt.Errorf("profiles: get: %w", err)
	}
	return p, nil
}

// GetMany loads up to profiles.MaxGetMany customer profiles in scope, keyed by
// canonical lowercase user ID. Missing users are omitted from the returned map.
func (s *Store) GetMany(ctx context.Context, scope string, userIDs []string) (map[string]profiles.Profile, error) {
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	if len(userIDs) == 0 {
		return map[string]profiles.Profile{}, nil
	}
	if len(userIDs) > profiles.MaxGetMany {
		return nil, fmt.Errorf("%w: userIDs exceeds %d entries", profiles.ErrInvalid, profiles.MaxGetMany)
	}
	dedup := make([]string, 0, len(userIDs))
	seen := make(map[string]struct{}, len(userIDs))
	for _, raw := range userIDs {
		uid, err := profiles.ValidateUserID(raw)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[uid]; ok {
			continue
		}
		seen[uid] = struct{}{}
		dedup = append(dedup, uid)
	}

	cutoff := s.now().UTC().Truncate(time.Microsecond).Add(-profiles.ProactiveWindow)
	rows, err := s.readPool.Query(ctx,
		`SELECT `+profileSelectCols+` FROM `+s.profiles+` WHERE scope=$1 AND user_id = ANY($2::uuid[])`,
		scope, dedup,
	)
	if err != nil {
		return nil, fmt.Errorf("profiles: get many: %w", err)
	}
	defer rows.Close()

	out := make(map[string]profiles.Profile, len(dedup))
	for rows.Next() {
		p, err := scanProfile(rows, cutoff)
		if err != nil {
			return nil, fmt.Errorf("profiles: get many scan: %w", err)
		}
		out[p.UserID] = p
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("profiles: get many rows: %w", err)
	}
	return out, nil
}

// EraseUserTx atomically clears a user's traits, billing snapshot, consent
// flags, and proactive outreach counters, and stamps erased_at = now() to fence
// all future writes in scope. It is idempotent and writes a tombstone even if
// no profile existed before erasure. Satisfies inbox.UserEraser.
func (s *Store) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", profiles.ErrInvalid)
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := profiles.ValidateUserID(userID)
	if err != nil {
		return err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	if _, err := tx.Exec(ctx,
		`INSERT INTO `+s.profiles+` (
	scope,user_id,traits,
	billing_status,billing_plan_key,billing_active,billing_updated_at,
	consent_email_marketing,consent_sms_marketing,consent_discord_dm,consent_proactive_outreach,consent_topics,
	consented_at,consent_source,timezone,merged_into_user_id,
	last_proactive_at,proactive_count_30d,proactive_send_times,
	created_at,updated_at,erased_at
) VALUES (
	$1,$2,'{}'::jsonb,
	'','',false,NULL,
	false,false,false,false,'{}'::jsonb,
	NULL,'','',NULL,
	NULL,0,'{}'::timestamptz[],
	$3,$3,$3
)
ON CONFLICT (scope, user_id) DO UPDATE SET
	traits = '{}'::jsonb,
	billing_status = '',
	billing_plan_key = '',
	billing_active = false,
	billing_updated_at = NULL,
	consent_email_marketing = false,
	consent_sms_marketing = false,
	consent_discord_dm = false,
	consent_proactive_outreach = false,
	consent_topics = '{}'::jsonb,
	consented_at = NULL,
	consent_source = '',
	timezone = '',
	merged_into_user_id = NULL,
	last_proactive_at = NULL,
	proactive_count_30d = 0,
	proactive_send_times = '{}'::timestamptz[],
	updated_at = $3,
	erased_at = coalesce(`+s.profiles+`.erased_at, $3)`,
		scope, uid, now,
	); err != nil {
		return fmt.Errorf("profiles: erase user: %w", err)
	}
	return nil
}
