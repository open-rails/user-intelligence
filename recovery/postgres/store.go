// Package postgres stores purchase recovery jobs, per-channel marketing
// consents, and payment-failure velocity records on a host-owned PostgreSQL
// pool. Hosts migrate explicitly before use; this package never owns the pool.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/recovery"
)

const (
	defaultProcessLimit = 50
	defaultListLimit    = 50
	maxListLimit        = 500
	defaultRunInterval  = 15 * time.Second
	settleTimeout       = 5 * time.Second
)

// Config binds a recovery store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// Policy overrides default delays, cooldowns, caps, velocity limits,
	// optional features (SMS, browse_abandonment), and attribution window.
	Policy recovery.Policy
	// Entitlements checks whether a user already has active access to any target
	// product right before dispatch. Always invoked outside Postgres row locks.
	Entitlements recovery.EntitlementChecker
	// Dispatcher delivers due recovery jobs. Always invoked outside Postgres row locks.
	Dispatcher recovery.Dispatcher
	// Outbox, when set, cancels queued "recovery:" messages in the same
	// transaction when RecordPurchase suppresses pending recovery jobs.
	Outbox *outbox.Outbox
	// SMSOutbox, when set and distinct from Outbox, also cancels queued
	// "recovery:" messages on RecordPurchase.
	SMSOutbox *outbox.Outbox
	// Logger records worker errors; nil uses slog.Default().
	Logger *slog.Logger
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store persists recovery jobs and per-channel consents across scopes in one schema.
type Store struct {
	pool         *pgxpool.Pool
	consents     string
	jobs         string
	failures     string
	policy       recovery.Policy
	entitlements recovery.EntitlementChecker
	dispatcher   recovery.Dispatcher
	outbox       *outbox.Outbox
	smsOutbox    *outbox.Outbox
	log          *slog.Logger
	now          func() time.Time
}

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", recovery.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	if err := cfg.Policy.Validate(); err != nil {
		return nil, err
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Store{
		pool:         pool,
		consents:     schema + `.marketing_consents`,
		jobs:         schema + `.recovery_jobs`,
		failures:     schema + `.recovery_payment_failures`,
		policy:       cfg.Policy.WithDefaults(),
		entitlements: cfg.Entitlements,
		dispatcher:   cfg.Dispatcher,
		outbox:       cfg.Outbox,
		smsOutbox:    cfg.SMSOutbox,
		log:          log,
		now:          now,
	}, nil
}

// SetConsent upserts a user's marketing consent for one channel in scope.
// Opting in to SMS requires a non-empty DisclosureVersion.
func (s *Store) SetConsent(ctx context.Context, in recovery.ConsentInput) (recovery.Consent, error) {
	norm, err := recovery.ValidateConsentInput(in)
	if err != nil {
		return recovery.Consent{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	var out recovery.Consent
	err = s.pool.QueryRow(ctx, `INSERT INTO `+s.consents+` (
	scope,user_id,channel,opted_in,source,disclosure_version,updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (scope, user_id, channel) DO UPDATE SET
	opted_in = EXCLUDED.opted_in,
	source = EXCLUDED.source,
	disclosure_version = EXCLUDED.disclosure_version,
	updated_at = EXCLUDED.updated_at
RETURNING scope,user_id::text,channel,opted_in,source,disclosure_version,updated_at`,
		norm.Scope, norm.UserID, norm.Channel, norm.OptedIn, norm.Source, norm.DisclosureVersion, now,
	).Scan(&out.Scope, &out.UserID, &out.Channel, &out.OptedIn, &out.Source, &out.DisclosureVersion, &out.UpdatedAt)
	if err != nil {
		return recovery.Consent{}, fmt.Errorf("recovery: set consent: %w", err)
	}
	out.UpdatedAt = out.UpdatedAt.UTC()
	return out, nil
}

// GetConsent loads one user's consent record for a single channel in scope.
func (s *Store) GetConsent(ctx context.Context, scope, userID string, ch recovery.ConsentChannel) (recovery.Consent, bool, error) {
	scope, err := recovery.ValidateScope(scope)
	if err != nil {
		return recovery.Consent{}, false, err
	}
	uid, err := recovery.ValidateUserID(userID)
	if err != nil {
		return recovery.Consent{}, false, err
	}
	ch = recovery.ConsentChannel(strings.ToLower(strings.TrimSpace(string(ch))))
	if !ch.Valid() {
		return recovery.Consent{}, false, fmt.Errorf("%w: consent channel must be email, discord, or sms", recovery.ErrInvalid)
	}
	var out recovery.Consent
	err = s.pool.QueryRow(ctx, `SELECT scope,user_id::text,channel,opted_in,source,disclosure_version,updated_at
FROM `+s.consents+`
WHERE scope=$1 AND user_id=$2 AND channel=$3`, scope, uid, ch,
	).Scan(&out.Scope, &out.UserID, &out.Channel, &out.OptedIn, &out.Source, &out.DisclosureVersion, &out.UpdatedAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return recovery.Consent{}, false, nil
	}
	if err != nil {
		return recovery.Consent{}, false, fmt.Errorf("recovery: get consent: %w", err)
	}
	out.UpdatedAt = out.UpdatedAt.UTC()
	return out, true, nil
}

// HasConsent reports whether userID is opted in for ch in scope. For SMS,
// it additionally requires a non-empty DisclosureVersion.
func (s *Store) HasConsent(ctx context.Context, scope, userID string, ch recovery.ConsentChannel) (bool, error) {
	c, ok, err := s.GetConsent(ctx, scope, userID, ch)
	if err != nil || !ok || !c.OptedIn {
		return false, err
	}
	if c.Channel == recovery.ConsentSMS && strings.TrimSpace(c.DisclosureVersion) == "" {
		return false, nil
	}
	return true, nil
}

const jobColumns = `id::text,scope,user_id::text,rule_kind,channel,dedupe_key,status,due_at,
coalesce(checkout_session_id,''),product_keys,coalesce(decline_cause,''),coalesce(decline_reason,''),
payload,sent_at,coalesce(suppressed_reason,''),recovered_at,coalesce(recovered_checkout_session_id,''),
recovered_amount,coalesce(recovered_currency,''),coalesce(attribution_kind,''),created_at,updated_at`

func scanJob(row pgx.Row) (recovery.Job, error) {
	var j recovery.Job
	var payloadRaw []byte
	var attrKind string
	err := row.Scan(
		&j.ID,
		&j.Scope,
		&j.UserID,
		&j.RuleKind,
		&j.Channel,
		&j.DedupeKey,
		&j.Status,
		&j.DueAt,
		&j.CheckoutSessionID,
		&j.ProductKeys,
		&j.DeclineCause,
		&j.DeclineReason,
		&payloadRaw,
		&j.SentAt,
		&j.SuppressedReason,
		&j.RecoveredAt,
		&j.RecoveredCheckoutSessionID,
		&j.RecoveredAmount,
		&j.RecoveredCurrency,
		&attrKind,
		&j.CreatedAt,
		&j.UpdatedAt,
	)
	if err != nil {
		return recovery.Job{}, err
	}
	j.DueAt = j.DueAt.UTC()
	j.CreatedAt = j.CreatedAt.UTC()
	j.UpdatedAt = j.UpdatedAt.UTC()
	if j.SentAt != nil {
		t := j.SentAt.UTC()
		j.SentAt = &t
	}
	if j.RecoveredAt != nil {
		t := j.RecoveredAt.UTC()
		j.RecoveredAt = &t
	}
	j.AttributionKind = recovery.AttributionKind(attrKind)
	if len(payloadRaw) > 0 {
		var m map[string]any
		if err := json.Unmarshal(payloadRaw, &m); err != nil {
			return recovery.Job{}, err
		}
		if len(m) > 0 {
			j.Payload = m
		}
	}
	if len(j.ProductKeys) == 0 {
		j.ProductKeys = nil
	}
	return j, nil
}

// Schedule schedules one recovery job idempotently by (scope, dedupe_key).
// It returns (job, true, nil) when a new scheduled job was inserted, or
// (job, false, nil) when ignored (livemode=false, disabled browse_abandonment,
// non-recoverable payment decline), suppressed for abuse/velocity, or already
// present under dedupe_key.
func (s *Store) Schedule(ctx context.Context, in recovery.ScheduleInput) (recovery.Job, bool, error) {
	norm, err := recovery.ValidateScheduleInput(in, s.policy.DefaultChannel)
	if err != nil {
		return recovery.Job{}, false, err
	}
	// Test-mode guard: livemode == false NEVER schedules or sends recovery jobs.
	if !norm.Livemode {
		return recovery.Job{}, false, nil
	}
	if norm.RuleKind == recovery.RuleBrowseAbandonment && !s.policy.BrowseAbandonmentEnabled {
		return recovery.Job{}, false, nil
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	dueAt := norm.DueAt
	if dueAt.IsZero() {
		dueAt = now.Add(s.policy.DelayFor(norm.RuleKind))
	}

	if norm.RuleKind == recovery.RuleFailedFirstPayment {
		return s.scheduleFailedPayment(ctx, norm, now, dueAt)
	}
	return s.insertJob(ctx, s.pool, norm, recovery.StatusScheduled, "", now, dueAt)
}

func (s *Store) scheduleFailedPayment(ctx context.Context, norm recovery.ScheduleInput, now, dueAt time.Time) (recovery.Job, bool, error) {
	var (
		job       recovery.Job
		scheduled bool
	)
	err := pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// Record the live failed payment attempt idempotently by dedupe_key so
		// webhook retries do not inflate velocity counts, while non-recoverable
		// declines still contribute to card-tester velocity detection.
		if _, err := tx.Exec(ctx, `INSERT INTO `+s.failures+` (
	scope,user_id,dedupe_key,decline_cause,decline_reason,suspected_abuse,occurred_at
) VALUES ($1,$2,$3,$4,$5,$6,$7)
ON CONFLICT (scope, dedupe_key) DO NOTHING`,
			norm.Scope, norm.UserID, norm.DedupeKey, norm.DeclineCause, norm.DeclineReason, norm.SuspectedAbuse, now,
		); err != nil {
			return fmt.Errorf("recovery: record payment failure: %w", err)
		}

		// Idempotent replay check: if this dedupe_key already has a job, return it.
		existing, err := scanJob(tx.QueryRow(ctx,
			`SELECT `+jobColumns+` FROM `+s.jobs+` WHERE scope=$1 AND dedupe_key=$2`,
			norm.Scope, norm.DedupeKey,
		))
		if err == nil {
			job = existing
			scheduled = false
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("recovery: lookup dedupe_key: %w", err)
		}

		if norm.SuspectedAbuse {
			j, _, err := s.insertJobTx(ctx, tx, norm, recovery.StatusSuppressedAbuse, "suspected_abuse", now, dueAt)
			if err != nil {
				return err
			}
			if err := s.suppressPendingFailedPaymentsTx(ctx, tx, norm.Scope, norm.UserID, "suspected_abuse", now); err != nil {
				return err
			}
			job = j
			scheduled = false
			return nil
		}

		// Strict recoverable-cause allowlist (hard-excludes fraud, merchant, unknown).
		if !recovery.IsRecoverableFailure(norm.DeclineCause, norm.DeclineReason, false) {
			return nil
		}

		// Card-tester velocity guard (>= 3 in 15m or >= 5 in 24h).
		exceeded, reason, err := s.checkVelocity(ctx, tx, norm.Scope, norm.UserID, now)
		if err != nil {
			return err
		}
		if exceeded {
			j, _, err := s.insertJobTx(ctx, tx, norm, recovery.StatusSuppressedAbuse, reason, now, dueAt)
			if err != nil {
				return err
			}
			if err := s.suppressPendingFailedPaymentsTx(ctx, tx, norm.Scope, norm.UserID, reason, now); err != nil {
				return err
			}
			job = j
			scheduled = false
			return nil
		}

		j, inserted, err := s.insertJobTx(ctx, tx, norm, recovery.StatusScheduled, "", now, dueAt)
		if err != nil {
			return err
		}
		job = j
		scheduled = inserted
		return nil
	})
	if err != nil {
		return recovery.Job{}, false, err
	}
	return job, scheduled, nil
}

func (s *Store) suppressPendingFailedPaymentsTx(ctx context.Context, tx pgx.Tx, scope, userID, reason string, now time.Time) error {
	_, err := tx.Exec(ctx, `UPDATE `+s.jobs+`
SET status='suppressed_abuse', suppressed_reason=$3, updated_at=$4
WHERE scope=$1 AND user_id=$2 AND rule_kind='failed_first_payment' AND status='scheduled'`,
		scope, userID, reason, now,
	)
	if err != nil {
		return fmt.Errorf("recovery: suppress pending failed payments: %w", err)
	}
	return nil
}

type queryRower interface {
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func (s *Store) checkVelocity(ctx context.Context, q queryRower, scope, userID string, now time.Time) (bool, string, error) {
	shortCutoff := now.Add(-s.policy.VelocityShortWindow)
	longCutoff := now.Add(-s.policy.VelocityLongWindow)
	var shortCount, longCount int
	err := q.QueryRow(ctx, `SELECT
	count(*) FILTER (WHERE occurred_at >= $3)::int,
	count(*) FILTER (WHERE occurred_at >= $4)::int
FROM `+s.failures+`
WHERE scope=$1 AND user_id=$2 AND occurred_at >= $4`,
		scope, userID, shortCutoff, longCutoff,
	).Scan(&shortCount, &longCount)
	if err != nil {
		return false, "", fmt.Errorf("recovery: velocity check: %w", err)
	}
	if shortCount >= s.policy.VelocityShortLimit {
		return true, "velocity_15m", nil
	}
	if longCount >= s.policy.VelocityLongLimit {
		return true, "velocity_24h", nil
	}
	return false, "", nil
}

func (s *Store) insertJob(ctx context.Context, q queryRower, norm recovery.ScheduleInput, status recovery.JobStatus, suppressedReason string, now, dueAt time.Time) (recovery.Job, bool, error) {
	return s.insertJobTx(ctx, q, norm, status, suppressedReason, now, dueAt)
}

func (s *Store) insertJobTx(ctx context.Context, q queryRower, norm recovery.ScheduleInput, status recovery.JobStatus, suppressedReason string, now, dueAt time.Time) (recovery.Job, bool, error) {
	payloadJSON := []byte("{}")
	if len(norm.Payload) > 0 {
		var err error
		payloadJSON, err = json.Marshal(norm.Payload)
		if err != nil {
			return recovery.Job{}, false, fmt.Errorf("%w: marshal payload: %w", recovery.ErrInvalid, err)
		}
	}
	productKeys := norm.ProductKeys
	if productKeys == nil {
		productKeys = []string{}
	}
	j, err := scanJob(q.QueryRow(ctx, `INSERT INTO `+s.jobs+` (
	scope,user_id,rule_kind,channel,dedupe_key,status,due_at,
	checkout_session_id,product_keys,decline_cause,decline_reason,
	payload,suppressed_reason,created_at,updated_at
) VALUES (
	$1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12::jsonb,$13,$14,$14
) ON CONFLICT (scope, dedupe_key) DO NOTHING
RETURNING `+jobColumns,
		norm.Scope, norm.UserID, norm.RuleKind, norm.Channel, norm.DedupeKey, status, dueAt,
		nullableText(norm.CheckoutSessionID), productKeys, nullableText(norm.DeclineCause), nullableText(norm.DeclineReason),
		payloadJSON, nullableText(suppressedReason), now,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		existing, selErr := scanJob(q.QueryRow(ctx,
			`SELECT `+jobColumns+` FROM `+s.jobs+` WHERE scope=$1 AND dedupe_key=$2`,
			norm.Scope, norm.DedupeKey,
		))
		if selErr != nil {
			return recovery.Job{}, false, fmt.Errorf("recovery: load existing dedupe_key: %w", selErr)
		}
		return existing, false, nil
	}
	if err != nil {
		return recovery.Job{}, false, fmt.Errorf("recovery: insert job: %w", err)
	}
	return j, status == recovery.StatusScheduled, nil
}

// HandleBillingEvent processes checkout_created, payment_failed, checkout_paid,
// and subscription_created events. Test-mode events (Livemode == false) are
// safely ignored.
func (s *Store) HandleBillingEvent(ctx context.Context, ev recovery.BillingEvent) error {
	if !ev.Kind.Valid() {
		return fmt.Errorf("%w: unknown billing event kind %q", recovery.ErrInvalid, ev.Kind)
	}
	if _, err := recovery.ValidateScope(ev.Scope); err != nil {
		return err
	}
	if _, err := recovery.ValidateUserID(ev.UserID); err != nil {
		return err
	}
	// Test-mode guard: never schedule, suppress, or attribute on test-mode events.
	if !ev.Livemode {
		return nil
	}
	occurredAt := ev.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = s.now().UTC().Truncate(time.Microsecond)
	} else {
		occurredAt = occurredAt.UTC().Truncate(time.Microsecond)
	}

	switch ev.Kind {
	case recovery.EventCheckoutCreated:
		baseKey := firstNonEmpty(ev.DedupeKey, prefixIfSet("abandoned_checkout:", ev.CheckoutSessionID), prefixIfSet("abandoned_checkout:", ev.EventID))
		if baseKey == "" {
			return fmt.Errorf("%w: checkout_created requires dedupe_key, checkout_session_id, or event_id", recovery.ErrInvalid)
		}
		step1Payload := clonePayloadWithStep(ev.Payload, 1, s.policy.AbandonedCheckoutStep2Delay > 0)
		if _, _, err := s.Schedule(ctx, recovery.ScheduleInput{
			Scope:             ev.Scope,
			UserID:            ev.UserID,
			RuleKind:          recovery.RuleAbandonedCheckout,
			Channel:           ev.Channel,
			DedupeKey:         baseKey,
			DueAt:             occurredAt.Add(s.policy.AbandonedCheckoutDelay),
			CheckoutSessionID: ev.CheckoutSessionID,
			ProductKeys:       ev.ProductKeys,
			Livemode:          true,
			Payload:           step1Payload,
		}); err != nil {
			return err
		}
		if s.policy.AbandonedCheckoutStep2Delay > 0 {
			step2Payload := clonePayloadWithStep(ev.Payload, 2, true)
			if _, _, err := s.Schedule(ctx, recovery.ScheduleInput{
				Scope:             ev.Scope,
				UserID:            ev.UserID,
				RuleKind:          recovery.RuleAbandonedCheckout,
				Channel:           ev.Channel,
				DedupeKey:         baseKey + ":step2",
				DueAt:             occurredAt.Add(s.policy.AbandonedCheckoutStep2Delay),
				CheckoutSessionID: ev.CheckoutSessionID,
				ProductKeys:       ev.ProductKeys,
				Livemode:          true,
				Payload:           step2Payload,
			}); err != nil {
				return err
			}
		}
		return nil

	case recovery.EventPaymentFailed:
		dedupeKey := firstNonEmpty(ev.DedupeKey, prefixIfSet("failed_first_payment:", ev.EventID), prefixIfSet("failed_first_payment:", ev.CheckoutSessionID))
		if dedupeKey == "" {
			return fmt.Errorf("%w: payment_failed requires dedupe_key, event_id, or checkout_session_id", recovery.ErrInvalid)
		}
		_, _, err := s.Schedule(ctx, recovery.ScheduleInput{
			Scope:             ev.Scope,
			UserID:            ev.UserID,
			RuleKind:          recovery.RuleFailedFirstPayment,
			Channel:           ev.Channel,
			DedupeKey:         dedupeKey,
			DueAt:             occurredAt.Add(s.policy.FailedPaymentDelay),
			CheckoutSessionID: ev.CheckoutSessionID,
			ProductKeys:       ev.ProductKeys,
			DeclineCause:      ev.DeclineCause,
			DeclineReason:     ev.DeclineReason,
			SuspectedAbuse:    ev.SuspectedAbuse,
			Livemode:          true,
			Payload:           ev.Payload,
		})
		return err

	case recovery.EventCheckoutPaid, recovery.EventSubscriptionCreated:
		_, err := s.RecordPurchase(ctx, recovery.PurchaseInput{
			Scope:             ev.Scope,
			UserID:            ev.UserID,
			CheckoutSessionID: ev.CheckoutSessionID,
			Amount:            ev.Amount,
			Currency:          ev.Currency,
			DirectJobID:       ev.DirectJobID,
			PurchasedAt:       occurredAt,
		})
		return err
	}
	return nil
}

// RecordPurchase atomically suppresses all scheduled recovery jobs for
// (scope, userID), cancels any queued "recovery:" outbox messages in the same
// transaction, and attributes the purchase to the matching sent recovery job
// within the attribution window (default 7 days; direct_link if DirectJobID
// matches, else window_7d).
func (s *Store) RecordPurchase(ctx context.Context, in recovery.PurchaseInput) (recovery.PurchaseResult, error) {
	norm, err := recovery.ValidatePurchaseInput(in)
	if err != nil {
		return recovery.PurchaseResult{}, err
	}
	purchasedAt := norm.PurchasedAt
	if purchasedAt.IsZero() {
		purchasedAt = s.now().UTC().Truncate(time.Microsecond)
	}
	windowStart := purchasedAt.Add(-s.policy.AttributionWindow)
	var amountArg any
	if norm.Amount > 0 || norm.Currency != "" {
		amountArg = norm.Amount
	}

	var res recovery.PurchaseResult
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		// 1. Suppress all scheduled jobs for (scope, userID).
		tag, err := tx.Exec(ctx, `UPDATE `+s.jobs+`
SET status='suppressed_purchased', suppressed_reason='purchased', updated_at=$3
WHERE scope=$1 AND user_id=$2 AND status='scheduled'`,
			norm.Scope, norm.UserID, purchasedAt,
		)
		if err != nil {
			return fmt.Errorf("recovery: suppress scheduled jobs: %w", err)
		}
		res.SuppressedJobs = tag.RowsAffected()

		// 2. Cancel queued outbox messages with prefix "recovery:".
		if err := s.cancelOutboxTx(ctx, tx, norm.Scope, norm.UserID); err != nil {
			return err
		}

		// 3. Attribute purchase: direct_link first if DirectJobID matches, else window_7d.
		if norm.DirectJobID != "" {
			var attributedID string
			err := tx.QueryRow(ctx, `UPDATE `+s.jobs+`
SET recovered_at=$4,
    recovered_checkout_session_id=NULLIF($5,''),
    recovered_amount=$6,
    recovered_currency=NULLIF($7,''),
    attribution_kind='direct_link',
    updated_at=$4
WHERE scope=$1 AND user_id=$2 AND id=$3
  AND status='sent'
  AND recovered_at IS NULL
  AND sent_at <= $4
  AND sent_at >= $8
RETURNING id::text`,
				norm.Scope, norm.UserID, norm.DirectJobID, purchasedAt,
				norm.CheckoutSessionID, amountArg, norm.Currency, windowStart,
			).Scan(&attributedID)
			if err == nil {
				res.AttributedJobID = attributedID
				res.AttributionKind = recovery.AttributionDirectLink
				return nil
			}
			if !errors.Is(err, pgx.ErrNoRows) {
				return fmt.Errorf("recovery: direct attribution: %w", err)
			}
		}

		var attributedID string
		err = tx.QueryRow(ctx, `UPDATE `+s.jobs+`
SET recovered_at=$3,
    recovered_checkout_session_id=NULLIF($4,''),
    recovered_amount=$5,
    recovered_currency=NULLIF($6,''),
    attribution_kind='window_7d',
    updated_at=$3
WHERE (scope, id) IN (
	SELECT scope, id FROM `+s.jobs+`
	WHERE scope=$1 AND user_id=$2
	  AND status='sent'
	  AND recovered_at IS NULL
	  AND sent_at <= $3
	  AND sent_at >= $7
	ORDER BY sent_at DESC, id DESC
	LIMIT 1
	FOR UPDATE SKIP LOCKED
)
RETURNING id::text`,
			norm.Scope, norm.UserID, purchasedAt,
			norm.CheckoutSessionID, amountArg, norm.Currency, windowStart,
		).Scan(&attributedID)
		if err == nil {
			res.AttributedJobID = attributedID
			res.AttributionKind = recovery.AttributionWindow7d
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return fmt.Errorf("recovery: window attribution: %w", err)
		}
		return nil
	})
	if err != nil {
		return recovery.PurchaseResult{}, err
	}
	return res, nil
}

func (s *Store) cancelOutboxTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	if s.outbox != nil {
		scoped, err := s.outbox.ForScope(scope)
		if err != nil {
			return fmt.Errorf("recovery: outbox scope: %w", err)
		}
		if err := scoped.CancelTx(ctx, tx, userID, recovery.MessageIDPrefix); err != nil {
			return fmt.Errorf("recovery: cancel outbox messages: %w", err)
		}
	}
	if s.smsOutbox != nil && s.smsOutbox != s.outbox {
		scoped, err := s.smsOutbox.ForScope(scope)
		if err != nil {
			return fmt.Errorf("recovery: sms outbox scope: %w", err)
		}
		if err := scoped.CancelTx(ctx, tx, userID, recovery.MessageIDPrefix); err != nil {
			return fmt.Errorf("recovery: cancel sms outbox messages: %w", err)
		}
	}
	return nil
}

// ProcessDue claims up to limit scheduled jobs due at or before now using
// FOR UPDATE SKIP LOCKED, releases all DB locks before calling EntitlementChecker
// and Dispatcher, enforces consent/cooldown/cap/entitlement rules, and records
// final job outcomes. It returns the number of jobs claimed.
func (s *Store) ProcessDue(ctx context.Context, now time.Time, limit int) (int, error) {
	if now.IsZero() {
		now = s.now().UTC().Truncate(time.Microsecond)
	} else {
		now = now.UTC().Truncate(time.Microsecond)
	}
	if limit <= 0 {
		limit = defaultProcessLimit
	}

	// Claim in a single auto-commit UPDATE ... RETURNING so locks are released
	// and the pool connection is returned BEFORE any network/host callbacks run.
	rows, err := s.pool.Query(ctx, `UPDATE `+s.jobs+`
SET status='processing', updated_at=$1
WHERE (scope, id) IN (
	SELECT scope, id FROM `+s.jobs+`
	WHERE status='scheduled' AND due_at <= $1
	ORDER BY due_at ASC, id ASC
	LIMIT $2
	FOR UPDATE SKIP LOCKED
)
RETURNING `+jobColumns, now, limit)
	if err != nil {
		return 0, fmt.Errorf("recovery: claim due jobs: %w", err)
	}
	claimed, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (recovery.Job, error) {
		return scanJob(row)
	})
	if err != nil {
		return 0, fmt.Errorf("recovery: scan due jobs: %w", err)
	}

	for _, job := range claimed {
		if err := s.processJob(ctx, job, now); err != nil {
			return len(claimed), err
		}
	}
	return len(claimed), nil
}

func (s *Store) processJob(ctx context.Context, job recovery.Job, now time.Time) error {
	// 1. Velocity guard re-check for failed_first_payment.
	if job.RuleKind == recovery.RuleFailedFirstPayment {
		exceeded, reason, err := s.checkVelocity(ctx, s.pool, job.Scope, job.UserID, now)
		if err != nil {
			return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, boundedErr(err), nil, now)
		}
		if exceeded {
			return s.settle(ctx, job.Scope, job.ID, recovery.StatusSuppressedAbuse, job.Channel, job.Payload, reason, nil, now)
		}
	}

	// 2. Per-channel consent & SMS enablement check.
	ok, reason, smsDisclosure, err := s.checkChannelConsent(ctx, job.Scope, job.UserID, job.RuleKind, job.Channel)
	if err != nil {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, boundedErr(err), nil, now)
	}
	if !ok {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusSuppressedConsent, job.Channel, job.Payload, reason, nil, now)
	}
	job.SMSDisclosureVersion = smsDisclosure

	// 3. Per-rule cooldown and global 30-day frequency cap.
	capped, capReason, err := s.checkCooldownAndCap(ctx, job, now)
	if err != nil {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, boundedErr(err), nil, now)
	}
	if capped {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusSuppressedCap, job.Channel, job.Payload, capReason, nil, now)
	}

	// 4. Entitlement check — strictly OUTSIDE Postgres transactions and row locks!
	if s.entitlements != nil {
		hasAccess, err := s.entitlements.HasActiveAccess(ctx, job.Scope, job.UserID, job.ProductKeys)
		if err != nil {
			return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, "entitlement_check_error: "+err.Error(), nil, now)
		}
		if hasAccess {
			return s.settle(ctx, job.Scope, job.ID, recovery.StatusSuppressedEntitled, job.Channel, job.Payload, "active_entitlement", nil, now)
		}
	}

	// 5. Dispatch — strictly OUTSIDE Postgres transactions and row locks!
	if s.dispatcher == nil {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, "no_dispatcher", nil, now)
	}
	dispatchErr := s.dispatcher.Dispatch(ctx, job)
	if dispatchErr == nil {
		sentAt := now
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusSent, job.Channel, job.Payload, "", &sentAt, now)
	}

	// 6. Clean non-retryable Discord 50007 fallback.
	if job.Channel == recovery.ChannelDiscord && errors.Is(dispatchErr, recovery.ErrDiscordDMsClosed) {
		return s.handleDiscordFallback(ctx, job, now)
	}

	return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, boundedErr(dispatchErr), nil, now)
}

func (s *Store) handleDiscordFallback(ctx context.Context, job recovery.Job, now time.Time) error {
	fallback := s.policy.DiscordFallbackChannel
	if fallback == "" || fallback == recovery.ChannelDiscord {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, "discord_dms_closed", nil, now)
	}
	ok, reason, smsDisclosure, err := s.checkChannelConsent(ctx, job.Scope, job.UserID, job.RuleKind, fallback)
	if err != nil {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, boundedErr(err), nil, now)
	}
	if !ok {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusSuppressedConsent, job.Channel, job.Payload, "discord_dms_closed:"+reason, nil, now)
	}

	fbJob := job
	fbJob.Channel = fallback
	fbJob.SMSDisclosureVersion = smsDisclosure
	fbPayload := map[string]any{}
	if len(job.Payload) > 0 {
		maps.Copy(fbPayload, job.Payload)
	}
	fbPayload["fallback_from"] = string(recovery.ChannelDiscord)
	fbJob.Payload = fbPayload

	if err := s.dispatcher.Dispatch(ctx, fbJob); err != nil {
		return s.settle(ctx, job.Scope, job.ID, recovery.StatusFailed, job.Channel, job.Payload, "discord_fallback_failed: "+err.Error(), nil, now)
	}
	sentAt := now
	return s.settle(ctx, job.Scope, job.ID, recovery.StatusSent, fallback, fbPayload, "", &sentAt, now)
}

func (s *Store) checkChannelConsent(ctx context.Context, scope, userID string, rule recovery.RuleKind, ch recovery.Channel) (ok bool, reason, smsDisclosure string, err error) {
	switch ch {
	case recovery.ChannelEmail:
		optedIn, err := s.HasConsent(ctx, scope, userID, recovery.ConsentEmail)
		if err != nil {
			return false, "", "", err
		}
		if !optedIn {
			return false, "missing_email_consent", "", nil
		}
		return true, "", "", nil

	case recovery.ChannelDiscord:
		optedIn, err := s.HasConsent(ctx, scope, userID, recovery.ConsentDiscord)
		if err != nil {
			return false, "", "", err
		}
		if !optedIn {
			return false, "missing_discord_consent", "", nil
		}
		return true, "", "", nil

	case recovery.ChannelSMS:
		if !s.policy.SMSEnabled {
			return false, "sms_disabled", "", nil
		}
		c, found, err := s.GetConsent(ctx, scope, userID, recovery.ConsentSMS)
		if err != nil {
			return false, "", "", err
		}
		if !found || !c.OptedIn || strings.TrimSpace(c.DisclosureVersion) == "" {
			return false, "missing_sms_consent", "", nil
		}
		return true, "", c.DisclosureVersion, nil

	case recovery.ChannelInbox:
		if rule == recovery.RuleBrowseAbandonment {
			// browse_abandonment requires explicit opt-in.
			var optedIn bool
			err := s.pool.QueryRow(ctx, `SELECT EXISTS (
	SELECT 1 FROM `+s.consents+`
	WHERE scope=$1 AND user_id=$2 AND opted_in=true
)`, scope, userID).Scan(&optedIn)
			if err != nil {
				return false, "", "", fmt.Errorf("recovery: check browse opt-in: %w", err)
			}
			if !optedIn {
				return false, "missing_browse_consent", "", nil
			}
		}
		return true, "", "", nil

	default:
		return false, "unsupported_channel", "", nil
	}
}

func (s *Store) checkCooldownAndCap(ctx context.Context, job recovery.Job, now time.Time) (bool, string, error) {
	ruleCutoff := now.Add(-s.policy.CooldownFor(job.RuleKind))
	globalCutoff := now.Add(-s.policy.GlobalCapWindow)

	step := payloadStep(job.Payload)
	var ruleSent, globalSent int
	err := s.pool.QueryRow(ctx, `SELECT
	count(*) FILTER (
		WHERE rule_kind=$3
		  AND sent_at >= $4
		  AND NOT ($6 = 2 AND $7 <> '' AND checkout_session_id = $7 AND coalesce(payload->>'step', '1') = '1')
	)::int,
	count(*) FILTER (WHERE sent_at >= $5)::int
FROM `+s.jobs+`
WHERE scope=$1 AND user_id=$2 AND status='sent' AND sent_at >= LEAST($4, $5)`,
		job.Scope, job.UserID, job.RuleKind, ruleCutoff, globalCutoff, step, job.CheckoutSessionID,
	).Scan(&ruleSent, &globalSent)
	if err != nil {
		return false, "", fmt.Errorf("recovery: cooldown/cap check: %w", err)
	}
	if ruleSent >= 1 {
		return true, "rule_cooldown", nil
	}
	if globalSent >= s.policy.GlobalCapCount {
		return true, "global_cap", nil
	}
	return false, "", nil
}

func (s *Store) settle(ctx context.Context, scope, jobID string, status recovery.JobStatus, ch recovery.Channel, payload map[string]any, reason string, sentAt *time.Time, now time.Time) error {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), settleTimeout)
	defer cancel()
	payloadJSON := []byte("{}")
	if len(payload) > 0 {
		var err error
		payloadJSON, err = json.Marshal(payload)
		if err != nil {
			return fmt.Errorf("recovery: marshal settled payload: %w", err)
		}
	}
	_, err := s.pool.Exec(sctx, `UPDATE `+s.jobs+`
SET status=$3,
    channel=$4,
    payload=$5::jsonb,
    suppressed_reason=$6,
    sent_at=$7,
    updated_at=$8
WHERE scope=$1 AND id=$2 AND status='processing'`,
		scope, jobID, status, ch, payloadJSON, nullableText(boundedReason(reason)), sentAt, now,
	)
	if err != nil {
		return fmt.Errorf("recovery: settle job %s: %w", jobID, err)
	}
	return nil
}

// Run polls ProcessDue on every interval (default 15s) until ctx is cancelled,
// returning ctx.Err().
func (s *Store) Run(ctx context.Context, interval time.Duration) error {
	if interval <= 0 {
		interval = defaultRunInterval
	}
	tick := time.NewTicker(interval)
	defer tick.Stop()
	for {
		for {
			n, err := s.ProcessDue(ctx, s.now().UTC(), defaultProcessLimit)
			if err != nil && ctx.Err() == nil {
				s.log.ErrorContext(ctx, "recovery: process due failed", "error", err)
			}
			if err != nil || n < defaultProcessLimit {
				break
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		}
	}
}

// GetJob loads a single recovery job by (scope, jobID).
func (s *Store) GetJob(ctx context.Context, scope, jobID string) (recovery.Job, bool, error) {
	scope, err := recovery.ValidateScope(scope)
	if err != nil {
		return recovery.Job{}, false, err
	}
	jid, err := recovery.ValidateUserID(jobID)
	if err != nil {
		return recovery.Job{}, false, fmt.Errorf("%w: job ID must be a nonzero UUID", recovery.ErrInvalid)
	}
	j, err := scanJob(s.pool.QueryRow(ctx,
		`SELECT `+jobColumns+` FROM `+s.jobs+` WHERE scope=$1 AND id=$2`,
		scope, jid,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return recovery.Job{}, false, nil
	}
	if err != nil {
		return recovery.Job{}, false, fmt.Errorf("recovery: get job: %w", err)
	}
	return j, true, nil
}

// ListUserJobs returns recovery jobs for userID in scope, ordered newest first.
func (s *Store) ListUserJobs(ctx context.Context, scope, userID string, limit int) ([]recovery.Job, error) {
	scope, err := recovery.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	uid, err := recovery.ValidateUserID(userID)
	if err != nil {
		return nil, err
	}
	if limit < 0 || limit > maxListLimit {
		return nil, fmt.Errorf("%w: limit must be 0-%d", recovery.ErrInvalid, maxListLimit)
	}
	if limit == 0 {
		limit = defaultListLimit
	}
	rows, err := s.pool.Query(ctx,
		`SELECT `+jobColumns+` FROM `+s.jobs+` WHERE scope=$1 AND user_id=$2 ORDER BY created_at DESC, id DESC LIMIT $3`,
		scope, uid, limit,
	)
	if err != nil {
		return nil, fmt.Errorf("recovery: list user jobs: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (recovery.Job, error) {
		return scanJob(row)
	})
	if err != nil {
		return nil, fmt.Errorf("recovery: scan user jobs: %w", err)
	}
	if out == nil {
		out = []recovery.Job{}
	}
	return out, nil
}

// Stats aggregates per-(rule_kind, channel) job counts, recovery rate, and
// attributed revenue by currency for scope in [From, To).
func (s *Store) Stats(ctx context.Context, p recovery.StatsParams) (recovery.StatsResult, error) {
	scope, err := recovery.ValidateScope(p.Scope)
	if err != nil {
		return recovery.StatsResult{}, err
	}
	if !p.From.IsZero() && !p.To.IsZero() && !p.From.Before(p.To) {
		return recovery.StatsResult{}, fmt.Errorf("%w: from must precede to", recovery.ErrInvalid)
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	if !p.From.IsZero() {
		where += ` AND created_at >= ` + arg(p.From.UTC())
	}
	if !p.To.IsZero() {
		where += ` AND created_at < ` + arg(p.To.UTC())
	}

	rows, err := s.pool.Query(ctx, `SELECT
	rule_kind,
	channel,
	count(*) FILTER (WHERE status = 'scheduled')::bigint,
	count(*) FILTER (WHERE status = 'sent')::bigint,
	count(*) FILTER (WHERE status = 'suppressed_purchased')::bigint,
	count(*) FILTER (WHERE status = 'suppressed_entitled')::bigint,
	count(*) FILTER (WHERE status = 'suppressed_consent')::bigint,
	count(*) FILTER (WHERE status = 'suppressed_cap')::bigint,
	count(*) FILTER (WHERE status = 'suppressed_abuse')::bigint,
	count(*) FILTER (WHERE status = 'failed')::bigint,
	count(*) FILTER (WHERE recovered_at IS NOT NULL)::bigint
FROM `+s.jobs+`
WHERE `+where+`
GROUP BY rule_kind, channel
ORDER BY rule_kind ASC, channel ASC`, args...)
	if err != nil {
		return recovery.StatsResult{}, fmt.Errorf("recovery: stats: %w", err)
	}
	type rcKey struct {
		rule    recovery.RuleKind
		channel recovery.Channel
	}
	var out []recovery.RuleChannelStats
	idx := map[rcKey]int{}
	for rows.Next() {
		var r recovery.RuleChannelStats
		if err := rows.Scan(
			&r.RuleKind,
			&r.Channel,
			&r.Scheduled,
			&r.Sent,
			&r.SuppressedPurchased,
			&r.SuppressedEntitled,
			&r.SuppressedConsent,
			&r.SuppressedCap,
			&r.SuppressedAbuse,
			&r.Failed,
			&r.RecoveredCount,
		); err != nil {
			rows.Close()
			return recovery.StatsResult{}, fmt.Errorf("recovery: stats scan: %w", err)
		}
		if r.Sent > 0 {
			r.RecoveryRate = float64(r.RecoveredCount) / float64(r.Sent)
		}
		idx[rcKey{rule: r.RuleKind, channel: r.Channel}] = len(out)
		out = append(out, r)
	}
	if err := rows.Err(); err != nil {
		return recovery.StatsResult{}, fmt.Errorf("recovery: stats rows: %w", err)
	}

	revRows, err := s.pool.Query(ctx, `SELECT
	rule_kind,
	channel,
	recovered_currency,
	coalesce(sum(recovered_amount), 0)::bigint
FROM `+s.jobs+`
WHERE `+where+`
  AND recovered_at IS NOT NULL
  AND recovered_currency IS NOT NULL
  AND recovered_amount IS NOT NULL
GROUP BY rule_kind, channel, recovered_currency
ORDER BY rule_kind ASC, channel ASC, recovered_currency ASC`, args...)
	if err != nil {
		return recovery.StatsResult{}, fmt.Errorf("recovery: stats revenue: %w", err)
	}
	for revRows.Next() {
		var rule recovery.RuleKind
		var ch recovery.Channel
		var currency string
		var sum int64
		if err := revRows.Scan(&rule, &ch, &currency, &sum); err != nil {
			revRows.Close()
			return recovery.StatsResult{}, fmt.Errorf("recovery: stats revenue scan: %w", err)
		}
		if i, ok := idx[rcKey{rule: rule, channel: ch}]; ok {
			if out[i].RecoveredRevenueByCurrency == nil {
				out[i].RecoveredRevenueByCurrency = map[string]int64{}
			}
			out[i].RecoveredRevenueByCurrency[currency] = sum
		}
	}
	if err := revRows.Err(); err != nil {
		return recovery.StatsResult{}, fmt.Errorf("recovery: stats revenue rows: %w", err)
	}
	if out == nil {
		out = []recovery.RuleChannelStats{}
	}
	return recovery.StatsResult{Scope: scope, Rows: out}, nil
}

// EraseUserTx atomically deletes all recovery jobs, marketing consents, and
// payment-failure velocity records for userID in scope inside the host's
// account-erasure transaction.
func (s *Store) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", recovery.ErrInvalid)
	}
	scope, err := recovery.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := recovery.ValidateUserID(userID)
	if err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+s.jobs+` WHERE scope=$1 AND user_id=$2`, scope, uid); err != nil {
		return fmt.Errorf("recovery: erase jobs: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+s.consents+` WHERE scope=$1 AND user_id=$2`, scope, uid); err != nil {
		return fmt.Errorf("recovery: erase consents: %w", err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM `+s.failures+` WHERE scope=$1 AND user_id=$2`, scope, uid); err != nil {
		return fmt.Errorf("recovery: erase payment failures: %w", err)
	}
	return nil
}

func nullableText(v string) *string {
	v = strings.TrimSpace(v)
	if v == "" {
		return nil
	}
	return &v
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return strings.TrimSpace(v)
		}
	}
	return ""
}

func prefixIfSet(prefix, val string) string {
	val = strings.TrimSpace(val)
	if val == "" {
		return ""
	}
	return prefix + val
}

func clonePayloadWithStep(in map[string]any, step int, includeStep bool) map[string]any {
	if !includeStep {
		return in
	}
	out := make(map[string]any, len(in)+1)
	maps.Copy(out, in)
	out["step"] = step
	return out
}

func payloadStep(payload map[string]any) int {
	if payload == nil {
		return 1
	}
	switch v := payload["step"].(type) {
	case int:
		return v
	case int64:
		return int(v)
	case float64:
		return int(v)
	default:
		return 1
	}
}

func boundedErr(err error) string {
	if err == nil {
		return ""
	}
	s := boundedReason(err.Error())
	if s == "" {
		return "failed"
	}
	return s
}

func boundedReason(s string) string {
	s = strings.TrimSpace(strings.ReplaceAll(strings.ToValidUTF8(s, ""), "\x00", ""))
	if len(s) > 256 {
		s = s[:256]
		for !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	return s
}
