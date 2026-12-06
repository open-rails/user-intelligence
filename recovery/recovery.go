// Package recovery implements event-driven purchase recovery with
// purchase/entitlement suppression, per-channel marketing consent
// (email, discord, sms), cooldowns and frequency caps, card-tester velocity
// protection, test-mode isolation, and 7-day purchase attribution.
package recovery

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	hnotify "github.com/open-rails/helpers/notify"
)

// MessageIDPrefix namespaces all recovery messages queued in outbox or
// published to the customer inbox so RecordPurchase can cancel pending
// recovery sends deterministically without touching transactional mail.
const MessageIDPrefix = "recovery:"

// RuleKind identifies one event-driven purchase recovery trigger rule.
type RuleKind string

const (
	// RuleAbandonedCheckout triggers after a checkout session is created and
	// remains unpaid (default delay 1h, optional step 2 e.g. 24h).
	RuleAbandonedCheckout RuleKind = "abandoned_checkout"
	// RuleFailedFirstPayment triggers after a recoverable payment failure
	// (default delay 30m; strict recoverable-cause allowlist + velocity guard).
	RuleFailedFirstPayment RuleKind = "failed_first_payment"
	// RuleBrowseAbandonment is an optional rule (off by default) for signed-in,
	// opted-in users.
	RuleBrowseAbandonment RuleKind = "browse_abandonment"
)

// Valid reports whether r is a supported RuleKind.
func (r RuleKind) Valid() bool {
	switch r {
	case RuleAbandonedCheckout, RuleFailedFirstPayment, RuleBrowseAbandonment:
		return true
	default:
		return false
	}
}

// Channel identifies a delivery transport for a recovery message.
type Channel string

const (
	ChannelEmail   Channel = "email"
	ChannelDiscord Channel = "discord"
	ChannelSMS     Channel = "sms"
	ChannelInbox   Channel = "inbox"
)

// Valid reports whether c is a supported recovery delivery Channel.
func (c Channel) Valid() bool {
	switch c {
	case ChannelEmail, ChannelDiscord, ChannelSMS, ChannelInbox:
		return true
	default:
		return false
	}
}

// ConsentChannel identifies an external marketing channel requiring explicit,
// channel-separate opt-in consent in crm.marketing_consents.
type ConsentChannel string

const (
	ConsentEmail   ConsentChannel = "email"
	ConsentDiscord ConsentChannel = "discord"
	ConsentSMS     ConsentChannel = "sms"
)

// Valid reports whether c is a supported ConsentChannel.
func (c ConsentChannel) Valid() bool {
	switch c {
	case ConsentEmail, ConsentDiscord, ConsentSMS:
		return true
	default:
		return false
	}
}

// JobStatus records the lifecycle state of a recovery job.
type JobStatus string

const (
	StatusScheduled           JobStatus = "scheduled"
	StatusProcessing          JobStatus = "processing"
	StatusSent                JobStatus = "sent"
	StatusSuppressedPurchased JobStatus = "suppressed_purchased"
	StatusSuppressedEntitled  JobStatus = "suppressed_entitled"
	StatusSuppressedConsent   JobStatus = "suppressed_consent"
	StatusSuppressedCap       JobStatus = "suppressed_cap"
	StatusSuppressedAbuse     JobStatus = "suppressed_abuse"
	StatusFailed              JobStatus = "failed"
)

// Valid reports whether s is a canonical JobStatus.
func (s JobStatus) Valid() bool {
	switch s {
	case StatusScheduled, StatusProcessing, StatusSent,
		StatusSuppressedPurchased, StatusSuppressedEntitled,
		StatusSuppressedConsent, StatusSuppressedCap,
		StatusSuppressedAbuse, StatusFailed:
		return true
	default:
		return false
	}
}

// AttributionKind records how a recovered purchase was matched to a sent job.
type AttributionKind string

const (
	AttributionDirectLink AttributionKind = "direct_link"
	AttributionWindow7d   AttributionKind = "window_7d"
)

// BillingEventKind identifies billing lifecycle events accepted by HandleBillingEvent.
type BillingEventKind string

const (
	EventCheckoutCreated     BillingEventKind = "checkout_created"
	EventPaymentFailed       BillingEventKind = "payment_failed"
	EventCheckoutPaid        BillingEventKind = "checkout_paid"
	EventSubscriptionCreated BillingEventKind = "subscription_created"
)

// Valid reports whether k is a supported BillingEventKind.
func (k BillingEventKind) Valid() bool {
	switch k {
	case EventCheckoutCreated, EventPaymentFailed, EventCheckoutPaid, EventSubscriptionCreated:
		return true
	default:
		return false
	}
}

// Default policy timings and bounds.
const (
	DefaultAbandonedCheckoutDelay = time.Hour
	DefaultFailedPaymentDelay     = 30 * time.Minute
	DefaultBrowseAbandonmentDelay = 2 * time.Hour

	DefaultAbandonedCheckoutCooldown = 7 * 24 * time.Hour
	DefaultFailedPaymentCooldown     = 7 * 24 * time.Hour
	DefaultBrowseAbandonmentCooldown = 14 * 24 * time.Hour

	DefaultGlobalCapCount  = 2
	DefaultGlobalCapWindow = 30 * 24 * time.Hour

	DefaultVelocityShortLimit  = 3
	DefaultVelocityShortWindow = 15 * time.Minute
	DefaultVelocityLongLimit   = 5
	DefaultVelocityLongWindow  = 24 * time.Hour

	DefaultAttributionWindow = 7 * 24 * time.Hour

	MaxScopeBytes             = 512
	MaxDedupeKeyBytes         = 256
	MaxCheckoutSessionIDBytes = 256
	MaxProductKeyBytes        = 128
	MaxProductKeys            = 32
	MaxDeclineFieldBytes      = 128
	MaxConsentFieldBytes      = 128
	MaxCurrencyBytes          = 16
	MaxPayloadBytes           = 4096
)

var (
	// ErrInvalid indicates invalid input, consent, or configuration.
	ErrInvalid = errors.New("recovery: invalid input")
	// ErrSMSDisclosureRequired indicates an SMS opt-in or send attempted without
	// a non-empty consent DisclosureVersion.
	ErrSMSDisclosureRequired = errors.New("recovery: sms opt-in requires disclosure_version")
	// ErrDiscordDMsClosed indicates a non-retryable Discord DM refusal (code
	// 50007: Cannot send messages to this user) that should fall back cleanly
	// rather than retry-loop.
	ErrDiscordDMsClosed = errors.New("recovery: discord dms closed (50007)")
	// ErrNoChannelDispatcher indicates no sender is configured for a job's channel.
	ErrNoChannelDispatcher = errors.New("recovery: channel dispatcher not configured")
)

// strict recoverable-cause allowlist for failed_first_payment.
// fraud, merchant, unknown causes/reasons, and suspected abuse are hard-excluded.
var recoverableCauses = map[string]map[string]struct{}{
	"customer": {
		"insufficient_funds":      {},
		"over_limit":              {},
		"expired_card":            {},
		"incorrect_cvc":           {},
		"incorrect_zip":           {},
		"authentication_required": {},
	},
	"issuer": {
		"do_not_honor":    {},
		"generic_decline": {},
		"try_again_later": {},
		"call_issuer":     {},
	},
	"processing": {
		"processing_error":    {},
		"issuer_unavailable":  {},
		"communication_error": {},
	},
}

// IsRecoverableFailure reports whether a payment failure is on the strict
// recoverable-cause allowlist and is not flagged as suspected card-testing abuse.
// Causes "fraud" and "merchant" (and any unknown cause or reason) always return false.
func IsRecoverableFailure(cause, reason string, suspectedAbuse bool) bool {
	if suspectedAbuse {
		return false
	}
	c := strings.ToLower(strings.TrimSpace(cause))
	r := strings.ToLower(strings.TrimSpace(reason))
	reasons, ok := recoverableCauses[c]
	if !ok {
		return false
	}
	_, ok = reasons[r]
	return ok
}

// Policy controls recovery delays, optional features, cooldowns, caps,
// card-tester velocity limits, and attribution windows. Zero values use safe
// defaults via WithDefaults.
type Policy struct {
	// AbandonedCheckoutDelay is the step-1 delay after checkout_created (default 1h).
	AbandonedCheckoutDelay time.Duration
	// AbandonedCheckoutStep2Delay, when > 0, schedules an optional step-2
	// follow-up (e.g. 24h) alongside step 1. Zero disables step 2.
	AbandonedCheckoutStep2Delay time.Duration
	// FailedPaymentDelay is the delay after a recoverable payment_failed (default 30m).
	FailedPaymentDelay time.Duration
	// BrowseAbandonmentEnabled enables browse_abandonment scheduling (default false).
	BrowseAbandonmentEnabled bool
	// BrowseAbandonmentDelay is the delay for browse_abandonment (default 2h).
	BrowseAbandonmentDelay time.Duration

	// SMSEnabled enables recovery delivery over SMS (default false). Even when
	// enabled, SMS requires explicit per-user sms consent with a non-empty
	// DisclosureVersion and a dedicated non-AuthKit SMS sender.
	SMSEnabled bool

	// DefaultChannel is used by HandleBillingEvent and Schedule when Channel is
	// omitted (default ChannelEmail).
	DefaultChannel Channel
	// DiscordFallbackChannel is used when Discord DM delivery returns
	// ErrDiscordDMsClosed (50007). Defaults to ChannelEmail unless
	// DisableDiscordFallback is true.
	DiscordFallbackChannel Channel
	// DisableDiscordFallback disables automatic fallback on ErrDiscordDMsClosed.
	DisableDiscordFallback bool

	// Per-rule cooldowns.
	AbandonedCheckoutCooldown time.Duration // default 7d
	FailedPaymentCooldown     time.Duration // default 7d
	BrowseAbandonmentCooldown time.Duration // default 14d

	// Global per-user frequency cap across all recovery rules.
	GlobalCapCount  int           // default 2
	GlobalCapWindow time.Duration // default 30d

	// Card-tester velocity thresholds for failed_first_payment.
	VelocityShortLimit  int           // default 3
	VelocityShortWindow time.Duration // default 15m
	VelocityLongLimit   int           // default 5
	VelocityLongWindow  time.Duration // default 24h

	// AttributionWindow is the trailing window for matching a purchase to a sent
	// recovery job (default 7d).
	AttributionWindow time.Duration
}

// DefaultPolicy returns the recommended safe recovery policy.
func DefaultPolicy() Policy {
	return (Policy{}).WithDefaults()
}

// WithDefaults fills any zero-valued Policy fields with safe defaults.
func (p Policy) WithDefaults() Policy {
	if p.AbandonedCheckoutDelay <= 0 {
		p.AbandonedCheckoutDelay = DefaultAbandonedCheckoutDelay
	}
	if p.FailedPaymentDelay <= 0 {
		p.FailedPaymentDelay = DefaultFailedPaymentDelay
	}
	if p.BrowseAbandonmentDelay <= 0 {
		p.BrowseAbandonmentDelay = DefaultBrowseAbandonmentDelay
	}
	if p.DefaultChannel == "" {
		p.DefaultChannel = ChannelEmail
	}
	if !p.DisableDiscordFallback && p.DiscordFallbackChannel == "" {
		p.DiscordFallbackChannel = ChannelEmail
	}
	if p.DisableDiscordFallback {
		p.DiscordFallbackChannel = ""
	}
	if p.AbandonedCheckoutCooldown <= 0 {
		p.AbandonedCheckoutCooldown = DefaultAbandonedCheckoutCooldown
	}
	if p.FailedPaymentCooldown <= 0 {
		p.FailedPaymentCooldown = DefaultFailedPaymentCooldown
	}
	if p.BrowseAbandonmentCooldown <= 0 {
		p.BrowseAbandonmentCooldown = DefaultBrowseAbandonmentCooldown
	}
	if p.GlobalCapCount <= 0 {
		p.GlobalCapCount = DefaultGlobalCapCount
	}
	if p.GlobalCapWindow <= 0 {
		p.GlobalCapWindow = DefaultGlobalCapWindow
	}
	if p.VelocityShortLimit <= 0 {
		p.VelocityShortLimit = DefaultVelocityShortLimit
	}
	if p.VelocityShortWindow <= 0 {
		p.VelocityShortWindow = DefaultVelocityShortWindow
	}
	if p.VelocityLongLimit <= 0 {
		p.VelocityLongLimit = DefaultVelocityLongLimit
	}
	if p.VelocityLongWindow <= 0 {
		p.VelocityLongWindow = DefaultVelocityLongWindow
	}
	if p.AttributionWindow <= 0 {
		p.AttributionWindow = DefaultAttributionWindow
	}
	return p
}

// Validate checks that p contains valid channels and non-negative timings.
func (p Policy) Validate() error {
	p = p.WithDefaults()
	if !p.DefaultChannel.Valid() {
		return fmt.Errorf("%w: unknown default channel %q", ErrInvalid, p.DefaultChannel)
	}
	if p.DiscordFallbackChannel != "" && !p.DiscordFallbackChannel.Valid() {
		return fmt.Errorf("%w: unknown discord fallback channel %q", ErrInvalid, p.DiscordFallbackChannel)
	}
	if p.AbandonedCheckoutStep2Delay < 0 {
		return fmt.Errorf("%w: abandoned_checkout step 2 delay must be >= 0", ErrInvalid)
	}
	return nil
}

// DelayFor returns the default trigger delay for rule.
func (p Policy) DelayFor(rule RuleKind) time.Duration {
	p = p.WithDefaults()
	switch rule {
	case RuleAbandonedCheckout:
		return p.AbandonedCheckoutDelay
	case RuleFailedFirstPayment:
		return p.FailedPaymentDelay
	case RuleBrowseAbandonment:
		return p.BrowseAbandonmentDelay
	default:
		return p.AbandonedCheckoutDelay
	}
}

// CooldownFor returns the per-rule cooldown window for rule.
func (p Policy) CooldownFor(rule RuleKind) time.Duration {
	p = p.WithDefaults()
	switch rule {
	case RuleAbandonedCheckout:
		return p.AbandonedCheckoutCooldown
	case RuleFailedFirstPayment:
		return p.FailedPaymentCooldown
	case RuleBrowseAbandonment:
		return p.BrowseAbandonmentCooldown
	default:
		return p.AbandonedCheckoutCooldown
	}
}

// EntitlementChecker is implemented by the host to verify whether a user
// already holds active access to any of the target product keys before a
// recovery message is dispatched. It is ALWAYS invoked outside Postgres
// transactions and row locks.
type EntitlementChecker interface {
	HasActiveAccess(ctx context.Context, scope, userID string, productKeys []string) (bool, error)
}

// EntitlementCheckerFunc adapts a function to EntitlementChecker.
type EntitlementCheckerFunc func(ctx context.Context, scope, userID string, productKeys []string) (bool, error)

// HasActiveAccess calls f(ctx, scope, userID, productKeys).
func (f EntitlementCheckerFunc) HasActiveAccess(ctx context.Context, scope, userID string, productKeys []string) (bool, error) {
	return f(ctx, scope, userID, productKeys)
}

// Dispatcher delivers one due recovery job over job.Channel. It is ALWAYS
// invoked outside Postgres transactions and row locks. Returning an error
// wrapping ErrDiscordDMsClosed triggers clean non-retryable fallback when
// configured.
type Dispatcher interface {
	Dispatch(ctx context.Context, job Job) error
}

// DispatcherFunc adapts a function to Dispatcher.
type DispatcherFunc func(ctx context.Context, job Job) error

// Dispatch calls f(ctx, job).
func (f DispatcherFunc) Dispatch(ctx context.Context, job Job) error {
	return f(ctx, job)
}

// DiscordMessage is a rendered direct message passed to a host's DiscordSender.
type DiscordMessage struct {
	Scope     string
	UserID    string
	JobID     string
	RuleKind  RuleKind
	Title     string
	Body      string
	LinkLabel string
	LinkURL   string
}

// DiscordSender is implemented by hosts that offer optional Discord DM
// recovery. When Discord refuses delivery with code 50007 (Cannot send
// messages to this user), SendDM must return an error wrapping
// ErrDiscordDMsClosed so recovery falls back cleanly without retrying.
type DiscordSender interface {
	SendDM(ctx context.Context, msg DiscordMessage) error
}

// DiscordSenderFunc adapts a function to DiscordSender.
type DiscordSenderFunc func(ctx context.Context, msg DiscordMessage) error

// SendDM calls f(ctx, msg).
func (f DiscordSenderFunc) SendDM(ctx context.Context, msg DiscordMessage) error {
	return f(ctx, msg)
}

// ConsentInput sets one user's opt-in preference for one marketing channel.
type ConsentInput struct {
	Scope             string         `json:"scope"`
	UserID            string         `json:"user_id"`
	Channel           ConsentChannel `json:"channel"`
	OptedIn           bool           `json:"opted_in"`
	Source            string         `json:"source,omitempty"`
	DisclosureVersion string         `json:"disclosure_version,omitempty"`
}

// Consent is one persisted per-channel marketing consent record.
type Consent struct {
	Scope             string         `json:"scope"`
	UserID            string         `json:"user_id"`
	Channel           ConsentChannel `json:"channel"`
	OptedIn           bool           `json:"opted_in"`
	Source            string         `json:"source,omitempty"`
	DisclosureVersion string         `json:"disclosure_version,omitempty"`
	UpdatedAt         time.Time      `json:"updated_at"`
}

// ScheduleInput requests scheduling one recovery job.
// Livemode must be true for any job to be scheduled or sent; test-mode events
// (Livemode == false) are safely ignored.
type ScheduleInput struct {
	Scope             string         `json:"scope"`
	UserID            string         `json:"user_id"`
	RuleKind          RuleKind       `json:"rule_kind"`
	Channel           Channel        `json:"channel,omitempty"`
	DedupeKey         string         `json:"dedupe_key"`
	DueAt             time.Time      `json:"due_at,omitempty"`
	CheckoutSessionID string         `json:"checkout_session_id,omitempty"`
	ProductKeys       []string       `json:"product_keys,omitempty"`
	DeclineCause      string         `json:"decline_cause,omitempty"`
	DeclineReason     string         `json:"decline_reason,omitempty"`
	SuspectedAbuse    bool           `json:"suspected_abuse,omitempty"`
	Livemode          bool           `json:"livemode"`
	Payload           map[string]any `json:"payload,omitempty"`
}

// Job is one persisted purchase recovery job.
type Job struct {
	ID                         string          `json:"id"`
	Scope                      string          `json:"scope"`
	UserID                     string          `json:"user_id"`
	RuleKind                   RuleKind        `json:"rule_kind"`
	Channel                    Channel         `json:"channel"`
	DedupeKey                  string          `json:"dedupe_key"`
	Status                     JobStatus       `json:"status"`
	DueAt                      time.Time       `json:"due_at"`
	CheckoutSessionID          string          `json:"checkout_session_id,omitempty"`
	ProductKeys                []string        `json:"product_keys,omitempty"`
	DeclineCause               string          `json:"decline_cause,omitempty"`
	DeclineReason              string          `json:"decline_reason,omitempty"`
	Payload                    map[string]any  `json:"payload,omitempty"`
	SentAt                     *time.Time      `json:"sent_at,omitempty"`
	SuppressedReason           string          `json:"suppressed_reason,omitempty"`
	RecoveredAt                *time.Time      `json:"recovered_at,omitempty"`
	RecoveredCheckoutSessionID string          `json:"recovered_checkout_session_id,omitempty"`
	RecoveredAmount            *int64          `json:"recovered_amount,omitempty"`
	RecoveredCurrency          string          `json:"recovered_currency,omitempty"`
	AttributionKind            AttributionKind `json:"attribution_kind,omitempty"`
	CreatedAt                  time.Time       `json:"created_at"`
	UpdatedAt                  time.Time       `json:"updated_at"`
	// SMSDisclosureVersion is populated at dispatch time from the verified
	// sms consent row so dispatchers can enforce TCPA disclosure as defense in depth.
	SMSDisclosureVersion string `json:"-"`
}

// BillingEvent is a server-side billing lifecycle event handled by the recovery engine.
type BillingEvent struct {
	Scope             string           `json:"scope"`
	EventID           string           `json:"event_id,omitempty"`
	Kind              BillingEventKind `json:"kind"`
	UserID            string           `json:"user_id"`
	Livemode          bool             `json:"livemode"`
	Channel           Channel          `json:"channel,omitempty"`
	DedupeKey         string           `json:"dedupe_key,omitempty"`
	CheckoutSessionID string           `json:"checkout_session_id,omitempty"`
	ProductKeys       []string         `json:"product_keys,omitempty"`
	DeclineCause      string           `json:"decline_cause,omitempty"`
	DeclineReason     string           `json:"decline_reason,omitempty"`
	SuspectedAbuse    bool             `json:"suspected_abuse,omitempty"`
	Amount            int64            `json:"amount,omitempty"`
	Currency          string           `json:"currency,omitempty"`
	DirectJobID       string           `json:"direct_job_id,omitempty"`
	OccurredAt        time.Time        `json:"occurred_at,omitempty"`
	Payload           map[string]any   `json:"payload,omitempty"`
}

// PurchaseInput records a completed purchase to suppress pending recovery jobs
// (and cancel queued outbox messages) and attribute recovered revenue.
type PurchaseInput struct {
	Scope             string    `json:"scope"`
	UserID            string    `json:"user_id"`
	CheckoutSessionID string    `json:"checkout_session_id,omitempty"`
	Amount            int64     `json:"amount,omitempty"`
	Currency          string    `json:"currency,omitempty"`
	DirectJobID       string    `json:"direct_job_id,omitempty"`
	PurchasedAt       time.Time `json:"purchased_at,omitempty"`
}

// PurchaseResult summarizes the suppression and attribution applied by RecordPurchase.
type PurchaseResult struct {
	SuppressedJobs  int64           `json:"suppressed_jobs"`
	AttributedJobID string          `json:"attributed_job_id,omitempty"`
	AttributionKind AttributionKind `json:"attribution_kind,omitempty"`
}

// StatsParams filters recovery outcome statistics.
type StatsParams struct {
	Scope string
	From  time.Time
	To    time.Time
}

// RuleChannelStats aggregates job outcomes and attributed revenue for one (rule_kind, channel) pair.
type RuleChannelStats struct {
	RuleKind                   RuleKind         `json:"rule_kind"`
	Channel                    Channel          `json:"channel"`
	Scheduled                  int64            `json:"scheduled"`
	Sent                       int64            `json:"sent"`
	SuppressedPurchased        int64            `json:"suppressed_purchased"`
	SuppressedEntitled         int64            `json:"suppressed_entitled"`
	SuppressedConsent          int64            `json:"suppressed_consent"`
	SuppressedCap              int64            `json:"suppressed_cap"`
	SuppressedAbuse            int64            `json:"suppressed_abuse"`
	Failed                     int64            `json:"failed"`
	RecoveredCount             int64            `json:"recovered_count"`
	RecoveryRate               float64          `json:"recovery_rate"`
	RecoveredRevenueByCurrency map[string]int64 `json:"recovered_revenue_by_currency,omitempty"`
}

// StatsResult holds per-(rule_kind, channel) recovery statistics for one scope.
type StatsResult struct {
	Scope string             `json:"scope"`
	Rows  []RuleChannelStats `json:"rows"`
}

// ValidateScope validates and trims a tenant/site scope.
func ValidateScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || len(scope) > MaxScopeBytes || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
		return "", fmt.Errorf("%w: scope must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxScopeBytes)
	}
	return scope, nil
}

// ValidateUserID canonicalizes a non-empty user UUID.
func ValidateUserID(id string) (string, error) {
	c, err := hnotify.CanonicalID(id)
	if err != nil {
		return "", fmt.Errorf("%w: user ID must be a nonzero UUID", ErrInvalid)
	}
	return c, nil
}

// ValidateConsentInput checks and normalizes a per-channel consent update.
// Opting in to SMS strictly requires a non-empty DisclosureVersion.
func ValidateConsentInput(in ConsentInput) (ConsentInput, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return ConsentInput{}, err
	}
	uid, err := ValidateUserID(in.UserID)
	if err != nil {
		return ConsentInput{}, err
	}
	ch := ConsentChannel(strings.ToLower(strings.TrimSpace(string(in.Channel))))
	if !ch.Valid() {
		return ConsentInput{}, fmt.Errorf("%w: consent channel must be email, discord, or sms", ErrInvalid)
	}
	source, err := validateBoundedOptional("source", in.Source, MaxConsentFieldBytes)
	if err != nil {
		return ConsentInput{}, err
	}
	disclosure, err := validateBoundedOptional("disclosure_version", in.DisclosureVersion, MaxConsentFieldBytes)
	if err != nil {
		return ConsentInput{}, err
	}
	if ch == ConsentSMS && in.OptedIn && disclosure == "" {
		return ConsentInput{}, fmt.Errorf("%w: %w", ErrInvalid, ErrSMSDisclosureRequired)
	}
	return ConsentInput{
		Scope:             scope,
		UserID:            uid,
		Channel:           ch,
		OptedIn:           in.OptedIn,
		Source:            source,
		DisclosureVersion: disclosure,
	}, nil
}

// ValidateScheduleInput checks and normalizes a ScheduleInput.
func ValidateScheduleInput(in ScheduleInput, defaultChannel Channel) (ScheduleInput, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return ScheduleInput{}, err
	}
	uid, err := ValidateUserID(in.UserID)
	if err != nil {
		return ScheduleInput{}, err
	}
	if !in.RuleKind.Valid() {
		return ScheduleInput{}, fmt.Errorf("%w: unknown rule kind %q", ErrInvalid, in.RuleKind)
	}
	ch := Channel(strings.ToLower(strings.TrimSpace(string(in.Channel))))
	if ch == "" {
		ch = defaultChannel
	}
	if !ch.Valid() {
		return ScheduleInput{}, fmt.Errorf("%w: unknown channel %q", ErrInvalid, ch)
	}
	dedupeKey, err := validateBoundedRequired("dedupe_key", in.DedupeKey, MaxDedupeKeyBytes)
	if err != nil {
		return ScheduleInput{}, err
	}
	sessionID, err := validateBoundedOptional("checkout_session_id", in.CheckoutSessionID, MaxCheckoutSessionIDBytes)
	if err != nil {
		return ScheduleInput{}, err
	}
	productKeys, err := validateProductKeys(in.ProductKeys)
	if err != nil {
		return ScheduleInput{}, err
	}
	declineCause, err := validateBoundedOptional("decline_cause", strings.ToLower(in.DeclineCause), MaxDeclineFieldBytes)
	if err != nil {
		return ScheduleInput{}, err
	}
	declineReason, err := validateBoundedOptional("decline_reason", strings.ToLower(in.DeclineReason), MaxDeclineFieldBytes)
	if err != nil {
		return ScheduleInput{}, err
	}
	payload, err := validatePayload(in.Payload)
	if err != nil {
		return ScheduleInput{}, err
	}
	var dueAt time.Time
	if !in.DueAt.IsZero() {
		dueAt = in.DueAt.UTC().Truncate(time.Microsecond)
	}
	return ScheduleInput{
		Scope:             scope,
		UserID:            uid,
		RuleKind:          in.RuleKind,
		Channel:           ch,
		DedupeKey:         dedupeKey,
		DueAt:             dueAt,
		CheckoutSessionID: sessionID,
		ProductKeys:       productKeys,
		DeclineCause:      declineCause,
		DeclineReason:     declineReason,
		SuspectedAbuse:    in.SuspectedAbuse,
		Livemode:          in.Livemode,
		Payload:           payload,
	}, nil
}

// ValidatePurchaseInput checks and normalizes a PurchaseInput.
func ValidatePurchaseInput(in PurchaseInput) (PurchaseInput, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return PurchaseInput{}, err
	}
	uid, err := ValidateUserID(in.UserID)
	if err != nil {
		return PurchaseInput{}, err
	}
	sessionID, err := validateBoundedOptional("checkout_session_id", in.CheckoutSessionID, MaxCheckoutSessionIDBytes)
	if err != nil {
		return PurchaseInput{}, err
	}
	if in.Amount < 0 {
		return PurchaseInput{}, fmt.Errorf("%w: amount must be >= 0", ErrInvalid)
	}
	currency, err := validateBoundedOptional("currency", strings.ToUpper(in.Currency), MaxCurrencyBytes)
	if err != nil {
		return PurchaseInput{}, err
	}
	var directJobID string
	if strings.TrimSpace(in.DirectJobID) != "" {
		directJobID, err = ValidateUserID(in.DirectJobID)
		if err != nil {
			return PurchaseInput{}, fmt.Errorf("%w: direct_job_id must be a nonzero UUID", ErrInvalid)
		}
	}
	var purchasedAt time.Time
	if !in.PurchasedAt.IsZero() {
		purchasedAt = in.PurchasedAt.UTC().Truncate(time.Microsecond)
	}
	return PurchaseInput{
		Scope:             scope,
		UserID:            uid,
		CheckoutSessionID: sessionID,
		Amount:            in.Amount,
		Currency:          currency,
		DirectJobID:       directJobID,
		PurchasedAt:       purchasedAt,
	}, nil
}

func validateBoundedRequired(field, value string, maxBytes int) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" || len(value) > maxBytes || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
		return "", fmt.Errorf("%w: %s must be 1-%d valid UTF-8 bytes", ErrInvalid, field, maxBytes)
	}
	return value, nil
}

func validateBoundedOptional(field, value string, maxBytes int) (string, error) {
	value = strings.TrimSpace(value)
	if value == "" {
		return "", nil
	}
	if len(value) > maxBytes || !utf8.ValidString(value) || strings.ContainsRune(value, 0) {
		return "", fmt.Errorf("%w: %s exceeds %d bytes or contains invalid UTF-8/NUL", ErrInvalid, field, maxBytes)
	}
	return value, nil
}

func validateProductKeys(keys []string) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) > MaxProductKeys {
		return nil, fmt.Errorf("%w: product_keys exceeds %d entries", ErrInvalid, MaxProductKeys)
	}
	out := make([]string, 0, len(keys))
	for _, k := range keys {
		k = strings.TrimSpace(k)
		if k == "" {
			continue
		}
		if len(k) > MaxProductKeyBytes || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return nil, fmt.Errorf("%w: product_key exceeds %d bytes or contains invalid UTF-8/NUL", ErrInvalid, MaxProductKeyBytes)
		}
		if !slices.Contains(out, k) {
			out = append(out, k)
		}
	}
	return out, nil
}

func validatePayload(payload map[string]any) (map[string]any, error) {
	if len(payload) == 0 {
		return nil, nil
	}
	if err := checkPayloadMap(payload); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		return nil, fmt.Errorf("%w: payload must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxPayloadBytes {
		return nil, fmt.Errorf("%w: payload exceeds %d bytes", ErrInvalid, MaxPayloadBytes)
	}
	if strings.ContainsRune(string(raw), 0) {
		return nil, fmt.Errorf("%w: payload must not contain NUL", ErrInvalid)
	}
	return maps.Clone(payload), nil
}

func checkPayloadMap(m map[string]any) error {
	for k, v := range m {
		if !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return fmt.Errorf("%w: payload key contains invalid UTF-8 or NUL", ErrInvalid)
		}
		if err := checkPayloadValue(v); err != nil {
			return err
		}
	}
	return nil
}

func checkPayloadValue(v any) error {
	switch x := v.(type) {
	case string:
		if !utf8.ValidString(x) || strings.ContainsRune(x, 0) {
			return fmt.Errorf("%w: payload string contains invalid UTF-8 or NUL", ErrInvalid)
		}
	case map[string]any:
		return checkPayloadMap(x)
	case []any:
		for _, elem := range x {
			if err := checkPayloadValue(elem); err != nil {
				return err
			}
		}
	}
	return nil
}
