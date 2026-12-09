// Package openrails ingests OpenRails commerce and billing events into User
// Intelligence behavioral timelines and customer profiles.
//
// It depends only on the Go standard library and User Intelligence's zero-SQL
// domain/client packages (behavior, profiles, client) so both standalone
// servers and embedded Go hosts can use it with zero PostgreSQL coupling.
package openrails

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/profiles"
)

// Behavioral event kinds emitted for normalized OpenRails commerce events.
const (
	KindCommercePurchase             behavior.Kind = "commerce.purchase"
	KindCommerceSubscriptionStarted  behavior.Kind = "commerce.subscription_started"
	KindCommerceSubscriptionRenewed  behavior.Kind = "commerce.subscription_renewed"
	KindCommerceSubscriptionCanceled behavior.Kind = "commerce.subscription_canceled"
	KindCommercePaymentFailed        behavior.Kind = "commerce.payment_failed"
	KindCommerceRefund               behavior.Kind = "commerce.refund"

	// SystemName is the behavior.Subject.System and Surface attributed to
	// OpenRails-originated events.
	SystemName = "openrails"
)

var (
	// ErrInvalidConfig indicates a missing or malformed handler/ingestion configuration.
	ErrInvalidConfig = errors.New("openrails: invalid config")
	// ErrInvalidEvent indicates a malformed OpenRails event payload.
	ErrInvalidEvent = errors.New("openrails: invalid event")
	// ErrMissingUserID indicates a recognized commerce event did not resolve to a valid user UUID.
	ErrMissingUserID = errors.New("openrails: missing or invalid user_id")
)

// Sink receives mapped OpenRails behavioral events and profile/billing updates.
// *client.Client satisfies Sink directly.
type Sink interface {
	RecordEvents(ctx context.Context, events ...behavior.EventInput) (client.EventBatchResult, error)
	UpsertProfile(ctx context.Context, profile client.ProfileUpsert) (profiles.Profile, error)
}

var _ Sink = (*client.Client)(nil)

// Subject mirrors OpenRails' billing.EventSubject wire shape.
type Subject struct {
	Type string `json:"type,omitempty"`
	ID   string `json:"id,omitempty"`
}

// Amount decodes either a JSON string decimal (OpenRails catalog.Decimal, e.g.
// "19.99") or a JSON number (e.g. 1999 or 19.99) without precision loss.
type Amount string

// UnmarshalJSON accepts JSON strings, numbers, or null.
func (a *Amount) UnmarshalJSON(raw []byte) error {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" || trimmed == "null" {
		*a = ""
		return nil
	}
	if strings.HasPrefix(trimmed, "\"") {
		var s string
		if err := json.Unmarshal(raw, &s); err != nil {
			return err
		}
		*a = Amount(strings.TrimSpace(s))
		return nil
	}
	var num json.Number
	dec := json.NewDecoder(strings.NewReader(trimmed))
	dec.UseNumber()
	if err := dec.Decode(&num); err != nil {
		return fmt.Errorf("invalid amount %q: %w", trimmed, err)
	}
	*a = Amount(num.String())
	return nil
}

// Float64 parses Amount as a finite float64 if present and numeric.
func (a Amount) Float64() (float64, bool) {
	s := strings.TrimSpace(string(a))
	if s == "" {
		return 0, false
	}
	v, err := strconv.ParseFloat(s, 64)
	if err != nil || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

// Event is an OpenRails commerce/billing event. It accepts both OpenRails'
// nested billing.Event envelope (with payload fields under Data) and flat event
// structs constructed directly by embedded Go hosts.
type Event struct {
	ID         string          `json:"id,omitempty"`
	MerchantID string          `json:"merchant_id,omitempty"`
	Scope      string          `json:"scope,omitempty"`
	Source     string          `json:"source,omitempty"`
	Type       string          `json:"type"`
	Version    int             `json:"version,omitempty"`
	OccurredAt time.Time       `json:"occurred_at,omitempty"`
	RecordedAt time.Time       `json:"recorded_at,omitempty"`
	Subject    *Subject        `json:"subject,omitempty"`
	Data       json.RawMessage `json:"data,omitempty"`

	// Optional flat fields (populated directly in embedded Go calls or flat JSON;
	// when omitted, equivalent fields inside Data are used).
	UserID            string         `json:"user_id,omitempty"`
	CustomerID        string         `json:"customer_id,omitempty"`
	PaymentID         string         `json:"payment_id,omitempty"`
	RefundedPaymentID string         `json:"refunded_payment_id,omitempty"`
	PaymentAttemptID  string         `json:"payment_attempt_id,omitempty"`
	InvoiceID         string         `json:"invoice_id,omitempty"`
	CheckoutSessionID string         `json:"checkout_session_id,omitempty"`
	SubscriptionID    string         `json:"subscription_id,omitempty"`
	ProductID         string         `json:"product_id,omitempty"`
	ProductIDs        []string       `json:"product_ids,omitempty"`
	PriceID           string         `json:"price_id,omitempty"`
	PlanKey           string         `json:"plan_key,omitempty"`
	Amount            Amount         `json:"amount,omitempty"`
	Currency          string         `json:"currency,omitempty"`
	Status            string         `json:"status,omitempty"`
	FailureReason     string         `json:"failure_reason,omitempty"`
	Reason            string         `json:"reason,omitempty"`
	DeclineCause      string         `json:"decline_cause,omitempty"`
	Metadata          map[string]any `json:"metadata,omitempty"`
}

type eventDataPayload struct {
	UserID            string         `json:"user_id,omitempty"`
	CustomerID        string         `json:"customer_id,omitempty"`
	PaymentID         string         `json:"payment_id,omitempty"`
	RefundedPaymentID string         `json:"refunded_payment_id,omitempty"`
	PaymentAttemptID  string         `json:"payment_attempt_id,omitempty"`
	InvoiceID         string         `json:"invoice_id,omitempty"`
	CheckoutSessionID string         `json:"checkout_session_id,omitempty"`
	SubscriptionID    string         `json:"subscription_id,omitempty"`
	ProductID         string         `json:"product_id,omitempty"`
	ProductIDs        []string       `json:"product_ids,omitempty"`
	PriceID           string         `json:"price_id,omitempty"`
	PlanKey           string         `json:"plan_key,omitempty"`
	Amount            Amount         `json:"amount,omitempty"`
	Currency          string         `json:"currency,omitempty"`
	Status            string         `json:"status,omitempty"`
	FailureReason     string         `json:"failure_reason,omitempty"`
	Reason            string         `json:"reason,omitempty"`
	DeclineCause      string         `json:"decline_cause,omitempty"`
	Metadata          map[string]any `json:"metadata,omitempty"`
}

// MappedEvent is the deterministic User Intelligence representation of one
// recognized OpenRails commerce event.
type MappedEvent struct {
	Behavior behavior.EventInput
	Profile  *client.ProfileUpsert
}

// Result reports the outcome of IngestEvent.
type Result struct {
	Ignored          bool          `json:"ignored,omitempty"`
	EventKind        behavior.Kind `json:"event_kind,omitempty"`
	UserID           string        `json:"user_id,omitempty"`
	BehaviorRecorded bool          `json:"behavior_recorded,omitempty"`
	ProfileUpdated   bool          `json:"profile_updated,omitempty"`
}

// IngestOption configures optional behavior on IngestEvent.
type IngestOption func(*ingestOptions)

type ingestOptions struct {
	resolveUserID func(ctx context.Context, evt Event) (string, error)
}

// WithUserResolver supplies a custom callback to resolve a User Intelligence
// UUID from an OpenRails Event before falling back to evt.UserID / evt.CustomerID.
func WithUserResolver(fn func(ctx context.Context, evt Event) (string, error)) IngestOption {
	return func(o *ingestOptions) { o.resolveUserID = fn }
}

// IsRecognizedEventType reports whether eventType maps to a User Intelligence
// commerce event. Unrecognized event types are ignored cleanly.
func IsRecognizedEventType(eventType string) bool {
	_, ok := classifyEventType(eventType)
	return ok
}

// MapEvent converts an OpenRails Event into a behavioral event and optional
// profile/billing patch. It returns (zero, false, nil) when evt.Type is
// unrecognized so new OpenRails event types never break ingestion.
func MapEvent(evt Event, userID string) (MappedEvent, bool, error) {
	eventType := strings.ToLower(strings.TrimSpace(evt.Type))
	kind, ok := classifyEventType(eventType)
	if !ok {
		return MappedEvent{}, false, nil
	}

	normalized, err := normalizeEvent(evt)
	if err != nil {
		return MappedEvent{}, false, err
	}

	resolvedUser := strings.TrimSpace(userID)
	if resolvedUser == "" {
		resolvedUser = extractUserID(normalized)
	}
	canonicalUserID, err := profiles.ValidateUserID(resolvedUser)
	if err != nil {
		return MappedEvent{}, false, fmt.Errorf("%w: %v", ErrMissingUserID, err)
	}

	occurredAt := normalized.OccurredAt
	if occurredAt.IsZero() {
		occurredAt = normalized.RecordedAt
	}
	if !occurredAt.IsZero() {
		occurredAt = occurredAt.UTC().Truncate(time.Microsecond)
	}

	props := buildProperties(normalized, eventType)
	var val *float64
	var valCurrency string
	if f, hasVal := normalized.Amount.Float64(); hasVal {
		val = behavior.Float64(f)
		if curr, cerr := behavior.NormalizeCurrency(normalized.Currency); cerr == nil {
			valCurrency = curr
		}
	}
	idemKey := strings.TrimSpace(normalized.ID)
	if len(idemKey) > behavior.MaxIdempotencyKeyBytes {
		idemKey = idemKey[:behavior.MaxIdempotencyKeyBytes]
	}

	beh := behavior.EventInput{
		Event:          kind,
		UserID:         canonicalUserID,
		Subject:        buildSubject(normalized, kind),
		Surface:        SystemName,
		Value:          val,
		ValueCurrency:  valCurrency,
		IdempotencyKey: idemKey,
		SignedIn:       true,
		Properties:     props,
		OccurredAt:     occurredAt,
	}

	profilePatch := buildProfilePatch(normalized, eventType, kind, canonicalUserID, occurredAt)

	return MappedEvent{
		Behavior: beh,
		Profile:  profilePatch,
	}, true, nil
}

// IngestEvent maps an OpenRails Event and writes it to sink.
//
// Unrecognized event types return Result{Ignored: true}, nil without calling
// sink. If a user's profile was already GDPR-erased (profiles.ErrErased), the
// profile update is skipped cleanly rather than failing ingestion.
func IngestEvent(ctx context.Context, sink Sink, evt Event, opts ...IngestOption) (Result, error) {
	if sink == nil {
		return Result{}, fmt.Errorf("%w: sink is required", ErrInvalidConfig)
	}
	if !IsRecognizedEventType(evt.Type) {
		return Result{Ignored: true}, nil
	}

	var cfg ingestOptions
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	normalized, err := normalizeEvent(evt)
	if err != nil {
		return Result{}, err
	}

	var resolvedUserID string
	if cfg.resolveUserID != nil {
		resolvedUserID, err = cfg.resolveUserID(ctx, normalized)
		if err != nil {
			return Result{}, fmt.Errorf("openrails: resolve user_id: %w", err)
		}
	}

	mapped, ok, err := MapEvent(normalized, resolvedUserID)
	if err != nil {
		return Result{}, err
	}
	if !ok {
		return Result{Ignored: true}, nil
	}

	batchRes, err := sink.RecordEvents(ctx, mapped.Behavior)
	if err != nil {
		return Result{}, fmt.Errorf("openrails: record events: %w", err)
	}
	if len(batchRes.Rejected) > 0 {
		return Result{}, fmt.Errorf("openrails: record events rejected (%s): %s", batchRes.Rejected[0].Code, batchRes.Rejected[0].Message)
	}

	res := Result{
		EventKind:        mapped.Behavior.Event,
		UserID:           mapped.Behavior.UserID,
		BehaviorRecorded: true,
	}

	if mapped.Profile != nil {
		if _, err := sink.UpsertProfile(ctx, *mapped.Profile); err != nil {
			if errors.Is(err, profiles.ErrErased) {
				return res, nil
			}
			return Result{}, fmt.Errorf("openrails: upsert profile: %w", err)
		}
		res.ProfileUpdated = true
	}

	return res, nil
}

func classifyEventType(eventType string) (behavior.Kind, bool) {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case "checkout.succeeded",
		"checkout.session.completed",
		"payment.succeeded",
		"payment.settled",
		"invoice.paid":
		return KindCommercePurchase, true
	case "subscription.created",
		"subscription.activated",
		"subscription.resumed":
		return KindCommerceSubscriptionStarted, true
	case "subscription.renewed":
		return KindCommerceSubscriptionRenewed, true
	case "subscription.canceled",
		"subscription.cancelled",
		"subscription.expired",
		"subscription.ended":
		return KindCommerceSubscriptionCanceled, true
	case "payment.failed",
		"invoice.payment_failed",
		"subscription.past_due":
		return KindCommercePaymentFailed, true
	case "refund.created",
		"charge.refunded",
		"payment.refunded":
		return KindCommerceRefund, true
	default:
		return "", false
	}
}

func normalizeEvent(evt Event) (Event, error) {
	raw := strings.TrimSpace(string(evt.Data))
	if raw == "" || raw == "null" {
		return evt, nil
	}
	var data eventDataPayload
	if err := json.Unmarshal(evt.Data, &data); err != nil {
		return Event{}, fmt.Errorf("%w: decode event data: %w", ErrInvalidEvent, err)
	}
	evt.UserID = firstNonEmpty(evt.UserID, data.UserID)
	evt.CustomerID = firstNonEmpty(evt.CustomerID, data.CustomerID)
	evt.PaymentID = firstNonEmpty(evt.PaymentID, data.PaymentID)
	evt.RefundedPaymentID = firstNonEmpty(evt.RefundedPaymentID, data.RefundedPaymentID)
	evt.PaymentAttemptID = firstNonEmpty(evt.PaymentAttemptID, data.PaymentAttemptID)
	evt.InvoiceID = firstNonEmpty(evt.InvoiceID, data.InvoiceID)
	evt.CheckoutSessionID = firstNonEmpty(evt.CheckoutSessionID, data.CheckoutSessionID)
	evt.SubscriptionID = firstNonEmpty(evt.SubscriptionID, data.SubscriptionID)
	evt.ProductID = firstNonEmpty(evt.ProductID, data.ProductID)
	if len(evt.ProductIDs) == 0 && len(data.ProductIDs) > 0 {
		evt.ProductIDs = append([]string(nil), data.ProductIDs...)
	}
	evt.PriceID = firstNonEmpty(evt.PriceID, data.PriceID)
	evt.PlanKey = firstNonEmpty(evt.PlanKey, data.PlanKey)
	if strings.TrimSpace(string(evt.Amount)) == "" {
		evt.Amount = data.Amount
	}
	evt.Currency = firstNonEmpty(evt.Currency, data.Currency)
	evt.Status = firstNonEmpty(evt.Status, data.Status)
	evt.FailureReason = firstNonEmpty(evt.FailureReason, data.FailureReason)
	evt.Reason = firstNonEmpty(evt.Reason, data.Reason)
	evt.DeclineCause = firstNonEmpty(evt.DeclineCause, data.DeclineCause)
	if len(evt.Metadata) == 0 && len(data.Metadata) > 0 {
		evt.Metadata = data.Metadata
	}
	return evt, nil
}

func extractUserID(evt Event) string {
	if u := strings.TrimSpace(evt.UserID); u != "" {
		return u
	}
	if evt.Metadata != nil {
		if raw, ok := evt.Metadata["user_id"].(string); ok {
			if u := strings.TrimSpace(raw); u != "" {
				return u
			}
		}
	}
	if c := strings.TrimSpace(evt.CustomerID); c != "" {
		return c
	}
	return ""
}

func buildSubject(evt Event, kind behavior.Kind) *behavior.Subject {
	firstProduct := firstNonEmpty(evt.ProductID, firstSlice(evt.ProductIDs))

	var subjType, subjID string
	switch kind {
	case KindCommerceSubscriptionStarted, KindCommerceSubscriptionRenewed, KindCommerceSubscriptionCanceled:
		switch {
		case strings.TrimSpace(evt.SubscriptionID) != "":
			subjType, subjID = "subscription", evt.SubscriptionID
		case firstProduct != "":
			subjType, subjID = "product", firstProduct
		}
	case KindCommerceRefund:
		switch {
		case strings.TrimSpace(evt.PaymentID) != "":
			subjType, subjID = "payment", evt.PaymentID
		case strings.TrimSpace(evt.RefundedPaymentID) != "":
			subjType, subjID = "payment", evt.RefundedPaymentID
		case strings.TrimSpace(evt.InvoiceID) != "":
			subjType, subjID = "invoice", evt.InvoiceID
		}
	case KindCommercePaymentFailed:
		switch {
		case strings.TrimSpace(evt.PaymentID) != "":
			subjType, subjID = "payment", evt.PaymentID
		case strings.TrimSpace(evt.PaymentAttemptID) != "":
			subjType, subjID = "payment_attempt", evt.PaymentAttemptID
		case strings.TrimSpace(evt.InvoiceID) != "":
			subjType, subjID = "invoice", evt.InvoiceID
		case strings.TrimSpace(evt.SubscriptionID) != "":
			subjType, subjID = "subscription", evt.SubscriptionID
		}
	default: // KindCommercePurchase
		switch {
		case strings.TrimSpace(evt.PaymentID) != "":
			subjType, subjID = "payment", evt.PaymentID
		case firstProduct != "":
			subjType, subjID = "product", firstProduct
		case strings.TrimSpace(evt.InvoiceID) != "":
			subjType, subjID = "invoice", evt.InvoiceID
		case strings.TrimSpace(evt.CheckoutSessionID) != "":
			subjType, subjID = "checkout", evt.CheckoutSessionID
		case strings.TrimSpace(evt.SubscriptionID) != "":
			subjType, subjID = "subscription", evt.SubscriptionID
		}
	}

	if subjID == "" && evt.Subject != nil {
		t := strings.ToLower(strings.TrimSpace(evt.Subject.Type))
		id := strings.TrimSpace(evt.Subject.ID)
		if behavior.ValidKey(t) && id != "" {
			subjType, subjID = t, id
		}
	}
	if subjID == "" && strings.TrimSpace(evt.ID) != "" {
		subjType, subjID = "event", strings.TrimSpace(evt.ID)
	}

	subjID = strings.TrimSpace(subjID)
	if subjType == "" || subjID == "" || !behavior.ValidKey(subjType) || len(subjID) > behavior.MaxSubjectIDBytes {
		return nil
	}
	return &behavior.Subject{
		System: SystemName,
		Type:   subjType,
		ID:     subjID,
	}
}

func buildProperties(evt Event, eventType string) map[string]any {
	props := map[string]any{
		"event_type": eventType,
	}
	setIfNonEmpty(props, "event_id", evt.ID)
	setIfNonEmpty(props, "merchant_id", evt.MerchantID)
	setIfNonEmpty(props, "payment_id", evt.PaymentID)
	setIfNonEmpty(props, "refunded_payment_id", evt.RefundedPaymentID)
	setIfNonEmpty(props, "payment_attempt_id", evt.PaymentAttemptID)
	setIfNonEmpty(props, "invoice_id", evt.InvoiceID)
	setIfNonEmpty(props, "checkout_session_id", evt.CheckoutSessionID)
	setIfNonEmpty(props, "subscription_id", evt.SubscriptionID)
	setIfNonEmpty(props, "product_id", firstNonEmpty(evt.ProductID, firstSlice(evt.ProductIDs)))
	if len(evt.ProductIDs) > 1 {
		props["product_ids"] = append([]string(nil), evt.ProductIDs...)
	}
	setIfNonEmpty(props, "price_id", evt.PriceID)
	setIfNonEmpty(props, "plan_key", extractPlanKey(evt))
	setIfNonEmpty(props, "amount", string(evt.Amount))
	setIfNonEmpty(props, "currency", strings.ToUpper(strings.TrimSpace(evt.Currency)))
	setIfNonEmpty(props, "status", evt.Status)
	setIfNonEmpty(props, "failure_reason", firstNonEmpty(evt.FailureReason, evt.Reason, evt.DeclineCause))
	if cleaned := behavior.StripPIIProperties(evt.Metadata); len(cleaned) > 0 {
		props["metadata"] = cleaned
	}
	return behavior.StripPIIProperties(props)
}

func buildProfilePatch(evt Event, eventType string, kind behavior.Kind, userID string, occurredAt time.Time) *client.ProfileUpsert {
	planKey := extractPlanKey(evt)
	var updatedAt *time.Time
	if !occurredAt.IsZero() {
		ts := occurredAt
		updatedAt = &ts
	}

	switch kind {
	case KindCommerceSubscriptionStarted, KindCommerceSubscriptionRenewed:
		traits := map[string]any{
			"subscription_status": "active",
			"payment_at_risk":     false,
		}
		setIfNonEmpty(traits, "subscription_id", evt.SubscriptionID)
		setIfNonEmpty(traits, "plan_key", planKey)
		return &client.ProfileUpsert{
			UserID: userID,
			Traits: traits,
			Billing: &profiles.Billing{
				Status:    "active",
				PlanKey:   planKey,
				Active:    true,
				UpdatedAt: updatedAt,
			},
		}

	case KindCommerceSubscriptionCanceled:
		traits := map[string]any{
			"subscription_status": "canceled",
		}
		setIfNonEmpty(traits, "subscription_id", evt.SubscriptionID)
		setIfNonEmpty(traits, "plan_key", planKey)
		return &client.ProfileUpsert{
			UserID: userID,
			Traits: traits,
			Billing: &profiles.Billing{
				Status:    "canceled",
				PlanKey:   planKey,
				Active:    false,
				UpdatedAt: updatedAt,
			},
		}

	case KindCommercePaymentFailed:
		traits := map[string]any{
			"payment_at_risk": true,
		}
		setIfNonEmpty(traits, "last_payment_failure_reason", firstNonEmpty(evt.FailureReason, evt.Reason, evt.DeclineCause))
		patch := &client.ProfileUpsert{
			UserID: userID,
			Traits: traits,
		}
		if eventType == "subscription.past_due" {
			traits["subscription_status"] = "past_due"
			setIfNonEmpty(traits, "subscription_id", evt.SubscriptionID)
			setIfNonEmpty(traits, "plan_key", planKey)
			patch.Billing = &profiles.Billing{
				Status:    "past_due",
				PlanKey:   planKey,
				Active:    false,
				UpdatedAt: updatedAt,
			}
		}
		return patch

	default:
		return nil
	}
}

func extractPlanKey(evt Event) string {
	key := firstNonEmpty(evt.PlanKey, evt.PriceID, evt.ProductID, firstSlice(evt.ProductIDs))
	if len(key) > profiles.MaxPlanKeyBytes {
		key = key[:profiles.MaxPlanKeyBytes]
	}
	return key
}

func firstNonEmpty(values ...string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func firstSlice(values []string) string {
	for _, v := range values {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func setIfNonEmpty(dst map[string]any, key, value string) {
	if trimmed := strings.TrimSpace(value); trimmed != "" {
		dst[key] = trimmed
	}
}
