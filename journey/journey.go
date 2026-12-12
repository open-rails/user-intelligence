// Package journey tracks the passive, high-intent buying funnel from first
// landing through checkout and payment. It stitches anonymous first-party
// visitor sessions to authenticated users without storing raw visitor tokens,
// raw IP addresses, or raw user agents, and classifies drop-offs purely from
// objective funnel telemetry.
package journey

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// EventKind identifies one canonical step in the buying funnel.
type EventKind string

const (
	// Browser-accepted funnel events.
	KindPageViewed    EventKind = "page_viewed"
	KindCTAClicked    EventKind = "cta_clicked"
	KindAuthStarted   EventKind = "auth_started"
	KindAuthCompleted EventKind = "auth_completed"

	// Server-only billing events ingested via Store.IngestBillingEvent.
	KindCheckoutCreated   EventKind = "checkout_created"
	KindCheckoutAbandoned EventKind = "checkout_abandoned"
	KindCheckoutPaid      EventKind = "checkout_paid"
	KindPaymentFailed     EventKind = "payment_failed"
)

// BrowserEventKinds are the canonical events accepted from the browser HTTP route.
var BrowserEventKinds = []EventKind{
	KindPageViewed,
	KindCTAClicked,
	KindAuthStarted,
	KindAuthCompleted,
}

// BillingEventKinds are the canonical server-only billing events, never
// accepted from the browser HTTP route.
var BillingEventKinds = []EventKind{
	KindCheckoutCreated,
	KindCheckoutAbandoned,
	KindCheckoutPaid,
	KindPaymentFailed,
}

// FunnelSteps are the ordered canonical steps returned by Funnel queries.
var FunnelSteps = []EventKind{
	KindPageViewed,
	KindCTAClicked,
	KindAuthCompleted,
	KindCheckoutCreated,
	KindCheckoutPaid,
}

// IsBrowser reports whether k is one of the 4 browser-accepted event kinds.
func (k EventKind) IsBrowser() bool {
	switch k {
	case KindPageViewed, KindCTAClicked, KindAuthStarted, KindAuthCompleted:
		return true
	default:
		return false
	}
}

// IsBilling reports whether k is one of the 4 server-only billing event kinds.
func (k EventKind) IsBilling() bool {
	switch k {
	case KindCheckoutCreated, KindCheckoutAbandoned, KindCheckoutPaid, KindPaymentFailed:
		return true
	default:
		return false
	}
}

// Valid reports whether k is one of the 8 canonical EventKind values.
func (k EventKind) Valid() bool {
	return k.IsBrowser() || k.IsBilling()
}

// DeviceClass is a coarse device bucket derived server-side without retaining
// raw user-agent strings.
type DeviceClass string

const (
	DeviceMobile  DeviceClass = "mobile"
	DeviceDesktop DeviceClass = "desktop"
	DeviceUnknown DeviceClass = "unknown"
)

// Valid reports whether d is a supported DeviceClass.
func (d DeviceClass) Valid() bool {
	switch d {
	case DeviceMobile, DeviceDesktop, DeviceUnknown:
		return true
	default:
		return false
	}
}

// Passive, objective drop-off classification labels.
const (
	DropoffPreCheckoutBounce          = "pre_checkout_bounce"
	DropoffLoginWallDrop              = "login_wall_drop"
	DropoffAuthToCheckoutDrop         = "auth_to_checkout_drop"
	DropoffCheckoutNotOpened          = "checkout_not_opened"
	DropoffCheckoutOpenedNotSubmitted = "checkout_opened_not_submitted"
	DropoffPaymentDeclinedPrefix      = "payment_declined"
)

// Bounds enforced on event fields.
const (
	MaxScopeBytes             = 512
	MinVisitorTokenBytes      = 16
	MaxVisitorTokenBytes      = 256
	MaxVisitorLinksPerUser    = 64
	MaxExternalIDBytes        = 256
	MaxPathBytes              = 512
	MaxProductKeyBytes        = 128
	MaxCheckoutSessionIDBytes = 256
	MaxAttributionBytes       = 256
	MaxReferrerBytes          = 512
	MaxPropertiesBytes        = 4096

	// DefaultUnlinkedRetain is how long anonymous unlinked events are kept.
	DefaultUnlinkedRetain = 30 * 24 * time.Hour
	// DefaultLinkedRetain is how long user-linked events are kept.
	DefaultLinkedRetain = 180 * 24 * time.Hour
	// IdentifyBackfillWindow is the trailing window of anonymous events stitched
	// when a visitor identifies as a user.
	IdentifyBackfillWindow = 30 * 24 * time.Hour
)

var (
	// ErrInvalid indicates invalid event, query, or store input.
	ErrInvalid = errors.New("journey: invalid input")
	// ErrUnauthenticated is Identify's answer for a request without valid credentials.
	ErrUnauthenticated = errors.New("journey: unauthenticated")
	// ErrForbidden is IdentifyOperator's answer for an authenticated caller lacking operator permissions.
	ErrForbidden = errors.New("journey: forbidden")
)

// Attribution holds bounded, non-PII traffic attribution fields.
type Attribution struct {
	Source    string `json:"source,omitempty"`
	Medium    string `json:"medium,omitempty"`
	Campaign  string `json:"campaign,omitempty"`
	Referrer  string `json:"referrer,omitempty"`
	Affiliate string `json:"affiliate,omitempty"`
}

// EventInput is one buying-funnel event to record.
type EventInput struct {
	Scope             string         `json:"scope"`
	OccurredAt        time.Time      `json:"occurred_at,omitempty"`
	Kind              EventKind      `json:"kind"`
	UserID            string         `json:"user_id,omitempty"`
	VisitorToken      string         `json:"visitor_token,omitempty"`
	VisitorHash       string         `json:"visitor_hash,omitempty"`
	ExternalID        string         `json:"external_id,omitempty"`
	SignedIn          bool           `json:"signed_in"`
	Country           string         `json:"country,omitempty"`
	DeviceClass       DeviceClass    `json:"device_class,omitempty"`
	Path              string         `json:"path,omitempty"`
	ProductKey        string         `json:"product_key,omitempty"`
	CheckoutSessionID string         `json:"checkout_session_id,omitempty"`
	Attribution       Attribution    `json:"attribution,omitempty"`
	Properties        map[string]any `json:"properties,omitempty"`
}

// Event is one stored buying-funnel event. Raw visitor tokens, raw IPs, and
// raw user agents are never stored.
type Event struct {
	ID                string         `json:"id"`
	Scope             string         `json:"scope"`
	OccurredAt        time.Time      `json:"occurred_at"`
	Kind              EventKind      `json:"kind"`
	UserID            string         `json:"user_id,omitempty"`
	VisitorHash       string         `json:"visitor_hash,omitempty"`
	ExternalID        string         `json:"external_id,omitempty"`
	SignedIn          bool           `json:"signed_in"`
	Country           string         `json:"country,omitempty"`
	DeviceClass       DeviceClass    `json:"device_class"`
	Path              string         `json:"path,omitempty"`
	ProductKey        string         `json:"product_key,omitempty"`
	CheckoutSessionID string         `json:"checkout_session_id,omitempty"`
	Attribution       Attribution    `json:"attribution,omitempty"`
	Properties        map[string]any `json:"properties,omitempty"`
}

// Sink is an optional downstream mirror hook (for example, ClickHouse or an
// analytics pipeline). The Postgres store remains the primary source of truth.
type Sink interface {
	Write(ctx context.Context, events []Event) error
}

// ErasableSink is an optional interface that a Sink implementation may satisfy
// so downstream mirrors also erase a user's events during GDPR account erasure.
type ErasableSink interface {
	EraseUser(ctx context.Context, scope, userID string) error
}

// FunnelParams filters a funnel conversion query.
type FunnelParams struct {
	Scope      string
	From       time.Time
	To         time.Time
	Grain      string // "hour", "day", or ""
	Country    string
	Source     string
	Campaign   string
	ProductKey string
	SignedIn   *bool
}

// FunnelStep is one ordered step in a FunnelResult.
type FunnelStep struct {
	Kind              EventKind `json:"kind"`
	Actors            int64     `json:"actors"`
	StepConversion    float64   `json:"step_conversion"`
	OverallConversion float64   `json:"overall_conversion"`
}

// FunnelBucket is one time-bucketed slice of a funnel when FunnelParams.Grain is set.
type FunnelBucket struct {
	Bucket time.Time    `json:"bucket"`
	Steps  []FunnelStep `json:"steps"`
}

// FunnelResult summarizes unique actor conversion across the canonical funnel.
type FunnelResult struct {
	Steps   []FunnelStep   `json:"steps"`
	Buckets []FunnelBucket `json:"buckets,omitempty"`
}

// NonBuyerParams filters a high-intent non-buyer query.
type NonBuyerParams struct {
	Scope           string
	Since           time.Time
	Until           time.Time
	MinIntentEvents int // defaults to 1 if <= 0
	Limit           int // defaults to 50 if <= 0, max 500
}

// NonBuyer is an authenticated user with buying intent who has not completed checkout.
type NonBuyer struct {
	UserID         string    `json:"user_id"`
	HighestStep    EventKind `json:"highest_step"`
	DropoffReason  string    `json:"dropoff_reason"`
	IntentCount    int64     `json:"intent_count"`
	LastProductKey string    `json:"last_product_key,omitempty"`
	LastCountry    string    `json:"last_country,omitempty"`
	LastSource     string    `json:"last_source,omitempty"`
	LastSeenAt     time.Time `json:"last_seen_at"`
}

// DropoffParams filters a passive objective drop-off summary query.
type DropoffParams struct {
	Scope      string
	From       time.Time
	To         time.Time
	Country    string
	Source     string
	ProductKey string
}

// DropoffSummary aggregates dropped-off actors by objective reason.
type DropoffSummary struct {
	Reason string  `json:"reason"`
	Actors int64   `json:"actors"`
	Share  float64 `json:"share"`
}

// TimelineParams selects a user's journey events, ordered newest first
// (occurred_at DESC, id DESC).
type TimelineParams struct {
	Scope  string
	UserID string
	Limit  int // defaults to 50 if <= 0, max 500
}

// HashVisitor computes the stored visitor hash sha256(scope + ":" + token).
func HashVisitor(scope, token string) string {
	sum := sha256.Sum256([]byte(scope + ":" + token))
	return hex.EncodeToString(sum[:])
}

// ValidateScope validates and trims a tenant/site scope.
func ValidateScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || len(scope) > MaxScopeBytes || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
		return "", fmt.Errorf("%w: scope must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxScopeBytes)
	}
	return scope, nil
}

// ValidateVisitorToken validates and trims an opaque first-party visitor token.
// Tokens must be high-entropy identifiers of 16-256 valid UTF-8 bytes without
// whitespace or NUL so short/predictable values cannot be squatted or guessed.
func ValidateVisitorToken(token string) (string, error) {
	token = strings.TrimSpace(token)
	if len(token) < MinVisitorTokenBytes || len(token) > MaxVisitorTokenBytes || !utf8.ValidString(token) || strings.ContainsRune(token, 0) || strings.ContainsAny(token, " \t\r\n") {
		return "", fmt.Errorf("%w: visitor token must be %d-%d valid UTF-8 bytes without whitespace", ErrInvalid, MinVisitorTokenBytes, MaxVisitorTokenBytes)
	}
	return token, nil
}

// ValidateUserID canonicalizes a non-empty user UUID to lowercase hyphenated form.
func ValidateUserID(id string) (string, error) {
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: user ID must be a nonzero UUID", ErrInvalid)
	}
	return u.String(), nil
}

// NormalizeCountry validates an optional ISO-3166-1 alpha-2 country code.
func NormalizeCountry(country string) (string, error) {
	country = strings.ToUpper(strings.TrimSpace(country))
	if country == "" {
		return "", nil
	}
	if len(country) != 2 || country[0] < 'A' || country[0] > 'Z' || country[1] < 'A' || country[1] > 'Z' {
		return "", fmt.Errorf("%w: country must be a 2-letter ISO-2 code", ErrInvalid)
	}
	return country, nil
}

// NormalizeDeviceClass validates a DeviceClass, defaulting empty to DeviceUnknown.
func NormalizeDeviceClass(d DeviceClass) (DeviceClass, error) {
	norm := DeviceClass(strings.ToLower(strings.TrimSpace(string(d))))
	if norm == "" {
		return DeviceUnknown, nil
	}
	if !norm.Valid() {
		return "", fmt.Errorf("%w: device_class must be mobile, desktop, or unknown", ErrInvalid)
	}
	return norm, nil
}

// Validate checks in and returns its canonical Event representation ready for
// persistence. Raw VisitorToken is hashed into VisitorHash and discarded.
func Validate(in EventInput) (Event, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return Event{}, err
	}
	if !in.Kind.Valid() {
		return Event{}, fmt.Errorf("%w: unknown event kind %q", ErrInvalid, in.Kind)
	}

	var userID string
	if strings.TrimSpace(in.UserID) != "" {
		userID, err = ValidateUserID(in.UserID)
		if err != nil {
			return Event{}, err
		}
	}

	var visitorHash string
	rawToken := strings.TrimSpace(in.VisitorToken)
	rawHash := strings.ToLower(strings.TrimSpace(in.VisitorHash))
	if rawToken != "" {
		token, err := ValidateVisitorToken(rawToken)
		if err != nil {
			return Event{}, err
		}
		visitorHash = HashVisitor(scope, token)
		if rawHash != "" && rawHash != visitorHash {
			return Event{}, fmt.Errorf("%w: visitor_hash does not match visitor_token", ErrInvalid)
		}
	} else if rawHash != "" {
		if !validSHA256Hex(rawHash) {
			return Event{}, fmt.Errorf("%w: visitor_hash must be a 64-character lowercase hex SHA-256", ErrInvalid)
		}
		visitorHash = rawHash
	}

	if userID == "" && visitorHash == "" {
		return Event{}, fmt.Errorf("%w: event requires user_id or visitor_token", ErrInvalid)
	}

	externalID, err := validateBoundedOptional("external_id", in.ExternalID, MaxExternalIDBytes)
	if err != nil {
		return Event{}, err
	}
	country, err := NormalizeCountry(in.Country)
	if err != nil {
		return Event{}, err
	}
	deviceClass, err := NormalizeDeviceClass(in.DeviceClass)
	if err != nil {
		return Event{}, err
	}
	path, err := validateBoundedOptional("path", in.Path, MaxPathBytes)
	if err != nil {
		return Event{}, err
	}
	productKey, err := validateBoundedOptional("product_key", in.ProductKey, MaxProductKeyBytes)
	if err != nil {
		return Event{}, err
	}
	checkoutSessionID, err := validateBoundedOptional("checkout_session_id", in.CheckoutSessionID, MaxCheckoutSessionIDBytes)
	if err != nil {
		return Event{}, err
	}
	attr, err := validateAttribution(in.Attribution)
	if err != nil {
		return Event{}, err
	}
	props, err := validateProperties(in.Properties)
	if err != nil {
		return Event{}, err
	}

	var occurredAt time.Time
	if !in.OccurredAt.IsZero() {
		occurredAt = in.OccurredAt.UTC().Truncate(time.Microsecond)
	}

	return Event{
		Scope:             scope,
		OccurredAt:        occurredAt,
		Kind:              in.Kind,
		UserID:            userID,
		VisitorHash:       visitorHash,
		ExternalID:        externalID,
		SignedIn:          in.SignedIn,
		Country:           country,
		DeviceClass:       deviceClass,
		Path:              path,
		ProductKey:        productKey,
		CheckoutSessionID: checkoutSessionID,
		Attribution:       attr,
		Properties:        props,
	}, nil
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

func validateAttribution(a Attribution) (Attribution, error) {
	var err error
	if a.Source, err = validateBoundedOptional("attribution.source", a.Source, MaxAttributionBytes); err != nil {
		return Attribution{}, err
	}
	if a.Medium, err = validateBoundedOptional("attribution.medium", a.Medium, MaxAttributionBytes); err != nil {
		return Attribution{}, err
	}
	if a.Campaign, err = validateBoundedOptional("attribution.campaign", a.Campaign, MaxAttributionBytes); err != nil {
		return Attribution{}, err
	}
	if a.Referrer, err = validateBoundedOptional("attribution.referrer", a.Referrer, MaxReferrerBytes); err != nil {
		return Attribution{}, err
	}
	if a.Affiliate, err = validateBoundedOptional("attribution.affiliate", a.Affiliate, MaxAttributionBytes); err != nil {
		return Attribution{}, err
	}
	return a, nil
}

var forbiddenPropertyKeys = map[string]struct{}{
	"ip":               {},
	"ip_address":       {},
	"ipaddress":        {},
	"client_ip":        {},
	"remote_ip":        {},
	"remote_addr":      {},
	"remote_address":   {},
	"raw_ip":           {},
	"source_ip":        {},
	"visitor_ip":       {},
	"x_forwarded_for":  {},
	"x_real_ip":        {},
	"cf_connecting_ip": {},
	"true_client_ip":   {},
	"user_agent":       {},
	"useragent":        {},
	"raw_user_agent":   {},
	"ua":               {},
}

func normalizePropertyKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	k = strings.ReplaceAll(k, "-", "_")
	k = strings.ReplaceAll(k, " ", "_")
	return k
}

func checkPropertyMap(m map[string]any) error {
	for k, v := range m {
		if !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return fmt.Errorf("%w: properties key contains invalid UTF-8 or NUL", ErrInvalid)
		}
		if _, forbidden := forbiddenPropertyKeys[normalizePropertyKey(k)]; forbidden {
			return fmt.Errorf("%w: properties must not include raw IP or user-agent field %q", ErrInvalid, k)
		}
		if err := checkPropertyValue(v); err != nil {
			return err
		}
	}
	return nil
}

func checkPropertyValue(v any) error {
	switch x := v.(type) {
	case string:
		if !utf8.ValidString(x) || strings.ContainsRune(x, 0) {
			return fmt.Errorf("%w: properties string contains invalid UTF-8 or NUL", ErrInvalid)
		}
	case map[string]any:
		return checkPropertyMap(x)
	case []any:
		for _, elem := range x {
			if err := checkPropertyValue(elem); err != nil {
				return err
			}
		}
	}
	return nil
}

func validateProperties(props map[string]any) (map[string]any, error) {
	if len(props) == 0 {
		return nil, nil
	}
	if err := checkPropertyMap(props); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(props)
	if err != nil {
		return nil, fmt.Errorf("%w: properties must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxPropertiesBytes {
		return nil, fmt.Errorf("%w: properties exceed %d bytes", ErrInvalid, MaxPropertiesBytes)
	}
	if strings.ContainsRune(string(raw), 0) {
		return nil, fmt.Errorf("%w: properties must not contain NUL", ErrInvalid)
	}
	return maps.Clone(props), nil
}

func validSHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// ComputeFunnelSteps turns per-step unique actor counts into ordered FunnelStep
// rows with step-to-step and overall conversion rates.
func ComputeFunnelSteps(counts map[EventKind]int64) []FunnelStep {
	steps := make([]FunnelStep, len(FunnelSteps))
	first := counts[FunnelSteps[0]]
	for i, kind := range FunnelSteps {
		actors := counts[kind]
		var stepConv, overallConv float64
		if i == 0 {
			if actors > 0 {
				stepConv = 1
				overallConv = 1
			}
		} else {
			if prev := steps[i-1].Actors; prev > 0 {
				stepConv = float64(actors) / float64(prev)
			}
			if first > 0 {
				overallConv = float64(actors) / float64(first)
			}
		}
		steps[i] = FunnelStep{
			Kind:              kind,
			Actors:            actors,
			StepConversion:    stepConv,
			OverallConversion: overallConv,
		}
	}
	return steps
}

// ClassifyDropoff applies the passive, objective drop-off classifier to one
// actor's funnel events. It returns "" if the actor completed checkout_paid.
func ClassifyDropoff(events []Event) string {
	var (
		hasPaid            bool
		hasPaymentFailed   bool
		hasAbandoned       bool
		hasCheckoutCreated bool
		hasAuthCompleted   bool
		hasAuthStarted     bool

		lastFail     Event
		lastAbandon  Event
		lastCheckout Event
	)

	newer := func(a, b Event) bool {
		if b.OccurredAt.IsZero() && b.ID == "" {
			return true
		}
		if !a.OccurredAt.Equal(b.OccurredAt) {
			return a.OccurredAt.After(b.OccurredAt)
		}
		return a.ID > b.ID
	}

	for _, ev := range events {
		switch ev.Kind {
		case KindCheckoutPaid:
			hasPaid = true
		case KindPaymentFailed:
			if !hasPaymentFailed || newer(ev, lastFail) {
				lastFail = ev
			}
			hasPaymentFailed = true
		case KindCheckoutAbandoned:
			if !hasAbandoned || newer(ev, lastAbandon) {
				lastAbandon = ev
			}
			hasAbandoned = true
		case KindCheckoutCreated:
			if !hasCheckoutCreated || newer(ev, lastCheckout) {
				lastCheckout = ev
			}
			hasCheckoutCreated = true
		case KindAuthCompleted:
			hasAuthCompleted = true
		case KindAuthStarted:
			hasAuthStarted = true
		}
	}

	if hasPaid {
		return ""
	}
	if hasPaymentFailed {
		cause := firstPropertyToken(lastFail.Properties, "decline_cause", "cause")
		reason := firstPropertyToken(lastFail.Properties, "decline_reason", "reason", "failure_code")
		return fmt.Sprintf("%s:%s:%s", DropoffPaymentDeclinedPrefix, cause, reason)
	}
	if hasAbandoned {
		if !isCheckoutNotOpened(lastAbandon.Properties) {
			return DropoffCheckoutOpenedNotSubmitted
		}
		return DropoffCheckoutNotOpened
	}
	if hasCheckoutCreated {
		if isCheckoutOpened(lastCheckout.Properties) {
			return DropoffCheckoutOpenedNotSubmitted
		}
		return DropoffCheckoutNotOpened
	}
	if hasAuthCompleted {
		return DropoffAuthToCheckoutDrop
	}
	if hasAuthStarted {
		return DropoffLoginWallDrop
	}
	return DropoffPreCheckoutBounce
}

func firstPropertyToken(props map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := props[k]; ok {
			if s, ok := v.(string); ok {
				s = strings.ToLower(strings.TrimSpace(s))
				if s != "" {
					return s
				}
			}
		}
	}
	return "unknown"
}

func isCheckoutNotOpened(props map[string]any) bool {
	if props == nil {
		return false
	}
	if v, ok := props["opened"]; ok {
		switch x := v.(type) {
		case bool:
			if !x {
				return true
			}
		case string:
			if strings.EqualFold(strings.TrimSpace(x), "false") {
				return true
			}
		}
	}
	for _, k := range []string{"stage", "abandon_reason"} {
		if s, ok := props[k].(string); ok && strings.EqualFold(strings.TrimSpace(s), "not_opened") {
			return true
		}
	}
	return false
}

func isCheckoutOpened(props map[string]any) bool {
	if props == nil {
		return false
	}
	if v, ok := props["opened"]; ok {
		switch x := v.(type) {
		case bool:
			return x
		case string:
			return strings.EqualFold(strings.TrimSpace(x), "true")
		}
	}
	return false
}
