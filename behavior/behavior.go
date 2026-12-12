// Package behavior implements User Intelligence's unified customer behavioral
// event plane. It ingests content interactions (views, progress, completions,
// favorites, reactions, searches, reports) and buying-funnel events with
// privacy-preserving anonymous visitor stitching, PII-stripped bounded JSONB
// properties, user memory timelines, recent-subject aggregation, search
// analytics, erasure, and retention pruning.
package behavior

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
	"slices"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Kind identifies a behavioral event type. Any lowercase snake_case or dotted
// identifier matching ^[a-z][a-z0-9_.]{1,63}$ is accepted.
type Kind string

// Standard behavioral event kinds covering content engagement and buying funnel.
const (
	KindContentViewed     Kind = "content_viewed"
	KindContentProgress   Kind = "content_progress"
	KindContentCompleted  Kind = "content_completed"
	KindContentFavorited  Kind = "content_favorited"
	KindContentReacted    Kind = "content_reacted"
	KindContentHidden     Kind = "content_hidden"
	KindSearchPerformed   Kind = "search_performed"
	KindContentReported   Kind = "content_reported"
	KindPageViewed        Kind = "page_viewed"
	KindCTAClicked        Kind = "cta_clicked"
	KindAuthStarted       Kind = "auth_started"
	KindAuthCompleted     Kind = "auth_completed"
	KindCheckoutStarted   Kind = "checkout_started"
	KindCheckoutCreated   Kind = "checkout_created"
	KindCheckoutCompleted Kind = "checkout_completed"
	KindCheckoutPaid      Kind = "checkout_paid"
	KindCheckoutFailed    Kind = "checkout_failed"
	KindCheckoutAbandoned Kind = "checkout_abandoned"
	KindPaymentFailed     Kind = "payment_failed"
)

// Default subject coordinates when a caller supplies shorthand ItemID.
const (
	DefaultSubjectSystem = "catalog"
	DefaultSubjectType   = "item"
)

// Coarse device buckets derived server-side or supplied without raw user agents.
const (
	DeviceMobile  = "mobile"
	DeviceDesktop = "desktop"
	DeviceUnknown = "unknown"
)

// Bounds and retention defaults enforced on behavioral events and queries.
const (
	MaxScopeBytes                = 512
	MinVisitorTokenBytes         = 16
	MaxVisitorTokenBytes         = 256
	MaxVisitorLinksPerUser       = 64
	VisitorHashBytes             = sha256.Size // 32 bytes
	MaxSubjectIDBytes            = 512
	MaxSurfaceBytes              = 64
	MaxIdempotencyKeyBytes       = 256
	MaxRequestIDBytes            = 128
	MaxPosition                  = 10000
	MaxResultCount               = 1000000
	MaxPathBytes                 = 512
	MaxProductKeyBytes           = 128
	MaxCheckoutSessionIDBytes    = 256
	MaxAttributionBytes          = 256
	MaxReferrerBytes             = 512
	MaxPropertiesBytes           = 4096
	MaxBatchSize                 = 500
	DefaultListLimit             = 50
	MaxListLimit                 = 500
	DefaultSubjectEventListLimit = 2000
	MaxSubjectEventListLimit     = 10000
	DefaultSearchAnalyticsLimit  = 20
	MaxSearchAnalyticsLimit      = 200
	DefaultEventUsageLimit       = 50
	MaxEventUsageLimit           = 200
	DefaultPruneBatch            = 1000
	MaxPruneBatch                = 1000

	// DefaultUnlinkedRetain is how long anonymous unlinked events are kept.
	DefaultUnlinkedRetain = 30 * 24 * time.Hour
	// DefaultLinkedRetain is how long user-linked events are kept.
	DefaultLinkedRetain = 180 * 24 * time.Hour
	// IdentifyBackfillWindow is the trailing window of anonymous events stitched
	// when a visitor identifies as a user.
	IdentifyBackfillWindow = 30 * 24 * time.Hour
)

var (
	// ErrInvalid indicates invalid event, visitor token, or query input.
	ErrInvalid = errors.New("behavior: invalid input")
	// ErrUnauthenticated is Identify's answer for a request without valid credentials.
	ErrUnauthenticated = errors.New("behavior: unauthenticated")
)

// Subject is an optional reference into another system, such as
// {System: "contentkit", Type: "content", ID: "cnt_123"}. Nothing checks that it exists.
type Subject struct {
	System string `json:"system"`
	Type   string `json:"type"`
	ID     string `json:"id"`
}

// EventInput is one behavioral event to record. Specify UserID, AnonymousID
// (hashed server-side into 32-byte VisitorHash and discarded), VisitorHash, or
// both UserID and anonymous identity.
type EventInput struct {
	Scope                  string         `json:"scope"`
	Event                  Kind           `json:"event"`
	UserID                 string         `json:"user_id,omitempty"`
	AnonymousID            string         `json:"anonymous_id,omitempty"`
	VisitorHash            []byte         `json:"visitor_hash,omitempty"`
	ItemID                 string         `json:"item_id,omitempty"`
	Subject                *Subject       `json:"subject,omitempty"`
	Surface                string         `json:"surface,omitempty"`
	Value                  *float64       `json:"value,omitempty"`
	ValueCurrency          string         `json:"value_currency,omitempty"`
	IdempotencyKey         string         `json:"idempotency_key,omitempty"`
	RequestID              string         `json:"request_id,omitempty"`
	Position               *int           `json:"position,omitempty"`
	ResultCount            *int           `json:"result_count,omitempty"`
	SignedIn               bool           `json:"signed_in,omitempty"`
	Country                string         `json:"country,omitempty"`
	DeviceClass            string         `json:"device_class,omitempty"`
	Path                   string         `json:"path,omitempty"`
	ProductKey             string         `json:"product_key,omitempty"`
	CheckoutSessionID      string         `json:"checkout_session_id,omitempty"`
	UTMSource              string         `json:"utm_source,omitempty"`
	UTMMedium              string         `json:"utm_medium,omitempty"`
	UTMCampaign            string         `json:"utm_campaign,omitempty"`
	Referrer               string         `json:"referrer,omitempty"`
	Affiliate              string         `json:"affiliate,omitempty"`
	Properties             map[string]any `json:"properties,omitempty"`
	OccurredAt             time.Time      `json:"occurred_at,omitempty"`
	SkipVisitorLinkResolve bool           `json:"-"`
}

// Event is one stored behavioral event. Raw anonymous IDs and PII keys are
// never stored.
type Event struct {
	ID                string         `json:"id"`
	Scope             string         `json:"scope"`
	Event             Kind           `json:"event"`
	UserID            string         `json:"user_id,omitempty"`
	VisitorHash       []byte         `json:"visitor_hash,omitempty"`
	ItemID            string         `json:"item_id,omitempty"`
	Subject           *Subject       `json:"subject,omitempty"`
	Surface           string         `json:"surface,omitempty"`
	Value             *float64       `json:"value,omitempty"`
	ValueCurrency     string         `json:"value_currency,omitempty"`
	IdempotencyKey    string         `json:"idempotency_key,omitempty"`
	RequestID         string         `json:"request_id,omitempty"`
	Position          *int           `json:"position,omitempty"`
	ResultCount       *int           `json:"result_count,omitempty"`
	SignedIn          bool           `json:"signed_in"`
	Country           string         `json:"country,omitempty"`
	DeviceClass       string         `json:"device_class,omitempty"`
	Path              string         `json:"path,omitempty"`
	ProductKey        string         `json:"product_key,omitempty"`
	CheckoutSessionID string         `json:"checkout_session_id,omitempty"`
	UTMSource         string         `json:"utm_source,omitempty"`
	UTMMedium         string         `json:"utm_medium,omitempty"`
	UTMCampaign       string         `json:"utm_campaign,omitempty"`
	Referrer          string         `json:"referrer,omitempty"`
	Affiliate         string         `json:"affiliate,omitempty"`
	Properties        map[string]any `json:"properties,omitempty"`
	OccurredAt        time.Time      `json:"occurred_at"`
}

// ListOptions filters Store.ListByUser (newest first: occurred_at DESC, id DESC).
type ListOptions struct {
	Kinds         []Kind
	SubjectSystem string
	SubjectType   string
	Surface       string
	Since         time.Time
	Before        time.Time
	Limit         int // defaults to DefaultListLimit (50) if 0; max MaxListLimit (500)
}

// ListEventsOptions filters Store.ListEventsPage (newest first: occurred_at DESC, id DESC).
// All filter fields are optional; specify either ItemID or Subject* filters, not both.
type ListEventsOptions struct {
	UserID        string
	Event         Kind
	Events        []Kind
	ItemID        string
	SubjectSystem string
	SubjectType   string
	SubjectID     string
	Surface       string
	Since         time.Time
	Before        time.Time
	Limit         int // defaults to DefaultListLimit (50) if 0; max MaxListLimit (500)
	Cursor        string
}

// EventPage is one newest-first cursor-paginated page of behavioral events.
// Items is always non-nil; HasMore is true iff NextCursor is non-empty.
type EventPage struct {
	Items      []Event `json:"items"`
	NextCursor string  `json:"next_cursor"`
	HasMore    bool    `json:"has_more"`
}

// EventCursor holds the decoded composite (occurred_at, id) keyset cursor for
// ListEventsPage along with its bound scope and filter fingerprint.
type EventCursor struct {
	Scope  string    `json:"s"`
	Filter string    `json:"f"`
	At     time.Time `json:"t"`
	ID     string    `json:"id"`
}

// NormalizedListEventsOptions is the validated, canonical form of ListEventsOptions.
type NormalizedListEventsOptions struct {
	Scope         string
	UserID        string
	Events        []Kind
	SubjectSystem string
	SubjectType   string
	SubjectID     string
	Surface       string
	Since         time.Time
	Before        time.Time
	Limit         int
	Filter        string
	Cursor        *EventCursor
}

// RecentSubject summarizes one distinct subject a user recently interacted with,
// ordered most recent first, for Site-LLM context and recommendation pipelines.
type RecentSubject struct {
	Subject        Subject   `json:"subject"`
	LastEvent      Kind      `json:"last_event"`
	LastValue      *float64  `json:"last_value,omitempty"`
	EventCount     int64     `json:"event_count"`
	LastOccurredAt time.Time `json:"last_occurred_at"`
}

// UserSummary aggregates a user's recent behavioral activity across event kinds
// and distinct subjects for LLM context, recommendation, and outreach pipelines.
type UserSummary struct {
	Scope          string          `json:"scope"`
	UserID         string          `json:"user_id"`
	TotalEvents    int64           `json:"total_events"`
	EventCounts    map[Kind]int64  `json:"event_counts"`
	RecentSubjects []RecentSubject `json:"recent_subjects"`
	LastOccurredAt *time.Time      `json:"last_occurred_at,omitempty"`
}

// SearchAnalyticsOptions filters search analytics queries.
type SearchAnalyticsOptions struct {
	Since time.Time
	Until time.Time
	Limit int // defaults to DefaultSearchAnalyticsLimit (20) if 0; max MaxSearchAnalyticsLimit (200)
}

// TopSearchQuery aggregates volume, zero-result count, attributed clicks, and
// click-through rate for one normalized search query over a window.
type TopSearchQuery struct {
	Query            string    `json:"query"`
	Count            int64     `json:"count"`
	ZeroResultCount  int64     `json:"zero_result_count"`
	AttributedClicks int64     `json:"attributed_clicks"`
	ClickThroughRate float64   `json:"click_through_rate"`
	LastSeenAt       time.Time `json:"last_seen_at"`
}

// NoResultQuery aggregates a normalized search query that returned zero results.
type NoResultQuery struct {
	Query      string    `json:"query"`
	Count      int64     `json:"count"`
	LastSeenAt time.Time `json:"last_seen_at"`
}

// SearchAnalyticsSummary summarizes search volume, zero-result rate, and
// click-through / ranking quality over a window.
type SearchAnalyticsSummary struct {
	Scope                string           `json:"scope"`
	Since                *time.Time       `json:"since,omitempty"`
	Until                *time.Time       `json:"until,omitempty"`
	TotalSearches        int64            `json:"total_searches"`
	ZeroResultSearches   int64            `json:"zero_result_searches"`
	ZeroResultRate       float64          `json:"zero_result_rate"`
	AttributedClicks     int64            `json:"attributed_clicks"`
	ClickThroughRate     float64          `json:"click_through_rate"`
	AverageClickPosition float64          `json:"average_click_position"`
	MRR                  float64          `json:"mrr"`
	TopQueries           []TopSearchQuery `json:"top_queries"`
	TopNoResultQueries   []NoResultQuery  `json:"top_no_result_queries"`
}

// EventUsageOptions filters event-usage analytics queries.
type EventUsageOptions struct {
	Since time.Time
	Until time.Time
	Limit int // defaults to DefaultEventUsageLimit (50) if 0; max MaxEventUsageLimit (200)
}

// EventKindCount aggregates volume and distinct subjects for one event kind/action.
type EventKindCount struct {
	Kind           Kind   `json:"kind"`
	Action         string `json:"action,omitempty"`
	Count          int64  `json:"count"`
	UniqueSubjects int64  `json:"unique_subjects"`
}

// EventSurfaceCount aggregates event volume for one surface (e.g. "web", "search").
type EventSurfaceCount struct {
	Surface string `json:"surface"`
	Count   int64  `json:"count"`
}

// EventUsageBucket aggregates daily behavioral event volume in UTC.
type EventUsageBucket struct {
	Day            string `json:"day"`
	TotalEvents    int64  `json:"total_events"`
	UniqueSubjects int64  `json:"unique_subjects"`
	Searches       int64  `json:"searches"`
}

// EventUsageSummary summarizes behavioral event volume, distinct subjects,
// breakdown by event kind and surface, and daily buckets over a window.
type EventUsageSummary struct {
	Scope           string              `json:"scope"`
	Since           *time.Time          `json:"since,omitempty"`
	Until           *time.Time          `json:"until,omitempty"`
	TotalEvents     int64               `json:"total_events"`
	UniqueSubjects  int64               `json:"unique_subjects"`
	UniqueUsers     int64               `json:"unique_users"`
	UniqueAnonymous int64               `json:"unique_anonymous"`
	ByKind          []EventKindCount    `json:"by_kind"`
	BySurface       []EventSurfaceCount `json:"by_surface"`
	Daily           []EventUsageBucket  `json:"daily"`
}

// PruneOptions configures bounded retention pruning in Store.Prune.
type PruneOptions struct {
	Now            time.Time
	UnlinkedRetain time.Duration // defaults to store's UnlinkedRetain (30d)
	LinkedRetain   time.Duration // defaults to store's LinkedRetain (180d)
	BatchSize      int           // defaults to DefaultPruneBatch (1000); max MaxPruneBatch (1000)
}

// Store is the persistence interface for behavioral events.
// *behavior/postgres.Store implements Store directly.
type Store interface {
	Recorder
	RecordBatch(ctx context.Context, inputs []EventInput) ([]Event, error)
	ListByUser(ctx context.Context, scope, userID string, opts ListOptions) ([]Event, error)
	ListByVisitor(ctx context.Context, scope, visitorToken string, opts ListOptions) ([]Event, error)
	ListSubjectEvents(ctx context.Context, scope string, opts ListOptions) ([]Event, error)
	ListEventsPage(ctx context.Context, scope string, opts ListEventsOptions) (EventPage, error)
	RecentSubjects(ctx context.Context, scope, userID, system string, kinds []Kind, limit int) ([]RecentSubject, error)
}

// Float64 returns a pointer to v for optional numeric EventInput.Value fields.
func Float64(v float64) *float64 { return &v }

// Int returns a pointer to v for optional integer EventInput fields (Position, ResultCount).
func Int(v int) *int { return &v }

var (
	kindRe = regexp.MustCompile(`^[a-z][a-z0-9_.]{1,63}$`)
	keyRe  = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)
)

// Valid reports whether k matches ^[a-z][a-z0-9_.]{1,63}$.
func (k Kind) Valid() bool {
	return kindRe.MatchString(string(k))
}

// ValidateKind validates and trims a behavioral event Kind.
func ValidateKind(k Kind) (Kind, error) {
	k = Kind(strings.TrimSpace(string(k)))
	if !k.Valid() {
		return "", fmt.Errorf("%w: invalid event kind %q", ErrInvalid, k)
	}
	return k, nil
}

// ValidKey reports whether v is a valid subject system or type:
// 1-64 of a-z, 0-9, '-' and '_', starting with a letter.
func ValidKey(v string) bool {
	return keyRe.MatchString(v)
}

// HashVisitor computes the 32-byte scope-salted SHA-256 digest of scope + ":" + token.
// Raw anonymous IDs and raw IP addresses are never stored.
func HashVisitor(scope, token string) []byte {
	sum := sha256.Sum256([]byte(scope + ":" + token))
	return sum[:]
}

// ValidateScope validates and trims a tenant/site scope.
func ValidateScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || len(scope) > MaxScopeBytes || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
		return "", fmt.Errorf("%w: scope must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxScopeBytes)
	}
	return scope, nil
}

// ValidateUserID canonicalizes a non-empty user UUID to lowercase hyphenated form.
func ValidateUserID(id string) (string, error) {
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: user ID must be a nonzero UUID", ErrInvalid)
	}
	return u.String(), nil
}

// ValidateVisitorToken strictly validates a high-entropy opaque first-party
// anonymous ID / visitor token: 16-256 valid UTF-8 bytes with no whitespace or
// control characters.
func ValidateVisitorToken(token string) (string, error) {
	if len(token) < MinVisitorTokenBytes || len(token) > MaxVisitorTokenBytes || !utf8.ValidString(token) {
		return "", fmt.Errorf("%w: anonymous_id must be %d-%d valid UTF-8 bytes", ErrInvalid, MinVisitorTokenBytes, MaxVisitorTokenBytes)
	}
	for _, r := range token {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", fmt.Errorf("%w: anonymous_id must not contain whitespace or control characters", ErrInvalid)
		}
	}
	return token, nil
}

// ValidateSubject accepts nil or a complete Subject reference.
func ValidateSubject(s *Subject) (*Subject, error) {
	if s == nil {
		return nil, nil
	}
	system := strings.TrimSpace(s.System)
	typ := strings.TrimSpace(s.Type)
	id := strings.TrimSpace(s.ID)
	if !ValidKey(system) || !ValidKey(typ) || id == "" || len(id) > MaxSubjectIDBytes || strings.ContainsRune(id, 0) || !utf8.ValidString(id) {
		return nil, fmt.Errorf("%w: subject needs a valid system, type, and ID", ErrInvalid)
	}
	return &Subject{System: system, Type: typ, ID: id}, nil
}

// ValidateSurface validates an optional surface identifier (e.g. "web", "ios", "feed").
func ValidateSurface(surface string) (string, error) {
	surface = strings.TrimSpace(surface)
	if surface == "" {
		return "", nil
	}
	if len(surface) > MaxSurfaceBytes || !utf8.ValidString(surface) || strings.ContainsRune(surface, 0) {
		return "", fmt.Errorf("%w: surface must be <= %d valid UTF-8 bytes", ErrInvalid, MaxSurfaceBytes)
	}
	return surface, nil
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

// NormalizeDeviceClass validates a device class, defaulting empty to DeviceUnknown.
func NormalizeDeviceClass(d string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(d))
	if norm == "" {
		return DeviceUnknown, nil
	}
	switch norm {
	case DeviceMobile, DeviceDesktop, DeviceUnknown:
		return norm, nil
	default:
		return "", fmt.Errorf("%w: device_class must be mobile, desktop, or unknown", ErrInvalid)
	}
}

// NormalizeCurrency validates an optional ISO-4217 3-letter uppercase currency code.
func NormalizeCurrency(c string) (string, error) {
	c = strings.ToUpper(strings.TrimSpace(c))
	if c == "" {
		return "", nil
	}
	if len(c) != 3 || c[0] < 'A' || c[0] > 'Z' || c[1] < 'A' || c[1] > 'Z' || c[2] < 'A' || c[2] > 'Z' {
		return "", fmt.Errorf("%w: value_currency must be a 3-letter ISO-4217 code", ErrInvalid)
	}
	return c, nil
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

// piiPropertyKeys are recursively stripped from Event.Properties before storage.
var piiPropertyKeys = map[string]struct{}{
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
	"email":            {},
	"email_address":    {},
	"phone":            {},
	"phone_number":     {},
	"mobile":           {},
	"full_name":        {},
	"first_name":       {},
	"last_name":        {},
	"ssn":              {},
	"social_security":  {},
	"tax_id":           {},
	"address":          {},
	"street_address":   {},
	"home_address":     {},
	"password":         {},
	"passwd":           {},
	"secret":           {},
	"token":            {},
	"access_token":     {},
	"refresh_token":    {},
	"id_token":         {},
	"api_key":          {},
	"apikey":           {},
	"authorization":    {},
	"cookie":           {},
	"credit_card":      {},
	"card_number":      {},
	"cvv":              {},
	"cvc":              {},
	"pan":              {},
	"visitor_token":    {},
	"visitor_id":       {},
	"anonymous_id":     {},
	"discord_id":       {},
	"discord_user_id":  {},
	"discord_username": {},
	"discord_handle":   {},
}

func normalizePropertyKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	k = strings.ReplaceAll(k, "-", "_")
	k = strings.ReplaceAll(k, " ", "_")
	return k
}

// StripPIIProperties returns a deep copy of props with known PII, raw IP/UA,
// raw anonymous IDs, Discord identifiers, and credential keys stripped
// recursively. It returns nil when the resulting map is empty.
func StripPIIProperties(props map[string]any) map[string]any {
	if len(props) == 0 {
		return nil
	}
	out := make(map[string]any, len(props))
	for k, v := range props {
		if _, pii := piiPropertyKeys[normalizePropertyKey(k)]; pii {
			continue
		}
		out[k] = stripPIIValue(v)
	}
	if len(out) == 0 {
		return nil
	}
	return out
}

func stripPIIValue(v any) any {
	switch x := v.(type) {
	case map[string]any:
		cleaned := StripPIIProperties(x)
		if cleaned == nil {
			return map[string]any{}
		}
		return cleaned
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = stripPIIValue(elem)
		}
		return out
	default:
		return v
	}
}

func checkCleanMap(m map[string]any) error {
	for k, v := range m {
		if k == "" || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return fmt.Errorf("%w: properties key must be nonempty valid UTF-8 without NUL", ErrInvalid)
		}
		if err := checkCleanValue(v); err != nil {
			return err
		}
	}
	return nil
}

func checkCleanValue(v any) error {
	switch x := v.(type) {
	case string:
		if !utf8.ValidString(x) || strings.ContainsRune(x, 0) {
			return fmt.Errorf("%w: properties string contains invalid UTF-8 or NUL", ErrInvalid)
		}
	case map[string]any:
		return checkCleanMap(x)
	case []any:
		for _, elem := range x {
			if err := checkCleanValue(elem); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateProperties strips PII keys from props, validates UTF-8 and absence of
// NUL bytes, and enforces the MaxPropertiesBytes (4 KiB) JSON bound.
func ValidateProperties(props map[string]any) (map[string]any, error) {
	cleaned := StripPIIProperties(props)
	if len(cleaned) == 0 {
		return nil, nil
	}
	if err := checkCleanMap(cleaned); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(cleaned)
	if err != nil {
		return nil, fmt.Errorf("%w: properties must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxPropertiesBytes {
		return nil, fmt.Errorf("%w: properties exceed %d bytes", ErrInvalid, MaxPropertiesBytes)
	}
	if strings.ContainsRune(string(raw), 0) {
		return nil, fmt.Errorf("%w: properties must not contain NUL", ErrInvalid)
	}
	return cleaned, nil
}

// Validate checks in and returns its canonical Event representation ready for
// persistence. Raw AnonymousID is hashed into a 32-byte VisitorHash and
// discarded; PII keys are stripped from Properties.
func Validate(in EventInput) (Event, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return Event{}, err
	}
	kind, err := ValidateKind(in.Event)
	if err != nil {
		return Event{}, err
	}

	var userID string
	if strings.TrimSpace(in.UserID) != "" {
		userID, err = ValidateUserID(in.UserID)
		if err != nil {
			return Event{}, err
		}
	}

	var visitorHash []byte
	if in.AnonymousID != "" {
		token, err := ValidateVisitorToken(in.AnonymousID)
		if err != nil {
			return Event{}, err
		}
		visitorHash = HashVisitor(scope, token)
		if len(in.VisitorHash) > 0 && !bytes.Equal(in.VisitorHash, visitorHash) {
			return Event{}, fmt.Errorf("%w: visitor_hash does not match anonymous_id", ErrInvalid)
		}
	} else if len(in.VisitorHash) > 0 {
		if len(in.VisitorHash) != VisitorHashBytes {
			return Event{}, fmt.Errorf("%w: visitor_hash must be %d bytes", ErrInvalid, VisitorHashBytes)
		}
		visitorHash = append([]byte(nil), in.VisitorHash...)
	}

	if userID == "" && len(visitorHash) == 0 {
		return Event{}, fmt.Errorf("%w: event requires user_id or anonymous_id", ErrInvalid)
	}

	itemID := strings.TrimSpace(in.ItemID)
	if itemID != "" && in.Subject != nil {
		return Event{}, fmt.Errorf("%w: specify either item_id or subject, not both", ErrInvalid)
	}
	subjInput := in.Subject
	if itemID != "" {
		subjInput = &Subject{
			System: DefaultSubjectSystem,
			Type:   DefaultSubjectType,
			ID:     itemID,
		}
	}
	subj, err := ValidateSubject(subjInput)
	if err != nil {
		return Event{}, err
	}
	var outItemID string
	if subj != nil && subj.System == DefaultSubjectSystem && subj.Type == DefaultSubjectType {
		outItemID = subj.ID
	}

	surface, err := ValidateSurface(in.Surface)
	if err != nil {
		return Event{}, err
	}

	var val *float64
	if in.Value != nil {
		if math.IsNaN(*in.Value) || math.IsInf(*in.Value, 0) {
			return Event{}, fmt.Errorf("%w: value must be finite", ErrInvalid)
		}
		v := *in.Value
		val = &v
	}
	valueCurrency, err := NormalizeCurrency(in.ValueCurrency)
	if err != nil {
		return Event{}, err
	}
	if valueCurrency != "" && val == nil {
		return Event{}, fmt.Errorf("%w: value_currency requires value", ErrInvalid)
	}

	idempotencyKey, err := validateBoundedOptional("idempotency_key", in.IdempotencyKey, MaxIdempotencyKeyBytes)
	if err != nil {
		return Event{}, err
	}
	requestID, err := validateBoundedOptional("request_id", in.RequestID, MaxRequestIDBytes)
	if err != nil {
		return Event{}, err
	}

	var pos *int
	if in.Position != nil {
		if *in.Position < 1 || *in.Position > MaxPosition {
			return Event{}, fmt.Errorf("%w: position must be 1-%d", ErrInvalid, MaxPosition)
		}
		p := *in.Position
		pos = &p
	}

	var resCount *int
	if in.ResultCount != nil {
		if *in.ResultCount < 0 || *in.ResultCount > MaxResultCount {
			return Event{}, fmt.Errorf("%w: result_count must be 0-%d", ErrInvalid, MaxResultCount)
		}
		rc := *in.ResultCount
		resCount = &rc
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
	utmSource, err := validateBoundedOptional("utm_source", in.UTMSource, MaxAttributionBytes)
	if err != nil {
		return Event{}, err
	}
	utmMedium, err := validateBoundedOptional("utm_medium", in.UTMMedium, MaxAttributionBytes)
	if err != nil {
		return Event{}, err
	}
	utmCampaign, err := validateBoundedOptional("utm_campaign", in.UTMCampaign, MaxAttributionBytes)
	if err != nil {
		return Event{}, err
	}
	referrer, err := validateBoundedOptional("referrer", in.Referrer, MaxReferrerBytes)
	if err != nil {
		return Event{}, err
	}
	affiliate, err := validateBoundedOptional("affiliate", in.Affiliate, MaxAttributionBytes)
	if err != nil {
		return Event{}, err
	}

	props, err := ValidateProperties(in.Properties)
	if err != nil {
		return Event{}, err
	}

	var occurredAt time.Time
	if !in.OccurredAt.IsZero() {
		occurredAt = in.OccurredAt.UTC().Truncate(time.Microsecond)
	}

	return Event{
		Scope:             scope,
		Event:             kind,
		UserID:            userID,
		VisitorHash:       visitorHash,
		ItemID:            outItemID,
		Subject:           subj,
		Surface:           surface,
		Value:             val,
		ValueCurrency:     valueCurrency,
		IdempotencyKey:    idempotencyKey,
		RequestID:         requestID,
		Position:          pos,
		ResultCount:       resCount,
		SignedIn:          in.SignedIn,
		Country:           country,
		DeviceClass:       deviceClass,
		Path:              path,
		ProductKey:        productKey,
		CheckoutSessionID: checkoutSessionID,
		UTMSource:         utmSource,
		UTMMedium:         utmMedium,
		UTMCampaign:       utmCampaign,
		Referrer:          referrer,
		Affiliate:         affiliate,
		Properties:        props,
		OccurredAt:        occurredAt,
	}, nil
}

// EncodeEventCursor encodes a composite (occurred_at, id) keyset cursor bound
// to scope and filterFingerprint as unpadded base64url JSON.
func EncodeEventCursor(scope, filterFingerprint string, occurredAt time.Time, id string) string {
	b, _ := json.Marshal(EventCursor{
		Scope:  scope,
		Filter: filterFingerprint,
		At:     occurredAt.UTC(),
		ID:     id,
	})
	return base64.RawURLEncoding.EncodeToString(b)
}

// ValidateListEventsOptions validates and normalizes scope and opts for
// Store.ListEventsPage, verifying any cursor against the bound scope and filter
// fingerprint.
func ValidateListEventsOptions(scope string, opts ListEventsOptions) (NormalizedListEventsOptions, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return NormalizedListEventsOptions{}, err
	}
	var userID string
	if raw := strings.TrimSpace(opts.UserID); raw != "" {
		userID, err = ValidateUserID(raw)
		if err != nil {
			return NormalizedListEventsOptions{}, err
		}
	}

	rawKinds := make([]Kind, 0, len(opts.Events)+1)
	if strings.TrimSpace(string(opts.Event)) != "" {
		rawKinds = append(rawKinds, opts.Event)
	}
	rawKinds = append(rawKinds, opts.Events...)
	var events []Kind
	if len(rawKinds) > 0 {
		events = make([]Kind, 0, len(rawKinds))
		for _, k := range rawKinds {
			vk, kerr := ValidateKind(k)
			if kerr != nil {
				return NormalizedListEventsOptions{}, kerr
			}
			events = append(events, vk)
		}
		slices.Sort(events)
		events = slices.Compact(events)
	}

	itemID := strings.TrimSpace(opts.ItemID)
	subSys := strings.TrimSpace(opts.SubjectSystem)
	subType := strings.TrimSpace(opts.SubjectType)
	subID := strings.TrimSpace(opts.SubjectID)
	if itemID != "" && (subSys != "" || subType != "" || subID != "") {
		return NormalizedListEventsOptions{}, fmt.Errorf("%w: specify either item_id or subject filters, not both", ErrInvalid)
	}
	if itemID != "" {
		if len(itemID) > MaxSubjectIDBytes || !utf8.ValidString(itemID) || strings.ContainsRune(itemID, 0) {
			return NormalizedListEventsOptions{}, fmt.Errorf("%w: item_id must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxSubjectIDBytes)
		}
		subSys = DefaultSubjectSystem
		subType = DefaultSubjectType
		subID = itemID
	} else {
		if subSys != "" && !ValidKey(subSys) {
			return NormalizedListEventsOptions{}, fmt.Errorf("%w: invalid subject_system %q", ErrInvalid, subSys)
		}
		if subType != "" && !ValidKey(subType) {
			return NormalizedListEventsOptions{}, fmt.Errorf("%w: invalid subject_type %q", ErrInvalid, subType)
		}
		if subID != "" && (len(subID) > MaxSubjectIDBytes || !utf8.ValidString(subID) || strings.ContainsRune(subID, 0)) {
			return NormalizedListEventsOptions{}, fmt.Errorf("%w: subject_id must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxSubjectIDBytes)
		}
	}

	surface, err := ValidateSurface(opts.Surface)
	if err != nil {
		return NormalizedListEventsOptions{}, err
	}

	var since, before time.Time
	if !opts.Since.IsZero() {
		since = opts.Since.UTC()
	}
	if !opts.Before.IsZero() {
		before = opts.Before.UTC()
	}
	if !since.IsZero() && !before.IsZero() && !since.Before(before) {
		return NormalizedListEventsOptions{}, fmt.Errorf("%w: since must precede before", ErrInvalid)
	}

	if opts.Limit < 0 || opts.Limit > MaxListLimit {
		return NormalizedListEventsOptions{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxListLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = DefaultListLimit
	}

	fpRaw, _ := json.Marshal([]any{userID, events, subSys, subType, subID, surface, since, before})
	filter := fmt.Sprintf("%x", sha256.Sum256(fpRaw))

	var cur *EventCursor
	if rawCur := strings.TrimSpace(opts.Cursor); rawCur != "" {
		if len(rawCur) > 1024 {
			return NormalizedListEventsOptions{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		decoded, derr := base64.RawURLEncoding.DecodeString(rawCur)
		var c EventCursor
		if derr != nil || json.Unmarshal(decoded, &c) != nil ||
			c.Scope != scope || c.Filter != filter || c.At.IsZero() || uuid.Validate(c.ID) != nil {
			return NormalizedListEventsOptions{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		c.At = c.At.UTC()
		cur = &c
	}

	return NormalizedListEventsOptions{
		Scope:         scope,
		UserID:        userID,
		Events:        events,
		SubjectSystem: subSys,
		SubjectType:   subType,
		SubjectID:     subID,
		Surface:       surface,
		Since:         since,
		Before:        before,
		Limit:         limit,
		Filter:        filter,
		Cursor:        cur,
	}, nil
}
