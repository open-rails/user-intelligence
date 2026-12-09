// Package behavior implements User Intelligence's unified customer behavioral
// event plane. It ingests content interactions (views, progress, completions,
// favorites, reactions, searches, reports) and buying-funnel events with
// privacy-preserving anonymous visitor stitching, PII-stripped bounded JSONB
// properties, user memory timelines, recent-subject aggregation, erasure, and
// retention pruning.
package behavior

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"regexp"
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
	KindSearchPerformed   Kind = "search_performed"
	KindContentReported   Kind = "content_reported"
	KindPageViewed        Kind = "page_viewed"
	KindCTAClicked        Kind = "cta_clicked"
	KindCheckoutStarted   Kind = "checkout_started"
	KindCheckoutCompleted Kind = "checkout_completed"
)

// Bounds and retention defaults enforced on behavioral events and queries.
const (
	MaxScopeBytes        = 512
	MinVisitorTokenBytes = 16
	MaxVisitorTokenBytes = 256
	VisitorHashBytes     = sha256.Size // 32 bytes
	MaxSubjectIDBytes    = 512
	MaxSurfaceBytes      = 64
	MaxPropertiesBytes   = 4096
	MaxBatchSize         = 500
	DefaultListLimit             = 50
	MaxListLimit                 = 500
	DefaultSubjectEventListLimit = 2000
	MaxSubjectEventListLimit     = 10000
	DefaultPruneBatch            = 1000
	MaxPruneBatch        = 1000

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

// EventInput is one behavioral event to record. Specify UserID, VisitorToken
// (hashed server-side into 32-byte VisitorHash and discarded), VisitorHash, or
// both UserID and visitor identity.
type EventInput struct {
	Scope        string         `json:"scope"`
	Kind         Kind           `json:"kind"`
	UserID       string         `json:"user_id,omitempty"`
	VisitorToken string         `json:"visitor_token,omitempty"`
	VisitorHash  []byte         `json:"visitor_hash,omitempty"`
	Subject      *Subject       `json:"subject,omitempty"`
	Surface      string         `json:"surface,omitempty"`
	Value        *float64       `json:"value,omitempty"`
	Properties   map[string]any `json:"properties,omitempty"`
	OccurredAt   time.Time      `json:"occurred_at,omitempty"`
}

// Event is one stored behavioral event. Raw visitor tokens and PII keys are
// never stored.
type Event struct {
	ID          string         `json:"id"`
	Scope       string         `json:"scope"`
	Kind        Kind           `json:"kind"`
	UserID      string         `json:"user_id,omitempty"`
	VisitorHash []byte         `json:"visitor_hash,omitempty"`
	Subject     *Subject       `json:"subject,omitempty"`
	Surface     string         `json:"surface,omitempty"`
	Value       *float64       `json:"value,omitempty"`
	Properties  map[string]any `json:"properties,omitempty"`
	OccurredAt  time.Time      `json:"occurred_at"`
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

// RecentSubject summarizes one distinct subject a user recently interacted with,
// ordered most recent first, for Site-LLM context and recommendation pipelines.
type RecentSubject struct {
	Subject        Subject   `json:"subject"`
	LastKind       Kind      `json:"last_kind"`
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
	KindCounts     map[Kind]int64  `json:"kind_counts"`
	RecentSubjects []RecentSubject `json:"recent_subjects"`
	LastOccurredAt *time.Time      `json:"last_occurred_at,omitempty"`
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
	RecentSubjects(ctx context.Context, scope, userID, system string, kinds []Kind, limit int) ([]RecentSubject, error)
}

// Float64 returns a pointer to v for optional numeric EventInput.Value fields.
func Float64(v float64) *float64 { return &v }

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
// Raw visitor tokens and raw IP addresses are never stored.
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
// visitor token: 16-256 valid UTF-8 bytes with no whitespace or control characters.
func ValidateVisitorToken(token string) (string, error) {
	if len(token) < MinVisitorTokenBytes || len(token) > MaxVisitorTokenBytes || !utf8.ValidString(token) {
		return "", fmt.Errorf("%w: visitor token must be %d-%d valid UTF-8 bytes", ErrInvalid, MinVisitorTokenBytes, MaxVisitorTokenBytes)
	}
	for _, r := range token {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return "", fmt.Errorf("%w: visitor token must not contain whitespace or control characters", ErrInvalid)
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
}

func normalizePropertyKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	k = strings.ReplaceAll(k, "-", "_")
	k = strings.ReplaceAll(k, " ", "_")
	return k
}

// StripPIIProperties returns a deep copy of props with known PII, raw IP/UA,
// raw visitor token, and credential keys stripped recursively. It returns nil
// when the resulting map is empty.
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
// persistence. Raw VisitorToken is hashed into a 32-byte VisitorHash and
// discarded; PII keys are stripped from Properties.
func Validate(in EventInput) (Event, error) {
	scope, err := ValidateScope(in.Scope)
	if err != nil {
		return Event{}, err
	}
	kind, err := ValidateKind(in.Kind)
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
	if in.VisitorToken != "" {
		token, err := ValidateVisitorToken(in.VisitorToken)
		if err != nil {
			return Event{}, err
		}
		visitorHash = HashVisitor(scope, token)
		if len(in.VisitorHash) > 0 && !bytes.Equal(in.VisitorHash, visitorHash) {
			return Event{}, fmt.Errorf("%w: visitor_hash does not match visitor_token", ErrInvalid)
		}
	} else if len(in.VisitorHash) > 0 {
		if len(in.VisitorHash) != VisitorHashBytes {
			return Event{}, fmt.Errorf("%w: visitor_hash must be %d bytes", ErrInvalid, VisitorHashBytes)
		}
		visitorHash = append([]byte(nil), in.VisitorHash...)
	}

	if userID == "" && len(visitorHash) == 0 {
		return Event{}, fmt.Errorf("%w: event requires user_id or visitor_token", ErrInvalid)
	}

	subj, err := ValidateSubject(in.Subject)
	if err != nil {
		return Event{}, err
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

	props, err := ValidateProperties(in.Properties)
	if err != nil {
		return Event{}, err
	}

	var occurredAt time.Time
	if !in.OccurredAt.IsZero() {
		occurredAt = in.OccurredAt.UTC().Truncate(time.Microsecond)
	}

	return Event{
		Scope:       scope,
		Kind:        kind,
		UserID:      userID,
		VisitorHash: visitorHash,
		Subject:     subj,
		Surface:     surface,
		Value:       val,
		Properties:  props,
		OccurredAt:  occurredAt,
	}, nil
}
