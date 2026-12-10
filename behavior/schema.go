package behavior

import (
	"context"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"
)

// SignalKind classifies how a behavioral event feeds ClickHouse activity
// rollups, recommendation affinity, exclusions, search analytics, and funnels.
type SignalKind string

const (
	SignalView       SignalKind = "view"
	SignalProgress   SignalKind = "progress"
	SignalPositive   SignalKind = "positive"
	SignalNegative   SignalKind = "negative"
	SignalConversion SignalKind = "conversion"
	SignalSearch     SignalKind = "search"
	SignalStep       SignalKind = "step"
)

// Additional built-in event kinds registered in DefaultEventRules.
const (
	KindSearchResultClicked        Kind = "search_result_clicked"
	KindPricingViewed              Kind = "pricing_viewed"
	KindPaymentSucceeded           Kind = "payment_succeeded"
	KindSubscriptionCreated        Kind = "subscription_created"
	KindSubscriptionRenewed        Kind = "subscription_renewed"
	KindCommercePurchase           Kind = "commerce.purchase"
	KindCommerceSubscriptionStart  Kind = "commerce.subscription_started"
	KindCommerceSubscriptionRenew  Kind = "commerce.subscription_renewed"
	KindCommerceSubscriptionCancel Kind = "commerce.subscription_canceled"
	KindCommercePaymentFailed      Kind = "commerce.payment_failed"
	KindCommerceRefund             Kind = "commerce.refund"
)

// Bounds enforced on declarative event schemas.
const (
	MaxCustomEventRules    = 256
	MaxPropertyMapKeyBytes = 64
	MinEventWeight         = -100.0
	MaxEventWeight         = 100.0
)

// ErrForbidden indicates a browser or RoleIngest caller attempted to record an
// event marked ServerOnly in the active EventRule schema.
var ErrForbidden = errors.New("behavior: forbidden")

// Valid reports whether s is a supported SignalKind.
func (s SignalKind) Valid() bool {
	switch s {
	case SignalView, SignalProgress, SignalPositive, SignalNegative, SignalConversion, SignalSearch, SignalStep:
		return true
	default:
		return false
	}
}

func validAction(action string) bool {
	switch action {
	case "", "open", "progress", "reaction", "favorite", "hide", "search", "conversion", "step":
		return true
	default:
		return false
	}
}

// PropertyMap overrides the default JSON property keys inspected when bridging
// a behavioral event into ClickHouse activity columns. Omitted fields fall back
// to their standard snake_case names (e.g. "current", "furthest", "length").
type PropertyMap struct {
	Current  string `json:"current,omitempty"`
	Furthest string `json:"furthest,omitempty"`
	Length   string `json:"length,omitempty"`
	ActiveMS string `json:"active_ms,omitempty"`
	Unit     string `json:"unit,omitempty"`
	Value    string `json:"value,omitempty"`
	Currency string `json:"currency,omitempty"`
	Reason   string `json:"reason,omitempty"`
	Query    string `json:"query,omitempty"`
	Results  string `json:"results,omitempty"`
	Domain   string `json:"domain,omitempty"`
	Language string `json:"language,omitempty"`
}

// Clone returns a deep copy of p, or nil when p is nil.
func (p *PropertyMap) Clone() *PropertyMap {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

// IsEmpty reports whether every override key in p is empty.
func (p *PropertyMap) IsEmpty() bool {
	if p == nil {
		return true
	}
	return p.Current == "" &&
		p.Furthest == "" &&
		p.Length == "" &&
		p.ActiveMS == "" &&
		p.Unit == "" &&
		p.Value == "" &&
		p.Currency == "" &&
		p.Reason == "" &&
		p.Query == "" &&
		p.Results == "" &&
		p.Domain == "" &&
		p.Language == ""
}

// EventRule declaratively maps an event Kind onto its ClickHouse activity
// action, recommendation weight, polarity, exclusion, reading-state extraction,
// server-only trust boundary, and optional property key overrides.
type EventRule struct {
	Event               Kind         `json:"event"`
	Signal              SignalKind   `json:"signal"`
	Action              string       `json:"action,omitempty"`
	Weight              float64      `json:"weight,omitempty"`
	SignFromValue       bool         `json:"sign_from_value,omitempty"`
	Exclude             bool         `json:"exclude,omitempty"`
	ServerOnly          bool         `json:"server_only,omitempty"`
	ExtractReadingState bool         `json:"extract_reading_state,omitempty"`
	Completed           bool         `json:"completed,omitempty"`
	PropertyMap         *PropertyMap `json:"property_map,omitempty"`
}

// Clone returns a deep copy of r.
func (r EventRule) Clone() EventRule {
	r.PropertyMap = r.PropertyMap.Clone()
	return r
}

// ResolvedAction returns r.Action when explicitly set, or derives the default
// ClickHouse activity action from r.Signal and r.Exclude.
func (r EventRule) ResolvedAction() string {
	if a := strings.TrimSpace(r.Action); a != "" {
		return a
	}
	switch r.Signal {
	case SignalView:
		return "open"
	case SignalProgress:
		return "progress"
	case SignalPositive:
		return "reaction"
	case SignalNegative:
		if r.Exclude {
			return "hide"
		}
		return "reaction"
	case SignalConversion:
		return "conversion"
	case SignalSearch:
		return "search"
	default:
		return "step"
	}
}

// SchemaSpec is the serializable declarative event schema configuration for a
// scope: Strict rejects unregistered events with 400 invalid_request, and Rules
// lists up to MaxCustomEventRules (256) custom or overridden EventRules.
type SchemaSpec struct {
	Strict bool        `json:"strict"`
	Rules  []EventRule `json:"rules"`
}

// IsPIIPropertyKey reports whether key matches a stripped PII / credential key.
func IsPIIPropertyKey(key string) bool {
	_, pii := piiPropertyKeys[normalizePropertyKey(key)]
	return pii
}

func validatePropertyMapKey(field, raw string) (string, error) {
	k := strings.TrimSpace(raw)
	if k == "" {
		return "", nil
	}
	if len(k) > MaxPropertyMapKeyBytes || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
		return "", fmt.Errorf("%w: property_map.%s must be 1-%d valid UTF-8 bytes", ErrInvalid, field, MaxPropertyMapKeyBytes)
	}
	if k == "_meta" {
		return "", fmt.Errorf("%w: property_map.%s must not reference reserved key _meta", ErrInvalid, field)
	}
	if IsPIIPropertyKey(k) {
		return "", fmt.Errorf("%w: property_map.%s must not reference PII key %q", ErrInvalid, field, k)
	}
	return k, nil
}

// ValidatePropertyMap validates and normalizes a PropertyMap. Returns nil when
// all override fields are empty.
func ValidatePropertyMap(pm *PropertyMap) (*PropertyMap, error) {
	if pm == nil {
		return nil, nil
	}
	var out PropertyMap
	var err error
	if out.Current, err = validatePropertyMapKey("current", pm.Current); err != nil {
		return nil, err
	}
	if out.Furthest, err = validatePropertyMapKey("furthest", pm.Furthest); err != nil {
		return nil, err
	}
	if out.Length, err = validatePropertyMapKey("length", pm.Length); err != nil {
		return nil, err
	}
	if out.ActiveMS, err = validatePropertyMapKey("active_ms", pm.ActiveMS); err != nil {
		return nil, err
	}
	if out.Unit, err = validatePropertyMapKey("unit", pm.Unit); err != nil {
		return nil, err
	}
	if out.Value, err = validatePropertyMapKey("value", pm.Value); err != nil {
		return nil, err
	}
	if out.Currency, err = validatePropertyMapKey("currency", pm.Currency); err != nil {
		return nil, err
	}
	if out.Reason, err = validatePropertyMapKey("reason", pm.Reason); err != nil {
		return nil, err
	}
	if out.Query, err = validatePropertyMapKey("query", pm.Query); err != nil {
		return nil, err
	}
	if out.Results, err = validatePropertyMapKey("results", pm.Results); err != nil {
		return nil, err
	}
	if out.Domain, err = validatePropertyMapKey("domain", pm.Domain); err != nil {
		return nil, err
	}
	if out.Language, err = validatePropertyMapKey("language", pm.Language); err != nil {
		return nil, err
	}
	if out.IsEmpty() {
		return nil, nil
	}
	return &out, nil
}

// ValidateEventRule validates and normalizes a single EventRule.
func ValidateEventRule(r EventRule) (EventRule, error) {
	ev, err := ValidateKind(r.Event)
	if err != nil {
		return EventRule{}, err
	}
	sig := SignalKind(strings.TrimSpace(string(r.Signal)))
	if !sig.Valid() {
		return EventRule{}, fmt.Errorf("%w: invalid signal %q for event %q", ErrInvalid, r.Signal, ev)
	}
	action := strings.TrimSpace(r.Action)
	if !validAction(action) {
		return EventRule{}, fmt.Errorf("%w: invalid action %q for event %q", ErrInvalid, r.Action, ev)
	}
	if math.IsNaN(r.Weight) || math.IsInf(r.Weight, 0) || r.Weight < MinEventWeight || r.Weight > MaxEventWeight {
		return EventRule{}, fmt.Errorf("%w: weight for event %q must be finite within [%.0f, %.0f]", ErrInvalid, ev, MinEventWeight, MaxEventWeight)
	}
	if !r.SignFromValue {
		switch sig {
		case SignalNegative:
			if r.Weight > 0 {
				return EventRule{}, fmt.Errorf("%w: negative signal event %q must have weight <= 0", ErrInvalid, ev)
			}
		case SignalView, SignalProgress, SignalPositive, SignalConversion, SignalSearch:
			if r.Weight < 0 {
				return EventRule{}, fmt.Errorf("%w: %s signal event %q must have weight >= 0", ErrInvalid, sig, ev)
			}
		}
	}
	if r.Exclude && sig != SignalNegative {
		return EventRule{}, fmt.Errorf("%w: exclude is only valid with signal %q (event %q has %q)", ErrInvalid, SignalNegative, ev, sig)
	}
	if r.Completed && sig != SignalProgress {
		return EventRule{}, fmt.Errorf("%w: completed is only valid with signal %q (event %q has %q)", ErrInvalid, SignalProgress, ev, sig)
	}
	norm := EventRule{
		Event:               ev,
		Signal:              sig,
		Action:              action,
		Weight:              r.Weight,
		SignFromValue:       r.SignFromValue,
		Exclude:             r.Exclude,
		ServerOnly:          r.ServerOnly,
		ExtractReadingState: r.ExtractReadingState,
		Completed:           r.Completed,
	}
	resolved := norm.ResolvedAction()
	if norm.ExtractReadingState && resolved != "open" && resolved != "progress" && resolved != "hide" {
		return EventRule{}, fmt.Errorf("%w: extract_reading_state is only valid when resolved action is open, progress, or hide (event %q resolved to %q)", ErrInvalid, ev, resolved)
	}
	pm, err := ValidatePropertyMap(r.PropertyMap)
	if err != nil {
		return EventRule{}, fmt.Errorf("event %q: %w", ev, err)
	}
	norm.PropertyMap = pm
	return norm, nil
}

// ValidateSchemaSpec validates and normalizes a SchemaSpec, rejecting duplicate
// custom event names or more than MaxCustomEventRules (256) custom rules.
func ValidateSchemaSpec(spec SchemaSpec) (SchemaSpec, error) {
	if len(spec.Rules) > MaxCustomEventRules {
		return SchemaSpec{}, fmt.Errorf("%w: event schema exceeds maximum of %d custom rules", ErrInvalid, MaxCustomEventRules)
	}
	rules := make([]EventRule, 0, len(spec.Rules))
	seen := make(map[Kind]struct{}, len(spec.Rules))
	for i, raw := range spec.Rules {
		norm, err := ValidateEventRule(raw)
		if err != nil {
			return SchemaSpec{}, fmt.Errorf("rule %d: %w", i, err)
		}
		if _, dup := seen[norm.Event]; dup {
			return SchemaSpec{}, fmt.Errorf("%w: duplicate event rule for %q", ErrInvalid, norm.Event)
		}
		seen[norm.Event] = struct{}{}
		rules = append(rules, norm)
	}
	slices.SortFunc(rules, func(a, b EventRule) int {
		return strings.Compare(string(a.Event), string(b.Event))
	})
	return SchemaSpec{
		Strict: spec.Strict,
		Rules:  rules,
	}, nil
}

// DefaultEventRules returns a fresh copy of all built-in declarative event rules
// covering content activity, search, funnels, and server-only commerce events.
func DefaultEventRules() []EventRule {
	return []EventRule{
		// High-volume content engagement & reading state.
		{Event: KindContentViewed, Signal: SignalView, Action: "open", Weight: 1.0, ExtractReadingState: true},
		{Event: Kind("open"), Signal: SignalView, Action: "open", Weight: 1.0, ExtractReadingState: true},
		{Event: KindContentProgress, Signal: SignalProgress, Action: "progress", Weight: 1.5, ExtractReadingState: true},
		{Event: Kind("progress"), Signal: SignalProgress, Action: "progress", Weight: 1.5, ExtractReadingState: true},
		{Event: KindContentCompleted, Signal: SignalProgress, Action: "progress", Weight: 2.0, Completed: true, ExtractReadingState: true},
		{Event: KindContentReacted, Signal: SignalPositive, Action: "reaction", Weight: 3.0, SignFromValue: true},
		{Event: Kind("reaction"), Signal: SignalPositive, Action: "reaction", Weight: 3.0, SignFromValue: true},
		{Event: KindContentFavorited, Signal: SignalPositive, Action: "favorite", Weight: 3.0, SignFromValue: true},
		{Event: Kind("favorite"), Signal: SignalPositive, Action: "favorite", Weight: 3.0, SignFromValue: true},
		{Event: KindContentHidden, Signal: SignalNegative, Action: "hide", Exclude: true, ExtractReadingState: true},
		{Event: Kind("hide"), Signal: SignalNegative, Action: "hide", Exclude: true, ExtractReadingState: true},

		// Search & click attribution.
		{Event: KindSearchPerformed, Signal: SignalSearch, Action: "search"},
		{Event: Kind("search"), Signal: SignalSearch, Action: "search"},
		{Event: KindSearchResultClicked, Signal: SignalView, Action: "open", Weight: 1.0, ExtractReadingState: false},

		// Browser-permitted moderation and funnel steps.
		{Event: KindContentReported, Signal: SignalStep, Action: "step"},
		{Event: KindPageViewed, Signal: SignalStep, Action: "step", Weight: 1.0},
		{Event: KindPricingViewed, Signal: SignalStep, Action: "step"},
		{Event: KindCTAClicked, Signal: SignalStep, Action: "step", Weight: 1.0},
		{Event: KindAuthStarted, Signal: SignalStep, Action: "step"},
		{Event: KindAuthCompleted, Signal: SignalStep, Action: "step"},
		{Event: KindCheckoutStarted, Signal: SignalStep, Action: "step", Weight: 1.5, ServerOnly: false},
		{Event: KindCheckoutAbandoned, Signal: SignalStep, Action: "step"},

		// Server-only checkout / payment / subscription failure steps.
		{Event: KindCheckoutCreated, Signal: SignalStep, Action: "step", ServerOnly: true},
		{Event: KindCheckoutFailed, Signal: SignalStep, Action: "step", ServerOnly: true},
		{Event: KindPaymentFailed, Signal: SignalStep, Action: "step", ServerOnly: true},
		{Event: KindCommerceSubscriptionCancel, Signal: SignalStep, Action: "step", ServerOnly: true},
		{Event: KindCommercePaymentFailed, Signal: SignalStep, Action: "step", ServerOnly: true},
		{Event: KindCommerceRefund, Signal: SignalStep, Action: "step", ServerOnly: true},

		// Server-only conversion events.
		{Event: KindCheckoutCompleted, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindCheckoutPaid, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindPaymentSucceeded, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindSubscriptionCreated, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindSubscriptionRenewed, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindCommercePurchase, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindCommerceSubscriptionStart, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
		{Event: KindCommerceSubscriptionRenew, Signal: SignalConversion, Action: "conversion", Weight: 5.0, ServerOnly: true},
	}
}

// Schema resolves behavioral event kinds against built-in defaults overlaid
// with optional custom EventRules. It is safe for concurrent use.
type Schema struct {
	mu       sync.RWMutex
	strict   bool
	defaults map[Kind]EventRule
	custom   map[Kind]EventRule
}

// DefaultSchema returns a new Schema populated with DefaultEventRules and
// Strict == false.
func DefaultSchema() *Schema {
	defs := DefaultEventRules()
	defMap := make(map[Kind]EventRule, len(defs))
	for _, r := range defs {
		defMap[r.Event] = r.Clone()
	}
	return &Schema{
		defaults: defMap,
		custom:   make(map[Kind]EventRule),
	}
}

// NewSchema constructs a Schema from spec overlaid on DefaultEventRules.
func NewSchema(spec SchemaSpec) (*Schema, error) {
	norm, err := ValidateSchemaSpec(spec)
	if err != nil {
		return nil, err
	}
	s := DefaultSchema()
	s.strict = norm.Strict
	for _, r := range norm.Rules {
		s.custom[r.Event] = r.Clone()
	}
	return s, nil
}

// Register validates and upserts one or more custom EventRules onto s.
// Updating an existing custom rule replaces it; total distinct custom rules
// cannot exceed MaxCustomEventRules (256).
func (s *Schema) Register(rules ...EventRule) error {
	if len(rules) == 0 {
		return nil
	}
	norm := make([]EventRule, len(rules))
	for i, r := range rules {
		v, err := ValidateEventRule(r)
		if err != nil {
			return fmt.Errorf("rule %d: %w", i, err)
		}
		norm[i] = v
	}

	s.mu.Lock()
	defer s.mu.Unlock()

	if s.custom == nil {
		s.custom = make(map[Kind]EventRule)
	}
	nextCount := len(s.custom)
	added := make(map[Kind]struct{}, len(norm))
	for _, r := range norm {
		if _, exists := s.custom[r.Event]; !exists {
			if _, dup := added[r.Event]; !dup {
				added[r.Event] = struct{}{}
				nextCount++
			}
		}
	}
	if nextCount > MaxCustomEventRules {
		return fmt.Errorf("%w: event schema exceeds maximum of %d custom rules", ErrInvalid, MaxCustomEventRules)
	}
	for _, r := range norm {
		s.custom[r.Event] = r.Clone()
	}
	return nil
}

// SetStrict toggles strict mode on s.
func (s *Schema) SetStrict(strict bool) {
	s.mu.Lock()
	s.strict = strict
	s.mu.Unlock()
}

// Strict reports whether s rejects unregistered event kinds.
func (s *Schema) Strict() bool {
	s.mu.RLock()
	defer s.mu.RUnlock()
	return s.strict
}

// Resolve returns the effective EventRule for kind. Built-in defaults and
// registered custom rules always resolve; when kind is unregistered and valid,
// Resolve returns a default SignalStep rule when Strict is false or (_, false)
// when Strict is true. Invalid kinds always return (_, false).
func (s *Schema) Resolve(kind Kind) (EventRule, bool) {
	k, err := ValidateKind(kind)
	if err != nil {
		return EventRule{}, false
	}
	if s == nil {
		s = DefaultSchema()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	if r, ok := s.custom[k]; ok {
		return r.Clone(), true
	}
	if r, ok := s.defaults[k]; ok {
		return r.Clone(), true
	}
	if s.strict {
		return EventRule{}, false
	}
	return EventRule{
		Event:  k,
		Signal: SignalStep,
		Action: "step",
	}, true
}

// CheckIngest validates kind against s and enforces ServerOnly when untrusted
// is true (browser POST /events and standalone RoleIngest API keys).
func (s *Schema) CheckIngest(kind Kind, untrusted bool) (EventRule, error) {
	k, err := ValidateKind(kind)
	if err != nil {
		return EventRule{}, err
	}
	rule, ok := s.Resolve(k)
	if !ok {
		return EventRule{}, fmt.Errorf("%w: event %q is not registered in strict schema", ErrInvalid, k)
	}
	if untrusted && rule.ServerOnly {
		return EventRule{}, fmt.Errorf("%w: event %q is server-only", ErrForbidden, k)
	}
	return rule, nil
}

// Spec returns the serializable SchemaSpec (Strict flag and sorted custom
// rules) for s. Rules is always non-nil.
func (s *Schema) Spec() SchemaSpec {
	if s == nil {
		return SchemaSpec{Rules: []EventRule{}}
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	rules := make([]EventRule, 0, len(s.custom))
	for _, r := range s.custom {
		rules = append(rules, r.Clone())
	}
	slices.SortFunc(rules, func(a, b EventRule) int {
		return strings.Compare(string(a.Event), string(b.Event))
	})
	return SchemaSpec{
		Strict: s.strict,
		Rules:  rules,
	}
}

// AllRules returns the complete effective rule set (built-in defaults overlaid
// with custom rules) sorted by event name.
func (s *Schema) AllRules() []EventRule {
	if s == nil {
		s = DefaultSchema()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	merged := make(map[Kind]EventRule, len(s.defaults)+len(s.custom))
	for k, r := range s.defaults {
		merged[k] = r.Clone()
	}
	for k, r := range s.custom {
		merged[k] = r.Clone()
	}
	out := make([]EventRule, 0, len(merged))
	for _, r := range merged {
		out = append(out, r)
	}
	slices.SortFunc(out, func(a, b EventRule) int {
		return strings.Compare(string(a.Event), string(b.Event))
	})
	return out
}

// Clone returns an independent copy of s.
func (s *Schema) Clone() *Schema {
	if s == nil {
		return DefaultSchema()
	}
	s.mu.RLock()
	defer s.mu.RUnlock()

	cp := &Schema{
		strict:   s.strict,
		defaults: make(map[Kind]EventRule, len(s.defaults)),
		custom:   make(map[Kind]EventRule, len(s.custom)),
	}
	for k, r := range s.defaults {
		cp.defaults[k] = r.Clone()
	}
	for k, r := range s.custom {
		cp.custom[k] = r.Clone()
	}
	return cp
}

// SchemaStore persists per-scope declarative event schemas (for example,
// *behavior/postgres.Store backed by behavior_event_schemas).
type SchemaStore interface {
	GetSchema(ctx context.Context, scope string) (SchemaSpec, error)
	PutSchema(ctx context.Context, scope string, spec SchemaSpec) (SchemaSpec, error)
}

// SchemaRegistry manages per-scope *Schema instances with optional durable
// persistence via SchemaStore and an optional base *Schema template.
type SchemaRegistry struct {
	mu      sync.RWMutex
	base    *Schema
	store   SchemaStore
	byScope map[string]*Schema
}

// NewSchemaRegistry creates a per-scope SchemaRegistry backed optionally by
// store and seeded from base (defaults to DefaultSchema() when nil).
func NewSchemaRegistry(store SchemaStore, base *Schema) *SchemaRegistry {
	var b *Schema
	if base != nil {
		b = base.Clone()
	} else {
		b = DefaultSchema()
	}
	return &SchemaRegistry{
		base:    b,
		store:   store,
		byScope: make(map[string]*Schema),
	}
}

// ForScope returns the active *Schema for scope, loading and caching persisted
// rules from the backing SchemaStore on first access.
func (r *SchemaRegistry) ForScope(ctx context.Context, scope string) (*Schema, error) {
	if r == nil {
		return DefaultSchema(), nil
	}
	sc, err := ValidateScope(scope)
	if err != nil {
		return nil, err
	}

	r.mu.RLock()
	cached := r.byScope[sc]
	r.mu.RUnlock()
	if cached != nil {
		return cached, nil
	}

	built := r.base.Clone()
	if r.store != nil {
		spec, err := r.store.GetSchema(ctx, sc)
		if err != nil {
			return nil, err
		}
		if err := applyOverlaySpec(built, spec); err != nil {
			return nil, err
		}
	}

	r.mu.Lock()
	if existing := r.byScope[sc]; existing != nil {
		r.mu.Unlock()
		return existing, nil
	}
	r.byScope[sc] = built
	r.mu.Unlock()
	return built, nil
}

// GetSpec returns the serializable SchemaSpec for scope.
func (r *SchemaRegistry) GetSpec(ctx context.Context, scope string) (SchemaSpec, error) {
	sc, err := r.ForScope(ctx, scope)
	if err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	return sc.Spec(), nil
}

// UpsertRules validates and merges rules into scope's schema, persisting via
// SchemaStore when configured, and returns the updated SchemaSpec.
func (r *SchemaRegistry) UpsertRules(ctx context.Context, scope string, rules ...EventRule) (SchemaSpec, error) {
	if r == nil {
		return SchemaSpec{Rules: []EventRule{}}, fmt.Errorf("%w: schema registry is not configured", ErrInvalid)
	}
	scName, err := ValidateScope(scope)
	if err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	if len(rules) == 0 {
		return SchemaSpec{Rules: []EventRule{}}, fmt.Errorf("%w: rules must be non-empty", ErrInvalid)
	}
	cur, err := r.ForScope(ctx, scName)
	if err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	next := cur.Clone()
	if err := next.Register(rules...); err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	spec := next.Spec()
	if r.store != nil {
		saved, err := r.store.PutSchema(ctx, scName, spec)
		if err != nil {
			return SchemaSpec{Rules: []EventRule{}}, err
		}
		spec = saved
		rebuilt := r.base.Clone()
		if err := applyReplaceSpec(rebuilt, saved); err != nil {
			return SchemaSpec{Rules: []EventRule{}}, err
		}
		next = rebuilt
	}

	r.mu.Lock()
	r.byScope[scName] = next
	r.mu.Unlock()
	return spec, nil
}

// PutSpec replaces scope's custom schema specification (Strict flag and custom
// rules), persisting via SchemaStore when configured, and returns the saved
// SchemaSpec.
func (r *SchemaRegistry) PutSpec(ctx context.Context, scope string, spec SchemaSpec) (SchemaSpec, error) {
	if r == nil {
		return SchemaSpec{Rules: []EventRule{}}, fmt.Errorf("%w: schema registry is not configured", ErrInvalid)
	}
	scName, err := ValidateScope(scope)
	if err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	norm, err := ValidateSchemaSpec(spec)
	if err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	next := r.base.Clone()
	if err := applyReplaceSpec(next, norm); err != nil {
		return SchemaSpec{Rules: []EventRule{}}, err
	}
	outSpec := next.Spec()
	if r.store != nil {
		saved, err := r.store.PutSchema(ctx, scName, outSpec)
		if err != nil {
			return SchemaSpec{Rules: []EventRule{}}, err
		}
		outSpec = saved
		rebuilt := r.base.Clone()
		if err := applyReplaceSpec(rebuilt, saved); err != nil {
			return SchemaSpec{Rules: []EventRule{}}, err
		}
		next = rebuilt
	}

	r.mu.Lock()
	r.byScope[scName] = next
	r.mu.Unlock()
	return outSpec, nil
}

// Invalidate drops any cached schema for scope so the next ForScope reloads it
// from the backing SchemaStore.
func (r *SchemaRegistry) Invalidate(scope string) {
	if r == nil {
		return
	}
	sc := strings.TrimSpace(scope)
	r.mu.Lock()
	delete(r.byScope, sc)
	r.mu.Unlock()
}

func applyOverlaySpec(target *Schema, spec SchemaSpec) error {
	norm, err := ValidateSchemaSpec(spec)
	if err != nil {
		return err
	}
	if norm.Strict {
		target.SetStrict(true)
	}
	if len(norm.Rules) > 0 {
		if err := target.Register(norm.Rules...); err != nil {
			return err
		}
	}
	return nil
}

func applyReplaceSpec(target *Schema, spec SchemaSpec) error {
	norm, err := ValidateSchemaSpec(spec)
	if err != nil {
		return err
	}
	target.mu.Lock()
	target.strict = norm.Strict
	target.custom = make(map[Kind]EventRule, len(norm.Rules))
	for _, r := range norm.Rules {
		target.custom[r.Event] = r.Clone()
	}
	target.mu.Unlock()
	return nil
}
