package activity

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/behavior"
)

// Fixed UUIDv5 namespaces for deterministic subject, content, and request ID
// derivation when callers supply non-UUID identifiers or visitor hashes.
var (
	subjectNamespace = uuid.MustParse("7e3a2b40-9f5c-4c1b-8b76-5e4d3c2b1a0f")
	contentNamespace = uuid.MustParse("2a8c91d4-6e3f-4b5a-9c71-8f0e2d4b6a1c")
	requestNamespace = uuid.MustParse("9d4e7f12-3b6a-4c8d-a5e1-0f2b4c6d8e9a")
)

// SubjectUUID returns the ClickHouse subject UUID for an event or erasure.
//
// If userID parses as a nonzero UUID, it is returned verbatim so AuthKit and
// ContentKit account UUIDs remain 100% compatible with existing ClickHouse
// activity tables. Otherwise a deterministic UUIDv5 is derived from scope and
// userID or visitorHash so anonymous stitching and GDPR erasure always produce
// identical subject UUIDs.
func SubjectUUID(scope, userID string, visitorHash []byte) uuid.UUID {
	scope = strings.TrimSpace(scope)
	userID = strings.TrimSpace(userID)
	if userID != "" {
		if u, err := uuid.Parse(userID); err == nil && u != uuid.Nil {
			return u
		}
		return uuid.NewSHA1(subjectNamespace, []byte("user:"+scope+":"+userID))
	}
	if len(visitorHash) > 0 {
		return uuid.NewSHA1(subjectNamespace, []byte("visitor:"+scope+":"+hex.EncodeToString(visitorHash)))
	}
	return uuid.Nil
}

// ContentUUID parses rawID as a UUID verbatim if valid, or derives a
// deterministic UUIDv5 scoped to (scope, contentKind, rawID) for non-UUID
// catalog identifiers.
func ContentUUID(scope, contentKind, rawID string) uuid.UUID {
	rawID = strings.TrimSpace(rawID)
	if rawID == "" {
		return uuid.Nil
	}
	if u, err := uuid.Parse(rawID); err == nil && u != uuid.Nil {
		return u
	}
	return uuid.NewSHA1(contentNamespace, []byte(strings.TrimSpace(scope)+":"+strings.TrimSpace(contentKind)+":"+rawID))
}

// RequestUUID parses rawID as a UUID verbatim if valid, or derives a
// deterministic UUIDv5 for non-UUID request correlation IDs.
func RequestUUID(rawID string) uuid.UUID {
	rawID = strings.TrimSpace(rawID)
	if rawID == "" {
		return uuid.Nil
	}
	if u, err := uuid.Parse(rawID); err == nil && u != uuid.Nil {
		return u
	}
	return uuid.NewSHA1(requestNamespace, []byte(rawID))
}

func newActivityEventID() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

func propKey(pm *behavior.PropertyMap, override, def string) string {
	if pm != nil && override != "" {
		return override
	}
	return def
}

// rowSource carries normalized event fields shared by FromBehaviorEventWithSchema
// and FromValidatedEventWithSchema into buildRow.
type rowSource struct {
	rule              behavior.EventRule
	eventID           string
	scope             string
	subject           uuid.UUID
	userID            string
	itemID            string
	subj              *behavior.Subject
	surface           string
	value             *float64
	valueCurrency     string
	idempotencyKey    string
	requestID         string
	position          *int
	resultCount       *int
	signedIn          bool
	country           string
	deviceClass       string
	path              string
	productKey        string
	checkoutSessionID string
	utmSource         string
	utmMedium         string
	utmCampaign       string
	referrer          string
	affiliate         string
	props             map[string]any
	occurredAt        time.Time
	now               time.Time
}

// FromBehaviorEventWithSchema converts any valid behavior.EventInput into a
// unified ClickHouse activity.Row according to schema (defaults to
// behavior.DefaultSchema() when nil), returning the row, resolved EventRule,
// and true on success.
func FromBehaviorEventWithSchema(schema *behavior.Schema, ev behavior.EventInput, now time.Time) (Row, behavior.EventRule, bool) {
	if schema == nil {
		schema = behavior.DefaultSchema()
	}
	rule, ok := schema.Resolve(ev.Event)
	if !ok {
		return Row{}, behavior.EventRule{}, false
	}

	scope := strings.TrimSpace(ev.Scope)
	visitorHash := ev.VisitorHash
	if len(visitorHash) == 0 && ev.AnonymousID != "" {
		visitorHash = behavior.HashVisitor(scope, ev.AnonymousID)
	}
	subject := SubjectUUID(scope, ev.UserID, visitorHash)
	if subject == uuid.Nil {
		return Row{}, behavior.EventRule{}, false
	}

	return buildRow(rowSource{
		rule:              rule,
		scope:             scope,
		subject:           subject,
		userID:            ev.UserID,
		itemID:            ev.ItemID,
		subj:              ev.Subject,
		surface:           ev.Surface,
		value:             ev.Value,
		valueCurrency:     ev.ValueCurrency,
		idempotencyKey:    ev.IdempotencyKey,
		requestID:         ev.RequestID,
		position:          ev.Position,
		resultCount:       ev.ResultCount,
		signedIn:          ev.SignedIn,
		country:           ev.Country,
		deviceClass:       ev.DeviceClass,
		path:              ev.Path,
		productKey:        ev.ProductKey,
		checkoutSessionID: ev.CheckoutSessionID,
		utmSource:         ev.UTMSource,
		utmMedium:         ev.UTMMedium,
		utmCampaign:       ev.UTMCampaign,
		referrer:          ev.Referrer,
		affiliate:         ev.Affiliate,
		props:             behavior.StripPIIProperties(ev.Properties),
		occurredAt:        ev.OccurredAt,
		now:               now,
	})
}

// FromValidatedEventWithSchema converts an already-validated behavior.Event
// into a unified ClickHouse activity.Row according to schema, preserving ev.ID
// (or assigning a fresh UUIDv7 if ev.ID is empty).
func FromValidatedEventWithSchema(schema *behavior.Schema, ev behavior.Event, now time.Time) (Row, behavior.EventRule, bool) {
	if schema == nil {
		schema = behavior.DefaultSchema()
	}
	rule, ok := schema.Resolve(ev.Event)
	if !ok {
		return Row{}, behavior.EventRule{}, false
	}
	subject := SubjectUUID(ev.Scope, ev.UserID, ev.VisitorHash)
	if subject == uuid.Nil {
		return Row{}, behavior.EventRule{}, false
	}
	return buildRow(rowSource{
		rule:              rule,
		eventID:           ev.ID,
		scope:             ev.Scope,
		subject:           subject,
		userID:            ev.UserID,
		itemID:            ev.ItemID,
		subj:              ev.Subject,
		surface:           ev.Surface,
		value:             ev.Value,
		valueCurrency:     ev.ValueCurrency,
		idempotencyKey:    ev.IdempotencyKey,
		requestID:         ev.RequestID,
		position:          ev.Position,
		resultCount:       ev.ResultCount,
		signedIn:          ev.SignedIn,
		country:           ev.Country,
		deviceClass:       ev.DeviceClass,
		path:              ev.Path,
		productKey:        ev.ProductKey,
		checkoutSessionID: ev.CheckoutSessionID,
		utmSource:         ev.UTMSource,
		utmMedium:         ev.UTMMedium,
		utmCampaign:       ev.UTMCampaign,
		referrer:          ev.Referrer,
		affiliate:         ev.Affiliate,
		props:             ev.Properties,
		occurredAt:        ev.OccurredAt,
		now:               now,
	})
}

func buildRow(src rowSource) (Row, behavior.EventRule, bool) {
	at := src.occurredAt.UTC()
	if at.IsZero() {
		if src.now.IsZero() {
			at = time.Now().UTC()
		} else {
			at = src.now.UTC()
		}
	}
	eventID := src.eventID
	if eventID == "" {
		eventID = newActivityEventID()
	}

	rule := src.rule
	props := src.props
	action := rule.ResolvedAction()
	pm := rule.PropertyMap
	kCurrent := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Current }), "current")
	kFurthest := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Furthest }), "furthest")
	kLength := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Length }), "length")
	kActiveMS := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.ActiveMS }), "active_ms")
	kUnit := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Unit }), "unit")
	kValue := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Value }), "value")
	kCurrency := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Currency }), "currency")
	kReason := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Reason }), "reason")
	kQuery := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Query }), "query")
	kResults := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Results }), "results")
	kDomain := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Domain }), "domain")
	kLanguage := propKey(pm, pmField(pm, func(p *behavior.PropertyMap) string { return p.Language }), "language")

	var subSystem, contentKind, rawContentID string
	if src.subj != nil {
		subSystem = strings.TrimSpace(src.subj.System)
		contentKind = strings.TrimSpace(src.subj.Type)
		rawContentID = strings.TrimSpace(src.subj.ID)
	} else if id := strings.TrimSpace(src.itemID); id != "" {
		subSystem = behavior.DefaultSubjectSystem
		contentKind = behavior.DefaultSubjectType
		rawContentID = id
	}
	if pk := propString(props, "content_kind"); pk != "" && (contentKind == "" || contentKind == behavior.DefaultSubjectType) {
		contentKind = pk
	}
	contentID := ContentUUID(src.scope, contentKind, rawContentID)

	access := propString(props, "access")
	if access == "" {
		if strings.TrimSpace(src.userID) != "" || src.signedIn {
			access = AccessAccount
		} else {
			access = AccessAnonymous
		}
	}

	var pos uint16
	if src.position != nil && *src.position > 0 {
		if *src.position > math.MaxUint16 {
			pos = math.MaxUint16
		} else {
			pos = uint16(*src.position)
		}
	}

	furthest := propUint32(props, kFurthest)
	length := propUint32(props, kLength)
	if rule.Completed && furthest == 0 && length > 0 {
		furthest = length
	}

	currency := strings.ToUpper(strings.TrimSpace(src.valueCurrency))
	if currency == "" {
		currency = strings.ToUpper(propString(props, kCurrency))
	}

	var amount float64
	hasAmount := false
	if src.value != nil {
		amount = *src.value
		hasAmount = true
	} else if f, ok := propFloat64(props, kValue); ok {
		amount = f
		hasAmount = true
	}

	val, hasVal := propInt8(props, kValue)
	if !hasVal {
		if src.value != nil {
			val = clampInt8(math.Round(*src.value))
			hasVal = true
		} else if action == ActionFavorite || action == ActionHide {
			val = 1
		} else if !rule.SignFromValue {
			switch rule.Signal {
			case behavior.SignalPositive:
				val = 1
			case behavior.SignalNegative:
				val = -1
			}
		}
	}

	reqIDTrimmed := strings.TrimSpace(src.requestID)
	reqUUID := RequestUUID(reqIDTrimmed)

	dc := strings.ToLower(strings.TrimSpace(src.deviceClass))
	if dc == behavior.DeviceUnknown {
		dc = ""
	}
	meta := EventMeta{
		SubjectSystem:     subSystem,
		IdempotencyKey:    strings.TrimSpace(src.idempotencyKey),
		ResultCount:       src.resultCount,
		SignedIn:          src.signedIn,
		Country:           strings.ToUpper(strings.TrimSpace(src.country)),
		DeviceClass:       dc,
		Path:              strings.TrimSpace(src.path),
		ProductKey:        strings.TrimSpace(src.productKey),
		CheckoutSessionID: strings.TrimSpace(src.checkoutSessionID),
		UTMSource:         strings.TrimSpace(src.utmSource),
		UTMMedium:         strings.TrimSpace(src.utmMedium),
		UTMCampaign:       strings.TrimSpace(src.utmCampaign),
		Referrer:          strings.TrimSpace(src.referrer),
		Affiliate:         strings.TrimSpace(src.affiliate),
	}
	if strings.TrimSpace(src.userID) == "" && access != AccessAnonymous {
		meta.Anon = true
	}
	if rawContentID != "" && rawContentID != contentID.String() {
		meta.SubjectID = rawContentID
	}
	if reqIDTrimmed != "" && reqIDTrimmed != reqUUID.String() {
		meta.RequestID = reqIDTrimmed
	}
	if hasAmount && amount == 0 && currency == "" && src.value != nil {
		meta.HasValue = true
	}

	return Row{
		Subject:     src.subject,
		At:          at,
		Action:      action,
		ContentKind: contentKind,
		ContentID:   contentID,
		VersionID:   propBoundedString(props, "version_id", MaxVersionIDBytes),
		Domain:      propString(props, kDomain),
		Language:    strings.ToLower(propString(props, kLanguage)),
		Access:      access,
		UTCOffset:   propInt16(props, "utc_offset"),
		RequestID:   reqUUID,
		Surface:     strings.TrimSpace(src.surface),
		Position:    pos,
		ActiveMS:    propUint32(props, kActiveMS),
		Furthest:    furthest,
		Current:     propUint32(props, kCurrent),
		Length:      length,
		Unit:        strings.ToLower(propString(props, kUnit)),
		Value:       val,
		Reason:      strings.ToLower(propString(props, kReason)),
		Query:       propString(props, kQuery),
		Results:     propUUIDSlice(props, kResults, src.scope, contentKind),
		EventID:     eventID,
		Event:       string(rule.Event),
		Signal:      string(rule.Signal),
		Currency:    currency,
		Amount:      amount,
		Properties:  EncodeEventProperties(props, meta),
	}, rule, true
}

func pmField(pm *behavior.PropertyMap, fn func(*behavior.PropertyMap) string) string {
	if pm == nil {
		return ""
	}
	return fn(pm)
}

// WithActivityWriterSchema returns a behavior.HandlerOption that routes 100% of
// validated browser POST /events straight into w using schema (nil defaults to
// behavior.DefaultSchema()).
func WithActivityWriterSchema(w Writer, schema *behavior.Schema) behavior.HandlerOption {
	if w == nil {
		return nil
	}
	return behavior.WithEventRouter(func(_ context.Context, _ behavior.EventInput, validated behavior.Event) (bool, error) {
		row, _, ok := FromValidatedEventWithSchema(schema, validated, validated.OccurredAt)
		if !ok {
			return false, nil
		}
		w.Add(validated.Scope, row)
		return true, nil
	})
}

// WithActivityWriterRegistry returns a behavior.HandlerOption that routes 100%
// of validated browser POST /events straight into w using per-scope schemas
// resolved from reg (falling back to behavior.DefaultSchema() when reg is nil).
func WithActivityWriterRegistry(w Writer, reg *behavior.SchemaRegistry) behavior.HandlerOption {
	if w == nil {
		return nil
	}
	return behavior.WithEventRouter(func(ctx context.Context, _ behavior.EventInput, validated behavior.Event) (bool, error) {
		var sc *behavior.Schema
		if reg != nil {
			var err error
			sc, err = reg.ForScope(ctx, validated.Scope)
			if err != nil {
				return false, err
			}
		}
		row, _, ok := FromValidatedEventWithSchema(sc, validated, validated.OccurredAt)
		if !ok {
			return false, nil
		}
		w.Add(validated.Scope, row)
		return true, nil
	})
}

// WithReadingStateExtractorSchema returns a behavior.HandlerOption that feeds
// signed-in events whose resolved EventRule in schema has ExtractReadingState
// == true into rs.
func WithReadingStateExtractorSchema(rs *ReadingStateExtractor, schema *behavior.Schema) behavior.HandlerOption {
	if rs == nil {
		return nil
	}
	return behavior.WithEventRouter(func(_ context.Context, _ behavior.EventInput, validated behavior.Event) (bool, error) {
		if validated.UserID == "" {
			return false, nil
		}
		uid, err := uuid.Parse(validated.UserID)
		if err != nil || uid == uuid.Nil {
			return false, nil
		}
		row, rule, ok := FromValidatedEventWithSchema(schema, validated, validated.OccurredAt)
		if !ok || !rule.ExtractReadingState {
			return false, nil
		}
		rs.RecordSignedInRow(validated.Scope, uid, row)
		return false, nil
	})
}

// WithReadingStateExtractorRegistry returns a behavior.HandlerOption that feeds
// signed-in events whose resolved per-scope EventRule has ExtractReadingState
// == true into rs.
func WithReadingStateExtractorRegistry(rs *ReadingStateExtractor, reg *behavior.SchemaRegistry) behavior.HandlerOption {
	if rs == nil {
		return nil
	}
	return behavior.WithEventRouter(func(ctx context.Context, _ behavior.EventInput, validated behavior.Event) (bool, error) {
		if validated.UserID == "" {
			return false, nil
		}
		uid, err := uuid.Parse(validated.UserID)
		if err != nil || uid == uuid.Nil {
			return false, nil
		}
		var sc *behavior.Schema
		if reg != nil {
			sc, err = reg.ForScope(ctx, validated.Scope)
			if err != nil {
				return false, err
			}
		}
		row, rule, ok := FromValidatedEventWithSchema(sc, validated, validated.OccurredAt)
		if !ok || !rule.ExtractReadingState {
			return false, nil
		}
		rs.RecordSignedInRow(validated.Scope, uid, row)
		return false, nil
	})
}

// WithActivityAndReadingStateSchema returns a single behavior.HandlerOption
// that resolves FromValidatedEventWithSchema at most once per event and fans
// out to w (when non-nil) and rs (when non-nil and ExtractReadingState is true).
func WithActivityAndReadingStateSchema(w Writer, rs *ReadingStateExtractor, schema *behavior.Schema) behavior.HandlerOption {
	if w == nil && rs == nil {
		return nil
	}
	return behavior.WithEventRouter(func(_ context.Context, _ behavior.EventInput, validated behavior.Event) (bool, error) {
		return routeValidatedEvent(w, rs, schema, validated), nil
	})
}

// WithActivityAndReadingStateRegistry returns a single behavior.HandlerOption
// that resolves the per-scope schema and calls FromValidatedEventWithSchema at
// most once per event, fanning out to w (when non-nil) and rs (when non-nil and
// ExtractReadingState is true).
func WithActivityAndReadingStateRegistry(w Writer, rs *ReadingStateExtractor, reg *behavior.SchemaRegistry) behavior.HandlerOption {
	if w == nil && rs == nil {
		return nil
	}
	return behavior.WithEventRouter(func(ctx context.Context, _ behavior.EventInput, validated behavior.Event) (bool, error) {
		if w == nil {
			if validated.UserID == "" {
				return false, nil
			}
			if uid, err := uuid.Parse(validated.UserID); err != nil || uid == uuid.Nil {
				return false, nil
			}
		}
		var sc *behavior.Schema
		if reg != nil {
			var err error
			sc, err = reg.ForScope(ctx, validated.Scope)
			if err != nil {
				return false, err
			}
		}
		return routeValidatedEvent(w, rs, sc, validated), nil
	})
}

func routeValidatedEvent(w Writer, rs *ReadingStateExtractor, sc *behavior.Schema, validated behavior.Event) bool {
	var uid uuid.UUID
	canExtractRS := false
	if rs != nil && validated.UserID != "" {
		if parsed, err := uuid.Parse(validated.UserID); err == nil && parsed != uuid.Nil {
			uid = parsed
			canExtractRS = true
		}
	}
	if w == nil && !canExtractRS {
		return false
	}
	row, rule, ok := FromValidatedEventWithSchema(sc, validated, validated.OccurredAt)
	if !ok {
		return false
	}
	if w != nil {
		w.Add(validated.Scope, row)
	}
	if canExtractRS && rule.ExtractReadingState {
		rs.RecordSignedInRow(validated.Scope, uid, row)
	}
	return w != nil
}

func propString(props map[string]any, key string) string {
	if len(props) == 0 {
		return ""
	}
	v, ok := props[key]
	if !ok || v == nil {
		return ""
	}
	s, ok := v.(string)
	if !ok {
		return ""
	}
	return strings.TrimSpace(s)
}

func propBoundedString(props map[string]any, key string, maxBytes int) string {
	s := propString(props, key)
	if s == "" {
		return ""
	}
	if strings.ContainsRune(s, 0) {
		s = strings.ReplaceAll(s, "\x00", "")
	}
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	end := maxBytes
	for end > 0 && !utf8.RuneStart(s[end]) {
		end--
	}
	return strings.TrimSpace(s[:end])
}

func propFloat64(props map[string]any, key string) (float64, bool) {
	if len(props) == 0 {
		return 0, false
	}
	v, ok := props[key]
	if !ok || v == nil {
		return 0, false
	}
	switch n := v.(type) {
	case float64:
		if math.IsNaN(n) || math.IsInf(n, 0) {
			return 0, false
		}
		return n, true
	case float32:
		f := float64(n)
		if math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	case int:
		return float64(n), true
	case int8:
		return float64(n), true
	case int16:
		return float64(n), true
	case int32:
		return float64(n), true
	case int64:
		return float64(n), true
	case uint:
		return float64(n), true
	case uint8:
		return float64(n), true
	case uint16:
		return float64(n), true
	case uint32:
		return float64(n), true
	case uint64:
		return float64(n), true
	case json.Number:
		f, err := n.Float64()
		if err != nil || math.IsNaN(f) || math.IsInf(f, 0) {
			return 0, false
		}
		return f, true
	default:
		return 0, false
	}
}

func propUint32(props map[string]any, key string) uint32 {
	f, ok := propFloat64(props, key)
	if !ok || f <= 0 {
		return 0
	}
	if f >= math.MaxUint32 {
		return math.MaxUint32
	}
	return uint32(f)
}

func propInt16(props map[string]any, key string) int16 {
	f, ok := propFloat64(props, key)
	if !ok {
		return 0
	}
	if f > math.MaxInt16 {
		return math.MaxInt16
	}
	if f < math.MinInt16 {
		return math.MinInt16
	}
	return int16(f)
}

func propInt8(props map[string]any, key string) (int8, bool) {
	f, ok := propFloat64(props, key)
	if !ok {
		return 0, false
	}
	return clampInt8(math.Round(f)), true
}

func clampInt8(f float64) int8 {
	if f > math.MaxInt8 {
		return math.MaxInt8
	}
	if f < math.MinInt8 {
		return math.MinInt8
	}
	return int8(f)
}

func propUUIDSlice(props map[string]any, key, scope, contentKind string) []uuid.UUID {
	if len(props) == 0 {
		return nil
	}
	v, ok := props[key]
	if !ok || v == nil {
		return nil
	}
	switch arr := v.(type) {
	case []uuid.UUID:
		if len(arr) == 0 {
			return nil
		}
		out := make([]uuid.UUID, len(arr))
		copy(out, arr)
		return out
	case []string:
		if len(arr) == 0 {
			return nil
		}
		out := make([]uuid.UUID, 0, len(arr))
		for _, s := range arr {
			if id := ContentUUID(scope, contentKind, s); id != uuid.Nil {
				out = append(out, id)
			}
		}
		return out
	case []any:
		if len(arr) == 0 {
			return nil
		}
		out := make([]uuid.UUID, 0, len(arr))
		for _, elem := range arr {
			if s, ok := elem.(string); ok {
				if id := ContentUUID(scope, contentKind, s); id != uuid.Nil {
					out = append(out, id)
				}
			}
		}
		return out
	default:
		return nil
	}
}
