package activity

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"math"
	"strings"
	"time"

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

// IsContentActivity reports whether kind is a high-volume content activity
// event routed to the ClickHouse activity log instead of Postgres
// behavior_events when an activity Writer is configured.
func IsContentActivity(kind behavior.Kind) bool {
	switch strings.TrimSpace(string(kind)) {
	case string(behavior.KindContentViewed), ActionOpen,
		string(behavior.KindContentProgress), ActionProgress,
		string(behavior.KindContentCompleted),
		string(behavior.KindContentReacted), ActionReaction,
		string(behavior.KindContentFavorited), ActionFavorite,
		string(behavior.KindContentHidden), ActionHide,
		string(behavior.KindSearchPerformed), ActionSearch:
		return true
	default:
		return false
	}
}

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

// FromBehaviorEvent converts a content-activity behavior.EventInput into a
// ClickHouse activity.Row. Returns (Row{}, false) for non-content events or
// events missing both user and visitor identity.
func FromBehaviorEvent(ev behavior.EventInput, now time.Time) (Row, bool) {
	if !IsContentActivity(ev.Event) {
		return Row{}, false
	}
	scope := strings.TrimSpace(ev.Scope)
	visitorHash := ev.VisitorHash
	if len(visitorHash) == 0 && ev.AnonymousID != "" {
		visitorHash = behavior.HashVisitor(scope, ev.AnonymousID)
	}
	subject := SubjectUUID(scope, ev.UserID, visitorHash)
	if subject == uuid.Nil {
		return Row{}, false
	}

	at := ev.OccurredAt.UTC()
	if at.IsZero() {
		if now.IsZero() {
			at = time.Now().UTC()
		} else {
			at = now.UTC()
		}
	}

	var action string
	var isCompleted bool
	switch strings.TrimSpace(string(ev.Event)) {
	case string(behavior.KindContentViewed), ActionOpen:
		action = ActionOpen
	case string(behavior.KindContentProgress), ActionProgress:
		action = ActionProgress
	case string(behavior.KindContentCompleted):
		action = ActionProgress
		isCompleted = true
	case string(behavior.KindContentReacted), ActionReaction:
		action = ActionReaction
	case string(behavior.KindContentFavorited), ActionFavorite:
		action = ActionFavorite
	case string(behavior.KindContentHidden), ActionHide:
		action = ActionHide
	case string(behavior.KindSearchPerformed), ActionSearch:
		action = ActionSearch
	default:
		return Row{}, false
	}

	props := ev.Properties

	var contentKind, rawContentID string
	if ev.Subject != nil {
		contentKind = strings.TrimSpace(ev.Subject.Type)
		rawContentID = strings.TrimSpace(ev.Subject.ID)
	} else if id := strings.TrimSpace(ev.ItemID); id != "" {
		contentKind = behavior.DefaultSubjectType
		rawContentID = id
	}
	if pk := propString(props, "content_kind"); pk != "" && (contentKind == "" || contentKind == behavior.DefaultSubjectType) {
		contentKind = pk
	}
	contentID := ContentUUID(scope, contentKind, rawContentID)

	access := propString(props, "access")
	if access == "" {
		if strings.TrimSpace(ev.UserID) != "" || ev.SignedIn {
			access = AccessAccount
		} else {
			access = AccessAnonymous
		}
	}

	var pos uint16
	if ev.Position != nil && *ev.Position > 0 {
		if *ev.Position > math.MaxUint16 {
			pos = math.MaxUint16
		} else {
			pos = uint16(*ev.Position)
		}
	}

	furthest := propUint32(props, "furthest")
	length := propUint32(props, "length")
	if isCompleted && furthest == 0 && length > 0 {
		furthest = length
	}

	val, hasVal := propInt8(props, "value")
	if !hasVal {
		if ev.Value != nil {
			val = clampInt8(math.Round(*ev.Value))
		} else if action == ActionFavorite || action == ActionHide {
			val = 1
		}
	}

	return Row{
		Subject:     subject,
		At:          at,
		Action:      action,
		ContentKind: contentKind,
		ContentID:   contentID,
		Domain:      propString(props, "domain"),
		Language:    strings.ToLower(propString(props, "language")),
		Access:      access,
		UTCOffset:   propInt16(props, "utc_offset"),
		RequestID:   RequestUUID(ev.RequestID),
		Surface:     strings.TrimSpace(ev.Surface),
		Position:    pos,
		ActiveMS:    propUint32(props, "active_ms"),
		Furthest:    furthest,
		Current:     propUint32(props, "current"),
		Length:      length,
		Unit:        strings.ToLower(propString(props, "unit")),
		Value:       val,
		Reason:      strings.ToLower(propString(props, "reason")),
		Query:       propString(props, "query"),
		Results:     propUUIDSlice(props, "results", scope, contentKind),
	}, true
}

// WithActivityWriter returns a behavior.HandlerOption that routes high-volume
// content activity events on browser POST /events straight into w (skipping
// PostgreSQL behavior_events writes), while non-content CRM/funnel events
// continue writing to PostgreSQL.
func WithActivityWriter(w Writer) behavior.HandlerOption {
	if w == nil {
		return nil
	}
	return behavior.WithEventRouter(func(_ context.Context, in behavior.EventInput, validated behavior.Event) (bool, error) {
		if !IsContentActivity(validated.Event) {
			return false, nil
		}
		in.Scope = validated.Scope
		in.UserID = validated.UserID
		in.VisitorHash = validated.VisitorHash
		in.Properties = validated.Properties
		in.OccurredAt = validated.OccurredAt
		row, ok := FromBehaviorEvent(in, validated.OccurredAt)
		if !ok {
			return false, nil
		}
		w.Add(validated.Scope, row)
		return true, nil
	})
}

// WithReadingStateExtractor returns a behavior.HandlerOption that feeds
// signed-in content activity events on browser POST /events into rs for
// compact reading_state delta extraction.
func WithReadingStateExtractor(rs *ReadingStateExtractor) behavior.HandlerOption {
	if rs == nil {
		return nil
	}
	return behavior.WithEventRouter(func(_ context.Context, in behavior.EventInput, validated behavior.Event) (bool, error) {
		if validated.UserID == "" || !IsContentActivity(validated.Event) {
			return false, nil
		}
		uid, err := uuid.Parse(validated.UserID)
		if err != nil || uid == uuid.Nil {
			return false, nil
		}
		in.Scope = validated.Scope
		in.UserID = validated.UserID
		in.VisitorHash = validated.VisitorHash
		in.Properties = validated.Properties
		in.OccurredAt = validated.OccurredAt
		row, ok := FromBehaviorEvent(in, validated.OccurredAt)
		if !ok {
			return false, nil
		}
		rs.RecordSignedInRow(validated.Scope, uid, row)
		return false, nil
	})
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
