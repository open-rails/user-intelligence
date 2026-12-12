package activity

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/journey"
)

// VisitorLinkLister supplies anonymous-to-account visitor links for a scope
// (implemented by *behavior/postgres.Store) so ClickHouse unified event reads
// stitch anonymous pre-login activity to signed-in accounts.
type VisitorLinkLister interface {
	ListVisitorLinks(ctx context.Context, scope string, since time.Time) ([]Link, error)
}

// UserVisitorLinkLister supplies anonymous-to-account visitor links for a
// single signed-in user via an indexed (scope, user_id) lookup, avoiding full
// scope scans on single-actor hot paths.
type UserVisitorLinkLister interface {
	ListVisitorLinksByUser(ctx context.Context, scope, userID string) ([]Link, error)
}

// HasMatchingEventQuery checks whether a user (or any of Subjects) recorded at
// least one matching event at or after Since.
type HasMatchingEventQuery struct {
	Scope         string
	UserID        string
	Subjects      []uuid.UUID
	Events        []behavior.Kind
	SubjectSystem string
	SubjectType   string
	SubjectID     string
	Since         time.Time
}

// SubjectsMatchingEventQuery finds distinct stitched person UUIDs in Scope who
// recorded Event at least MinCount times at or after Since.
type SubjectsMatchingEventQuery struct {
	Scope    string
	Event    behavior.Kind
	Since    time.Time
	MinCount int
	Links    []Link
}

// ConversionsQuery loads deduplicated conversion events in Scope over
// [Since, Before) for outreach attribution.
type ConversionsQuery struct {
	Scope            string
	Since            time.Time
	Before           time.Time
	ConversionEvents []string
	Links            []Link
}

// ConversionRecord is one deduplicated conversion event returned by
// EventQueryStore.Conversions.
type ConversionRecord struct {
	UserID        string
	OccurredAt    time.Time
	Value         *float64
	ValueCurrency string
}

// EventQueryStore is the pure-Go read contract for unified behavioral, funnel,
// commerce, and custom events stored in ClickHouse activity (implemented by
// *activity/clickhouse.Store).
type EventQueryStore interface {
	ListEvents(ctx context.Context, scope string, opts behavior.ListEventsOptions, links []Link) (behavior.EventPage, error)
	HasMatchingEvent(ctx context.Context, q HasMatchingEventQuery) (bool, error)
	SubjectsMatchingEvent(ctx context.Context, q SubjectsMatchingEventQuery) ([]uuid.UUID, error)
	Conversions(ctx context.Context, q ConversionsQuery) ([]ConversionRecord, error)
	EvaluateFunnel(ctx context.Context, p journey.EvaluateFunnelParams, links []Link) (journey.EvaluatedFunnel, error)
	SearchAnalytics(ctx context.Context, scope string, opts behavior.SearchAnalyticsOptions) (behavior.SearchAnalyticsSummary, error)
	EventUsage(ctx context.Context, scope string, opts behavior.EventUsageOptions) (behavior.EventUsageSummary, error)
}

// EventMeta is the compact server-owned metadata envelope stored under the
// reserved "_meta" key inside ClickHouse activity.properties JSON when an
// event carries dimensions without dedicated top-level columns.
type EventMeta struct {
	Anon              bool   `json:"anon,omitempty"`
	SubjectSystem     string `json:"sub_sys,omitempty"`
	SubjectID         string `json:"sub_id,omitempty"`
	RequestID         string `json:"req_id,omitempty"`
	IdempotencyKey    string `json:"idem,omitempty"`
	ResultCount       *int   `json:"rc,omitempty"`
	SignedIn          bool   `json:"si,omitempty"`
	Country           string `json:"cc,omitempty"`
	DeviceClass       string `json:"dc,omitempty"`
	Path              string `json:"path,omitempty"`
	ProductKey        string `json:"pk,omitempty"`
	CheckoutSessionID string `json:"cs,omitempty"`
	UTMSource         string `json:"us,omitempty"`
	UTMMedium         string `json:"um,omitempty"`
	UTMCampaign       string `json:"uc,omitempty"`
	Referrer          string `json:"ref,omitempty"`
	Affiliate         string `json:"aff,omitempty"`
	HasValue          bool   `json:"has_val,omitempty"`
}

// IsEmpty reports whether m carries no metadata fields.
func (m EventMeta) IsEmpty() bool {
	return !m.Anon &&
		m.SubjectSystem == "" &&
		m.SubjectID == "" &&
		m.RequestID == "" &&
		m.IdempotencyKey == "" &&
		m.ResultCount == nil &&
		!m.SignedIn &&
		m.Country == "" &&
		m.DeviceClass == "" &&
		m.Path == "" &&
		m.ProductKey == "" &&
		m.CheckoutSessionID == "" &&
		m.UTMSource == "" &&
		m.UTMMedium == "" &&
		m.UTMCampaign == "" &&
		m.Referrer == "" &&
		m.Affiliate == "" &&
		!m.HasValue
}

// EncodeEventProperties encodes cleaned user properties plus an optional
// compact "_meta" object into a JSON string for ClickHouse activity.properties.
// Any caller-supplied "_meta" key in userProps is stripped so clients can never
// spoof server metadata. Returns "" when both userProps and meta are empty.
func EncodeEventProperties(userProps map[string]any, meta EventMeta) string {
	hasMeta := !meta.IsEmpty()
	if len(userProps) == 0 && !hasMeta {
		return ""
	}
	capHint := len(userProps)
	if hasMeta {
		capHint++
	}
	merged := make(map[string]any, capHint)
	for k, v := range userProps {
		if k == "_meta" {
			continue
		}
		merged[k] = v
	}
	if hasMeta {
		merged["_meta"] = meta
	}
	if len(merged) == 0 {
		return ""
	}
	raw, err := json.Marshal(merged)
	if err != nil {
		return ""
	}
	return string(raw)
}

// DecodeEventProperties splits ClickHouse activity.properties JSON back into
// caller-visible user properties (with "_meta" stripped) and EventMeta.
func DecodeEventProperties(raw string) (map[string]any, EventMeta) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, EventMeta{}
	}
	var top map[string]json.RawMessage
	if err := json.Unmarshal([]byte(raw), &top); err != nil || len(top) == 0 {
		return nil, EventMeta{}
	}
	var meta EventMeta
	if metaRaw, ok := top["_meta"]; ok {
		_ = json.Unmarshal(metaRaw, &meta)
		delete(top, "_meta")
	}
	if len(top) == 0 {
		return nil, meta
	}
	props := make(map[string]any, len(top))
	for k, v := range top {
		var decoded any
		if err := json.Unmarshal(v, &decoded); err == nil {
			props[k] = decoded
		}
	}
	if len(props) == 0 {
		return nil, meta
	}
	return props, meta
}
