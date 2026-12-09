package profiles

import (
	"fmt"
	"regexp"
	"strings"
	"unicode/utf8"
)

// Bounds and defaults enforced on paginated cohort/segment queries.
const (
	DefaultSegmentLimit      = 100
	MaxSegmentLimit          = 1000
	MaxSegmentStatuses       = 20
	MaxSegmentPlanKeys       = 50
	MaxSegmentCursorBytes    = 1024
	MaxSegmentWindowSeconds  = 365 * 24 * 3600
	MaxSegmentEventMinCount  = 100000
)

var segmentEventKindRe = regexp.MustCompile(`^[a-z][a-z0-9_.]{1,63}$`)

// SegmentEventFilter requires (HasEvent) or excludes (NotEvent) profiles based
// on behavioral events recorded in behavior_events.
type SegmentEventFilter struct {
	Event         string `json:"event"`
	WithinSeconds int64  `json:"within_seconds,omitempty"`
	MinCount      int    `json:"min_count,omitempty"`
}

// SegmentQuery filters non-erased customer profiles within a single scope and
// returns keyset-paginated results ordered by user_id::text ASC.
type SegmentQuery struct {
	BillingActive               *bool               `json:"billing_active,omitempty"`
	BillingStatus               []string            `json:"billing_status,omitempty"`
	BillingPlanKeys             []string            `json:"billing_plan_keys,omitempty"`
	TraitsEquals                map[string]any      `json:"traits_equals,omitempty"`
	ConsentChannel              string              `json:"consent_channel,omitempty"`
	ConsentTopic                string              `json:"consent_topic,omitempty"`
	ExcludeSuppressed           bool                `json:"exclude_suppressed,omitempty"`
	MinProactiveCooldownSeconds int                 `json:"min_proactive_cooldown_seconds,omitempty"`
	MaxProactive30d             *int                `json:"max_proactive_30d,omitempty"`
	HasEvent                    *SegmentEventFilter `json:"has_event,omitempty"`
	NotEvent                    *SegmentEventFilter `json:"not_event,omitempty"`
	Limit                       int                 `json:"limit,omitempty"`
	Cursor                      string              `json:"cursor,omitempty"`
}

// SegmentPage is one keyset-paginated page of matching customer profiles.
type SegmentPage struct {
	Items      []Profile `json:"items"`
	NextCursor string    `json:"next_cursor,omitempty"`
	HasMore    bool      `json:"has_more"`
}

// ValidateSegmentEventFilter validates and normalizes a SegmentEventFilter.
func ValidateSegmentEventFilter(f SegmentEventFilter) (SegmentEventFilter, error) {
	ev := strings.TrimSpace(f.Event)
	if !segmentEventKindRe.MatchString(ev) {
		return SegmentEventFilter{}, fmt.Errorf("%w: invalid event kind %q", ErrInvalid, f.Event)
	}
	if f.WithinSeconds < 0 || f.WithinSeconds > MaxSegmentWindowSeconds {
		return SegmentEventFilter{}, fmt.Errorf("%w: within_seconds must be 0-%d", ErrInvalid, MaxSegmentWindowSeconds)
	}
	minCount := f.MinCount
	if minCount == 0 {
		minCount = 1
	}
	if minCount < 1 || minCount > MaxSegmentEventMinCount {
		return SegmentEventFilter{}, fmt.Errorf("%w: min_count must be 1-%d", ErrInvalid, MaxSegmentEventMinCount)
	}
	return SegmentEventFilter{
		Event:         ev,
		WithinSeconds: f.WithinSeconds,
		MinCount:      minCount,
	}, nil
}

// ValidateSegmentQuery validates and normalizes a SegmentQuery, applying
// default Limit (100) and enforcing all bounds.
func ValidateSegmentQuery(q SegmentQuery) (SegmentQuery, error) {
	out := SegmentQuery{
		ExcludeSuppressed:           q.ExcludeSuppressed,
		MinProactiveCooldownSeconds: q.MinProactiveCooldownSeconds,
	}
	if q.BillingActive != nil {
		v := *q.BillingActive
		out.BillingActive = &v
	}
	if len(q.BillingStatus) > MaxSegmentStatuses {
		return SegmentQuery{}, fmt.Errorf("%w: billing_status exceeds %d entries", ErrInvalid, MaxSegmentStatuses)
	}
	if len(q.BillingStatus) > 0 {
		statuses := make([]string, 0, len(q.BillingStatus))
		seen := make(map[string]struct{}, len(q.BillingStatus))
		for _, raw := range q.BillingStatus {
			s := strings.TrimSpace(raw)
			if s == "" || len(s) > MaxBillingStatusBytes || !utf8.ValidString(s) || strings.ContainsRune(s, 0) {
				return SegmentQuery{}, fmt.Errorf("%w: invalid billing_status %q", ErrInvalid, raw)
			}
			if _, dup := seen[s]; dup {
				continue
			}
			seen[s] = struct{}{}
			statuses = append(statuses, s)
		}
		out.BillingStatus = statuses
	}
	if len(q.BillingPlanKeys) > MaxSegmentPlanKeys {
		return SegmentQuery{}, fmt.Errorf("%w: billing_plan_keys exceeds %d entries", ErrInvalid, MaxSegmentPlanKeys)
	}
	if len(q.BillingPlanKeys) > 0 {
		keys := make([]string, 0, len(q.BillingPlanKeys))
		seen := make(map[string]struct{}, len(q.BillingPlanKeys))
		for _, raw := range q.BillingPlanKeys {
			k := strings.TrimSpace(raw)
			if k == "" || len(k) > MaxPlanKeyBytes || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
				return SegmentQuery{}, fmt.Errorf("%w: invalid billing_plan_key %q", ErrInvalid, raw)
			}
			if _, dup := seen[k]; dup {
				continue
			}
			seen[k] = struct{}{}
			keys = append(keys, k)
		}
		out.BillingPlanKeys = keys
	}
	if len(q.TraitsEquals) > 0 {
		cleanTraits, err := ValidateTraits(q.TraitsEquals)
		if err != nil {
			return SegmentQuery{}, err
		}
		out.TraitsEquals = cleanTraits
	}
	ch := strings.ToLower(strings.TrimSpace(q.ConsentChannel))
	if ch != "" {
		switch ch {
		case "email", "sms", "discord_dm", "proactive":
			out.ConsentChannel = ch
		default:
			return SegmentQuery{}, fmt.Errorf("%w: consent_channel must be email, sms, discord_dm, or proactive", ErrInvalid)
		}
	}
	if topic := strings.TrimSpace(q.ConsentTopic); topic != "" {
		vt, err := ValidateTopicKey(topic)
		if err != nil {
			return SegmentQuery{}, err
		}
		out.ConsentTopic = vt
	}
	if q.MinProactiveCooldownSeconds < 0 || q.MinProactiveCooldownSeconds > MaxSegmentWindowSeconds {
		return SegmentQuery{}, fmt.Errorf("%w: min_proactive_cooldown_seconds must be 0-%d", ErrInvalid, MaxSegmentWindowSeconds)
	}
	if q.MaxProactive30d != nil {
		if *q.MaxProactive30d < 0 {
			return SegmentQuery{}, fmt.Errorf("%w: max_proactive_30d must be >= 0", ErrInvalid)
		}
		v := *q.MaxProactive30d
		out.MaxProactive30d = &v
	}
	if q.HasEvent != nil {
		f, err := ValidateSegmentEventFilter(*q.HasEvent)
		if err != nil {
			return SegmentQuery{}, fmt.Errorf("has_event: %w", err)
		}
		out.HasEvent = &f
	}
	if q.NotEvent != nil {
		f, err := ValidateSegmentEventFilter(*q.NotEvent)
		if err != nil {
			return SegmentQuery{}, fmt.Errorf("not_event: %w", err)
		}
		out.NotEvent = &f
	}
	limit := q.Limit
	if limit == 0 {
		limit = DefaultSegmentLimit
	}
	if limit < 1 || limit > MaxSegmentLimit {
		return SegmentQuery{}, fmt.Errorf("%w: limit must be 1-%d", ErrInvalid, MaxSegmentLimit)
	}
	out.Limit = limit
	cur := strings.TrimSpace(q.Cursor)
	if len(cur) > MaxSegmentCursorBytes || !utf8.ValidString(cur) || strings.ContainsRune(cur, 0) {
		return SegmentQuery{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
	}
	out.Cursor = cur
	return out, nil
}
