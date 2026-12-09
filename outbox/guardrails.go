package outbox

import (
	"crypto/sha256"
	"encoding/binary"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/profiles"
)

// Guardrail actions, channels, and bounds.
const (
	// ChannelInbox delivers directly into the customer's in-app inbox via
	// Dispatch without using an external outbox transport.
	ChannelInbox = "inbox"

	QuietHoursActionHold      = "hold"
	QuietHoursActionAbort     = "abort"
	DefaultQuietHoursTimezone = "UTC"

	MaxHoldoutPercent      = 50.0
	MaxExperimentKeyBytes  = 128
	MaxGuardrailsJSONBytes = 4096
	MaxAbortIfEvents       = 20
	MaxFrequencyCapWindow  = 90 * 24 * time.Hour
)

// QuietHours holds or aborts non-transactional outreach during a recipient's
// local quiet window [StartHour, EndHour) in their IANA timezone.
type QuietHours struct {
	StartHour       int    `json:"start_hour"`
	EndHour         int    `json:"end_hour"`
	Action          string `json:"action,omitempty"`
	DefaultTimezone string `json:"default_timezone,omitempty"`
}

// FrequencyCap limits non-transactional deliveries to at most MaxSends within
// a rolling Window. Always bypassed for classification == "transactional".
type FrequencyCap struct {
	MaxSends int           `json:"max_sends"`
	Window   time.Duration `json:"window"`
}

// AbortIfEvent cancels a delivery if the recipient triggered any of Events
// (optionally scoped to a subject) in behavior_events at or after Since.
type AbortIfEvent struct {
	Events        []behavior.Kind `json:"events"`
	SubjectSystem string          `json:"subject_system,omitempty"`
	SubjectType   string          `json:"subject_type,omitempty"`
	SubjectID     string          `json:"subject_id,omitempty"`
	Since         time.Time       `json:"since"`
}

// HoldoutConfig deterministically assigns Percent (0..50) of deliverable users
// into a global or campaign holdout control group for ExperimentKey. Always
// bypassed for classification == "transactional".
type HoldoutConfig struct {
	ExperimentKey string  `json:"experiment_key"`
	Percent       float64 `json:"percent"`
}

// GuardrailPolicy is the JSONB policy persisted in outbox.guardrails and
// enforced both at dispatch time and send time.
type GuardrailPolicy struct {
	QuietHours        *QuietHours             `json:"quiet_hours,omitempty"`
	ChannelCaps       map[string]FrequencyCap `json:"channel_caps,omitempty"`
	GlobalCap         *FrequencyCap           `json:"global_cap,omitempty"`
	AbortIfEvent      *AbortIfEvent           `json:"abort_if_event,omitempty"`
	Holdout           *HoldoutConfig          `json:"holdout,omitempty"`
	Topic             string                  `json:"topic,omitempty"`
	ProactiveCooldown time.Duration           `json:"proactive_cooldown,omitempty"`
	MaxProactive30d   int                     `json:"max_proactive_30d,omitempty"`
}

// ValidateQuietHours validates and normalizes a QuietHours policy.
func ValidateQuietHours(qh QuietHours) (QuietHours, error) {
	if qh.StartHour < 0 || qh.StartHour > 23 {
		return QuietHours{}, fmt.Errorf("%w: quiet_hours.start_hour must be 0-23", ErrInvalid)
	}
	if qh.EndHour < 0 || qh.EndHour > 23 {
		return QuietHours{}, fmt.Errorf("%w: quiet_hours.end_hour must be 0-23", ErrInvalid)
	}
	if qh.StartHour == qh.EndHour {
		return QuietHours{}, fmt.Errorf("%w: quiet_hours start_hour and end_hour must differ", ErrInvalid)
	}
	action := strings.ToLower(strings.TrimSpace(qh.Action))
	if action == "" {
		action = QuietHoursActionHold
	}
	if action != QuietHoursActionHold && action != QuietHoursActionAbort {
		return QuietHours{}, fmt.Errorf("%w: quiet_hours.action must be hold or abort", ErrInvalid)
	}
	tz := strings.TrimSpace(qh.DefaultTimezone)
	if tz == "" {
		tz = DefaultQuietHoursTimezone
	} else {
		cleanTZ, err := profiles.ValidateTimezone(tz)
		if err != nil {
			return QuietHours{}, fmt.Errorf("%w: quiet_hours.default_timezone: %v", ErrInvalid, err)
		}
		tz = cleanTZ
	}
	return QuietHours{
		StartHour:       qh.StartHour,
		EndHour:         qh.EndHour,
		Action:          action,
		DefaultTimezone: tz,
	}, nil
}

// EvaluateQuietHours reports whether now falls inside [qh.StartHour, qh.EndHour)
// in the recipient's IANA timezone (falling back to qh.DefaultTimezone or UTC).
// When inQuiet is true, nextAllowed is the DST-safe UTC timestamp of the next
// local EndHour:00:00 wall-clock boundary strictly after now.
func EvaluateQuietHours(now time.Time, userTZ string, qh QuietHours) (inQuiet bool, nextAllowed time.Time) {
	if qh.StartHour < 0 || qh.StartHour > 23 || qh.EndHour < 0 || qh.EndHour > 23 || qh.StartHour == qh.EndHour {
		return false, time.Time{}
	}
	loc := resolveLocation(userTZ, qh.DefaultTimezone)
	local := now.In(loc)
	hour := local.Hour()

	if !inQuietHour(hour, qh.StartHour, qh.EndHour) {
		return false, time.Time{}
	}

	year, month, day := local.Date()
	if qh.StartHour > qh.EndHour && hour >= qh.StartHour {
		// Wrap-around window (e.g. 22..08) and currently in the evening portion:
		// next allowed wall-clock boundary is tomorrow at EndHour:00:00 local.
		day++
	}
	next := time.Date(year, month, day, qh.EndHour, 0, 0, 0, loc).UTC()
	for !next.After(now) || inQuietHour(next.In(loc).Hour(), qh.StartHour, qh.EndHour) {
		next = next.Add(time.Hour)
	}
	return true, next
}

func inQuietHour(hour, startHour, endHour int) bool {
	if startHour < endHour {
		return hour >= startHour && hour < endHour
	}
	return hour >= startHour || hour < endHour
}

func resolveLocation(userTZ, defaultTZ string) *time.Location {
	for _, raw := range []string{userTZ, defaultTZ} {
		clean, err := profiles.ValidateTimezone(raw)
		if err != nil || clean == "" {
			continue
		}
		if loc, err := time.LoadLocation(clean); err == nil {
			return loc
		}
	}
	return time.UTC
}

// ValidateFrequencyCap checks FrequencyCap bounds.
func ValidateFrequencyCap(fc FrequencyCap) (FrequencyCap, error) {
	if fc.MaxSends < 1 {
		return FrequencyCap{}, fmt.Errorf("%w: frequency_cap.max_sends must be >= 1", ErrInvalid)
	}
	if fc.Window <= 0 || fc.Window > MaxFrequencyCapWindow {
		return FrequencyCap{}, fmt.Errorf("%w: frequency_cap.window must be between 1ns and 90d", ErrInvalid)
	}
	return fc, nil
}

// ValidateAbortIfEvent validates and normalizes an AbortIfEvent rule.
func ValidateAbortIfEvent(a AbortIfEvent, defaultSince time.Time) (AbortIfEvent, error) {
	if len(a.Events) == 0 || len(a.Events) > MaxAbortIfEvents {
		return AbortIfEvent{}, fmt.Errorf("%w: abort_if_event.events must contain 1-%d entries", ErrInvalid, MaxAbortIfEvents)
	}
	cleanEvents := make([]behavior.Kind, 0, len(a.Events))
	seen := make(map[behavior.Kind]struct{}, len(a.Events))
	for _, raw := range a.Events {
		k, err := behavior.ValidateKind(raw)
		if err != nil {
			return AbortIfEvent{}, fmt.Errorf("%w: abort_if_event: %v", ErrInvalid, err)
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		cleanEvents = append(cleanEvents, k)
	}
	sys := strings.TrimSpace(a.SubjectSystem)
	if sys != "" && !behavior.ValidKey(sys) {
		return AbortIfEvent{}, fmt.Errorf("%w: abort_if_event.subject_system %q is invalid", ErrInvalid, a.SubjectSystem)
	}
	typ := strings.TrimSpace(a.SubjectType)
	if typ != "" && !behavior.ValidKey(typ) {
		return AbortIfEvent{}, fmt.Errorf("%w: abort_if_event.subject_type %q is invalid", ErrInvalid, a.SubjectType)
	}
	id := strings.TrimSpace(a.SubjectID)
	if id != "" && (len(id) > behavior.MaxSubjectIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0)) {
		return AbortIfEvent{}, fmt.Errorf("%w: abort_if_event.subject_id is invalid", ErrInvalid)
	}
	since := a.Since.UTC()
	if since.IsZero() {
		since = defaultSince.UTC()
	}
	return AbortIfEvent{
		Events:        cleanEvents,
		SubjectSystem: sys,
		SubjectType:   typ,
		SubjectID:     id,
		Since:         since.Truncate(time.Microsecond),
	}, nil
}

// ValidateHoldoutConfig validates a HoldoutConfig.
func ValidateHoldoutConfig(h HoldoutConfig) (HoldoutConfig, error) {
	key, err := validateExperimentKey(h.ExperimentKey)
	if err != nil {
		return HoldoutConfig{}, err
	}
	if key == "" {
		return HoldoutConfig{}, fmt.Errorf("%w: holdout.experiment_key is required", ErrInvalid)
	}
	if math.IsNaN(h.Percent) || math.IsInf(h.Percent, 0) || h.Percent < 0 || h.Percent > MaxHoldoutPercent {
		return HoldoutConfig{}, fmt.Errorf("%w: holdout.percent must be 0-%.0f", ErrInvalid, MaxHoldoutPercent)
	}
	return HoldoutConfig{
		ExperimentKey: key,
		Percent:       h.Percent,
	}, nil
}

func validateExperimentKey(raw string) (string, error) {
	key := strings.TrimSpace(raw)
	if key == "" {
		return "", nil
	}
	if len(key) > MaxExperimentKeyBytes || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return "", fmt.Errorf("%w: experiment_key must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxExperimentKeyBytes)
	}
	return key, nil
}

// InHoldout deterministically assigns canonicalUserID to the holdout group for
// (scope, experimentKey) with probability percent/100 using:
//
//	uint64(sha256(scope + ":" + experimentKey + ":" + canonicalUserID)[:8]) % 10000 < uint64(round(percent*100))
func InHoldout(scope, experimentKey, userID string, percent float64) bool {
	if math.IsNaN(percent) || math.IsInf(percent, 0) || percent <= 0 {
		return false
	}
	scope = strings.TrimSpace(scope)
	experimentKey = strings.TrimSpace(experimentKey)
	uid := canonicalUserID(userID)
	if scope == "" || experimentKey == "" || uid == "" {
		return false
	}
	if percent >= 100 {
		return true
	}
	threshold := uint64(math.Round(percent * 100))
	if threshold == 0 {
		return false
	}
	sum := sha256.Sum256([]byte(scope + ":" + experimentKey + ":" + uid))
	bucket := binary.BigEndian.Uint64(sum[:8]) % 10000
	return bucket < threshold
}

// ValidateGuardrailPolicy validates and normalizes a GuardrailPolicy and
// verifies its JSON representation fits within MaxGuardrailsJSONBytes (4 KiB).
func ValidateGuardrailPolicy(p *GuardrailPolicy, now time.Time) (*GuardrailPolicy, []byte, error) {
	if p == nil {
		return nil, nil, nil
	}
	out := &GuardrailPolicy{
		ProactiveCooldown: p.ProactiveCooldown,
		MaxProactive30d:   p.MaxProactive30d,
	}
	if out.ProactiveCooldown < 0 {
		return nil, nil, fmt.Errorf("%w: proactive_cooldown must be >= 0", ErrInvalid)
	}
	if out.MaxProactive30d < 0 {
		return nil, nil, fmt.Errorf("%w: max_proactive_30d must be >= 0", ErrInvalid)
	}
	if p.QuietHours != nil {
		qh, err := ValidateQuietHours(*p.QuietHours)
		if err != nil {
			return nil, nil, err
		}
		out.QuietHours = &qh
	}
	if len(p.ChannelCaps) > 0 {
		caps := make(map[string]FrequencyCap, len(p.ChannelCaps))
		for rawCh, fc := range p.ChannelCaps {
			ch := strings.ToLower(strings.TrimSpace(rawCh))
			if !ValidChannel(ch) && ch != ChannelInbox {
				return nil, nil, fmt.Errorf("%w: invalid frequency cap channel %q", ErrInvalid, rawCh)
			}
			vfc, err := ValidateFrequencyCap(fc)
			if err != nil {
				return nil, nil, err
			}
			caps[ch] = vfc
		}
		out.ChannelCaps = caps
	}
	if p.GlobalCap != nil {
		gc, err := ValidateFrequencyCap(*p.GlobalCap)
		if err != nil {
			return nil, nil, err
		}
		out.GlobalCap = &gc
	}
	if p.AbortIfEvent != nil {
		ae, err := ValidateAbortIfEvent(*p.AbortIfEvent, now)
		if err != nil {
			return nil, nil, err
		}
		out.AbortIfEvent = &ae
	}
	if p.Holdout != nil {
		h, err := ValidateHoldoutConfig(*p.Holdout)
		if err != nil {
			return nil, nil, err
		}
		out.Holdout = &h
	}
	if topic := strings.TrimSpace(p.Topic); topic != "" {
		vt, err := profiles.ValidateTopicKey(topic)
		if err != nil {
			return nil, nil, fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		out.Topic = vt
	}

	raw, err := json.Marshal(out)
	if err != nil {
		return nil, nil, fmt.Errorf("%w: marshal guardrails: %w", ErrInvalid, err)
	}
	if len(raw) > MaxGuardrailsJSONBytes {
		return nil, nil, fmt.Errorf("%w: guardrails JSON exceeds %d bytes", ErrInvalid, MaxGuardrailsJSONBytes)
	}
	if string(raw) == "{}" {
		return out, nil, nil
	}
	return out, raw, nil
}
