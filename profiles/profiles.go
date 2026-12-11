// Package profiles stores unified customer profiles: bounded non-PII traits,
// current billing snapshot, per-channel and per-topic opt-in consent, proactive
// outreach guardrails, and erasure tombstones.
package profiles

import (
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

// Bounds enforced on customer profiles and mutations.
const (
	MaxScopeBytes         = 512
	MaxTraitsBytes        = 8192
	MaxBillingStatusBytes = 64
	MaxPlanKeyBytes       = 128
	MaxTopicKeyBytes      = 64
	MaxConsentTopics      = 64
	MaxConsentSourceBytes = 128
	MaxTimezoneBytes      = 64
	MaxGetMany            = 1000

	// ProactiveWindow is the rolling lookback window for ProactiveCount30d.
	ProactiveWindow = 30 * 24 * time.Hour
)

var (
	// ErrInvalid indicates invalid profile, trait, billing, consent, or query input.
	ErrInvalid = errors.New("profiles: invalid input")
	// ErrNotFound indicates no profile row exists for the scope and user ID.
	ErrNotFound = errors.New("profiles: profile not found")
	// ErrErased indicates the profile was erased and rejects further writes.
	ErrErased = errors.New("profiles: profile has been erased")
)

// Billing holds a customer's current billing state snapshot.
type Billing struct {
	Status    string     `json:"status,omitempty"`
	PlanKey   string     `json:"plan_key,omitempty"`
	Active    bool       `json:"active"`
	UpdatedAt *time.Time `json:"updated_at,omitempty"`
}

// Consent holds per-channel and per-topic opt-in flags for a customer.
type Consent struct {
	EmailMarketing    bool            `json:"email_marketing"`
	SMSMarketing      bool            `json:"sms_marketing"`
	DiscordDM         bool            `json:"discord_dm"`
	ProactiveOutreach bool            `json:"proactive_outreach"`
	Topics            map[string]bool `json:"topics,omitempty"`
	ConsentedAt       *time.Time      `json:"consented_at,omitempty"`
	ConsentSource     string          `json:"consent_source,omitempty"`
}

// Profile is one customer's unified profile record within a tenant scope.
type Profile struct {
	Scope             string         `json:"scope"`
	UserID            string         `json:"user_id"`
	Traits            map[string]any `json:"traits,omitempty"`
	Billing           Billing        `json:"billing"`
	Consent           Consent        `json:"consent"`
	Timezone          string         `json:"timezone,omitempty"`
	MergedIntoUserID  string         `json:"merged_into_user_id,omitempty"`
	LastProactiveAt   *time.Time     `json:"last_proactive_at,omitempty"`
	ProactiveCount30d int            `json:"proactive_count_30d"`
	CreatedAt         time.Time      `json:"created_at"`
	UpdatedAt         time.Time      `json:"updated_at"`
	ErasedAt          *time.Time     `json:"erased_at,omitempty"`
}

// UpsertInput specifies optional profile sections to atomically upsert in one
// persistence round trip. Nil fields preserve existing stored values (or column
// defaults on insert).
type UpsertInput struct {
	Traits   map[string]any
	Billing  *Billing
	Consent  *Consent
	Timezone *string
}

// Guardrail refusal reasons returned by CanSendProactive and CanSendChannel.
const (
	ReasonErased             = "erased"
	ReasonNotOptedIn         = "not_opted_in"
	ReasonTopicNotConsented  = "topic_not_consented"
	ReasonCooldownActive     = "cooldown_active"
	ReasonMonthlyCapReached  = "monthly_cap_reached"
	ReasonChannelNotOptedIn  = "channel_not_opted_in"
	ReasonUnsupportedChannel = "unsupported_channel"
)

// CanSendProactive evaluates whether a proactive outreach message may be sent
// to p for topic at now under the given cooldown window and 30-day send cap.
//
// It checks, in order:
//  1. Profile is not erased (ErasedAt == nil).
//  2. Customer opted in to proactive outreach (Consent.ProactiveOutreach == true).
//  3. When topic is non-empty, Consent.Topics[topic] is true (strict opt-in).
//  4. When cooldown > 0 and LastProactiveAt != nil, at least cooldown has elapsed.
//  5. When max30d > 0, ProactiveCount30d is strictly below max30d.
//
// It returns (true, "") when allowed, or (false, reason) with a stable machine
// reason code when blocked.
func CanSendProactive(p Profile, topic string, now time.Time, cooldown time.Duration, max30d int) (bool, string) {
	if p.ErasedAt != nil {
		return false, ReasonErased
	}
	if !p.Consent.ProactiveOutreach {
		return false, ReasonNotOptedIn
	}
	if topic = strings.TrimSpace(topic); topic != "" {
		if !p.Consent.Topics[topic] {
			return false, ReasonTopicNotConsented
		}
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if cooldown > 0 && p.LastProactiveAt != nil {
		if now.Before(p.LastProactiveAt.Add(cooldown)) {
			return false, ReasonCooldownActive
		}
	}
	if max30d > 0 && p.ProactiveCount30d >= max30d {
		return false, ReasonMonthlyCapReached
	}
	return true, ""
}

// CanSendChannel evaluates CanSendProactive plus explicit per-channel opt-in:
// "email" requires Consent.EmailMarketing, "sms" requires Consent.SMSMarketing,
// and "discord_dm" requires Consent.DiscordDM.
func CanSendChannel(p Profile, channel, topic string, now time.Time, cooldown time.Duration, max30d int) (bool, string) {
	if ok, reason := CanSendProactive(p, topic, now, cooldown, max30d); !ok {
		return false, reason
	}
	switch strings.ToLower(strings.TrimSpace(channel)) {
	case "email":
		if !p.Consent.EmailMarketing {
			return false, ReasonChannelNotOptedIn
		}
	case "sms":
		if !p.Consent.SMSMarketing {
			return false, ReasonChannelNotOptedIn
		}
	case "discord_dm":
		if !p.Consent.DiscordDM {
			return false, ReasonChannelNotOptedIn
		}
	default:
		return false, ReasonUnsupportedChannel
	}
	return true, ""
}

// ValidateTimezone trims and validates an IANA timezone identifier (such as
// "America/New_York" or "UTC"). Empty input returns "", nil. "Local" is
// rejected because its meaning depends on the server host's environment.
func ValidateTimezone(tz string) (string, error) {
	tz = strings.TrimSpace(tz)
	if tz == "" {
		return "", nil
	}
	if len(tz) > MaxTimezoneBytes || !utf8.ValidString(tz) || strings.ContainsRune(tz, 0) {
		return "", fmt.Errorf("%w: timezone must be <= %d valid UTF-8 bytes", ErrInvalid, MaxTimezoneBytes)
	}
	if strings.EqualFold(tz, "local") {
		return "", fmt.Errorf("%w: timezone %q is not an explicit IANA timezone", ErrInvalid, tz)
	}
	if _, err := time.LoadLocation(tz); err != nil {
		return "", fmt.Errorf("%w: invalid IANA timezone %q", ErrInvalid, tz)
	}
	return tz, nil
}

var topicKeyRe = regexp.MustCompile(`^[a-z][a-z0-9_.-]{0,63}$`)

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

// ValidateTopicKey validates a consent topic key (1-64 bytes matching ^[a-z][a-z0-9_.-]{0,63}$).
func ValidateTopicKey(topic string) (string, error) {
	topic = strings.TrimSpace(topic)
	if len(topic) == 0 || len(topic) > MaxTopicKeyBytes || !topicKeyRe.MatchString(topic) {
		return "", fmt.Errorf("%w: invalid topic key %q", ErrInvalid, topic)
	}
	return topic, nil
}

var forbiddenTraitKeys = map[string]struct{}{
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
	"discord_id":       {},
	"discord_user_id":  {},
	"discord_handle":   {},
	"discord_username": {},
	"ssn":              {},
	"social_security":  {},
	"tax_id":           {},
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
}

func normalizeKey(k string) string {
	k = strings.ToLower(strings.TrimSpace(k))
	k = strings.ReplaceAll(k, "-", "_")
	k = strings.ReplaceAll(k, " ", "_")
	return k
}

func checkTraitMap(m map[string]any) error {
	for k, v := range m {
		if k == "" || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return fmt.Errorf("%w: trait key must be nonempty valid UTF-8 without NUL", ErrInvalid)
		}
		if _, forbidden := forbiddenTraitKeys[normalizeKey(k)]; forbidden {
			return fmt.Errorf("%w: traits must not include PII or secret field %q", ErrInvalid, k)
		}
		if err := checkTraitValue(v); err != nil {
			return err
		}
	}
	return nil
}

func checkTraitValue(v any) error {
	switch x := v.(type) {
	case string:
		if !utf8.ValidString(x) || strings.ContainsRune(x, 0) {
			return fmt.Errorf("%w: trait string contains invalid UTF-8 or NUL", ErrInvalid)
		}
	case map[string]any:
		return checkTraitMap(x)
	case []any:
		for _, elem := range x {
			if err := checkTraitValue(elem); err != nil {
				return err
			}
		}
	}
	return nil
}

func cloneAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = cloneAny(elem)
		}
		return out
	default:
		return v
	}
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAny(v)
	}
	return out
}

// ValidateTraits checks that traits contains no forbidden PII/secret keys, has
// valid UTF-8 without NUL bytes, is JSON-encodable within MaxTraitsBytes, and
// returns a deep copy.
func ValidateTraits(traits map[string]any) (map[string]any, error) {
	if len(traits) == 0 {
		return nil, nil
	}
	if err := checkTraitMap(traits); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(traits)
	if err != nil {
		return nil, fmt.Errorf("%w: traits must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxTraitsBytes {
		return nil, fmt.Errorf("%w: traits exceed %d bytes", ErrInvalid, MaxTraitsBytes)
	}
	if strings.ContainsRune(string(raw), 0) {
		return nil, fmt.Errorf("%w: traits must not contain NUL", ErrInvalid)
	}
	return cloneMap(traits), nil
}

// ValidateBilling checks and normalizes a Billing snapshot.
func ValidateBilling(b Billing) (Billing, error) {
	b.Status = strings.TrimSpace(b.Status)
	if len(b.Status) > MaxBillingStatusBytes || !utf8.ValidString(b.Status) || strings.ContainsRune(b.Status, 0) {
		return Billing{}, fmt.Errorf("%w: billing.status must be <= %d valid UTF-8 bytes", ErrInvalid, MaxBillingStatusBytes)
	}
	b.PlanKey = strings.TrimSpace(b.PlanKey)
	if len(b.PlanKey) > MaxPlanKeyBytes || !utf8.ValidString(b.PlanKey) || strings.ContainsRune(b.PlanKey, 0) {
		return Billing{}, fmt.Errorf("%w: billing.plan_key must be <= %d valid UTF-8 bytes", ErrInvalid, MaxPlanKeyBytes)
	}
	if b.UpdatedAt != nil {
		if b.UpdatedAt.IsZero() {
			return Billing{}, fmt.Errorf("%w: billing.updated_at must be nonzero when set", ErrInvalid)
		}
		ts := b.UpdatedAt.UTC().Truncate(time.Microsecond)
		b.UpdatedAt = &ts
	}
	return b, nil
}

// ValidateConsent checks Consent topic keys, source, timestamp, and bounds,
// returning a cloned copy.
func ValidateConsent(c Consent) (Consent, error) {
	c.ConsentSource = strings.TrimSpace(c.ConsentSource)
	if len(c.ConsentSource) > MaxConsentSourceBytes || !utf8.ValidString(c.ConsentSource) || strings.ContainsRune(c.ConsentSource, 0) {
		return Consent{}, fmt.Errorf("%w: consent_source must be <= %d valid UTF-8 bytes", ErrInvalid, MaxConsentSourceBytes)
	}
	if c.ConsentedAt != nil {
		if c.ConsentedAt.IsZero() {
			return Consent{}, fmt.Errorf("%w: consented_at must be nonzero when set", ErrInvalid)
		}
		ts := c.ConsentedAt.UTC().Truncate(time.Microsecond)
		c.ConsentedAt = &ts
	}
	if len(c.Topics) == 0 {
		c.Topics = nil
		return c, nil
	}
	if len(c.Topics) > MaxConsentTopics {
		return Consent{}, fmt.Errorf("%w: consent topics exceed %d entries", ErrInvalid, MaxConsentTopics)
	}
	topics := make(map[string]bool, len(c.Topics))
	for rawKey, val := range c.Topics {
		key, err := ValidateTopicKey(rawKey)
		if err != nil {
			return Consent{}, err
		}
		if _, exists := topics[key]; exists {
			return Consent{}, fmt.Errorf("%w: duplicate consent topic %q", ErrInvalid, key)
		}
		topics[key] = val
	}
	c.Topics = topics
	return c, nil
}
