package profiles

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestValidateScopeAndUserID(t *testing.T) {
	got, err := ValidateScope("  tenant-a  ")
	if err != nil || got != "tenant-a" {
		t.Fatalf("ValidateScope = (%q, %v), want (tenant-a, nil)", got, err)
	}
	for _, bad := range []string{"", "   ", "a\x00b", string([]byte{0xff}), strings.Repeat("x", MaxScopeBytes+1)} {
		if _, err := ValidateScope(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateScope(%q): got %v, want ErrInvalid", bad, err)
		}
	}

	const uid = "4F0C2A1E-7D3B-4C5A-9E8F-1A2B3C4D5E6F"
	gotID, err := ValidateUserID(uid)
	if err != nil || gotID != strings.ToLower(uid) {
		t.Fatalf("ValidateUserID = (%q, %v)", gotID, err)
	}
	for _, bad := range []string{"", "not-a-uuid", "00000000-0000-0000-0000-000000000000"} {
		if _, err := ValidateUserID(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateUserID(%q): got %v, want ErrInvalid", bad, err)
		}
	}
}

func TestValidateTraits(t *testing.T) {
	// Safe traits pass, including innocent words containing sensitive substrings (e.g. campus_plan).
	in := map[string]any{
		"locale":            "ja",
		"campus_plan":       "pro_annual",
		"email_verified":    true,
		"favorite_category": "sci-fi",
		"nested": map[string]any{
			"tier":  2,
			"flags": []any{"beta", "dark_mode"},
		},
	}
	out, err := ValidateTraits(in)
	if err != nil {
		t.Fatalf("ValidateTraits valid input failed: %v", err)
	}
	// Mutating original nested map must not affect validated clone.
	in["nested"].(map[string]any)["tier"] = 999
	if out["nested"].(map[string]any)["tier"] != 2 {
		t.Fatalf("ValidateTraits did not deep-clone nested map")
	}

	// Nil / empty traits return nil without error.
	if empty, err := ValidateTraits(nil); err != nil || empty != nil {
		t.Fatalf("ValidateTraits(nil) = (%v, %v)", empty, err)
	}

	// PII and secret keys are rejected (top-level and nested, case/hyphen variants).
	for _, key := range []string{
		"email", "Email-Address", "phone_number", "IP-Address", "User Agent",
		"cf-connecting-ip", "password", "access_token", "credit_card", "ssn", "cvv",
		"discord_id", "discord-user-id", "Discord Handle", "discord_username",
	} {
		if _, err := ValidateTraits(map[string]any{key: "val"}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateTraits top-level %q: got %v, want ErrInvalid", key, err)
		}
		if _, err := ValidateTraits(map[string]any{"nested": map[string]any{key: "val"}}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateTraits nested %q: got %v, want ErrInvalid", key, err)
		}
	}

	// NUL bytes, invalid UTF-8, empty keys, and oversize payloads are rejected.
	if _, err := ValidateTraits(map[string]any{"": "v"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("empty key: got %v, want ErrInvalid", err)
	}
	if _, err := ValidateTraits(map[string]any{"k": "a\x00b"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("NUL value: got %v, want ErrInvalid", err)
	}
	if _, err := ValidateTraits(map[string]any{"big": strings.Repeat("a", MaxTraitsBytes)}); !errors.Is(err, ErrInvalid) {
		t.Errorf("oversize traits: got %v, want ErrInvalid", err)
	}
}

func TestValidateBillingAndConsent(t *testing.T) {
	ts := time.Date(2026, 12, 8, 10, 0, 0, 123456789, time.FixedZone("EST", -5*3600))
	b, err := ValidateBilling(Billing{
		Status:    " active ",
		PlanKey:   " pro_monthly ",
		Active:    true,
		UpdatedAt: &ts,
	})
	if err != nil {
		t.Fatalf("ValidateBilling valid: %v", err)
	}
	if b.Status != "active" || b.PlanKey != "pro_monthly" || !b.Active || b.UpdatedAt.Location() != time.UTC {
		t.Fatalf("unexpected normalized billing: %+v", b)
	}
	zero := time.Time{}
	if _, err := ValidateBilling(Billing{UpdatedAt: &zero}); !errors.Is(err, ErrInvalid) {
		t.Errorf("zero UpdatedAt: got %v, want ErrInvalid", err)
	}
	if _, err := ValidateBilling(Billing{Status: strings.Repeat("s", MaxBillingStatusBytes+1)}); !errors.Is(err, ErrInvalid) {
		t.Errorf("oversize status: got %v, want ErrInvalid", err)
	}

	c, err := ValidateConsent(Consent{
		EmailMarketing:    true,
		ProactiveOutreach: true,
		Topics: map[string]bool{
			"new_releases": true,
			"billing.tips": false,
		},
	})
	if err != nil {
		t.Fatalf("ValidateConsent valid: %v", err)
	}
	if !c.Topics["new_releases"] || c.Topics["billing.tips"] {
		t.Fatalf("unexpected consent topics: %+v", c.Topics)
	}
	for _, bad := range []string{"", "UPPER", "1starts_digit", "has space", "bad/slash"} {
		if _, err := ValidateConsent(Consent{Topics: map[string]bool{bad: true}}); !errors.Is(err, ErrInvalid) {
			t.Errorf("bad topic %q: got %v, want ErrInvalid", bad, err)
		}
	}
}

func TestCanSendProactive(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	erasedAt := now.Add(-time.Hour)
	recentSend := now.Add(-2 * time.Hour)
	oldSend := now.Add(-48 * time.Hour)

	base := Profile{
		Scope:  "site",
		UserID: "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f",
		Consent: Consent{
			ProactiveOutreach: true,
			Topics:            map[string]bool{"recommendations": true, "winback": false},
		},
		LastProactiveAt:   &oldSend,
		ProactiveCount30d: 2,
	}

	// 1. Happy path with matching topic, past cooldown, under 30d cap.
	if ok, reason := CanSendProactive(base, "recommendations", now, 24*time.Hour, 4); !ok || reason != "" {
		t.Fatalf("happy path: got (%v, %q), want (true, \"\")", ok, reason)
	}

	// 2. Empty topic requires only ProactiveOutreach.
	if ok, reason := CanSendProactive(base, "", now, 24*time.Hour, 4); !ok || reason != "" {
		t.Fatalf("empty topic: got (%v, %q), want (true, \"\")", ok, reason)
	}

	// 3. Erased profile blocked first.
	erased := base
	erased.ErasedAt = &erasedAt
	if ok, reason := CanSendProactive(erased, "recommendations", now, 24*time.Hour, 4); ok || reason != ReasonErased {
		t.Fatalf("erased: got (%v, %q), want (false, %q)", ok, reason, ReasonErased)
	}

	// 4. Not opted in to proactive outreach.
	notOpted := base
	notOpted.Consent.ProactiveOutreach = false
	if ok, reason := CanSendProactive(notOpted, "recommendations", now, 24*time.Hour, 4); ok || reason != ReasonNotOptedIn {
		t.Fatalf("not opted in: got (%v, %q), want (false, %q)", ok, reason, ReasonNotOptedIn)
	}

	// 5. Topic explicitly opted out or missing (strict opt-in).
	if ok, reason := CanSendProactive(base, "winback", now, 24*time.Hour, 4); ok || reason != ReasonTopicNotConsented {
		t.Fatalf("topic false: got (%v, %q), want (false, %q)", ok, reason, ReasonTopicNotConsented)
	}
	if ok, reason := CanSendProactive(base, "unlisted_topic", now, 24*time.Hour, 4); ok || reason != ReasonTopicNotConsented {
		t.Fatalf("topic missing: got (%v, %q), want (false, %q)", ok, reason, ReasonTopicNotConsented)
	}

	// 6. Cooldown active.
	cooling := base
	cooling.LastProactiveAt = &recentSend
	if ok, reason := CanSendProactive(cooling, "recommendations", now, 24*time.Hour, 4); ok || reason != ReasonCooldownActive {
		t.Fatalf("cooldown active: got (%v, %q), want (false, %q)", ok, reason, ReasonCooldownActive)
	}
	// Exact cooldown boundary is allowed.
	exactBoundary := now.Add(-24 * time.Hour)
	cooling.LastProactiveAt = &exactBoundary
	if ok, reason := CanSendProactive(cooling, "recommendations", now, 24*time.Hour, 4); !ok || reason != "" {
		t.Fatalf("exact cooldown boundary: got (%v, %q), want (true, \"\")", ok, reason)
	}

	// 7. 30-day cap reached.
	capped := base
	capped.ProactiveCount30d = 4
	if ok, reason := CanSendProactive(capped, "recommendations", now, 24*time.Hour, 4); ok || reason != ReasonMonthlyCapReached {
		t.Fatalf("monthly cap: got (%v, %q), want (false, %q)", ok, reason, ReasonMonthlyCapReached)
	}
}

func TestValidateTimezone(t *testing.T) {
	for _, tc := range []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"UTC", "UTC"},
		{"  America/New_York  ", "America/New_York"},
		{"Asia/Tokyo", "Asia/Tokyo"},
		{"Europe/London", "Europe/London"},
	} {
		got, err := ValidateTimezone(tc.in)
		if err != nil || got != tc.want {
			t.Errorf("ValidateTimezone(%q) = (%q, %v), want (%q, nil)", tc.in, got, err, tc.want)
		}
	}

	for _, bad := range []string{
		"Local",
		"local",
		"LOCAL",
		"Mars/Olympus_Mons",
		"America/New_York\x00",
		strings.Repeat("A", MaxTimezoneBytes+1),
		string([]byte{0xff}),
	} {
		if _, err := ValidateTimezone(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateTimezone(%q): got %v, want ErrInvalid", bad, err)
		}
	}
}

func TestValidateConsentMetadata(t *testing.T) {
	ts := time.Date(2026, 12, 9, 14, 0, 0, 999999999, time.FixedZone("EST", -5*3600))
	c, err := ValidateConsent(Consent{
		EmailMarketing: true,
		DiscordDM:      true,
		ConsentedAt:    &ts,
		ConsentSource:  "  signup_form  ",
	})
	if err != nil {
		t.Fatalf("ValidateConsent valid: %v", err)
	}
	if !c.DiscordDM || c.ConsentSource != "signup_form" || c.ConsentedAt == nil || c.ConsentedAt.Location() != time.UTC {
		t.Fatalf("unexpected consent: %+v", c)
	}

	zero := time.Time{}
	if _, err := ValidateConsent(Consent{ConsentedAt: &zero}); !errors.Is(err, ErrInvalid) {
		t.Errorf("zero ConsentedAt: got %v, want ErrInvalid", err)
	}
	if _, err := ValidateConsent(Consent{ConsentSource: strings.Repeat("x", MaxConsentSourceBytes+1)}); !errors.Is(err, ErrInvalid) {
		t.Errorf("oversize ConsentSource: got %v, want ErrInvalid", err)
	}
	if _, err := ValidateConsent(Consent{ConsentSource: "bad\x00source"}); !errors.Is(err, ErrInvalid) {
		t.Errorf("NUL ConsentSource: got %v, want ErrInvalid", err)
	}
}

func TestCanSendChannel(t *testing.T) {
	now := time.Date(2026, 12, 9, 12, 0, 0, 0, time.UTC)
	oldSend := now.Add(-48 * time.Hour)

	base := Profile{
		Scope:  "site",
		UserID: "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f",
		Consent: Consent{
			EmailMarketing:    true,
			SMSMarketing:      false,
			DiscordDM:         true,
			ProactiveOutreach: true,
			Topics:            map[string]bool{"drops": true},
		},
		LastProactiveAt:   &oldSend,
		ProactiveCount30d: 1,
	}

	if ok, reason := CanSendChannel(base, "email", "drops", now, 24*time.Hour, 4); !ok || reason != "" {
		t.Fatalf("email opted-in: got (%v, %q), want (true, \"\")", ok, reason)
	}
	if ok, reason := CanSendChannel(base, "discord_dm", "drops", now, 24*time.Hour, 4); !ok || reason != "" {
		t.Fatalf("discord_dm opted-in: got (%v, %q), want (true, \"\")", ok, reason)
	}
	if ok, reason := CanSendChannel(base, "sms", "drops", now, 24*time.Hour, 4); ok || reason != ReasonChannelNotOptedIn {
		t.Fatalf("sms opted-out: got (%v, %q), want (false, %q)", ok, reason, ReasonChannelNotOptedIn)
	}
	if ok, reason := CanSendChannel(base, "web_push", "drops", now, 24*time.Hour, 4); ok || reason != ReasonUnsupportedChannel {
		t.Fatalf("unsupported channel: got (%v, %q), want (false, %q)", ok, reason, ReasonUnsupportedChannel)
	}

	noDiscord := base
	noDiscord.Consent.DiscordDM = false
	if ok, reason := CanSendChannel(noDiscord, "discord_dm", "drops", now, 24*time.Hour, 4); ok || reason != ReasonChannelNotOptedIn {
		t.Fatalf("discord_dm opted-out: got (%v, %q), want (false, %q)", ok, reason, ReasonChannelNotOptedIn)
	}

	// Base proactive guardrails still apply before channel opt-in.
	noProactive := base
	noProactive.Consent.ProactiveOutreach = false
	if ok, reason := CanSendChannel(noProactive, "discord_dm", "drops", now, 24*time.Hour, 4); ok || reason != ReasonNotOptedIn {
		t.Fatalf("proactive off: got (%v, %q), want (false, %q)", ok, reason, ReasonNotOptedIn)
	}
}
