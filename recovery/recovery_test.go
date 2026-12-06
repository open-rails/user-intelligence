package recovery

import (
	"context"
	"errors"
	"testing"

	"github.com/open-rails/helpers/message"
)

const testUser = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"

func TestIsRecoverableFailureAllowlist(t *testing.T) {
	allowed := [][2]string{
		{"customer", "insufficient_funds"},
		{"customer", "over_limit"},
		{"customer", "expired_card"},
		{"customer", "incorrect_cvc"},
		{"customer", "incorrect_zip"},
		{"customer", "authentication_required"},
		{"issuer", "do_not_honor"},
		{"issuer", "generic_decline"},
		{"issuer", "try_again_later"},
		{"issuer", "call_issuer"},
		{"processing", "processing_error"},
		{"processing", "issuer_unavailable"},
		{"processing", "communication_error"},
		// Case and whitespace normalization.
		{" Customer ", " INSUFFICIENT_FUNDS "},
		{"ISSUER", "Do_Not_Honor"},
	}
	for _, tc := range allowed {
		if !IsRecoverableFailure(tc[0], tc[1], false) {
			t.Errorf("IsRecoverableFailure(%q, %q, false) = false, want true", tc[0], tc[1])
		}
		// Suspected card-testing abuse MUST always be rejected even on allowlisted causes.
		if IsRecoverableFailure(tc[0], tc[1], true) {
			t.Errorf("IsRecoverableFailure(%q, %q, true) = true, want false", tc[0], tc[1])
		}
	}

	excluded := [][2]string{
		{"fraud", "fraudulent"},
		{"fraud", "stolen_card"},
		{"fraud", "lost_card"},
		{"fraud", "insufficient_funds"}, // fraud cause always excluded even with allowlisted reason name
		{"merchant", "invalid_account"},
		{"merchant", "configuration_error"},
		{"merchant", "processing_error"}, // merchant cause always excluded
		{"customer", "do_not_honor"},     // mismatched cause/reason
		{"customer", "stolen_card"},
		{"issuer", "fraudulent"},
		{"unknown", "generic_decline"},
		{"", "insufficient_funds"},
		{"customer", ""},
		{"", ""},
	}
	for _, tc := range excluded {
		if IsRecoverableFailure(tc[0], tc[1], false) {
			t.Errorf("IsRecoverableFailure(%q, %q, false) = true, want false", tc[0], tc[1])
		}
	}
}

func TestValidateConsentInputSMSDisclosureEnforcement(t *testing.T) {
	// SMS opt-in without DisclosureVersion MUST fail with ErrSMSDisclosureRequired and ErrInvalid.
	_, err := ValidateConsentInput(ConsentInput{
		Scope:   "site-a",
		UserID:  testUser,
		Channel: ConsentSMS,
		OptedIn: true,
		Source:  "checkout",
	})
	if !errors.Is(err, ErrSMSDisclosureRequired) || !errors.Is(err, ErrInvalid) {
		t.Fatalf("sms opt-in without disclosure error = %v, want ErrSMSDisclosureRequired + ErrInvalid", err)
	}

	// Whitespace-only DisclosureVersion also fails.
	_, err = ValidateConsentInput(ConsentInput{
		Scope:             "site-a",
		UserID:            testUser,
		Channel:           ConsentSMS,
		OptedIn:           true,
		DisclosureVersion: "   ",
	})
	if !errors.Is(err, ErrSMSDisclosureRequired) {
		t.Fatalf("sms opt-in with blank disclosure error = %v, want ErrSMSDisclosureRequired", err)
	}

	// SMS opt-in with non-empty DisclosureVersion succeeds.
	got, err := ValidateConsentInput(ConsentInput{
		Scope:             "site-a",
		UserID:            testUser,
		Channel:           ConsentSMS,
		OptedIn:           true,
		Source:            "checkout",
		DisclosureVersion: "tcpa-2026-v1",
	})
	if err != nil {
		t.Fatalf("sms opt-in with disclosure failed: %v", err)
	}
	if got.DisclosureVersion != "tcpa-2026-v1" || got.Channel != ConsentSMS || !got.OptedIn {
		t.Fatalf("unexpected consent: %+v", got)
	}

	// SMS opt-OUT without DisclosureVersion MUST always be allowed.
	out, err := ValidateConsentInput(ConsentInput{
		Scope:   "site-a",
		UserID:  testUser,
		Channel: ConsentSMS,
		OptedIn: false,
		Source:  "stop_keyword",
	})
	if err != nil {
		t.Fatalf("sms opt-out failed: %v", err)
	}
	if out.OptedIn {
		t.Fatal("expected OptedIn=false")
	}

	// Email and Discord opt-in do not require DisclosureVersion.
	for _, ch := range []ConsentChannel{ConsentEmail, ConsentDiscord} {
		if _, err := ValidateConsentInput(ConsentInput{
			Scope:   "site-a",
			UserID:  testUser,
			Channel: ch,
			OptedIn: true,
		}); err != nil {
			t.Fatalf("%s opt-in failed: %v", ch, err)
		}
	}

	// Invalid consent channel (e.g. inbox) is rejected.
	if _, err := ValidateConsentInput(ConsentInput{
		Scope:   "site-a",
		UserID:  testUser,
		Channel: ConsentChannel("inbox"),
		OptedIn: true,
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("invalid consent channel error = %v, want ErrInvalid", err)
	}
}

func TestDefaultPolicySafetyDefaults(t *testing.T) {
	p := DefaultPolicy()
	if p.SMSEnabled {
		t.Fatal("SMSEnabled must be false by default")
	}
	if p.BrowseAbandonmentEnabled {
		t.Fatal("BrowseAbandonmentEnabled must be false by default")
	}
	if p.DefaultChannel != ChannelEmail {
		t.Fatalf("DefaultChannel = %q, want email", p.DefaultChannel)
	}
	if p.DiscordFallbackChannel != ChannelEmail {
		t.Fatalf("DiscordFallbackChannel = %q, want email", p.DiscordFallbackChannel)
	}
	if p.GlobalCapCount != 2 || p.GlobalCapWindow != DefaultGlobalCapWindow {
		t.Fatalf("global cap = %d / %v, want 2 / 30d", p.GlobalCapCount, p.GlobalCapWindow)
	}
	if p.VelocityShortLimit != 3 || p.VelocityLongLimit != 5 {
		t.Fatalf("velocity limits = %d / %d, want 3 / 5", p.VelocityShortLimit, p.VelocityLongLimit)
	}
	if p.AttributionWindow != DefaultAttributionWindow {
		t.Fatalf("AttributionWindow = %v, want 7d", p.AttributionWindow)
	}
	// DisableDiscordFallback clears fallback cleanly.
	p2 := (Policy{DisableDiscordFallback: true}).WithDefaults()
	if p2.DiscordFallbackChannel != "" {
		t.Fatalf("DisableDiscordFallback should clear DiscordFallbackChannel, got %q", p2.DiscordFallbackChannel)
	}
}

func TestValidateScheduleInputLivemodeDefaultFalse(t *testing.T) {
	in := ScheduleInput{
		Scope:     "site-a",
		UserID:    testUser,
		RuleKind:  RuleAbandonedCheckout,
		DedupeKey: "cs_test_1",
	}
	norm, err := ValidateScheduleInput(in, ChannelEmail)
	if err != nil {
		t.Fatalf("ValidateScheduleInput failed: %v", err)
	}
	if norm.Livemode {
		t.Fatal("Livemode must default to false (fail-closed test-mode guard)")
	}
	if norm.Channel != ChannelEmail {
		t.Fatalf("Channel = %q, want email", norm.Channel)
	}
}

func TestMultiDispatcherGuards(t *testing.T) {
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]message.Recipient, error) {
		return map[string]message.Recipient{
			testUser: {UserID: testUser, Email: "alice@example.com", Phone: "+15555550100"},
		}, nil
	})

	// SMS without dedicated MarketingSMSOutbox returns ErrNoChannelDispatcher.
	d := &MultiDispatcher{Contacts: contacts}
	err := d.Dispatch(t.Context(), Job{
		ID:                   "job-1",
		Scope:                "site-a",
		UserID:               testUser,
		RuleKind:             RuleAbandonedCheckout,
		Channel:              ChannelSMS,
		SMSDisclosureVersion: "tcpa-v1",
	})
	if !errors.Is(err, ErrNoChannelDispatcher) {
		t.Fatalf("sms without outbox error = %v, want ErrNoChannelDispatcher", err)
	}

	// Discord propagates ErrDiscordDMsClosed unmodified.
	d.Discord = DiscordSenderFunc(func(_ context.Context, msg DiscordMessage) error {
		if msg.JobID != "job-discord" || msg.LinkURL != "https://shop.example/resume" {
			t.Errorf("unexpected discord message: %+v", msg)
		}
		return ErrDiscordDMsClosed
	})
	err = d.Dispatch(t.Context(), Job{
		ID:       "job-discord",
		Scope:    "site-a",
		UserID:   testUser,
		RuleKind: RuleAbandonedCheckout,
		Channel:  ChannelDiscord,
		Payload:  map[string]any{"resume_url": "https://shop.example/resume"},
	})
	if !errors.Is(err, ErrDiscordDMsClosed) {
		t.Fatalf("discord error = %v, want ErrDiscordDMsClosed", err)
	}
}
