package behavior

import (
	"bytes"
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func TestValidateKinds(t *testing.T) {
	standard := []Kind{
		KindContentViewed,
		KindContentProgress,
		KindContentCompleted,
		KindContentFavorited,
		KindContentReacted,
		KindSearchPerformed,
		KindContentReported,
		KindPageViewed,
		KindCTAClicked,
		KindCheckoutStarted,
		KindCheckoutCompleted,
		"contentkit.chapter_read",
		"ab",
	}
	for _, k := range standard {
		if got, err := ValidateKind(k); err != nil || got != k {
			t.Errorf("ValidateKind(%q) = (%q, %v), want valid", k, got, err)
		}
	}

	invalid := []Kind{
		"",
		"a", // min 2 chars
		"Upper_Case",
		"1starts_digit",
		"has-hyphen",
		"has space",
		"slash/kind",
		Kind(strings.Repeat("a", 65)),
	}
	for _, k := range invalid {
		if _, err := ValidateKind(k); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateKind(%q): got %v, want ErrInvalid", k, err)
		}
	}
}

func TestValidateVisitorTokenAndHash(t *testing.T) {
	good := "vis_9f8e7d6c5b4a3210fedcba9876543210"
	tok, err := ValidateVisitorToken(good)
	if err != nil || tok != good {
		t.Fatalf("ValidateVisitorToken valid: (%q, %v)", tok, err)
	}
	h1 := HashVisitor("tenant-a", good)
	h2 := HashVisitor("tenant-b", good)
	if len(h1) != VisitorHashBytes {
		t.Fatalf("HashVisitor length = %d, want %d", len(h1), VisitorHashBytes)
	}
	if bytes.Equal(h1, h2) {
		t.Fatal("HashVisitor must be scope-salted")
	}

	// Short (<16), whitespace, control chars, NUL, oversize (>256), invalid UTF-8 rejected.
	badTokens := []string{
		"",
		"short-15-bytes!",
		" " + good,
		good + " ",
		"visitor_token with_space",
		"visitor_token\twith_tab",
		"visitor_token\nwith_nl",
		"visitor_token\x00with_nul",
		"visitor_token\x7fwith_del",
		strings.Repeat("a", MaxVisitorTokenBytes+1),
		"visitor_token_" + string([]byte{0xff, 0xfe}),
	}
	for _, bad := range badTokens {
		if _, err := ValidateVisitorToken(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateVisitorToken(%q): got %v, want ErrInvalid", bad, err)
		}
	}
}

func TestStripPIIPropertiesAndValidate(t *testing.T) {
	in := map[string]any{
		"tag":           "manga",
		"campus_plan":   "student_pro",
		"email":         "alice@example.com",
		"IP-Address":    "203.0.113.10",
		"User Agent":    "Mozilla/5.0",
		"visitor_id":    "raw-token-should-strip",
		"access_token":  "secret-jwt",
		"phone_number":  "+15551234567",
		"credit_card":   "4242-4242",
		"duration_secs": 42,
		"nested": map[string]any{
			"safe":             "ok",
			"client_ip":        "10.0.0.1",
			"cf-connecting-ip": "1.2.3.4",
		},
		"items": []any{
			map[string]any{"position": 1, "email_address": "drop@example.com"},
		},
	}

	out, err := ValidateProperties(in)
	if err != nil {
		t.Fatalf("ValidateProperties failed: %v", err)
	}
	if out["tag"] != "manga" || out["campus_plan"] != "student_pro" || out["duration_secs"] != 42 {
		t.Fatalf("safe properties lost: %+v", out)
	}
	for _, stripped := range []string{"email", "IP-Address", "User Agent", "visitor_id", "access_token", "phone_number", "credit_card"} {
		if _, exists := out[stripped]; exists {
			t.Errorf("PII key %q was not stripped: %+v", stripped, out)
		}
	}
	nested := out["nested"].(map[string]any)
	if nested["safe"] != "ok" || len(nested) != 1 {
		t.Fatalf("nested PII not stripped cleanly: %+v", nested)
	}
	elem := out["items"].([]any)[0].(map[string]any)
	if elem["position"] != 1 || len(elem) != 1 {
		t.Fatalf("slice-nested PII not stripped cleanly: %+v", elem)
	}

	// Map containing only PII keys collapses to nil.
	onlyPII, err := ValidateProperties(map[string]any{"email": "a@b.com", "ip": "1.2.3.4"})
	if err != nil || onlyPII != nil {
		t.Fatalf("only-PII map: got (%v, %v), want (nil, nil)", onlyPII, err)
	}

	// Oversize properties rejected (> 4096 bytes).
	if _, err := ValidateProperties(map[string]any{"blob": strings.Repeat("x", MaxPropertiesBytes)}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversize properties: got %v, want ErrInvalid", err)
	}
}

func TestValidateEvent(t *testing.T) {
	const uid = "4F0C2A1E-7D3B-4C5A-9E8F-1A2B3C4D5E6F"
	const vtok = "tok_0123456789abcdef0123456789abcdef"
	ts := time.Date(2026, 12, 8, 12, 0, 0, 999999999, time.FixedZone("PST", -8*3600))

	ev, err := Validate(EventInput{
		Scope:        " site-one ",
		Kind:         KindContentProgress,
		UserID:       uid,
		VisitorToken: vtok,
		Subject:      &Subject{System: "contentkit", Type: "content", ID: "cnt_42"},
		Surface:      " reader ",
		Value:        Float64(0.75),
		Properties:   map[string]any{"page": 12, "ip": "1.2.3.4"},
		OccurredAt:   ts,
	})
	if err != nil {
		t.Fatalf("Validate valid event failed: %v", err)
	}
	if ev.Scope != "site-one" || ev.UserID != strings.ToLower(uid) || len(ev.VisitorHash) != 32 || ev.Surface != "reader" {
		t.Fatalf("unexpected validated event: %+v", ev)
	}
	if ev.Value == nil || *ev.Value != 0.75 {
		t.Fatalf("unexpected value: %v", ev.Value)
	}
	if _, hasIP := ev.Properties["ip"]; hasIP || ev.Properties["page"] != 12 {
		t.Fatalf("unexpected properties: %+v", ev.Properties)
	}
	if ev.OccurredAt.Location() != time.UTC {
		t.Fatalf("occurred_at not normalized to UTC: %v", ev.OccurredAt)
	}

	// Missing both user_id and visitor_token/hash rejected.
	if _, err := Validate(EventInput{Scope: "site-one", Kind: KindPageViewed}); !errors.Is(err, ErrInvalid) {
		t.Errorf("missing actor: got %v, want ErrInvalid", err)
	}
	// NaN / Inf values rejected.
	for _, badVal := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := Validate(EventInput{
			Scope: "site-one", Kind: KindContentProgress, UserID: uid, Value: Float64(badVal),
		}); !errors.Is(err, ErrInvalid) {
			t.Errorf("bad float value %v: got %v, want ErrInvalid", badVal, err)
		}
	}
	// Incomplete subject rejected.
	if _, err := Validate(EventInput{
		Scope: "site-one", Kind: KindContentViewed, UserID: uid,
		Subject: &Subject{System: "contentkit", Type: "content", ID: ""},
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("incomplete subject: got %v, want ErrInvalid", err)
	}
	// Mismatched visitor_hash and visitor_token rejected.
	if _, err := Validate(EventInput{
		Scope: "site-one", Kind: KindPageViewed, VisitorToken: vtok, VisitorHash: make([]byte, 32),
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("mismatched visitor_hash: got %v, want ErrInvalid", err)
	}
}
