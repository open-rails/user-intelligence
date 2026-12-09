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
		KindAuthStarted,
		KindAuthCompleted,
		KindCheckoutStarted,
		KindCheckoutCreated,
		KindCheckoutCompleted,
		KindCheckoutPaid,
		KindCheckoutFailed,
		KindCheckoutAbandoned,
		KindPaymentFailed,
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
		"tag":              "manga",
		"campus_plan":      "student_pro",
		"email":            "alice@example.com",
		"IP-Address":       "203.0.113.10",
		"User Agent":       "Mozilla/5.0",
		"visitor_id":       "raw-token-should-strip",
		"anonymous_id":     "anon-token-should-strip",
		"discord_id":       "123456789012345678",
		"discord_user_id":  "123456789012345678",
		"discord_username": "alice",
		"discord_handle":   "alice#0001",
		"access_token":     "secret-jwt",
		"phone_number":     "+15551234567",
		"credit_card":      "4242-4242",
		"duration_secs":    42,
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
	for _, stripped := range []string{
		"email", "IP-Address", "User Agent", "visitor_id", "anonymous_id",
		"discord_id", "discord_user_id", "discord_username", "discord_handle",
		"access_token", "phone_number", "credit_card",
	} {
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
		Scope:             " site-one ",
		Event:             KindContentProgress,
		UserID:            uid,
		AnonymousID:       vtok,
		Subject:           &Subject{System: "contentkit", Type: "content", ID: "cnt_42"},
		Surface:           " reader ",
		Value:             Float64(19.99),
		ValueCurrency:     " usd ",
		IdempotencyKey:    " evt_idem_1 ",
		RequestID:         " req_123 ",
		Position:          Int(2),
		ResultCount:       Int(15),
		SignedIn:          true,
		Country:           " us ",
		DeviceClass:       "Mobile",
		Path:              " /pricing ",
		ProductKey:        " pro ",
		CheckoutSessionID: " cs_1 ",
		UTMSource:         " google ",
		UTMMedium:         " cpc ",
		UTMCampaign:       " launch ",
		Referrer:          " https://google.com ",
		Affiliate:         " aff_1 ",
		Properties:        map[string]any{"page": 12, "ip": "1.2.3.4"},
		OccurredAt:        ts,
	})
	if err != nil {
		t.Fatalf("Validate valid event failed: %v", err)
	}
	if ev.Scope != "site-one" || ev.UserID != strings.ToLower(uid) || len(ev.VisitorHash) != 32 || ev.Surface != "reader" {
		t.Fatalf("unexpected validated event: %+v", ev)
	}
	if ev.Value == nil || *ev.Value != 19.99 || ev.ValueCurrency != "USD" {
		t.Fatalf("unexpected value/currency: %v %q", ev.Value, ev.ValueCurrency)
	}
	if ev.IdempotencyKey != "evt_idem_1" || ev.RequestID != "req_123" || *ev.Position != 2 || *ev.ResultCount != 15 {
		t.Fatalf("unexpected attribution/idempotency fields: %+v", ev)
	}
	if ev.Country != "US" || ev.DeviceClass != DeviceMobile || ev.Path != "/pricing" || ev.ProductKey != "pro" || ev.UTMSource != "google" {
		t.Fatalf("unexpected funnel fields: %+v", ev)
	}
	if ev.ItemID != "" {
		t.Fatalf("non-catalog subject should leave ItemID empty, got %q", ev.ItemID)
	}
	if _, hasIP := ev.Properties["ip"]; hasIP || ev.Properties["page"] != 12 {
		t.Fatalf("unexpected properties: %+v", ev.Properties)
	}
	if ev.OccurredAt.Location() != time.UTC {
		t.Fatalf("occurred_at not normalized to UTC: %v", ev.OccurredAt)
	}

	// ItemID normalizes into Subject{System: "catalog", Type: "item", ID: itemID} and populates Event.ItemID.
	itemEv, err := Validate(EventInput{
		Scope:  "site-one",
		Event:  KindContentViewed,
		UserID: uid,
		ItemID: " item_42 ",
	})
	if err != nil {
		t.Fatalf("Validate ItemID failed: %v", err)
	}
	if itemEv.ItemID != "item_42" || itemEv.Subject == nil || itemEv.Subject.System != DefaultSubjectSystem || itemEv.Subject.Type != DefaultSubjectType || itemEv.Subject.ID != "item_42" {
		t.Fatalf("unexpected normalized ItemID event: %+v", itemEv)
	}

	// Specifying both ItemID and Subject is rejected.
	if _, err := Validate(EventInput{
		Scope:   "site-one",
		Event:   KindContentViewed,
		UserID:  uid,
		ItemID:  "item_42",
		Subject: &Subject{System: "catalog", Type: "item", ID: "item_42"},
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("both item_id and subject: got %v, want ErrInvalid", err)
	}

	// ValueCurrency without Value is rejected.
	if _, err := Validate(EventInput{
		Scope:         "site-one",
		Event:         KindCheckoutPaid,
		UserID:        uid,
		ValueCurrency: "USD",
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("currency without value: got %v, want ErrInvalid", err)
	}
	// Invalid currency rejected.
	if _, err := Validate(EventInput{
		Scope:         "site-one",
		Event:         KindCheckoutPaid,
		UserID:        uid,
		Value:         Float64(10),
		ValueCurrency: "US",
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("short currency: got %v, want ErrInvalid", err)
	}
	// Invalid Position and ResultCount rejected.
	for _, pos := range []int{0, -1, MaxPosition + 1} {
		if _, err := Validate(EventInput{Scope: "site-one", Event: KindContentViewed, UserID: uid, Position: Int(pos)}); !errors.Is(err, ErrInvalid) {
			t.Errorf("position %d: got %v, want ErrInvalid", pos, err)
		}
	}
	for _, rc := range []int{-1, MaxResultCount + 1} {
		if _, err := Validate(EventInput{Scope: "site-one", Event: KindSearchPerformed, UserID: uid, ResultCount: Int(rc)}); !errors.Is(err, ErrInvalid) {
			t.Errorf("result_count %d: got %v, want ErrInvalid", rc, err)
		}
	}

	// Missing both user_id and anonymous_id/hash rejected.
	if _, err := Validate(EventInput{Scope: "site-one", Event: KindPageViewed}); !errors.Is(err, ErrInvalid) {
		t.Errorf("missing actor: got %v, want ErrInvalid", err)
	}
	// NaN / Inf values rejected.
	for _, badVal := range []float64{math.NaN(), math.Inf(1), math.Inf(-1)} {
		if _, err := Validate(EventInput{
			Scope: "site-one", Event: KindContentProgress, UserID: uid, Value: Float64(badVal),
		}); !errors.Is(err, ErrInvalid) {
			t.Errorf("bad float value %v: got %v, want ErrInvalid", badVal, err)
		}
	}
	// Incomplete subject rejected.
	if _, err := Validate(EventInput{
		Scope: "site-one", Event: KindContentViewed, UserID: uid,
		Subject: &Subject{System: "contentkit", Type: "content", ID: ""},
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("incomplete subject: got %v, want ErrInvalid", err)
	}
	// Mismatched visitor_hash and anonymous_id rejected.
	if _, err := Validate(EventInput{
		Scope: "site-one", Event: KindPageViewed, AnonymousID: vtok, VisitorHash: make([]byte, 32),
	}); !errors.Is(err, ErrInvalid) {
		t.Errorf("mismatched visitor_hash: got %v, want ErrInvalid", err)
	}
}

func TestValidateListEventsOptionsAndCursor(t *testing.T) {
	const uid = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	const evID = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	at := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)

	norm, err := ValidateListEventsOptions("site-a", ListEventsOptions{
		UserID: uid,
		Event:  KindContentViewed,
		ItemID: "item_1",
		Limit:  10,
	})
	if err != nil {
		t.Fatalf("ValidateListEventsOptions valid: %v", err)
	}
	if norm.SubjectSystem != DefaultSubjectSystem || norm.SubjectType != DefaultSubjectType || norm.SubjectID != "item_1" {
		t.Fatalf("ItemID did not normalize to default subject: %+v", norm)
	}

	cur := EncodeEventCursor(norm.Scope, norm.Filter, at, evID)
	withCur, err := ValidateListEventsOptions("site-a", ListEventsOptions{
		UserID: uid,
		Event:  KindContentViewed,
		ItemID: "item_1",
		Limit:  10,
		Cursor: cur,
	})
	if err != nil || withCur.Cursor == nil || withCur.Cursor.ID != evID || !withCur.Cursor.At.Equal(at) {
		t.Fatalf("cursor round-trip failed: %+v, err=%v", withCur.Cursor, err)
	}

	// Cursor bound to different filter or scope must fail.
	if _, err := ValidateListEventsOptions("site-a", ListEventsOptions{
		UserID: uid,
		Event:  KindPageViewed,
		Cursor: cur,
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cross-filter cursor: got %v, want ErrInvalid", err)
	}
	if _, err := ValidateListEventsOptions("site-b", ListEventsOptions{
		UserID: uid,
		Event:  KindContentViewed,
		ItemID: "item_1",
		Cursor: cur,
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("cross-scope cursor: got %v, want ErrInvalid", err)
	}

	// Mutual exclusion: item_id and subject_* cannot both be set.
	if _, err := ValidateListEventsOptions("site-a", ListEventsOptions{
		ItemID:        "item_1",
		SubjectSystem: "contentkit",
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("item_id + subject_system: got %v, want ErrInvalid", err)
	}
}
