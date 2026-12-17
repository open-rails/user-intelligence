package outbox

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/helpers/message"
)

func TestClaimAndExpireQueryScopeIsolation(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)

	// Scoped worker (default ProcessAllScopes=false) MUST filter by scope.
	scoped := &Outbox{
		cfg:      Config{Scope: "doujins"},
		table:    "crm.outbox",
		channels: []string{ChannelEmail},
	}
	q, args := scoped.claimQuery(now)
	if !strings.Contains(q, "WHERE scope=$5 AND due_at<=$1") {
		t.Fatalf("scoped claimQuery missing scope predicate: %s", q)
	}
	if len(args) != 5 || args[4] != "doujins" {
		t.Fatalf("scoped claimQuery args = %#v, want 5th arg = doujins", args)
	}
	eq, eargs := scoped.expireQuery(now)
	if !strings.Contains(eq, "WHERE scope=$3 AND due_at IS NULL") {
		t.Fatalf("scoped expireQuery missing scope predicate: %s", eq)
	}
	if strings.Contains(eq, "'held'") {
		t.Fatalf("scoped expireQuery must never expire held rows: %s", eq)
	}
	if !strings.Contains(eq, "'discarded'") {
		t.Fatalf("scoped expireQuery should expire discarded rows: %s", eq)
	}
	if len(eargs) != 3 || eargs[2] != "doujins" {
		t.Fatalf("scoped expireQuery args = %#v, want 3rd arg = doujins", eargs)
	}

	// Explicit ProcessAllScopes=true claims across all scopes even with Scope set.
	allOptIn := &Outbox{
		cfg:      Config{Scope: "doujins", ProcessAllScopes: true},
		table:    "crm.outbox",
		channels: []string{ChannelEmail},
	}
	q, args = allOptIn.claimQuery(now)
	if strings.Contains(q, "scope=$5") || len(args) != 4 {
		t.Fatalf("ProcessAllScopes claimQuery unexpectedly filtered scope: q=%s args=%#v", q, args)
	}
	eq, eargs = allOptIn.expireQuery(now)
	if strings.Contains(eq, "scope=$3") || len(eargs) != 2 {
		t.Fatalf("ProcessAllScopes expireQuery unexpectedly filtered scope: q=%s args=%#v", eq, eargs)
	}

	// Empty Scope (dedicated multi-scope worker) claims across all scopes.
	unscoped := &Outbox{
		cfg:      Config{},
		table:    "crm.outbox",
		channels: []string{ChannelEmail},
	}
	q, args = unscoped.claimQuery(now)
	if strings.Contains(q, "scope=$5") || len(args) != 4 {
		t.Fatalf("unscoped claimQuery unexpectedly filtered scope: q=%s args=%#v", q, args)
	}
}

func TestOutcomeAndErrorRedaction(t *testing.T) {
	// Raw provider errors quoting emails or phones are collapsed to safe classes.
	if got := outcome(errors.New("550 5.1.1 <alice@example.com>: Recipient address rejected")); got != "failed" {
		t.Fatalf("generic smtp error outcome = %q, want failed", got)
	}
	if got := outcome(errors.New("twilio: +14155550100 is not a valid mobile number")); got != "failed" {
		t.Fatalf("generic twilio error outcome = %q, want failed", got)
	}
	if got := outcome(message.Refuse("550 <alice@example.com> rejected")); strings.Contains(got, "alice@example.com") || !strings.Contains(got, "[redacted-email]") {
		t.Fatalf("refused email not redacted: %q", got)
	}
	if got := outcome(message.Refuse("opted out for +14155550100")); strings.Contains(got, "+14155550100") || !strings.Contains(got, "[redacted-phone]") {
		t.Fatalf("refused phone not redacted: %q", got)
	}
	if got := outcome(message.Refuse("opted_out")); got != "refused: opted_out" {
		t.Fatalf("clean refusal = %q, want refused: opted_out", got)
	}
	if got := outcome(ErrInvalidPhone); got != "invalid phone" {
		t.Fatalf("ErrInvalidPhone outcome = %q", got)
	}
	if got := outcome(ErrSMSTooLong); got != "sms too long" {
		t.Fatalf("ErrSMSTooLong outcome = %q", got)
	}
	if got := outcome(message.ErrNoAddress); got != "no address" {
		t.Fatalf("ErrNoAddress outcome = %q", got)
	}
	if got := outcome(context.DeadlineExceeded); got != "timeout" {
		t.Fatalf("DeadlineExceeded outcome = %q", got)
	}
	if got := outcome(context.Canceled); got != "canceled" {
		t.Fatalf("Canceled outcome = %q", got)
	}

	// Negative tests: innocent strings and status codes are not corrupted.
	for _, innocent := range []string{
		"refused: rejected",
		"refused: opted_out",
		"550 5.1.1 user unknown",
		"campus_plan",
		"delivery failed",
	} {
		if got := sanitizeErrorText(innocent); got != innocent {
			t.Errorf("sanitizeErrorText(%q) = %q, want unchanged", innocent, got)
		}
	}
}

func TestErrInvalidPhoneDoesNotLeakRawPhone(t *testing.T) {
	o := &Outbox{smsMaxLength: DefaultSMSMaxLength, defaultLocale: "en"}
	bad := "+1-415-555-0199"
	_, _, _, err := o.addressedMeta(ChannelSMS, message.Message{
		Category: "openrails.receipt",
		Title:    "Receipt",
		To:       message.Recipient{Phone: bad},
	})
	if !errors.Is(err, ErrInvalidPhone) {
		t.Fatalf("addressed bad phone err = %v, want ErrInvalidPhone", err)
	}
	if strings.Contains(err.Error(), bad) || strings.Contains(err.Error(), "0199") {
		t.Fatalf("ErrInvalidPhone leaked raw phone number: %q", err.Error())
	}

	adapter := &smsSenderAdapter{maxLength: DefaultSMSMaxLength}
	err = adapter.Send(context.Background(), message.Message{
		Category: "openrails.receipt",
		Title:    "Receipt",
		To:       message.Recipient{Phone: bad},
	})
	if !errors.Is(err, ErrInvalidPhone) {
		t.Fatalf("adapter bad phone err = %v, want ErrInvalidPhone", err)
	}
	if strings.Contains(err.Error(), bad) || strings.Contains(err.Error(), "0199") {
		t.Fatalf("adapter ErrInvalidPhone leaked raw phone number: %q", err.Error())
	}
}

func TestIsPermanentError(t *testing.T) {
	for _, err := range []error{
		message.Refuse("rejected"),
		message.ErrNoAddress,
		ErrInvalidPhone,
		ErrSMSTooLong,
	} {
		if !isPermanentError(err) {
			t.Errorf("isPermanentError(%v) = false, want true", err)
		}
	}
	for _, err := range []error{
		errors.New("421 temporary outage"),
		context.DeadlineExceeded,
	} {
		if isPermanentError(err) {
			t.Errorf("isPermanentError(%v) = true, want false", err)
		}
	}
}

func TestCanonicalUserID(t *testing.T) {
	const upper = "  4F0C2A1E-7D3B-4C5A-9E8F-1A2B3C4D5E6F  "
	const lower = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	if got := canonicalUserID(upper); got != lower {
		t.Fatalf("canonicalUserID(%q) = %q, want %q", upper, got, lower)
	}
	if got := canonicalUserID("  external-user-42 "); got != "external-user-42" {
		t.Fatalf("canonicalUserID(non-uuid) = %q, want external-user-42", got)
	}
	if got := canonicalUserID("   "); got != "" {
		t.Fatalf("canonicalUserID(blank) = %q, want empty", got)
	}
}

func TestParseSummaryOptionsCapsAndRangeAll(t *testing.T) {
	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	h := &analyticsHandler{
		outbox: &Outbox{cfg: Config{Now: func() time.Time { return now }}},
	}

	// range=all must be bounded to MaxSummaryRange (never unbounded zero Since).
	req := httptest.NewRequest(http.MethodGet, "/summary?range=all", nil)
	opts, err := h.parseSummaryOptions(req)
	if err != nil {
		t.Fatalf("range=all error: %v", err)
	}
	wantSince := now.Add(-MaxSummaryRange)
	if !opts.Since.Equal(wantSince) {
		t.Fatalf("range=all Since = %v, want %v", opts.Since, wantSince)
	}

	// More than 20 conversion_events is rejected.
	many := make([]string, MaxConversionEvents+1)
	for i := range many {
		many[i] = "ev" + string(rune('a'+i%26)) + string(rune('0'+i/26))
	}
	req = httptest.NewRequest(http.MethodGet, "/summary?conversion_events="+strings.Join(many, ","), nil)
	if _, err := h.parseSummaryOptions(req); err == nil {
		t.Fatal("expected error when conversion_events exceeds MaxConversionEvents")
	}
	if _, err := normalizeConversionEvents(many); !errors.Is(err, ErrInvalid) {
		t.Fatalf("normalizeConversionEvents(%d) = %v, want ErrInvalid", len(many), err)
	}

	// Exactly 20 conversion_events is accepted.
	req = httptest.NewRequest(http.MethodGet, "/summary?conversion_events="+strings.Join(many[:MaxConversionEvents], ","), nil)
	if opts, err := h.parseSummaryOptions(req); err != nil || len(opts.ConversionEvents) != MaxConversionEvents {
		t.Fatalf("20 conversion_events: opts=%+v err=%v", opts, err)
	}

	// Custom since..before exceeding 365 days is rejected.
	req = httptest.NewRequest(http.MethodGet, "/summary?since=2024-01-01T00:00:00Z&before=2026-12-08T00:00:00Z", nil)
	if _, err := h.parseSummaryOptions(req); err == nil {
		t.Fatal("expected error when since..before exceeds MaxSummaryRange")
	}
}
