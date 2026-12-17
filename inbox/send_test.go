package inbox

import (
	"context"
	"encoding/base64"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
)

func TestMatchRulePrecedence(t *testing.T) {
	rules := map[string]Rule{
		"*":                             {Email: true},
		"openrails.*":                   {Email: true, SMS: true},
		"openrails.promo.*":             {Email: true, Marketing: true},
		"openrails.promo.transactional": {SMS: true},
	}
	cases := []struct {
		kind string
		want Rule
	}{
		{"openrails.promo.transactional", Rule{SMS: true}},
		{"openrails.promo.summer", Rule{Email: true, Marketing: true}},
		{"openrails.payment_method_failed", Rule{Email: true, SMS: true}},
		{"openrails_extra.foo", Rule{Email: true}},
		{"contentkit.reply", Rule{Email: true}},
	}
	for _, tc := range cases {
		got, ok := matchRule(rules, tc.kind)
		if !ok || got != tc.want {
			t.Errorf("matchRule(%q) = (%+v, %t), want (%+v, true)", tc.kind, got, ok, tc.want)
		}
	}

	prefixOnly := map[string]Rule{"openrails.*": {Email: true}}
	for _, miss := range []string{"openrails", "openrails_extra.foo", "contentkit.foo"} {
		if got, ok := matchRule(prefixOnly, miss); ok {
			t.Errorf("matchRule(prefixOnly, %q) = (%+v, true), want no match", miss, got)
		}
	}
	if got, ok := matchRule(prefixOnly, "openrails.payment_method_failed"); !ok || !got.Email {
		t.Errorf("matchRule(prefixOnly, openrails.payment_method_failed) = (%+v, %t), want match", got, ok)
	}
}

func TestSeverityRuleFiltersContactPreparation(t *testing.T) {
	origin := notify.OriginScope{System: "openrails", Scope: "merchant"}
	const kind = "openrails.incident"
	var lookedUp []string
	in := &Inbox{
		rules: map[notify.OriginScope]map[string]Rule{origin: {
			"openrails.*": {Email: true},
			kind:          {Email: true, Severity: "critical"},
		}},
		cfg: Config{Contacts: message.ContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]message.Recipient, error) {
			lookedUp = append(lookedUp, ids...)
			return nil, nil
		}), Outbox: &outbox.Outbox{}},
	}
	var mutations []notify.Mutation
	for _, severity := range []string{"", "high", "critical"} {
		mutations = append(mutations, notify.Mutation{Input: notify.Input{
			Origin: notify.Origin{System: origin.System, Scope: origin.Scope}, Kind: kind, Severity: severity,
			Recipient: notify.Recipient{ID: severity}, Data: []byte(`{"title":"Billing incident"}`),
		}})
	}
	if _, err := in.prepare("site")(t.Context(), mutations); err != nil {
		t.Fatal(err)
	}
	if len(lookedUp) != 1 || lookedUp[0] != "critical" {
		t.Fatalf("contact lookups = %q, want only the critical recipient", lookedUp)
	}
}

func TestComposeIncidentConsoleLink(t *testing.T) {
	n := notify.Item{ID: "incident", Input: notify.Input{Kind: "openrails.incident", Recipient: notify.User(uuid.NewString()),
		Data: []byte(`{"title":"Billing incident","body":"Check the provider.","link":"/ops/incidents?type=ledger.unbooked"}`)}}
	m, _, live, err := compose(n, &Rule{LinkBaseURL: "https://shop.example/en/admin/billing"})
	if err != nil || !live || m.Link == nil || m.Link.URL != "https://shop.example/en/admin/billing/ops/incidents?type=ledger.unbooked" {
		t.Fatalf("embedded notice composed as %+v, live=%t, error=%v", m, live, err)
	}
	m, _, live, err = compose(n, &Rule{})
	if err != nil || !live || m.Link != nil {
		t.Fatalf("notice without a console base composed as %+v, live=%t, error=%v", m, live, err)
	}
}

func TestCheckRuleKey(t *testing.T) {
	for _, ok := range []string{"openrails.payment_method_failed", "openrails.*", "openrails.billing.*", "*"} {
		if err := checkRuleKey(ok); err != nil {
			t.Errorf("checkRuleKey(%q) returned unexpected error: %v", ok, err)
		}
	}
	for _, bad := range []string{"", ".*", "openrails*", "openrails.*.*", "openrails.*.failed", "OpenRails.*", "openrails..*", "openrails. "} {
		if err := checkRuleKey(bad); err == nil {
			t.Errorf("checkRuleKey(%q) succeeded, want error", bad)
		}
	}
}

func TestContactScopeAndEmailFrom(t *testing.T) {
	m1 := notify.OriginScope{System: "openrails", Scope: "merchant-1"}
	m2 := notify.OriginScope{System: "openrails", Scope: "merchant-2"}
	m3 := notify.OriginScope{System: "openrails", Scope: "merchant-3"}
	in := &Inbox{
		contactScopes: map[notify.OriginScope]message.Scope{
			m2: {Issuer: "https://auth.m2.example"},
			m3: {Tenant: "group-3", Issuer: "https://auth.m3.example"},
		},
		producerFrom: map[notify.OriginScope]*message.Address{
			m1: {Name: "M1", Email: "m1@example.com"},
		},
		brandFrom: map[string]message.Address{
			"vip": {Name: "VIP", Email: "vip@example.com"},
		},
	}
	if got := in.contactScope(m1); got != (message.Scope{Tenant: "merchant-1"}) {
		t.Errorf("m1 contactScope = %+v", got)
	}
	if got := in.contactScope(m2); got != (message.Scope{Tenant: "merchant-2", Issuer: "https://auth.m2.example"}) {
		t.Errorf("m2 contactScope = %+v", got)
	}
	if got := in.contactScope(m3); got != (message.Scope{Tenant: "group-3", Issuer: "https://auth.m3.example"}) {
		t.Errorf("m3 contactScope = %+v", got)
	}
	if got := in.emailFrom(m1, "vip"); got == nil || got.Email != "vip@example.com" {
		t.Errorf("brand override emailFrom = %+v", got)
	}
	if got := in.emailFrom(m1, "other"); got == nil || got.Email != "m1@example.com" {
		t.Errorf("producer fallback emailFrom = %+v", got)
	}
	if got := in.emailFrom(m2, "other"); got != nil {
		t.Errorf("default emailFrom = %+v, want nil", got)
	}
}

func TestCheckAddressAndBrandFrom(t *testing.T) {
	if err := checkAddress(message.Address{Name: "Shop", Email: "billing@shop.example"}); err != nil {
		t.Errorf("valid address failed: %v", err)
	}
	for _, bad := range []message.Address{
		{Email: ""},
		{Email: "not-an-email"},
		{Email: "Shop <billing@shop.example>"},
		{Name: "Bad\r\nHeader", Email: "billing@shop.example"},
		{Name: "Shop", Email: "billing@shop.example\nBcc: x@y.z"},
	} {
		if err := checkAddress(bad); err == nil {
			t.Errorf("invalid address %+v accepted", bad)
		}
	}
	if err := checkBrandFrom("", message.Address{Email: "a@b.example"}); err == nil {
		t.Error("empty brand key accepted")
	}
}

func TestNewUnsubscriberRequiresWhsecPrefixAndTokenVersions(t *testing.T) {
	sec := webhook.NewSecret()
	rawBase64 := strings.TrimPrefix(sec, "whsec_")

	// Raw base64 missing the mandatory "whsec_" prefix must be rejected.
	if _, err := newUnsubscriber(Unsubscribe{
		BaseURL: "https://shop.example/api/inbox",
		Secrets: []string{rawBase64},
	}); err == nil {
		t.Fatal("newUnsubscriber accepted secret without whsec_ prefix")
	}

	// Negative MaxAge rejected.
	if _, err := newUnsubscriber(Unsubscribe{
		BaseURL: "https://shop.example/api/inbox",
		Secrets: []string{sec},
		MaxAge:  -time.Minute,
	}); err == nil {
		t.Fatal("newUnsubscriber accepted negative MaxAge")
	}

	now := time.Date(2026, 12, 8, 12, 0, 0, 0, time.UTC)
	u, err := newUnsubscriber(Unsubscribe{
		BaseURL: "https://shop.example/api/inbox",
		Secrets: []string{sec},
	})
	if err != nil {
		t.Fatalf("newUnsubscriber failed: %v", err)
	}
	u.now = func() time.Time { return now }

	const uid = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	link := u.link("site", uid)
	token := strings.TrimPrefix(link, "https://shop.example/api/inbox/unsubscribe/")
	scope, gotUID, issuedAt, ok := u.verify(token)
	if !ok || scope != "site" || gotUID != uid || !issuedAt.Equal(now) {
		t.Fatalf("v2 verify = (%q, %q, %v, %t), want (site, %s, %v, true)", scope, gotUID, issuedAt, ok, uid, now)
	}

	// Backwards-compatible legacy v1 token verifies cleanly when MaxAge == 0.
	id := uuid.MustParse(uid)
	v1Payload := append(id[:], "site"...)
	v1Token := base64.RawURLEncoding.EncodeToString(v1Payload) + "." + base64.RawURLEncoding.EncodeToString(mac(u.keys[0], v1Payload))
	scope, gotUID, issuedAt, ok = u.verify(v1Token)
	if !ok || scope != "site" || gotUID != uid || !issuedAt.IsZero() {
		t.Fatalf("v1 verify = (%q, %q, %v, %t), want (site, %s, zero, true)", scope, gotUID, issuedAt, ok, uid)
	}

	// MaxAge rejects expired v2 tokens and legacy v1 tokens without issuedAt.
	u.maxAge = time.Hour
	if _, _, _, ok := u.verify(token); !ok {
		t.Fatal("fresh v2 token rejected under MaxAge")
	}
	if _, _, _, ok := u.verify(v1Token); ok {
		t.Fatal("legacy v1 token accepted when MaxAge > 0")
	}
	now = now.Add(2 * time.Hour)
	if _, _, _, ok := u.verify(token); ok {
		t.Fatal("expired v2 token accepted past MaxAge")
	}
}
