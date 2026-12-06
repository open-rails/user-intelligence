package inbox

import (
	"testing"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/notify"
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
