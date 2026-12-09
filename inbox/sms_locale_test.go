package inbox_test

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
)

type recordingSMSSender struct {
	mu   sync.Mutex
	sent []outbox.SMSMessage
}

func (s *recordingSMSSender) Send(_ context.Context, msg outbox.SMSMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, msg)
	return nil
}

func (s *recordingSMSSender) CheckHealth(context.Context) error { return nil }

func (s *recordingSMSSender) messages() []outbox.SMSMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]outbox.SMSMessage, len(s.sent))
	copy(out, s.sent)
	return out
}

// SMS is strictly off by default unless a rule explicitly enables SMS: true,
// even when the outbox has an SMSSender and the recipient has a verified phone.
func TestSMSIsOffByDefault(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mailer, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	sms := &recordingSMSSender{}
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mailer, SMSSender: sms})
	must(t, err)

	profiles := inbox.RecipientContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]inbox.Recipient, error) {
		res := map[string]inbox.Recipient{}
		for _, id := range ids {
			if id == alice {
				res[id] = inbox.Recipient{UserID: alice, Name: "Alice", Email: "alice@example.com", Phone: "+14155550100", PhoneVerified: true, Language: "en"}
			}
		}
		return res, nil
	})
	prod := inbox.Producer{
		Name:       "billing",
		Origin:     notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules:      map[string]inbox.Rule{paymentFailed: {Email: true}},
	}
	s := mount(t, inbox.Config{
		Pool:              pool,
		Schema:            schema,
		Producers:         []inbox.Producer{prod},
		Outbox:            out,
		RecipientContacts: profiles,
	}, map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}})

	publish(t, s.publisher("site", "billing"), failed(alice, "sub:sms-off"))
	n, err := out.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("claimed %d, want 1 (email only)", n)
	}
	srv.Wait(t, 1, 5*time.Second)
	if got := sms.messages(); len(got) != 0 {
		t.Fatalf("SMS sent despite rule SMS=false: %+v", got)
	}
}

// Opt-in SMS delivery via stub SMSSender delivers to verified E.164 phones,
// skips missing/unverified/invalid phones cleanly, supports concise "sms"
// notice overrides, cancels on withdrawal, and is erased by Inbox.EraseUserTx.
func TestSMSOptInDeliverySkipsAndErasure(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mailer, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	sms := &recordingSMSSender{}
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mailer, SMSSender: sms})
	must(t, err)

	profiles := inbox.RecipientContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]inbox.Recipient, error) {
		book := map[string]inbox.Recipient{
			alice: {UserID: alice, Name: "Alice", Email: "alice@example.com", Phone: "+14155550100", PhoneVerified: true, Language: "en"},
			bob:   {UserID: bob, Name: "Bob", Email: "bob@example.com"},
			carol: {UserID: carol, Name: "Carol", Email: "carol@example.com", Phone: "+14155550101", PhoneVerified: false},
			dave:  {UserID: dave, Name: "Dave", Email: "dave@example.com", Phone: "not-e164", PhoneVerified: true},
		}
		res := map[string]inbox.Recipient{}
		for _, id := range ids {
			if r, ok := book[id]; ok {
				res[id] = r
			}
		}
		return res, nil
	})
	prod := inbox.Producer{
		Name:       "billing",
		Origin:     notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules:      map[string]inbox.Rule{paymentFailed: {Email: true, SMS: true}},
	}
	s := mount(t, inbox.Config{
		Pool:              pool,
		Schema:            schema,
		Producers:         []inbox.Producer{prod},
		Outbox:            out,
		RecipientContacts: profiles,
	}, map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}})

	pub := s.publisher("site", "billing")
	// Notice with long email body (>160 chars) + concise "sms" override.
	longBody := strings.Repeat("Detailed billing email explanation. ", 6)
	longNotice := func(recipient, id string) hnotify.Publication {
		raw, err := json.Marshal(map[string]any{
			"title": "Your payment failed",
			"body":  longBody,
			"sms":   "Payment failed. Update your card:",
			"link":  map[string]string{"label": "Update card", "url": "https://shop.example/b"},
		})
		must(t, err)
		return hnotify.Publication{RecipientID: recipient, ID: id, Sequence: next(), Kind: paymentFailed, CreatedAt: time.Now(), Data: raw}
	}

	publish(t, pub,
		longNotice(alice, "sub:alice"),
		longNotice(bob, "sub:bob"),
		longNotice(carol, "sub:carol"),
		longNotice(dave, "sub:dave"),
	)

	// Withdrawal before Process cancels both email and SMS.
	publish(t, pub, longNotice(alice, "sub:withdrawn"))
	withdraw(t, pub, withdrawal(alice, "sub:withdrawn"))

	// Oversized SMS for one recipient is isolated (logged & skipped) without
	// poisoning the batch transaction for other recipients or dropping in-app notices/emails.
	tooLongSMS := hnotify.Publication{
		RecipientID: alice,
		ID:          "sub:too-long",
		Sequence:    next(),
		Kind:        paymentFailed,
		CreatedAt:   time.Now(),
		Data:        json.RawMessage(`{"title":"Payment failed","body":"` + strings.Repeat("x", 180) + `"}`),
	}
	goodInSameBatch := longNotice(bob, "sub:bob-alongside")
	must(t, pub.Publish(ctx, []hnotify.Publication{tooLongSMS, goodInSameBatch}, nil))

	// Process sends 6 emails (alice, bob, carol, dave + too-long alice + bob-alongside) + 1 SMS (alice's valid notice only).
	n, err := out.Process(ctx)
	must(t, err)
	if n != 7 {
		t.Fatalf("claimed %d, want 7 (6 emails + 1 verified valid SMS)", n)
	}
	srv.Wait(t, 6, 5*time.Second)
	gotSMS := sms.messages()
	if len(gotSMS) != 1 {
		t.Fatalf("sent %d SMS, want 1: %+v", len(gotSMS), gotSMS)
	}
	if gotSMS[0].To != "+14155550100" || gotSMS[0].Body != "Payment failed. Update your card:\nhttps://shop.example/b" {
		t.Fatalf("unexpected SMS = %+v", gotSMS[0])
	}

	// Inbox.EraseUserTx erases alice's SMS and email outbox records atomically.
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return s.inbox.EraseUserTx(ctx, tx, "site", alice)
	}))
	recs, err := out.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recs) != 0 {
		t.Fatalf("alice SMS/email outbox records survived EraseUserTx: %+v", recs)
	}
}

// Per-customer language resolves Recipient.Language -> notice data.locale ->
// BrandLocale -> Producer.DefaultLocale -> Config.DefaultLocale -> "en", passes
// the resolved language to both email and SMS senders/renderers, and falls back
// cleanly on missing translations.
func TestPerCustomerLanguageResolutionAndRendererFallback(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mailer, err := email.New(email.Config{
		Transport: server,
		Brand:     email.Brand{Name: "Shop"},
		Brands:    map[string]email.Brand{"es-brand": {Name: "Tienda"}},
	})
	must(t, err)
	sms := &recordingSMSSender{}
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mailer, SMSSender: sms})
	must(t, err)

	// Recipient profiles:
	// - alice: Language "ja" (directory language beats notice "en" and brand "es")
	// - bob: Language "fr" -> missing translation -> falls back to brand default "es"!
	// - carol: invalid directory language "bad locale!", no notice locale -> falls back to brand "es"
	// - dave: no directory/notice/brand locale -> falls back to default "en"
	profiles := inbox.RecipientContactsFunc(func(_ context.Context, _ message.Scope, ids []string) (map[string]inbox.Recipient, error) {
		book := map[string]inbox.Recipient{
			alice: {UserID: alice, Name: "Alice", Email: "alice@example.com", Phone: "+819012345678", PhoneVerified: true, Language: "ja"},
			bob:   {UserID: bob, Name: "Bob", Email: "bob@example.com", Phone: "+33612345678", PhoneVerified: true, Language: "fr"},
			carol: {UserID: carol, Name: "Carol", Email: "carol@example.com", Phone: "+34612345678", PhoneVerified: true, Language: "bad locale!"},
			dave:  {UserID: dave, Name: "Dave", Email: "dave@example.com", Phone: "+14155550199", PhoneVerified: true},
		}
		res := map[string]inbox.Recipient{}
		for _, id := range ids {
			if r, ok := book[id]; ok {
				res[id] = r
			}
		}
		return res, nil
	})

	// Renderer translates "ja" and "es" and "en", but NOT "fr" (triggering fallback).
	var attempted []string
	renderer := inbox.RendererFunc(func(_ context.Context, req inbox.RenderRequest) (message.Message, bool, error) {
		attempted = append(attempted, req.Channel+":"+req.Locale)
		m := req.Message
		switch req.Locale {
		case "ja":
			m.Title = "お支払いに失敗しました"
			if req.Channel == outbox.ChannelSMS {
				m.Body = "カード決済に失敗しました。"
			} else {
				m.Body = "カードへの請求に失敗しました。"
			}
			return m, true, nil
		case "es":
			m.Title = "Tu pago falló"
			if req.Channel == outbox.ChannelSMS {
				m.Body = "Pago fallido. Actualiza tu tarjeta."
			} else {
				m.Body = "No pudimos cobrar tu tarjeta."
			}
			return m, true, nil
		case "en":
			m.Title = "Payment failed"
			m.Body = "We could not charge your card."
			return m, true, nil
		default:
			return message.Message{}, false, nil
		}
	})

	prod := inbox.Producer{
		Name:       "billing",
		Origin:     notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules:      map[string]inbox.Rule{paymentFailed: {Email: true, SMS: true}},
	}
	s := mount(t, inbox.Config{
		Pool:              pool,
		Schema:            schema,
		Producers:         []inbox.Producer{prod},
		Outbox:            out,
		RecipientContacts: profiles,
		BrandLocale:       map[string]string{"es-brand": "es"},
		Renderer:          renderer,
		Greeting: func(name, loc string) string {
			switch loc {
			case "ja":
				return name + "様、"
			case "es":
				return "Hola " + name + ","
			default:
				return "Hi " + name + ","
			}
		},
	}, map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}})

	pub := s.publisher("site", "billing")
	makeNotice := func(recipient, id, brand, loc string) hnotify.Publication {
		payload := map[string]any{"title": "Payment failed", "body": "We could not charge your card."}
		if brand != "" {
			payload["brand"] = brand
		}
		if loc != "" {
			payload["locale"] = loc
		}
		raw, err := json.Marshal(payload)
		must(t, err)
		return hnotify.Publication{RecipientID: recipient, ID: id, Sequence: next(), Kind: paymentFailed, CreatedAt: time.Now(), Data: raw}
	}

	// 1. Alice: Recipient.Language="ja" beats notice locale "en" and brand "es-brand".
	publish(t, pub, makeNotice(alice, "lang:alice", "es-brand", "en"))
	// 2. Bob: Recipient.Language="fr" (untranslated) -> falls back to BrandLocale["es-brand"] = "es".
	publish(t, pub, makeNotice(bob, "lang:bob", "es-brand", ""))
	// 3. Carol: invalid directory language -> falls back to BrandLocale["es-brand"] = "es".
	publish(t, pub, makeNotice(carol, "lang:carol", "es-brand", ""))
	// 4. Dave: no language anywhere -> falls back to default "en".
	publish(t, pub, makeNotice(dave, "lang:dave", "", ""))

	n, err := out.Process(ctx)
	must(t, err)
	if n != 8 {
		t.Fatalf("claimed %d, want 8 (4 emails + 4 SMS)", n)
	}

	emailsByTo := map[string]smtptest.Message{}
	for _, m := range srv.Wait(t, 4, 5*time.Second) {
		emailsByTo[m.To[0]] = m
	}
	smsByTo := map[string]outbox.SMSMessage{}
	for _, m := range sms.messages() {
		smsByTo[m.To] = m
	}

	// Alice -> ja
	if em := emailsByTo["alice@example.com"]; !strings.Contains(em.HTML, `<html lang="ja">`) || !strings.Contains(em.Text, "Alice様、") || em.Subject != "お支払いに失敗しました" {
		t.Fatalf("alice email not Japanese: subject=%q text=%q", em.Subject, em.Text)
	}
	if sm := smsByTo["+819012345678"]; sm.Locale != "ja" || sm.Body != "カード決済に失敗しました。" {
		t.Fatalf("alice SMS not Japanese: %+v", sm)
	}

	// Bob -> fr tried, fell back to brand default es
	if em := emailsByTo["bob@example.com"]; !strings.Contains(em.HTML, `<html lang="es">`) || !strings.Contains(em.Text, "Hola Bob,") {
		t.Fatalf("bob email did not fall back to es: subject=%q text=%q", em.Subject, em.Text)
	}
	if sm := smsByTo["+33612345678"]; sm.Locale != "es" || sm.Body != "Pago fallido. Actualiza tu tarjeta." {
		t.Fatalf("bob SMS did not fall back to es: %+v", sm)
	}

	// Carol -> invalid directory language ignored, fell back to brand default es
	if em := emailsByTo["carol@example.com"]; !strings.Contains(em.HTML, `<html lang="es">`) {
		t.Fatalf("carol email did not fall back to es: %s", em.HTML)
	}
	if sm := smsByTo["+34612345678"]; sm.Locale != "es" {
		t.Fatalf("carol SMS did not fall back to es: %+v", sm)
	}

	// Dave -> fallback to default "en"
	if em := emailsByTo["dave@example.com"]; !strings.Contains(em.HTML, `<html lang="en">`) || !strings.Contains(em.Text, "Hi Dave,") {
		t.Fatalf("dave email not en: subject=%q text=%q", em.Subject, em.Text)
	}
	if sm := smsByTo["+14155550199"]; sm.Locale != "en" {
		t.Fatalf("dave SMS not en: %+v", sm)
	}

	// Verify renderer attempted fr before falling back to es for bob.
	triedFR := false
	for _, a := range attempted {
		if a == "email:fr" || a == "sms:fr" {
			triedFR = true
		}
	}
	if !triedFR {
		t.Fatalf("expected renderer to attempt fr before fallback, attempts=%v", attempted)
	}
}

type dualContacts struct {
	profiles map[string]inbox.Recipient
}

func (d dualContacts) Recipients(context.Context, message.Scope, []string) (map[string]message.Recipient, error) {
	return nil, errors.New("Recipients should not be called when RecipientContacts is implemented")
}

func (d dualContacts) RecipientProfiles(_ context.Context, _ message.Scope, ids []string) (map[string]inbox.Recipient, error) {
	out := map[string]inbox.Recipient{}
	for _, id := range ids {
		if r, ok := d.profiles[id]; ok {
			out[id] = r
		}
	}
	return out, nil
}

// Config.Contacts implementing RecipientContacts is discovered automatically,
// and Producer.DefaultLocale overrides Config.DefaultLocale when recipient and
// notice specify no language.
func TestContactsExtensionAndProducerDefaultLocale(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	sms := &recordingSMSSender{}
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", SMSSender: sms})
	must(t, err)

	dir := dualContacts{profiles: map[string]inbox.Recipient{
		alice: {UserID: alice, Phone: "+14155550100", PhoneVerified: true, Language: "ja"},
		bob:   {UserID: bob, Phone: "+14155550101", PhoneVerified: true},
	}}
	p1 := inbox.Producer{
		Name:          "eu",
		Origin:        notify.OriginScope{System: "openrails", Scope: "m1"},
		Visibility:    notify.VisibilityTenant,
		DefaultLocale: "de",
		Rules:         map[string]inbox.Rule{paymentFailed: {SMS: true}},
	}
	p2 := inbox.Producer{
		Name:       "global",
		Origin:     notify.OriginScope{System: "openrails", Scope: "m2"},
		Visibility: notify.VisibilityTenant,
		Rules:      map[string]inbox.Rule{paymentFailed: {SMS: true}},
	}
	s := mount(t, inbox.Config{
		Pool:          pool,
		Schema:        schema,
		Producers:     []inbox.Producer{p1, p2},
		Outbox:        out,
		Contacts:      dir,
		DefaultLocale: "es",
	}, map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}})

	plain := func(recipient, id, body string) hnotify.Publication {
		return hnotify.Publication{
			RecipientID: recipient, ID: id, Sequence: next(), Kind: paymentFailed, CreatedAt: time.Now(),
			Data: json.RawMessage(`{"title":"Payment failed","body":"` + body + `"}`),
		}
	}
	publish(t, s.publisher("site", "eu"), plain(alice, "p1:alice", "eu alice"), plain(bob, "p1:bob", "eu bob"))
	publish(t, s.publisher("site", "global"), plain(bob, "p2:bob", "global bob"))

	n, err := out.Process(ctx)
	must(t, err)
	if n != 3 {
		t.Fatalf("claimed %d, want 3", n)
	}
	gotLocales := map[string]string{}
	for _, m := range sms.messages() {
		gotLocales[m.Body] = m.Locale
	}
	if gotLocales["eu alice"] != "ja" || gotLocales["eu bob"] != "de" || gotLocales["global bob"] != "es" {
		t.Fatalf("resolved locales = %v, want eu alice=ja, eu bob=de, global bob=es", gotLocales)
	}
}

func TestInboxLocaleAndContactsConfigValidation(t *testing.T) {
	pool, schema := database(t)
	contacts := message.ContactsFunc(func(context.Context, message.Scope, []string) (map[string]message.Recipient, error) { return nil, nil })
	profiles := inbox.RecipientContactsFunc(func(context.Context, message.Scope, []string) (map[string]inbox.Recipient, error) { return nil, nil })

	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Contacts: contacts, RecipientContacts: profiles}); err == nil {
		t.Fatal("expected error when both Contacts and RecipientContacts are set")
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, DefaultLocale: "bad locale!"}); err == nil {
		t.Fatal("expected error for invalid DefaultLocale")
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, BrandLocale: map[string]string{"": "en"}}); err == nil {
		t.Fatal("expected error for empty BrandLocale key")
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, BrandLocale: map[string]string{"shop": "123"}}); err == nil {
		t.Fatal("expected error for invalid BrandLocale value")
	}
	if _, err := inbox.New(inbox.Config{
		Pool: pool, Schema: schema,
		Producers: []inbox.Producer{{
			Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "m1"}, Visibility: notify.VisibilityTenant,
			DefaultLocale: "bad!",
		}},
	}); err == nil {
		t.Fatal("expected error for invalid Producer.DefaultLocale")
	}
}
