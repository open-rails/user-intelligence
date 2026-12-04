package inbox_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
)

const (
	paymentFailed = "openrails.payment_failed"
	offer         = "openrails.offer"
	unsubscribeAt = "https://shop.example/api/inbox"
)

// merchantSecret signs the billing producer's deliveries.
var merchantSecret = webhook.NewSecret()

// sender is a site whose billing producer's notices are also sent: a failed
// payment by email (transactional), an offer by email to those who opted in
// (marketing). Mail goes through a real SMTP exchange.
type sender struct {
	*site
	out  *outbox.Outbox
	mail *smtptest.Server
}

func sending(t *testing.T) *sender {
	t.Helper()
	addresses := map[string]message.Recipient{alice: {Email: "alice@example.com"}, bob: {Email: "bob@example.com"}}
	contacts := message.ContactsFunc(func(_ context.Context, scope message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			if r, ok := addresses[u]; ok && scope == (message.Scope{Tenant: "merchant-1"}) {
				found[u] = r
			}
		}
		return found, nil
	})
	billing := inbox.Producer{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Scope: "site", Secrets: []string{merchantSecret}},
		Rules: map[string]inbox.Rule{paymentFailed: {Email: true}, offer: {Email: true, Marketing: true}}}
	return sendingWith(t, contacts, billing)
}

// sendingWith is sending with the host's directory and producers given.
func sendingWith(t *testing.T, contacts message.Contacts, producers ...inbox.Producer) *sender {
	t.Helper()
	pool, schema := database(t)
	must(t, outbox.Migrate(t.Context(), pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"},
		Brands: map[string]email.Brand{"merchant-1": {Name: "Merchant One", Logo: email.Logo{URL: "https://merchant-one.example/logo.png"}}}})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mail})
	must(t, err)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, Producers: producers, Outbox: out, Contacts: contacts,
		Unsubscribe: &inbox.Unsubscribe{BaseURL: unsubscribeAt, Secrets: []string{webhook.NewSecret()}}},
		map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}, "bob": {Scope: "site", UserID: bob}})
	return &sender{site: s, out: out, mail: srv}
}

// send runs the outbox's worker once and returns how many sends it claimed.
func (s *sender) send() int {
	s.t.Helper()
	n, err := s.out.Process(s.t.Context())
	must(s.t, err)
	return n
}

// mails waits for exactly n emails in all.
func (s *sender) mails(n int) []smtptest.Message {
	s.t.Helper()
	if n == 0 {
		if got := s.mail.Messages(); len(got) != 0 {
			s.t.Fatalf("%d emails sent, want none: %q", len(got), got[0].Subject)
		}
		return nil
	}
	got := s.mail.Wait(s.t, n, 5*time.Second)
	if len(got) != n {
		s.t.Fatalf("%d emails sent, want %d", len(got), n)
	}
	return got
}

func failed(recipient, id string) hnotify.Publication {
	return hnotify.Publication{RecipientID: recipient, ID: id, Sequence: next(), Kind: paymentFailed, CreatedAt: time.Now(),
		Data: json.RawMessage(`{"title":"Your payment failed","body":"We could not charge your card.","brand":"merchant-1",
"fields":[{"key":"amount","label":"Amount","value":"12.50 USD"}],"link":{"label":"Update your card","url":"https://shop.example/billing"}}`)}
}

func offered(recipient, id string) hnotify.Publication {
	return hnotify.Publication{RecipientID: recipient, ID: id, Sequence: next(), Kind: offer, CreatedAt: time.Now(),
		Data: json.RawMessage(`{"title":"Half price this week","body":"Every plan is half price until Sunday."}`)}
}

// posted is a producer route body, as the signed HTTP publisher sends it.
func posted(t *testing.T, changes ...hnotify.Publication) map[string]any {
	t.Helper()
	ms, err := notify.Publications(changes)
	must(t, err)
	return batch(ms...)
}

// A notice published in process is an inbox entry and an email in the
// merchant's brand, rendered from its title, body, fields and link. An update
// marks it unread again but sends nothing more; a kind without a rule stays
// in the inbox.
func TestInProcessNoticeIsInboxEntryAndEmail(t *testing.T) {
	s := sending(t)
	billing := s.publisher("site", "billing")
	n := failed(alice, "subscription:1:payment_failed")
	publish(t, billing, n)
	if got := ids(s.list("alice", "")); len(got) != 1 || got[0] != n.ID {
		t.Fatalf("inbox %v", got)
	}
	if s.send() != 1 {
		t.Fatal("the notice was not queued")
	}
	got := s.mails(1)[0]
	if got.To[0] != "alice@example.com" || got.Subject != "Your payment failed" {
		t.Fatalf("sent %q to %v", got.Subject, got.To)
	}
	for _, want := range []string{"We could not charge your card.", "Amount: 12.50 USD", "Update your card: https://shop.example/billing"} {
		if !strings.Contains(got.Text, want) {
			t.Fatalf("text lacks %q:\n%s", want, got.Text)
		}
	}
	if !strings.Contains(got.HTML, "https://merchant-one.example/logo.png") {
		t.Fatalf("not in the merchant's brand:\n%s", got.HTML)
	}
	if got.Header.Get("List-Unsubscribe") != "" {
		t.Fatal("a transactional email carries an unsubscribe")
	}

	item := s.list("alice", "").Items[0]
	s.call("PUT", "/me/notifications/"+item.ID+"/read", "alice", nil).want(t, http.StatusOK, "")
	update := failed(alice, n.ID)
	update.Data = json.RawMessage(`{"title":"Your payment failed again"}`)
	publish(t, billing, update)
	if got := s.list("alice", "").Items[0]; got.ReadAt != nil {
		t.Fatal("the update left the notice read")
	}
	other := notice(alice, "subscription:1:note")
	other.Kind = "openrails.note"
	publish(t, billing, other)
	if s.send() != 0 {
		t.Fatal("an update or a kind without a rule was sent")
	}
	s.mails(1)
}

// The same over the signed webhook; a replayed batch sends nothing twice, and
// a batch with a bad signature is refused and sends nothing.
func TestWebhookNoticeIsInboxEntryAndEmailOnce(t *testing.T) {
	s := sending(t)
	body := posted(t, failed(alice, "subscription:2:payment_failed"))
	s.deliver("billing", merchantSecret, time.Now(), body).want(t, http.StatusNoContent, "")
	s.deliver("billing", merchantSecret, time.Now(), body).want(t, http.StatusNoContent, "")
	if got := ids(s.list("alice", "")); len(got) != 1 {
		t.Fatalf("inbox %v", got)
	}
	if n := s.send(); n != 1 {
		t.Fatalf("claimed %d sends, want one", n)
	}
	if got := s.mails(1)[0]; got.To[0] != "alice@example.com" || got.Subject != "Your payment failed" {
		t.Fatalf("sent %q to %v", got.Subject, got.To)
	}
	s.deliver("billing", merchantSecret, time.Now(), body).want(t, http.StatusNoContent, "")
	if s.send() != 0 {
		t.Fatal("a replay was queued again")
	}

	forged := posted(t, failed(bob, "subscription:3:payment_failed"))
	s.deliver("billing", webhook.NewSecret(), time.Now(), forged).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	s.deliver("billing", "", time.Now(), forged).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	if got := s.list("bob", "").Items; len(got) != 0 || s.send() != 0 {
		t.Fatalf("a refused batch was applied: %+v", got)
	}
	s.mails(1)
}

// A notice withdrawn before its email went out is never emailed; a new
// problem under the same notice after it is.
func TestWithdrawnNoticeIsNotEmailed(t *testing.T) {
	s := sending(t)
	billing := s.publisher("site", "billing")
	n := failed(alice, "subscription:4:payment_failed")
	publish(t, billing, n)
	withdraw(t, billing, withdrawal(alice, n.ID))
	if s.send() != 0 {
		t.Fatal("a withdrawn notice was sent")
	}
	s.mails(0)
	records, err := s.out.List(t.Context(), outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(records) != 0 {
		t.Fatalf("a withdrawn notice is still queued: %+v", records)
	}
	publish(t, billing, failed(alice, n.ID))
	if s.send() != 1 {
		t.Fatal("a new problem after the withdrawal was not sent")
	}
	s.mails(1)
}

// A notice its producer marks livemode false, as OpenRails marks a fact on a
// test PSP, is an inbox entry but is never emailed or texted, in process or
// over the webhook; one marked live, or unmarked, is sent as its rule says.
func TestATestModeNoticeIsShownButNeverSent(t *testing.T) {
	s := sending(t)
	billing := s.publisher("site", "billing")
	inTest := func(n hnotify.Publication, live string) hnotify.Publication {
		var data map[string]any
		must(t, json.Unmarshal(n.Data, &data))
		if live != "" {
			data["livemode"] = live == "true"
		}
		raw, err := json.Marshal(data)
		must(t, err)
		n.Data = raw
		return n
	}
	test := inTest(failed(alice, "subscription:7:payment_failed"), "false")
	publish(t, billing, test)
	s.deliver("billing", merchantSecret, time.Now(), posted(t, inTest(failed(bob, "subscription:8:payment_failed"), "false"))).
		want(t, http.StatusNoContent, "")
	if got := ids(s.list("alice", "")); len(got) != 1 || got[0] != test.ID {
		t.Fatalf("a test notice is not in the inbox: %v", got)
	}
	if got := ids(s.list("bob", "")); len(got) != 1 {
		t.Fatalf("a test notice over the webhook is not in the inbox: %v", got)
	}
	if s.send() != 0 {
		t.Fatal("a test notice was queued to send")
	}
	s.mails(0)

	publish(t, billing, inTest(failed(alice, "subscription:9:payment_failed"), "true"))
	publish(t, billing, failed(bob, "subscription:10:payment_failed"))
	if s.send() != 2 {
		t.Fatal("a live or unmarked notice was not sent")
	}
	s.mails(2)
}

// A marketing notice is emailed only to people who opted in, with a one-click
// unsubscribe; a transactional one ignores the flag.
func TestMarketingNeedsOptInAndTransactionalDoesNot(t *testing.T) {
	s := sending(t)
	store, err := s.inbox.Store("site")
	must(t, err)
	must(t, store.SetMarketing(t.Context(), bob, true))
	billing := s.publisher("site", "billing")
	publish(t, billing, offered(alice, "offer:1"), offered(bob, "offer:1"))
	if got := ids(s.list("alice", "")); len(got) != 1 {
		t.Fatalf("alice's inbox %v", got)
	}
	if n := s.send(); n != 1 {
		t.Fatalf("claimed %d sends, want bob's alone", n)
	}
	got := s.mails(1)[0]
	if got.To[0] != "bob@example.com" || got.Subject != "Half price this week" {
		t.Fatalf("sent %q to %v", got.Subject, got.To)
	}
	link := strings.Trim(got.Header.Get("List-Unsubscribe"), "<>")
	if !strings.HasPrefix(link, unsubscribeAt+"/unsubscribe/") || got.Header.Get("List-Unsubscribe-Post") != "List-Unsubscribe=One-Click" ||
		!strings.Contains(got.Text, "Unsubscribe: "+link) {
		t.Fatalf("no one-click unsubscribe: %q\n%s", link, got.Text)
	}

	must(t, store.SetMarketing(t.Context(), alice, false))
	publish(t, billing, failed(alice, "subscription:5:payment_failed"))
	if s.send() != 1 {
		t.Fatal("a transactional notice waited for marketing consent")
	}
	s.mails(2)
}

// The unsubscribe header (a mail client's one-click POST) and the footer link
// (a person's browser) each clear the flag; a link scanner's GET does not,
// and a forged link is refused.
func TestUnsubscribeClearsTheFlag(t *testing.T) {
	s := sending(t)
	store, err := s.inbox.Store("site")
	must(t, err)
	must(t, store.SetMarketing(t.Context(), bob, true))
	billing := s.publisher("site", "billing")
	publish(t, billing, offered(bob, "offer:2"))
	s.send()
	link := strings.Trim(s.mails(1)[0].Header.Get("List-Unsubscribe"), "<>")
	local := s.url + strings.TrimPrefix(link, unsubscribeAt)
	post := func(target string) response {
		t.Helper()
		req, err := http.NewRequestWithContext(t.Context(), "POST", target, strings.NewReader(url.Values{"List-Unsubscribe": {"One-Click"}}.Encode()))
		must(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return s.do(req)
	}
	consent := func() notify.Consent {
		t.Helper()
		c, err := store.Marketing(t.Context(), bob)
		must(t, err)
		return c
	}

	post(local).want(t, http.StatusOK, "")
	if c := consent(); c.OptedIn || c.SetAt == nil {
		t.Fatalf("the header's POST left %+v", c)
	}
	publish(t, billing, offered(bob, "offer:3"))
	if s.send() != 0 {
		t.Fatal("an offer went to a person who unsubscribed")
	}

	must(t, store.SetMarketing(t.Context(), bob, true))
	req, err := http.NewRequestWithContext(t.Context(), "GET", local, nil)
	must(t, err)
	page := s.do(req).want(t, http.StatusOK, "")
	if !consent().OptedIn || !strings.Contains(string(page.body), `method="post"`) {
		t.Fatalf("a GET unsubscribed, or shows no form: %s", page.body)
	}
	post(local).want(t, http.StatusOK, "")
	if consent().OptedIn {
		t.Fatal("the link's form left the flag set")
	}

	// Another signature, and a token naming alice under bob's signature.
	payload, sig, _ := strings.Cut(strings.TrimPrefix(local, s.url+"/unsubscribe/"), ".")
	other := map[bool]string{true: "B", false: "A"}[sig[0] == 'A'] + sig[1:]
	post(s.url+"/unsubscribe/"+payload+"."+other).want(t, http.StatusBadRequest, "")
	ali, err := uuid.MustParse(alice).MarshalBinary()
	must(t, err)
	post(s.url+"/unsubscribe/"+base64.RawURLEncoding.EncodeToString(append(ali, "site"...))+"."+sig).want(t, http.StatusBadRequest, "")
	post(s.url+"/unsubscribe/"+strings.Repeat("a", 40)).want(t, http.StatusBadRequest, "")
}

// A host serving two merchants' customers reads each notice's recipient from
// the directory of the notice's origin: the same person is reached at each
// merchant's address for that merchant's notices, and one a merchant's
// directory does not hold is shown the notice but sent nothing.
func TestEachOriginsNoticesReadItsOwnDirectory(t *testing.T) {
	directories := map[string]map[string]message.Recipient{
		"merchant-1": {alice: {Email: "alice@merchant-one.example"}, bob: {Email: "bob@merchant-one.example"}},
		"merchant-2": {alice: {Email: "alice@merchant-two.example"}},
	}
	var asked []message.Scope
	contacts := message.ContactsFunc(func(_ context.Context, scope message.Scope, users []string) (map[string]message.Recipient, error) {
		asked = append(asked, scope)
		found := map[string]message.Recipient{}
		for _, u := range users {
			if r, ok := directories[scope.Tenant][u]; ok && scope.Issuer == "" {
				found[u] = r
			}
		}
		return found, nil
	})
	merchant := func(name, scope string) inbox.Producer {
		return inbox.Producer{Name: name, Origin: notify.OriginScope{System: "openrails", Scope: scope},
			Visibility: notify.VisibilityTenant, Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}
	}
	s := sendingWith(t, contacts, merchant("one", "merchant-1"), merchant("two", "merchant-2"))
	publish(t, s.publisher("site", "one"), failed(alice, "subscription:20:payment_failed"))
	publish(t, s.publisher("site", "two"), failed(alice, "subscription:21:payment_failed"), failed(bob, "subscription:22:payment_failed"))
	if got := ids(s.list("bob", "")); len(got) != 1 {
		t.Fatalf("bob's notice from the second merchant is not in the inbox: %v", got)
	}
	if n := s.send(); n != 2 {
		t.Fatalf("claimed %d sends, want alice's two", n)
	}
	sent := map[string]bool{}
	for _, m := range s.mails(2) {
		sent[m.To[0]] = true
	}
	if !sent["alice@merchant-one.example"] || !sent["alice@merchant-two.example"] {
		t.Fatalf("sent to %v, want alice at each merchant's address", sent)
	}
	for _, scope := range asked {
		if scope.Tenant != "merchant-1" && scope.Tenant != "merchant-2" || scope.Issuer != "" {
			t.Fatalf("the directory was asked with %+v, not a notice's origin", scope)
		}
	}
}
