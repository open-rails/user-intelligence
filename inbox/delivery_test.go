package inbox_test

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/url"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
)

const (
	paymentFailed = "openrails.payment_method_failed"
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
	return sendingWith(t, contacts, nil, billing)
}

// sendingWith is sending with the host's directory and producers given.
func sendingWith(t *testing.T, contacts message.Contacts, hold outbox.MessageHold, producers ...inbox.Producer) *sender {
	t.Helper()
	pool, schema := database(t)
	must(t, outbox.Migrate(t.Context(), pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"},
		Brands: map[string]email.Brand{"merchant-1": {Name: "Merchant One", Logo: email.Logo{URL: "https://merchant-one.example/logo.png"}}}})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mail, HoldMessage: hold})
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
	n := failed(alice, "subscription:1:payment_method_failed")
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
	body := posted(t, failed(alice, "subscription:2:payment_method_failed"))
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

	forged := posted(t, failed(bob, "subscription:3:payment_method_failed"))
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
	n := failed(alice, "subscription:4:payment_method_failed")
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

func TestWithdrawalCancelsNoticeHeldAtClaim(t *testing.T) {
	producer := inbox.Producer{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant"},
		Visibility: notify.VisibilityTenant, Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}
	contacts := message.ContactsFunc(func(context.Context, message.Scope, []string) (map[string]message.Recipient, error) {
		return map[string]message.Recipient{alice: {Email: "alice@example.com"}}, nil
	})
	readOnly := false
	var s *sender
	s = sendingWith(t, contacts, func(ctx context.Context, m outbox.DeliveryMessage) bool {
		ctx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		store, err := s.inbox.Store(m.Scope)
		must(t, err)
		_, err = store.Marketing(ctx, m.UserID)
		must(t, err)
		return readOnly && m.Origin == producer.Origin
	}, producer)
	p := s.publisher("site", "billing")
	n := failed(alice, "subscription:held:payment_method_failed")
	publish(t, p, n)
	readOnly = true
	if got := s.send(); got != 1 {
		t.Fatalf("claimed %d, want 1", got)
	}
	held, err := s.out.ListDeliveries(t.Context(), outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 1 {
		t.Fatalf("held %d emails, want 1", len(held.Items))
	}
	withdraw(t, p, withdrawal(alice, n.ID))
	rows, err := s.out.ListDeliveries(t.Context(), outbox.ListDeliveriesOptions{})
	must(t, err)
	if items := s.list("alice", "").Items; len(items) != 0 || len(rows.Items) != 0 {
		t.Fatalf("withdrawal left inbox items %+v or deliveries %+v", items, rows.Items)
	}
	s.mails(0)
}

func TestIneligibleBillingUpdateArrivesFirst(t *testing.T) {
	const incident = "openrails.incident"
	for _, tc := range []struct{ kind, severity string }{{paymentFailed, ""}, {incident, "critical"}} {
		t.Run(tc.kind, func(t *testing.T) {
			var lookups int
			contacts := message.ContactsFunc(func(context.Context, message.Scope, []string) (map[string]message.Recipient, error) {
				lookups++
				return map[string]message.Recipient{alice: {Email: "alice@example.com"}}, nil
			})
			s := sendingWith(t, contacts, nil, inbox.Producer{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant"},
				Visibility: notify.VisibilityTenant, Rules: map[string]inbox.Rule{tc.kind: {Email: true, Severity: tc.severity}}})
			p := s.publisher("site", "billing")
			first := failed(alice, "latest-first")
			first.Kind, first.Severity = tc.kind, tc.severity
			update := first
			update.Sequence = next()
			update.Data = json.RawMessage(`{"title":"Billing retry","email_eligible":false}`)
			publish(t, p, update)
			if lookups != 0 {
				t.Fatalf("ineligible update looked up email contacts %d times", lookups)
			}
			publish(t, p, first)
			items := s.list("alice", "").Items
			if len(items) != 1 || !strings.Contains(string(items[0].Data), "Billing retry") {
				t.Fatalf("expected the retry in the inbox, got %+v", items)
			}
			rows, err := s.out.ListDeliveries(t.Context(), outbox.ListDeliveriesOptions{})
			must(t, err)
			if len(rows.Items) != 0 {
				t.Fatalf("ineligible update created deliveries: %+v", rows.Items)
			}
			withdraw(t, p, withdrawal(alice, update.ID))
			if items := s.list("alice", "").Items; len(items) != 0 {
				t.Fatalf("withdrawal left inbox items %+v", items)
			}
		})
	}
}

func TestIncidentEmailsOncePerActiveCycle(t *testing.T) {
	const kind = "openrails.incident"
	var lookups int
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, _ []string) (map[string]message.Recipient, error) {
		lookups++
		return map[string]message.Recipient{alice: {Email: "alice@example.com"}}, nil
	})
	s := sendingWith(t, contacts, nil, inbox.Producer{
		Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Scope: "site", Secrets: []string{merchantSecret}},
		Rules: map[string]inbox.Rule{kind: {Email: true, Severity: "critical", LinkBaseURL: "https://shop.example/en/admin/billing"}},
	})
	billing := s.publisher("site", "billing")
	n := hnotify.Publication{RecipientID: alice, ID: "incident:1", Sequence: next(), Kind: kind,
		CreatedAt: time.Now(), ActionRequested: true, Severity: "high",
		Data: json.RawMessage(`{"title":"Billing incident","body":"Check the provider.","link":"/ops/incidents/in_1#merchant=merchant-1"}`)}
	publish(t, billing, n)
	items := s.list("alice", "").Items
	if len(items) != 1 || items[0].Severity != "high" || lookups != 0 || s.send() != 0 {
		t.Fatalf("high publication should only update the inbox: items=%+v, lookups=%d", items, lookups)
	}

	n.Sequence, n.Severity = next(), "critical"
	s.deliver("billing", merchantSecret, time.Now(), posted(t, n)).want(t, http.StatusNoContent, "")
	publish(t, billing, n)
	items = s.list("alice", "").Items
	if len(items) != 1 || items[0].Severity != "critical" || s.send() != 1 {
		t.Fatalf("critical escalation should update one item and send one email: %+v", items)
	}
	if mail := s.mails(1)[0]; !strings.Contains(mail.Text, "https://shop.example/en/admin/billing/ops/incidents/in_1#merchant=merchant-1") {
		t.Fatalf("critical email is missing the incident link: %s", mail.Text)
	}
	n.Sequence, n.Data = next(), json.RawMessage(`{"title":"Updated billing incident"}`)
	publish(t, billing, n)
	n.Sequence, n.Severity = next(), "high"
	publish(t, billing, n)
	n.Sequence, n.Severity = next(), "critical"
	publish(t, billing, n)
	if s.send() != 0 {
		t.Fatal("a refresh or re-escalation of the active notice queued another email")
	}

	withdraw(t, billing, withdrawal(alice, n.ID))
	publish(t, billing, n)
	if items := s.list("alice", "").Items; len(items) != 0 || s.send() != 0 {
		t.Fatalf("an earlier publication revived the withdrawn notice: %+v", items)
	}
	n.Sequence = next()
	publish(t, billing, n)
	if s.send() != 1 {
		t.Fatal("the first critical publication of the next cycle did not queue an email")
	}
	s.mails(2)
}

func TestIncidentWithdrawnInEscalationBatchDoesNotEmail(t *testing.T) {
	const kind = "openrails.incident"
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, _ []string) (map[string]message.Recipient, error) {
		return map[string]message.Recipient{alice: {Email: "alice@example.com"}}, nil
	})
	s := sendingWith(t, contacts, nil, inbox.Producer{
		Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Scope: "site", Secrets: []string{merchantSecret}},
		Rules: map[string]inbox.Rule{kind: {Email: true, Severity: "critical"}},
	})
	billing := s.publisher("site", "billing")
	n := hnotify.Publication{RecipientID: alice, ID: "incident:closed", Sequence: next(), Kind: kind,
		CreatedAt: time.Now(), ActionRequested: true, Severity: "high", Data: json.RawMessage(`{"title":"Billing incident"}`)}
	publish(t, billing, n)
	n.Sequence, n.Severity = next(), "critical"
	mutations, err := notify.Publications([]hnotify.Publication{n})
	must(t, err)
	withdrawals, err := notify.Withdrawals([]hnotify.Withdrawal{withdrawal(alice, n.ID)})
	must(t, err)
	mutations = append(mutations, withdrawals...)
	s.deliver("billing", merchantSecret, time.Now(), batch(mutations...)).want(t, http.StatusNoContent, "")
	if items := s.list("alice", "").Items; len(items) != 0 || s.send() != 0 {
		t.Fatalf("the batch withdrew the incident, want no item or queued email: %+v", items)
	}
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
	test := inTest(failed(alice, "subscription:7:payment_method_failed"), "false")
	publish(t, billing, test)
	s.deliver("billing", merchantSecret, time.Now(), posted(t, inTest(failed(bob, "subscription:8:payment_method_failed"), "false"))).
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

	publish(t, billing, inTest(failed(alice, "subscription:9:payment_method_failed"), "true"))
	publish(t, billing, failed(bob, "subscription:10:payment_method_failed"))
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
	publish(t, billing, failed(alice, "subscription:5:payment_method_failed"))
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
	s := sendingWith(t, contacts, nil, merchant("one", "merchant-1"), merchant("two", "merchant-2"))
	publish(t, s.publisher("site", "one"), failed(alice, "subscription:20:payment_method_failed"))
	publish(t, s.publisher("site", "two"), failed(alice, "subscription:21:payment_method_failed"), failed(bob, "subscription:22:payment_method_failed"))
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

// Contacts.Recipients is called outside any Postgres transaction or FOR UPDATE
// lock, on both in-process Publish and signed webhook delivery, and is skipped
// for withdrawals, unruled kinds and livemode:false notices.
func TestContactsCalledOutsideTransactionAndLocks(t *testing.T) {
	pool, schema := database(t)
	must(t, outbox.Migrate(t.Context(), pool, schema))
	cfg := pool.Config()
	cfg.MaxConns = 1
	single, err := pgxpool.NewWithConfig(t.Context(), cfg)
	must(t, err)
	t.Cleanup(single.Close)

	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: single, Schema: schema, Scope: "site", Email: mail})
	must(t, err)

	var calls atomic.Int32
	contacts := message.ContactsFunc(func(ctx context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		calls.Add(1)
		// MaxConns == 1: if the inbox held a DB transaction open during
		// Contacts.Recipients, acquiring a connection here would block until timeout.
		probeCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
		defer cancel()
		var locks int
		err := single.QueryRow(probeCtx, `SELECT count(*) FROM pg_locks l
JOIN pg_class c ON c.oid = l.relation
JOIN pg_namespace n ON n.oid = c.relnamespace
WHERE n.nspname = $1 AND c.relname IN ('notifications', 'notification_recipients') AND l.mode LIKE '%Row%'`, schema).Scan(&locks)
		if err != nil {
			t.Errorf("Contacts.Recipients ran while the pool's sole connection was held by a tx: %v", err)
			return nil, err
		}
		if locks != 0 {
			t.Errorf("Contacts.Recipients saw %d row locks held on inbox tables", locks)
		}
		found := map[string]message.Recipient{}
		for _, u := range users {
			if u == alice {
				found[u] = message.Recipient{Email: "alice@example.com"}
			}
		}
		return found, nil
	})
	billing := inbox.Producer{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Scope: "site", Secrets: []string{merchantSecret}},
		Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}
	s := mount(t, inbox.Config{Pool: single, Schema: schema, Producers: []inbox.Producer{billing}, Outbox: out, Contacts: contacts},
		map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}})

	// In-process Publish calls Contacts outside the tx.
	pub := s.publisher("site", "billing")
	publish(t, pub, failed(alice, "subscription:tx1:payment_method_failed"))
	if calls.Load() != 1 {
		t.Fatalf("contacts calls %d, want 1", calls.Load())
	}

	// Webhook delivery also calls Contacts outside the tx.
	s.deliver("billing", merchantSecret, time.Now(), posted(t, failed(alice, "subscription:tx2:payment_method_failed"))).want(t, http.StatusNoContent, "")
	if calls.Load() != 2 {
		t.Fatalf("contacts calls %d, want 2", calls.Load())
	}

	// Withdrawals, unruled kinds, and livemode:false do not call Contacts at all.
	withdraw(t, pub, withdrawal(alice, "subscription:tx1:payment_method_failed"))
	unruled := notice(alice, "subscription:tx3:note")
	unruled.Kind = "openrails.note"
	publish(t, pub, unruled)
	testNotice := failed(alice, "subscription:tx4:payment_method_failed")
	testNotice.Data = json.RawMessage(`{"title":"Test","body":"Test body","livemode":false}`)
	publish(t, pub, testNotice)
	if calls.Load() != 2 {
		t.Fatalf("contacts called %d times, want still 2 after withdrawal/unruled/livemode:false", calls.Load())
	}

	n, err := out.Process(t.Context())
	must(t, err)
	if n != 1 {
		t.Fatalf("claimed %d sends, want 1 (tx2 only, tx1 cancelled)", n)
	}
	srv.Wait(t, 1, 5*time.Second)
}

// Inbox.EraseUserTx erases crm.outbox rows (queued, sent and failed) atomically
// in the same transaction as the inbox and feedback, isolated by scope and user.
func TestEraseUserTxErasesOutboxAtomicallyAndMultiScope(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	srv := smtptest.Start(t, smtptest.Options{RefuseRecipient: func(to string) string {
		if to == "fail-alice@example.com" {
			return "550 5.1.1 user unknown"
		}
		return ""
	}})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	// Multi-scope outbox with NO hardcoded default Scope.
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Email: mail})
	must(t, err)

	var failAlice atomic.Bool
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			switch u {
			case alice:
				if failAlice.Load() {
					found[u] = message.Recipient{Email: "fail-alice@example.com"}
				} else {
					found[u] = message.Recipient{Email: "alice@example.com"}
				}
			case bob:
				found[u] = message.Recipient{Email: "bob@example.com"}
			}
		}
		return found, nil
	})
	prod := inbox.Producer{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant, Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, Producers: []inbox.Producer{prod}, Outbox: out, Contacts: contacts}, map[string]inbox.Viewer{
		"alice-a": {Scope: "tenant-a", UserID: alice},
		"bob-a":   {Scope: "tenant-a", UserID: bob},
		"alice-b": {Scope: "tenant-b", UserID: alice},
	})

	pubA := s.publisher("tenant-a", "billing")
	pubB := s.publisher("tenant-b", "billing")

	// Produce sent, failed, and queued rows for alice in tenant-a; plus bob in
	// tenant-a and alice in tenant-b.
	publish(t, pubA, failed(alice, "sub:sent"), failed(bob, "sub:bob"))
	publish(t, pubB, failed(alice, "sub:other-scope"))
	failAlice.Store(true)
	publish(t, pubA, failed(alice, "sub:failed"))
	n, err := out.Process(ctx)
	must(t, err)
	if n != 4 {
		t.Fatalf("claimed %d, want 4", n)
	}
	failAlice.Store(false)
	publish(t, pubA, failed(alice, "sub:queued"))

	// Record feedback for alice in tenant-a too.
	fbA, err := s.inbox.Feedback("tenant-a")
	must(t, err)
	_, err = fbA.Record(ctx, feedback.Input{CustomerID: alice, Prompt: "cancellation", Text: "Leaving.", Producer: feedback.ProducerCustomer})
	must(t, err)

	// Verify outbox rows are isolated per inbox scope (NOT dumped into one scope).
	outA, err := out.ForScope("tenant-a")
	must(t, err)
	outB, err := out.ForScope("tenant-b")
	must(t, err)
	recsA, err := outA.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsA) != 3 {
		t.Fatalf("tenant-a alice outbox records %+v, want 3 (sent, failed, queued)", recsA)
	}
	recsB, err := outB.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsB) != 1 {
		t.Fatalf("tenant-b alice outbox records %+v, want 1", recsB)
	}

	// Withdrawal in tenant-b never cancels tenant-a's queued send.
	withdraw(t, pubB, withdrawal(alice, "sub:queued"))
	recsA, err = outA.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsA) != 3 {
		t.Fatalf("tenant-b withdrawal cancelled tenant-a outbox: %+v", recsA)
	}

	// Rolled-back EraseUserTx leaves inbox, feedback and outbox untouched.
	tx, err := pool.Begin(ctx)
	must(t, err)
	must(t, s.inbox.EraseUserTx(ctx, tx, "tenant-a", strings.ToUpper(alice)))
	must(t, tx.Rollback(ctx))
	recsA, err = outA.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsA) != 3 {
		t.Fatalf("rolled-back EraseUserTx deleted outbox rows: %+v", recsA)
	}

	// Committed EraseUserTx atomically deletes alice's inbox, feedback text and
	// all outbox rows (queued, sent, failed) in tenant-a only.
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return s.inbox.EraseUserTx(ctx, tx, "tenant-a", strings.ToUpper(alice))
	}))
	if got := s.list("alice-a", "").Items; len(got) != 0 {
		t.Fatalf("alice-a inbox left %+v", got)
	}
	recsA, err = outA.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsA) != 0 {
		t.Fatalf("alice-a outbox rows survived erasure: %+v", recsA)
	}
	bobRecs, err := outA.List(ctx, outbox.ListOptions{UserID: bob})
	must(t, err)
	if len(bobRecs) != 1 {
		t.Fatalf("bob-a outbox was touched by alice erasure: %+v", bobRecs)
	}
	recsB, err = outB.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsB) != 1 {
		t.Fatalf("alice-b outbox was touched by tenant-a erasure: %+v", recsB)
	}
	if got := s.list("alice-b", "").Items; len(got) != 1 {
		t.Fatalf("alice-b inbox was touched: %+v", got)
	}

	// EraseUser (own tx) also erases outbox in tenant-b.
	must(t, s.inbox.EraseUser(ctx, "tenant-b", alice))
	recsB, err = outB.List(ctx, outbox.ListOptions{UserID: alice})
	must(t, err)
	if len(recsB) != 0 {
		t.Fatalf("alice-b outbox survived EraseUser: %+v", recsB)
	}
}

// Multi-merchant producers propagate both Tenant and Issuer to
// Contacts.Recipients (defaulting Tenant to Origin.Scope when unset).
func TestMultiMerchantContactsScopeAndIssuerPropagation(t *testing.T) {
	directories := map[message.Scope]map[string]message.Recipient{
		{Tenant: "merchant-1", Issuer: ""}:                                      {alice: {Email: "alice@default.example"}},
		{Tenant: "merchant-2", Issuer: "https://auth.merchant-two.example"}:     {alice: {Email: "alice@issuer-two.example"}},
		{Tenant: "group-uuid-3", Issuer: "https://auth.merchant-three.example"}: {alice: {Email: "alice@issuer-three.example"}},
	}
	var asked []message.Scope
	contacts := message.ContactsFunc(func(_ context.Context, scope message.Scope, users []string) (map[string]message.Recipient, error) {
		asked = append(asked, scope)
		found := map[string]message.Recipient{}
		for _, u := range users {
			if r, ok := directories[scope][u]; ok {
				found[u] = r
			}
		}
		return found, nil
	})
	p1 := inbox.Producer{Name: "m1", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant, Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}
	p2 := inbox.Producer{Name: "m2", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-2"},
		Visibility: notify.VisibilityTenant, Contacts: message.Scope{Issuer: "https://auth.merchant-two.example"},
		Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}
	p3 := inbox.Producer{Name: "m3", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-3-slug"},
		Visibility: notify.VisibilityTenant, Contacts: message.Scope{Tenant: "group-uuid-3", Issuer: "https://auth.merchant-three.example"},
		Rules: map[string]inbox.Rule{paymentFailed: {Email: true}}}

	s := sendingWith(t, contacts, nil, p1, p2, p3)
	publish(t, s.publisher("site", "m1"), failed(alice, "sub:m1"))
	publish(t, s.publisher("site", "m2"), failed(alice, "sub:m2"))
	publish(t, s.publisher("site", "m3"), failed(alice, "sub:m3"))
	if n := s.send(); n != 3 {
		t.Fatalf("claimed %d, want 3", n)
	}
	sent := map[string]bool{}
	for _, m := range s.mails(3) {
		sent[m.To[0]] = true
	}
	for _, want := range []string{"alice@default.example", "alice@issuer-two.example", "alice@issuer-three.example"} {
		if !sent[want] {
			t.Fatalf("missing email to %s; got %v", want, sent)
		}
	}
	wantScopes := map[message.Scope]bool{
		{Tenant: "merchant-1", Issuer: ""}:                                      false,
		{Tenant: "merchant-2", Issuer: "https://auth.merchant-two.example"}:     false,
		{Tenant: "group-uuid-3", Issuer: "https://auth.merchant-three.example"}: false,
	}
	for _, sc := range asked {
		if _, ok := wantScopes[sc]; !ok {
			t.Fatalf("unexpected Contacts scope %+v", sc)
		}
		wantScopes[sc] = true
	}
	for sc, seen := range wantScopes {
		if !seen {
			t.Fatalf("Contacts was never asked with %+v", sc)
		}
	}
}

// Wildcard delivery rules support "<prefix>.*" and "*" with exact > longest
// prefix > "*" precedence, and invalid patterns are refused at inbox.New.
func TestWildcardDeliveryRules(t *testing.T) {
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			if u == alice {
				found[u] = message.Recipient{Email: "alice@example.com"}
			}
		}
		return found, nil
	})
	billing := inbox.Producer{
		Name:       "billing",
		Origin:     notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules: map[string]inbox.Rule{
			"openrails.*":                   {Email: true},
			"openrails.promo.*":             {Email: true, Marketing: true},
			"openrails.promo.transactional": {Email: true},
		},
	}
	catchAll := inbox.Producer{
		Name:       "catchall",
		Origin:     notify.OriginScope{System: "custom", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules: map[string]inbox.Rule{
			"*":              {Email: true},
			"custom.promo.*": {Email: true, Marketing: true},
		},
	}
	s := sendingWith(t, contacts, nil, billing, catchAll)
	pub := s.publisher("site", "billing")
	pubAll := s.publisher("site", "catchall")

	pubKind := func(p hnotify.Publisher, id, kind string) {
		t.Helper()
		n := failed(alice, id)
		n.Kind = kind
		publish(t, p, n)
	}

	// Alice has NOT opted in to marketing.
	// 1. "openrails.*" matches "openrails.payment_method_failed" (transactional -> sent).
	pubKind(pub, "w:1", "openrails.payment_method_failed")
	// 2. "openrails.*" does NOT match "contentkit.foo" or "openrails_extra.foo".
	pubKind(pub, "w:2", "contentkit.foo")
	pubKind(pub, "w:3", "openrails_extra.foo")
	// 3. Longest prefix "openrails.promo.*" overrides "openrails.*" (marketing -> skipped without opt-in).
	pubKind(pub, "w:4", "openrails.promo.summer")
	// 4. Exact "openrails.promo.transactional" overrides "openrails.promo.*" (transactional -> sent).
	pubKind(pub, "w:5", "openrails.promo.transactional")
	// 5. Catch-all "*" matches "anything.else" (transactional -> sent), while "custom.promo.*" overrides "*" (marketing -> skipped).
	pubKind(pubAll, "w:6", "anything.else")
	pubKind(pubAll, "w:7", "custom.promo.deal")

	if n := s.send(); n != 3 {
		t.Fatalf("claimed %d sends, want 3 (w:1, w:5, w:6)", n)
	}
	s.mails(3)

	// Invalid wildcard patterns are rejected at inbox.New.
	pool, schema := database(t)
	must(t, outbox.Migrate(t.Context(), pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mail})
	must(t, err)
	for _, bad := range []string{"", ".*", "openrails*", "openrails.*.*", "openrails.*.failed", "OpenRails.*", "openrails..*"} {
		_, err := inbox.New(inbox.Config{
			Pool: pool, Schema: schema, Outbox: out, Contacts: contacts,
			Producers: []inbox.Producer{{
				Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "m"}, Visibility: notify.VisibilityTenant,
				Rules: map[string]inbox.Rule{bad: {Email: true}},
			}},
		})
		if err == nil {
			t.Errorf("invalid wildcard rule key %q was accepted", bad)
		}
	}
}

// Config.BrandFrom, Producer.From and Config.Greeting customize the email's
// From address and optional greeting paragraph while preserving defaults when unset.
func TestPerBrandFromAndGreeting(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <default@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{
		Transport: server,
		Brand:     email.Brand{Name: "Shop"},
		Brands:    map[string]email.Brand{"merchant-1": {Name: "Merchant One"}},
	})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mail})
	must(t, err)
	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			switch u {
			case alice:
				found[u] = message.Recipient{Name: "Alice", Email: "alice@example.com"}
			case bob:
				found[u] = message.Recipient{Email: "bob@example.com"}
			}
		}
		return found, nil
	})
	withFrom := inbox.Producer{
		Name: "branded", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"}, Visibility: notify.VisibilityTenant,
		From:  &message.Address{Name: "Producer Billing", Email: "notices@producer.example"},
		Rules: map[string]inbox.Rule{"openrails.*": {Email: true}},
	}
	plain := inbox.Producer{
		Name: "plain", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-2"}, Visibility: notify.VisibilityTenant,
		Rules: map[string]inbox.Rule{"openrails.*": {Email: true}},
	}
	s := mount(t, inbox.Config{
		Pool: pool, Schema: schema, Outbox: out, Contacts: contacts,
		BrandFrom: map[string]message.Address{"merchant-1": {Name: "Merchant One", Email: "billing@merchant-one.example"}},
		Greeting: func(name, locale string) string {
			if locale == "de" {
				return "Hallo " + name + ","
			}
			return "Hi " + name + ","
		},
		Producers: []inbox.Producer{withFrom, plain},
	}, map[string]inbox.Viewer{"alice": {Scope: "site", UserID: alice}, "bob": {Scope: "site", UserID: bob}})

	// 1. BrandFrom beats Producer.From; German greeting prepended for Alice.
	n1 := failed(alice, "from:brand")
	n1.Data = json.RawMessage(`{"title":"Zahlung fehlgeschlagen","body":"Karte abgelehnt.","brand":"merchant-1","locale":"de"}`)
	publish(t, s.publisher("site", "branded"), n1)

	// 2. Without matching brand, Producer.From applies; English greeting prepended for Alice.
	n2 := failed(alice, "from:producer")
	n2.Data = json.RawMessage(`{"title":"Notice","body":"Check your billing.","locale":"en"}`)
	publish(t, s.publisher("site", "branded"), n2)

	// 3. Bob has no Name -> no greeting; plain producer has no From -> transport default.
	n3 := failed(bob, "from:default")
	n3.Data = json.RawMessage(`{"title":"Plain notice","body":"Just the body."}`)
	publish(t, s.publisher("site", "plain"), n3)

	n, err := out.Process(ctx)
	must(t, err)
	if n != 3 {
		t.Fatalf("claimed %d, want 3", n)
	}
	bySubject := map[string]smtptest.Message{}
	for _, m := range srv.Wait(t, 3, 5*time.Second) {
		bySubject[m.Subject] = m
	}

	m1 := bySubject["Zahlung fehlgeschlagen"]
	if !strings.Contains(m1.Header.Get("From"), "billing@merchant-one.example") || !strings.Contains(m1.Header.Get("From"), "Merchant One") {
		t.Fatalf("brand From %q, want Merchant One <billing@merchant-one.example>", m1.Header.Get("From"))
	}
	if !strings.Contains(m1.Text, "Hallo Alice,\n\nKarte abgelehnt.") {
		t.Fatalf("missing German greeting:\n%s", m1.Text)
	}

	m2 := bySubject["Notice"]
	if !strings.Contains(m2.Header.Get("From"), "notices@producer.example") {
		t.Fatalf("producer From %q, want notices@producer.example", m2.Header.Get("From"))
	}
	if !strings.Contains(m2.Text, "Hi Alice,\n\nCheck your billing.") {
		t.Fatalf("missing English greeting:\n%s", m2.Text)
	}

	m3 := bySubject["Plain notice"]
	if !strings.Contains(m3.Header.Get("From"), "default@shop.example") {
		t.Fatalf("default From %q, want default@shop.example", m3.Header.Get("From"))
	}
	if strings.Contains(m3.Text, "Hi ") || !strings.Contains(m3.Text, "Just the body.") {
		t.Fatalf("unexpected greeting for nameless recipient:\n%s", m3.Text)
	}

	// Invalid BrandFrom and Producer.From are rejected by inbox.New.
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, BrandFrom: map[string]message.Address{"": {Email: "a@b.example"}}}); err == nil {
		t.Error("empty BrandFrom key was accepted")
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, BrandFrom: map[string]message.Address{"m": {Email: "not-an-email"}}}); err == nil {
		t.Error("invalid BrandFrom email was accepted")
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Producers: []inbox.Producer{{
		Name: "bad", Origin: notify.OriginScope{System: "openrails", Scope: "m"}, Visibility: notify.VisibilityTenant,
		From: &message.Address{Name: "Bad\r\nBcc: x@y.z", Email: "a@b.example"},
	}}}); err == nil {
		t.Error("CRLF in Producer.From was accepted")
	}
}

// With IgnoreStaleAfterOptIn enabled, an old unsubscribe link issued before
// the user's latest marketing re-opt-in cannot forcibly clear the new opt-in,
// while a link issued after the re-opt-in still unsubscribes.
func TestUnsubscribeIgnoreStaleAfterOptIn(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, outbox.Migrate(ctx, pool, schema))
	srv := smtptest.Start(t, smtptest.Options{})
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <billing@shop.example>"})
	must(t, err)
	mail, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"}})
	must(t, err)
	out, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: mail})
	must(t, err)

	contacts := message.ContactsFunc(func(_ context.Context, _ message.Scope, users []string) (map[string]message.Recipient, error) {
		found := map[string]message.Recipient{}
		for _, u := range users {
			if u == bob {
				found[u] = message.Recipient{Email: "bob@example.com"}
			}
		}
		return found, nil
	})
	billing := inbox.Producer{
		Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant-1"},
		Visibility: notify.VisibilityTenant,
		Rules:      map[string]inbox.Rule{offer: {Email: true, Marketing: true}},
	}
	s := mount(t, inbox.Config{
		Pool: pool, Schema: schema, Producers: []inbox.Producer{billing}, Outbox: out, Contacts: contacts,
		Unsubscribe: &inbox.Unsubscribe{
			BaseURL:               unsubscribeAt,
			Secrets:               []string{webhook.NewSecret()},
			IgnoreStaleAfterOptIn: true,
		},
	}, map[string]inbox.Viewer{"bob": {Scope: "site", UserID: bob}})

	store, err := s.inbox.Store("site")
	must(t, err)
	must(t, store.SetMarketing(ctx, bob, true))
	pub := s.publisher("site", "billing")
	publish(t, pub, offered(bob, "offer:old"))
	_, err = out.Process(ctx)
	must(t, err)
	oldLink := strings.Trim(srv.Wait(t, 1, 5*time.Second)[0].Header.Get("List-Unsubscribe"), "<>")
	oldLocal := s.url + strings.TrimPrefix(oldLink, unsubscribeAt)

	post := func(target string) response {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, "POST", target, strings.NewReader(url.Values{"List-Unsubscribe": {"One-Click"}}.Encode()))
		must(t, err)
		req.Header.Set("Content-Type", "application/x-www-form-urlencoded")
		return s.do(req)
	}

	// Unsubscribe with old link, then re-opt-in after a brief tick so marketing_set_at > oldLink issuedAt.
	post(oldLocal).want(t, http.StatusOK, "")
	time.Sleep(2 * time.Millisecond)
	must(t, store.SetMarketing(ctx, bob, true))

	// Replaying the stale old link must leave bob opted in.
	post(oldLocal).want(t, http.StatusOK, "")
	c, err := store.Marketing(ctx, bob)
	must(t, err)
	if !c.OptedIn {
		t.Fatal("stale unsubscribe link cleared newer marketing re-opt-in")
	}

	// A fresh link issued after re-opt-in unsubscribes normally.
	time.Sleep(2 * time.Millisecond)
	publish(t, pub, offered(bob, "offer:new"))
	_, err = out.Process(ctx)
	must(t, err)
	newLink := strings.Trim(srv.Wait(t, 2, 5*time.Second)[1].Header.Get("List-Unsubscribe"), "<>")
	newLocal := s.url + strings.TrimPrefix(newLink, unsubscribeAt)
	post(newLocal).want(t, http.StatusOK, "")
	c, err = store.Marketing(ctx, bob)
	must(t, err)
	if c.OptedIn {
		t.Fatal("fresh unsubscribe link failed to unsubscribe after re-opt-in")
	}
}
