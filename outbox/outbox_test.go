package outbox_test

import (
	"context"
	"crypto/rand"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	"github.com/open-rails/helpers/message/twilio"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
)

const ana = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// database migrates a disposable outbox schema on the test database.
func database(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL outbox tests")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	must(t, err)
	schema := "crm_outbox_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		must(t, err)
	})
	must(t, outbox.Migrate(t.Context(), pool, schema))
	must(t, outbox.Validate(t.Context(), pool, schema))
	return pool, schema
}

// mail is a real SMTP exchange: helpers' email sender against an in-process
// server.
func mail(t *testing.T, opts smtptest.Options) (*smtptest.Server, *email.Sender) {
	t.Helper()
	srv := smtptest.Start(t, opts)
	server, err := smtp.New(smtp.Config{Host: srv.Host, Port: srv.Port, From: "Shop <support@shop.example>"})
	must(t, err)
	sender, err := email.New(email.Config{Transport: server, Brand: email.Brand{Name: "Shop"},
		Brands: map[string]email.Brand{"sister": {Name: "Sister", Logo: email.Logo{URL: "https://sister.example/logo.png"}}}})
	must(t, err)
	return srv, sender
}

// clock is a test clock the outbox reads.
type clock struct {
	mu  sync.Mutex
	now time.Time
}

func (c *clock) Now() time.Time { c.mu.Lock(); defer c.mu.Unlock(); return c.now }
func (c *clock) Add(d time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()
	c.now = c.now.Add(d)
}

func newOutbox(t *testing.T, cfg outbox.Config) (*outbox.Outbox, *clock) {
	t.Helper()
	c := &clock{now: time.Now().UTC().Truncate(time.Microsecond)}
	if cfg.Scope == "" {
		cfg.Scope = "site"
	}
	cfg.Now = c.Now
	o, err := outbox.New(cfg)
	must(t, err)
	return o, c
}

func receipt(id string) message.Message {
	return message.Message{ID: id, To: message.Recipient{UserID: ana, Email: "ana@example.com"}, Category: "openrails.receipt",
		Title: "Your receipt", Body: "Thanks for your order.", Fields: []message.Field{{Label: "Amount", Value: "12.50 USD"}},
		Link: &message.Link{Label: "View", URL: "https://shop.example/r/1"}}
}

func list(t *testing.T, o *outbox.Outbox) []outbox.Record {
	t.Helper()
	records, err := o.List(t.Context(), outbox.ListOptions{UserID: ana})
	must(t, err)
	return records
}

// A queued message is sent once by the worker, however often it is queued
// under its ID, and its record keeps what was sent.
func TestQueuedMessageIsSentOnceAndRecorded(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})
	must(t, o.Email().Send(ctx, receipt("ntf_1")))
	must(t, o.Email().Send(ctx, receipt("ntf_1")))
	if got := list(t, o); len(got) != 1 || got[0].Status != "queued" {
		t.Fatalf("queued %+v", got)
	}
	if len(srv.Messages()) != 0 {
		t.Fatal("Send delivered a queued message itself")
	}
	n, err := o.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("claimed %d", n)
	}
	if n, err := o.Process(ctx); err != nil || n != 0 {
		t.Fatalf("a second pass claimed %d: %v", n, err)
	}
	got := srv.Wait(t, 1, 5*time.Second)[0]
	if got.Subject != "Your receipt" || !strings.Contains(got.Text, "Amount: 12.50 USD") {
		t.Fatalf("sent %q:\n%s", got.Subject, got.Text)
	}
	r := list(t, o)[0]
	if r.Status != "sent" || r.Attempts != 1 || r.SentAt == nil || r.Address != "ana@example.com" || r.Channel != outbox.ChannelEmail ||
		r.Title != "Your receipt" || r.MessageID != "ntf_1" || r.Sensitive {
		t.Fatalf("record %+v", r)
	}
	if len(srv.Messages()) != 1 {
		t.Fatalf("%d messages sent", len(srv.Messages()))
	}
}

// A queued message keeps its brand and Reply-To: the worker mails it in that
// site's look, with replies addressed to whom it names.
func TestQueuedMessageKeepsBrandAndReplyTo(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})
	m := receipt("ntf_sister")
	m.Brand, m.ReplyTo = "sister", &message.Address{Name: "Ana Lima", Email: "ana.lima@example.com"}
	must(t, o.Email().Send(ctx, m))
	_, err := o.Process(ctx)
	must(t, err)
	got := srv.Wait(t, 1, 5*time.Second)[0]
	if reply, err := got.Header.AddressList("Reply-To"); err != nil || len(reply) != 1 || reply[0].Name != "Ana Lima" || reply[0].Address != "ana.lima@example.com" {
		t.Fatalf("Reply-To %q: %v", got.Header.Get("Reply-To"), err)
	}
	if !strings.Contains(got.HTML, `src="https://sister.example/logo.png" alt="Sister"`) {
		t.Fatalf("not in the sister site's look:\n%s", got.HTML)
	}
}

// A provider outage retries after a backoff; a refused mailbox fails at once;
// a send whose worker died is claimed again when its lease ends.
func TestRetriesRefusalsAndLeases(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{RefuseRecipient: func(to string) string {
		if to == "gone@example.com" {
			return "550 5.1.1 no such user"
		}
		return ""
	}})
	o, c := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})

	srv.Outage("421 4.3.2 service unavailable")
	must(t, o.Email().Send(ctx, receipt("ntf_outage")))
	_, err := o.Process(ctx)
	must(t, err)
	r := list(t, o)[0]
	if r.Status != "queued" || r.Attempts != 1 || r.Error == "" {
		t.Fatalf("after an outage %+v", r)
	}
	srv.Outage("")
	if n, _ := o.Process(ctx); n != 0 {
		t.Fatal("a retry ran before its backoff")
	}
	c.Add(31 * time.Second)
	_, err = o.Process(ctx)
	must(t, err)
	if r := list(t, o)[0]; r.Status != "sent" || r.Attempts != 2 || r.Error != "" {
		t.Fatalf("after the retry %+v", r)
	}

	gone := receipt("ntf_gone")
	gone.To.Email = "gone@example.com"
	must(t, o.Email().Send(ctx, gone))
	c.Add(time.Second)
	_, err = o.Process(ctx)
	must(t, err)
	if r := list(t, o)[0]; r.Status != "failed" || r.Attempts != 1 || !strings.Contains(r.Error, "refused") {
		t.Fatalf("a refused mailbox %+v", r)
	}

	must(t, o.Email().Send(ctx, receipt("ntf_lease")))
	_, err = pool.Exec(ctx, `UPDATE `+pgx.Identifier{schema, "outbox"}.Sanitize()+` SET status='sending',attempts=1,due_at=$1 WHERE message_id='ntf_lease'`, c.Now().Add(5*time.Minute))
	must(t, err)
	if n, _ := o.Process(ctx); n != 0 {
		t.Fatal("a send was claimed inside another worker's lease")
	}
	c.Add(5*time.Minute + time.Second)
	_, err = o.Process(ctx)
	must(t, err)
	if r := list(t, o)[0]; r.MessageID != "ntf_lease" || r.Status != "sent" || r.Attempts != 2 {
		t.Fatalf("after the lease %+v", r)
	}
}

// A sensitive message is sent within Send and recorded without its address
// or content; it is still sent when the record cannot be written.
func TestSensitiveIsSentNowAndKeptWithoutContent(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})
	code := message.Message{To: message.Recipient{UserID: ana, Email: "ana@example.com"}, Category: "authkit.login_code", Title: "Your code",
		Body: "Enter it to sign in.", Fields: []message.Field{{Label: "Code", Value: "918273", Type: message.FieldCode}},
		Link: &message.Link{URL: "https://shop.example/verify#token=secret-token"}, Sensitive: true}
	must(t, o.Email().Send(ctx, code))
	if got := srv.Wait(t, 1, time.Second)[0]; !strings.Contains(got.Text, "918273") {
		t.Fatalf("sent:\n%s", got.Text)
	}
	r := list(t, o)[0]
	if r.Status != "sent" || !r.Sensitive || r.Category != "authkit.login_code" || r.Address != "" || r.Title != "" || r.Body != "" {
		t.Fatalf("record %+v", r)
	}
	var leaks int
	must(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{schema, "outbox"}.Sanitize()+` t WHERE t::text LIKE '%918273%' OR t::text LIKE '%secret-token%' OR t::text LIKE '%ana@example.com%'`).Scan(&leaks))
	if leaks != 0 {
		t.Fatal("the record holds the code, the link or the address")
	}

	broken, err := pgxpool.New(ctx, pool.Config().ConnString())
	must(t, err)
	broken.Close()
	down, _ := newOutbox(t, outbox.Config{Pool: broken, Schema: schema, Email: sender})
	must(t, down.Email().Send(ctx, code))
	srv.Wait(t, 2, 5*time.Second)
}

// A non-sensitive message to an inbox user is also an inbox notice,
// committed with the queued send.
func TestMessageToAUserIsAlsoANotice(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	must(t, notifypg.Migrate(ctx, pool, schema))
	_, sender := mail(t, smtptest.Options{})
	in, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Producers: []inbox.Producer{
		{Name: "messages", Origin: notify.OriginScope{System: "user-intelligence", Scope: "outbox"}, Visibility: notify.VisibilityTenant}}})
	must(t, err)
	notices, err := in.Publisher("site", "messages")
	must(t, err)
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender, Notices: notices})
	must(t, o.Email().Send(ctx, receipt("ntf_notice")))
	store, err := in.Store("site")
	must(t, err)
	page, err := store.List(ctx, notify.User(ana), notify.ListOptions{Limit: 10})
	must(t, err)
	if len(page.Items) != 1 || page.Items[0].Kind != "openrails.receipt" || !strings.Contains(string(page.Items[0].Data), "Your receipt") ||
		page.Items[0].Origin.ID != "message:ntf_notice" {
		t.Fatalf("inbox %+v", page.Items)
	}
}

// Run deletes a sent record past Retain as it starts; a newer record and a
// queued one, however old, are kept.
func TestRunDeletesRecordsPastRetention(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})
	o, c := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender, Retain: 10 * time.Second})
	must(t, o.Email().Send(ctx, receipt("ntf_old")))
	_, err := o.Process(ctx)
	must(t, err)
	srv.Outage("421 4.3.2 service unavailable")
	must(t, o.Email().Send(ctx, receipt("ntf_queued")))
	_, err = o.Process(ctx) // retried after 30 seconds
	must(t, err)
	srv.Outage("")
	c.Add(20 * time.Second)
	must(t, o.Email().Send(ctx, receipt("ntf_fresh")))
	_, err = o.Process(ctx)
	must(t, err)

	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- o.Run(run) }()
	status := map[string]string{}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		clear(status)
		for _, r := range list(t, o) {
			status[r.MessageID] = r.Status
		}
		if _, kept := status["ntf_old"]; !kept || time.Now().After(deadline) {
			break
		}
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	if len(status) != 2 || status["ntf_fresh"] != "sent" || status["ntf_queued"] != "queued" {
		t.Fatalf("after retention %v, want only ntf_fresh sent and ntf_queued queued", status)
	}
}

// Erasure removes a user's messages, queued ones included, and an address's.
func TestErasure(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	_, sender := mail(t, smtptest.Options{})
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})
	must(t, o.Email().Send(ctx, receipt("ntf_a")))
	_, err := o.Process(ctx)
	must(t, err)
	stranger := receipt("ntf_b")
	stranger.To = message.Recipient{Email: "new@example.com"}
	must(t, o.Email().Send(ctx, stranger))
	queued := receipt("ntf_c")
	queued.To.UserID = "other"
	must(t, o.Email().Send(ctx, queued))

	must(t, o.EraseUser(ctx, ana))
	must(t, o.EraseAddress(ctx, "new@example.com"))
	must(t, o.EraseUser(ctx, "other"))
	var left int
	must(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{schema, "outbox"}.Sanitize()).Scan(&left))
	if left != 0 {
		t.Fatalf("%d records left", left)
	}
}

// An outbox built without senders, as a host whose mail was removed builds
// it, erases a person's records and expires old ones, and sends nothing: a
// send queued while mail was on waits for a process with a sender.
func TestSenderlessOutboxErasesAndExpires(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})
	sending, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})
	stranger := receipt("ntf_stranger")
	stranger.To = message.Recipient{Email: "new@example.com"}
	other := receipt("ntf_other")
	other.To.UserID = "other"
	for _, m := range []message.Message{receipt("ntf_ana"), stranger, other} {
		must(t, sending.Email().Send(ctx, m))
	}
	_, err := sending.Process(ctx)
	must(t, err)
	srv.Wait(t, 3, 5*time.Second)
	waiting := receipt("ntf_waiting")
	waiting.To.UserID = "waiting"
	must(t, sending.Email().Send(ctx, waiting))

	bare, c := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Retain: 10 * time.Second})
	if bare.Email() != nil || bare.SMS() != nil {
		t.Fatal("a channel without a sender")
	}
	tx, err := pool.Begin(ctx)
	must(t, err)
	defer tx.Rollback(ctx)
	if err := bare.QueueTx(ctx, tx, outbox.ChannelEmail, receipt("ntf_refused")); err == nil {
		t.Fatal("queued a send without a sender")
	}
	must(t, tx.Rollback(ctx))
	must(t, bare.EraseUser(ctx, ana))
	must(t, bare.EraseAddress(ctx, "new@example.com"))

	c.Add(20 * time.Second)
	if n, err := bare.Process(ctx); err != nil || n != 0 {
		t.Fatalf("claimed %d without a sender: %v", n, err)
	}
	table := pgx.Identifier{schema, "outbox"}.Sanitize()
	run, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- bare.Run(run) }()
	left := map[string]string{}
	for deadline := time.Now().Add(10 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		rows, err := pool.Query(ctx, `SELECT message_id,status||'/'||attempts FROM `+table)
		must(t, err)
		clear(left)
		for rows.Next() {
			var id, state string
			must(t, rows.Scan(&id, &state))
			left[id] = state
		}
		must(t, rows.Err())
		if _, kept := left["ntf_other"]; !kept || time.Now().After(deadline) {
			break
		}
	}
	stop()
	if err := <-done; !errors.Is(err, context.Canceled) {
		t.Fatalf("Run returned %v", err)
	}
	if len(left) != 1 || left["ntf_waiting"] != "queued/0" {
		t.Fatalf("left %v, want only ntf_waiting queued and untried", left)
	}
	if n := len(srv.Messages()); n != 3 {
		t.Fatalf("%d messages sent, want 3", n)
	}
}

// A channel sends to its own address: a message without one is refused
// before anything is written, and a channel the outbox has no sender for is
// nil.
func TestNoChannel(t *testing.T) {
	pool, schema := database(t)
	_, sender := mail(t, smtptest.Options{})
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: sender})
	if o.SMS() != nil {
		t.Fatal("an SMS channel without an SMS sender")
	}
	m := receipt("ntf_sms")
	m.To = message.Recipient{UserID: ana, Phone: "+15550100"}
	if err := o.Email().Send(t.Context(), m); !errors.Is(err, message.ErrNoAddress) {
		t.Fatalf("a phone to the email channel: %v", err)
	}
	if got := list(t, o); len(got) != 0 {
		t.Fatalf("recorded %+v", got)
	}
}

// Twilio down leaves email healthy and sending: each channel's health is its
// own sender's, though both queue in the one outbox.
func TestSMSOutageLeavesEmailHealthy(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, mailer := mail(t, smtptest.Options{})
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusServiceUnavailable) }))
	t.Cleanup(down.Close)
	sms, err := twilio.New(twilio.Config{AccountSID: "AC1", AuthToken: "token", MessagingServiceSID: "MG1",
		Client: &http.Client{Transport: redirect(down.URL)}})
	must(t, err)
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Email: mailer, SMS: sms})

	if err := o.SMS().CheckHealth(ctx); err == nil {
		t.Fatal("the SMS channel is healthy while Twilio is down")
	}
	if err := o.Email().CheckHealth(ctx); err != nil {
		t.Fatalf("the email channel took the SMS channel's health: %v", err)
	}

	m := receipt("ntf_both")
	m.To.Phone = "+15550100"
	must(t, o.Email().Send(ctx, m))
	must(t, o.SMS().Send(ctx, m))
	_, err = o.Process(ctx)
	must(t, err)
	if got := srv.Wait(t, 1, 5*time.Second)[0]; got.Subject != "Your receipt" {
		t.Fatalf("sent %q", got.Subject)
	}
	status := map[string]string{}
	for _, r := range list(t, o) {
		status[r.Channel] = r.Status
	}
	if status[outbox.ChannelEmail] != "sent" || status[outbox.ChannelSMS] != "queued" {
		t.Fatalf("after one pass %v", status)
	}
}

// redirect sends every request to the test server at base.
type redirect string

func (base redirect) RoundTrip(r *http.Request) (*http.Response, error) {
	u, err := url.Parse(string(base))
	if err != nil {
		return nil, err
	}
	r = r.Clone(r.Context())
	r.URL.Scheme, r.URL.Host = u.Scheme, u.Host
	return http.DefaultTransport.RoundTrip(r)
}

// spySender records the exact message.Messages delivered to it.
type spySender struct {
	mu   sync.Mutex
	sent []message.Message
}

func (s *spySender) Send(_ context.Context, m message.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}

func (s *spySender) CheckHealth(context.Context) error { return nil }

// A multi-scope outbox isolates enqueue, cancel, history and erasure per scope
// while a single shared worker processes every scope.
func TestMultiScopeIsolationAndEraseUserTx(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spy := &spySender{}
	c := &clock{now: time.Now().UTC().Truncate(time.Microsecond)}
	o, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, Email: spy, Now: c.Now})
	must(t, err)

	// Unscoped calls fail loudly when Config.Scope is empty.
	if err := o.Email().Send(ctx, receipt("ntf_unscoped")); err == nil {
		t.Fatal("unscoped Send succeeded without a default scope")
	}
	if _, err := o.List(ctx, outbox.ListOptions{UserID: ana}); err == nil {
		t.Fatal("unscoped List succeeded without a default scope")
	}
	if err := o.EraseUser(ctx, ana); err == nil {
		t.Fatal("unscoped EraseUser succeeded without a default scope")
	}
	if err := o.EraseAddress(ctx, "ana@example.com"); err == nil {
		t.Fatal("unscoped EraseAddress succeeded without a default scope")
	}
	if _, err := o.ForScope(""); err == nil {
		t.Fatal("ForScope accepted empty scope")
	}
	if _, err := o.ForScope("   "); err == nil {
		t.Fatal("ForScope accepted whitespace scope")
	}

	scopeA, err := o.ForScope("tenant-a")
	must(t, err)
	scopeB, err := o.ForScope("tenant-b")
	must(t, err)

	// Same message ID in two scopes stays isolated and preserves Recipient.Name.
	mA := receipt("ntf_shared")
	mA.To.Name = "Ana Alpha"
	mB := receipt("ntf_shared")
	mB.To.Name = "Ana Beta"
	must(t, scopeA.Email().Send(ctx, mA))
	must(t, scopeB.Email().Send(ctx, mB))

	other := receipt("ntf_other")
	other.To.UserID = "other"
	must(t, scopeA.Email().Send(ctx, other))

	// CancelTx in scopeB never cancels scopeA's queued row.
	must(t, scopeA.Email().Send(ctx, receipt("cancel:1")))
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return scopeB.CancelTx(ctx, tx, ana, "cancel:")
	}))
	if got := list(t, scopeA); len(got) != 2 {
		t.Fatalf("scopeB cancel affected scopeA: %+v", got)
	}
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return scopeA.CancelTx(ctx, tx, ana, "cancel:")
	}))
	if got := list(t, scopeA); len(got) != 1 {
		t.Fatalf("scopeA cancel left %+v", got)
	}

	// One worker processes every scope.
	n, err := o.Process(ctx)
	must(t, err)
	if n != 3 {
		t.Fatalf("claimed %d, want 3 across both scopes", n)
	}
	names := map[string]bool{}
	for _, m := range spy.sent {
		names[m.To.Name] = true
	}
	if !names["Ana Alpha"] || !names["Ana Beta"] {
		t.Fatalf("To.Name not preserved across outbox: %+v", spy.sent)
	}
	if got := list(t, scopeA); len(got) != 1 || got[0].Status != "sent" {
		t.Fatalf("scopeA history %+v", got)
	}
	if got := list(t, scopeB); len(got) != 1 || got[0].Status != "sent" {
		t.Fatalf("scopeB history %+v", got)
	}

	// EraseUserTx rolls back atomically with its transaction and only deletes
	// (scope, userID) when committed.
	tx, err := pool.Begin(ctx)
	must(t, err)
	must(t, o.EraseUserTx(ctx, tx, "tenant-a", ana))
	must(t, tx.Rollback(ctx))
	if got := list(t, scopeA); len(got) != 1 {
		t.Fatalf("rolled-back EraseUserTx removed rows: %+v", got)
	}

	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return o.EraseUserTx(ctx, tx, "tenant-a", ana)
	}))
	if got := list(t, scopeA); len(got) != 0 {
		t.Fatalf("scopeA ana not erased: %+v", got)
	}
	if got := list(t, scopeB); len(got) != 1 {
		t.Fatalf("scopeB ana was touched by scopeA erasure: %+v", got)
	}
	otherRecs, err := scopeA.List(ctx, outbox.ListOptions{UserID: "other"})
	must(t, err)
	if len(otherRecs) != 1 {
		t.Fatalf("other user in scopeA was touched: %+v", otherRecs)
	}
}

// A scoped worker (Config.Scope != "" and ProcessAllScopes == false) claims
// ONLY its own scope's rows so sites sharing one crm.outbox table never hijack
// each other's messages. Setting ProcessAllScopes: true explicitly opts into
// processing every scope.
func TestScopedWorkerNeverClaimsOtherScope(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spyA := &spySender{}
	spyB := &spySender{}

	outA, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Scope: "doujins", Email: spyA})
	outB, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Scope: "hentai0", Email: spyB})

	mA := receipt("msg_a")
	mA.To.Name = "Alice Doujins"
	mB := receipt("msg_b")
	mB.To.Name = "Bob Hentai0"
	must(t, outA.Email().Send(ctx, mA))
	must(t, outB.Email().Send(ctx, mB))

	// Worker A must claim ONLY doujins' row, never hentai0's.
	n, err := outA.Process(ctx)
	must(t, err)
	if n != 1 || len(spyA.sent) != 1 || spyA.sent[0].ID != "msg_a" {
		t.Fatalf("worker A claimed %d, sent %+v, want only msg_a", n, spyA.sent)
	}
	if got := list(t, outB); len(got) != 1 || got[0].Status != "queued" {
		t.Fatalf("worker A touched scope B: %+v", got)
	}

	// Worker B claims hentai0's row.
	n, err = outB.Process(ctx)
	must(t, err)
	if n != 1 || len(spyB.sent) != 1 || spyB.sent[0].ID != "msg_b" {
		t.Fatalf("worker B claimed %d, sent %+v, want only msg_b", n, spyB.sent)
	}

	// ProcessAllScopes: true claims rows across every scope.
	spyAll := &spySender{}
	allWorker, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Scope: "doujins", ProcessAllScopes: true, Email: spyAll})
	must(t, outA.Email().Send(ctx, receipt("msg_all_a")))
	must(t, outB.Email().Send(ctx, receipt("msg_all_b")))
	n, err = allWorker.Process(ctx)
	must(t, err)
	if n != 2 || len(spyAll.sent) != 2 {
		t.Fatalf("ProcessAllScopes worker claimed %d, sent %+v, want 2", n, spyAll.sent)
	}
}

// A corrupt content JSON row fails only itself without stalling healthy rows
// claimed in the same batch.
func TestCorruptContentRowDoesNotPoisonBatch(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spy := &spySender{}
	o, clk := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: spy})

	must(t, o.Email().Send(ctx, receipt("healthy_1")))
	// Insert a row whose content JSON does not match the content struct (e.g. title is an array).
	table := pgx.Identifier{schema, "outbox"}.Sanitize()
	_, err := pool.Exec(ctx,
		`INSERT INTO `+table+` (scope,message_id,user_id,channel,category,sensitive,address,content,status,attempts,due_at,created_at,updated_at)
VALUES ('site','corrupt_1',$1,'email','openrails.receipt',false,'ana@example.com','{"title":["corrupt"]}'::jsonb,'queued',0,$2,$2,$2)`,
		ana, clk.Now(),
	)
	must(t, err)
	must(t, o.Email().Send(ctx, receipt("healthy_2")))

	n, err := o.Process(ctx)
	must(t, err)
	if n != 3 {
		t.Fatalf("claimed %d, want 3", n)
	}
	if len(spy.sent) != 2 {
		t.Fatalf("healthy rows delivered = %d, want 2", len(spy.sent))
	}
	var status, errText string
	must(t, pool.QueryRow(ctx, `SELECT status, coalesce(error,'') FROM `+table+` WHERE scope='site' AND message_id='corrupt_1'`).Scan(&status, &errText))
	if status != "failed" || errText != "corrupt content" {
		t.Fatalf("corrupt row = (%q, %q), want (failed, corrupt content)", status, errText)
	}
	// Next Process claims nothing (no infinite retry loop).
	if n, err := o.Process(ctx); err != nil || n != 0 {
		t.Fatalf("second pass claimed %d: %v", n, err)
	}
}

// Uppercase UUID user_id is canonicalized to lowercase on insert so EraseUserTx
// never misses it, and EraseAddressTx erases address-only rows atomically.
func TestUUIDCanonicalizationAndEraseAddressTx(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	spy := &spySender{}
	o, _ := newOutbox(t, outbox.Config{Pool: pool, Schema: schema, Scope: "site", Email: spy})

	m := receipt("upper_uid")
	m.To.UserID = strings.ToUpper(ana)
	must(t, o.Email().Send(ctx, m))

	addrOnly := receipt("addr_only")
	addrOnly.To = message.Recipient{Email: "preaccount@example.com"}
	must(t, o.Email().Send(ctx, addrOnly))

	recs := list(t, o)
	if len(recs) != 1 || recs[0].UserID != ana {
		t.Fatalf("uppercase UUID was not canonicalized: %+v", recs)
	}
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		if err := o.EraseUserTx(ctx, tx, "site", ana); err != nil {
			return err
		}
		return o.EraseAddressTx(ctx, tx, "site", "preaccount@example.com")
	}))
	var left int
	must(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{schema, "outbox"}.Sanitize()).Scan(&left))
	if left != 0 {
		t.Fatalf("%d records survived erasure", left)
	}
}
