package outbox_test

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/outbox"
)

type stubSMSSender struct {
	mu        sync.Mutex
	sent      []outbox.SMSMessage
	sendErr   error
	healthErr error
}

func (s *stubSMSSender) Send(_ context.Context, msg outbox.SMSMessage) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sendErr != nil {
		return s.sendErr
	}
	s.sent = append(s.sent, msg)
	return nil
}

func (s *stubSMSSender) CheckHealth(context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.healthErr
}

func (s *stubSMSSender) messages() []outbox.SMSMessage {
	s.mu.Lock()
	defer s.mu.Unlock()
	out := make([]outbox.SMSMessage, len(s.sent))
	copy(out, s.sent)
	return out
}

func TestValidE164AndSMSLength(t *testing.T) {
	for _, ok := range []string{"+15550100", "+14155550100", "+819012345678", "+123456789012345", " +447700900123 "} {
		if !outbox.ValidE164(ok) {
			t.Errorf("ValidE164(%q) = false, want true", ok)
		}
	}
	for _, bad := range []string{"", "14155550100", "+015550100", "+12345", "+1234567890123456", "+1-415-555-0100", "+1 415 555 0100", "abc"} {
		if outbox.ValidE164(bad) {
			t.Errorf("ValidE164(%q) = true, want false", bad)
		}
	}

	if !outbox.IsGSM7("Payment failed: €12.50 [update]") {
		t.Error("expected GSM-7 basic+ext string to be GSM-7")
	}
	if outbox.IsGSM7("お支払いに失敗しました") {
		t.Error("expected Japanese string not to be GSM-7")
	}
	// Extended GSM-7 characters (€, [, ]) each cost 2 septets.
	if got := outbox.SMSLength("€[]"); got != 6 {
		t.Fatalf("SMSLength(%q) = %d, want 6", "€[]", got)
	}
	if got := outbox.SMSLength(strings.Repeat("a", 160)); got != 160 {
		t.Fatalf("SMSLength(160 ASCII) = %d, want 160", got)
	}
	if got := outbox.SMSLength("お支払い確認"); got != 6 {
		t.Fatalf("SMSLength(Japanese) = %d, want 6", got)
	}
	// Surrogate pair emoji counts as 2 UTF-16 code units.
	if got := outbox.SMSLength("Hi 😀"); got != 5 {
		t.Fatalf("SMSLength(emoji) = %d, want 5", got)
	}
}

func TestNewSMSSenderValidationAndDelivery(t *testing.T) {
	if _, err := outbox.NewSMSSender(nil); err == nil {
		t.Fatal("NewSMSSender(nil) succeeded")
	}
	stub := &stubSMSSender{}
	if _, err := outbox.NewSMSSender(stub, outbox.WithSMSMaxLength(0)); err == nil {
		t.Fatal("WithSMSMaxLength(0) succeeded")
	}
	if _, err := outbox.NewSMSSender(stub, outbox.WithSMSMaxLength(outbox.MaxSMSLength+1)); err == nil {
		t.Fatal("WithSMSMaxLength(>Max) succeeded")
	}
	if _, err := outbox.NewSMSSender(stub, outbox.WithSMSDomain("bad domain")); err == nil {
		t.Fatal("WithSMSDomain with whitespace succeeded")
	}

	sender, err := outbox.NewSMSSender(stub, outbox.WithSMSMaxLength(160), outbox.WithSMSDomain("shop.example"))
	must(t, err)

	// Missing phone -> ErrNoAddress.
	err = sender.Send(t.Context(), message.Message{Category: "openrails.receipt", Title: "Receipt", To: message.Recipient{Email: "a@b.example"}})
	if !errors.Is(err, message.ErrNoAddress) {
		t.Fatalf("missing phone error = %v, want ErrNoAddress", err)
	}

	// Non-E.164 phone -> ErrInvalidPhone.
	err = sender.Send(t.Context(), message.Message{Category: "openrails.receipt", Title: "Receipt", To: message.Recipient{Phone: "555-0100"}})
	if !errors.Is(err, outbox.ErrInvalidPhone) {
		t.Fatalf("bad phone error = %v, want ErrInvalidPhone", err)
	}

	// Over 160 GSM-7 septets -> ErrSMSTooLong.
	longMsg := message.Message{
		Category: "openrails.receipt",
		Title:    "Receipt",
		Body:     strings.Repeat("x", 161),
		To:       message.Recipient{Phone: "+14155550100"},
	}
	if err := sender.Send(t.Context(), longMsg); !errors.Is(err, outbox.ErrSMSTooLong) {
		t.Fatalf("long SMS error = %v, want ErrSMSTooLong", err)
	}

	// Valid OTP message formats WebOTP and normalizes locale.
	otp := message.Message{
		ID:        "otp_1",
		Category:  "authkit.login_code",
		Title:     "Your code",
		Body:      "Your sign-in code is 918273.",
		Fields:    []message.Field{{Label: "Code", Value: "918273", Type: message.FieldCode}, {Key: "purpose", Value: "login", Type: message.FieldData}},
		Locale:    "ja-jp",
		Sensitive: true,
		To:        message.Recipient{Phone: "+819012345678"},
	}
	must(t, sender.Send(t.Context(), otp))
	sent := stub.messages()
	if len(sent) != 1 {
		t.Fatalf("sent %d SMS, want 1", len(sent))
	}
	if sent[0].To != "+819012345678" || sent[0].Locale != "ja-JP" || !sent[0].Sensitive ||
		sent[0].Body != "Your sign-in code is 918273.\n\n@shop.example #918273" {
		t.Fatalf("unexpected SMSMessage: %+v", sent[0])
	}

	// CheckHealth delegates to SMSSender.
	stub.healthErr = errors.New("provider down")
	if err := sender.CheckHealth(t.Context()); err == nil {
		t.Fatal("expected CheckHealth error")
	}
}

func TestOutboxSMSSenderLengthBoundsErasureRetentionAndAnalytics(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	_, mailer := mail(t, smtptest.Options{})
	sms := &stubSMSSender{}

	// Config validation: mutually exclusive SMS and SMSSender, bounds, invalid locale.
	if _, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, SMS: mailer, SMSSender: sms}); err == nil {
		t.Fatal("expected error when both SMS and SMSSender are set")
	}
	if _, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, SMSSender: sms, SMSMaxLength: -1}); err == nil {
		t.Fatal("expected error for negative SMSMaxLength")
	}
	if _, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, SMSSender: sms, DefaultLocale: "not a locale!"}); err == nil {
		t.Fatal("expected error for invalid DefaultLocale")
	}
	if _, err := outbox.New(outbox.Config{Pool: pool, Schema: schema, SMSSender: sms, BrandLocale: map[string]string{"shop": "123"}}); err == nil {
		t.Fatal("expected error for invalid BrandLocale")
	}

	o, clk := newOutbox(t, outbox.Config{
		Pool:          pool,
		Schema:        schema,
		Email:         mailer,
		SMSSender:     sms,
		DefaultLocale: "en",
		BrandLocale:   map[string]string{"jp-shop": "ja"},
		Retain:        10 * time.Second,
	})

	// SMS length limit enforced before inserting into Postgres (default 160 chars).
	tooLong := message.Message{
		ID:       "sms_too_long",
		To:       message.Recipient{UserID: ana, Phone: "+14155550100"},
		Category: "openrails.payment_method_failed",
		Title:    "Payment failed",
		Body:     strings.Repeat("a", 161),
	}
	if err := o.SMS().Send(ctx, tooLong); !errors.Is(err, outbox.ErrSMSTooLong) {
		t.Fatalf("too-long SMS error = %v, want ErrSMSTooLong", err)
	}
	if got := list(t, o); len(got) != 0 {
		t.Fatalf("too-long SMS wrote row: %+v", got)
	}

	// Non-E.164 phone refused before inserting.
	badPhone := message.Message{
		ID:       "sms_bad_phone",
		To:       message.Recipient{UserID: ana, Phone: "415-555-0100"},
		Category: "openrails.payment_method_failed",
		Title:    "Payment failed",
		Body:     "Update card.",
	}
	if err := o.SMS().Send(ctx, badPhone); !errors.Is(err, outbox.ErrInvalidPhone) {
		t.Fatalf("bad phone error = %v, want ErrInvalidPhone", err)
	}

	// Valid SMS resolves BrandLocale when m.Locale is empty.
	m1 := message.Message{
		ID:       "sms_jp",
		To:       message.Recipient{UserID: ana, Phone: "+819012345678"},
		Category: "openrails.payment_method_failed",
		Title:    "Payment failed",
		Body:     "お支払いに失敗しました。",
		Brand:    "jp-shop",
		Link:     &message.Link{Label: "Update", URL: "https://shop.example/b"},
	}
	must(t, o.SMS().Send(ctx, m1))
	n, err := o.Process(ctx)
	must(t, err)
	if n != 1 {
		t.Fatalf("claimed %d, want 1", n)
	}
	sent := sms.messages()
	if len(sent) != 1 || sent[0].To != "+819012345678" || sent[0].Locale != "ja" ||
		!strings.Contains(sent[0].Body, "お支払いに失敗しました。") || !strings.Contains(sent[0].Body, "https://shop.example/b") {
		t.Fatalf("delivered SMS = %+v", sent)
	}

	recs := list(t, o)
	if len(recs) != 1 || recs[0].Channel != outbox.ChannelSMS || recs[0].Status != "sent" || recs[0].Locale != "ja" || recs[0].Address != "+819012345678" {
		t.Fatalf("SMS record = %+v", recs)
	}

	// Refused SMS (e.g. STOP / opted_out) fails immediately and appears in SMS analytics.
	sms.sendErr = message.Refuse("opted_out")
	m2 := message.Message{
		ID:       "sms_refused",
		To:       message.Recipient{UserID: ana, Phone: "+14155550199"},
		Category: "openrails.payment_method_failed",
		Title:    "Payment failed",
		Body:     "Card declined.",
	}
	must(t, o.SMS().Send(ctx, m2))
	_, err = o.Process(ctx)
	must(t, err)
	sms.sendErr = nil

	summary, err := o.Summary(ctx, outbox.SummaryOptions{Channel: outbox.ChannelSMS})
	must(t, err)
	if summary.Totals.Sent != 1 || summary.Totals.Failed != 1 || summary.Totals.TrackableSent != 0 {
		t.Fatalf("SMS analytics totals = %+v, want sent=1 failed=1 trackable_sent=0", summary.Totals)
	}
	if len(summary.RecentFailures) != 1 || summary.RecentFailures[0].Channel != outbox.ChannelSMS || !strings.Contains(summary.RecentFailures[0].Error, "opted_out") {
		t.Fatalf("SMS recent failures = %+v", summary.RecentFailures)
	}

	// Sensitive SMS sends immediately without storing phone or body.
	otp := message.Message{
		ID:        "sms_otp",
		To:        message.Recipient{UserID: ana, Phone: "+14155550100"},
		Category:  "authkit.login_code",
		Title:     "Code",
		Body:      "Code: 445566",
		Sensitive: true,
	}
	must(t, o.SMS().Send(ctx, otp))
	var leaks int
	must(t, pool.QueryRow(ctx, `SELECT count(*) FROM `+pgx.Identifier{schema, "outbox"}.Sanitize()+` WHERE message_id='sms_otp' AND (address IS NOT NULL OR content IS NOT NULL)`).Scan(&leaks))
	if leaks != 0 {
		t.Fatal("sensitive SMS stored address or content")
	}

	// EraseUserTx deletes all SMS records for ana atomically.
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return o.EraseUserTx(ctx, tx, "site", ana)
	}))
	if got := list(t, o); len(got) != 0 {
		t.Fatalf("SMS records survived EraseUserTx: %+v", got)
	}

	// Retention expires old final SMS records.
	other := message.Message{
		ID:       "sms_expire",
		To:       message.Recipient{UserID: "other-user", Phone: "+14155550123"},
		Category: "openrails.receipt",
		Title:    "Receipt",
		Body:     "Paid $10.",
	}
	must(t, o.SMS().Send(ctx, other))
	_, err = o.Process(ctx)
	must(t, err)
	clk.Add(20 * time.Second)
	runCtx, stop := context.WithCancel(ctx)
	done := make(chan error, 1)
	go func() { done <- o.Run(runCtx) }()
	for deadline := time.Now().Add(5 * time.Second); ; time.Sleep(20 * time.Millisecond) {
		got, err := o.List(ctx, outbox.ListOptions{UserID: "other-user"})
		must(t, err)
		if len(got) == 0 || time.Now().After(deadline) {
			break
		}
	}
	stop()
	<-done
	gotOther, err := o.List(ctx, outbox.ListOptions{UserID: "other-user"})
	must(t, err)
	if len(gotOther) != 0 {
		t.Fatalf("expired SMS record survived retention: %+v", gotOther)
	}
}

func TestOutboxConfigurableSMSMaxLengthAndLocaleResolution(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	sms := &stubSMSSender{}
	emailSpy := &spySender{}

	o, _ := newOutbox(t, outbox.Config{
		Pool:          pool,
		Schema:        schema,
		Email:         emailSpy,
		SMSSender:     sms,
		SMSMaxLength:  320,
		DefaultLocale: "es",
		BrandLocale:   map[string]string{"jp": "ja-jp"},
	})

	// 200-char SMS succeeds when SMSMaxLength=320.
	m200 := message.Message{
		ID:       "sms_200",
		To:       message.Recipient{UserID: ana, Phone: "+14155550100"},
		Category: "openrails.receipt",
		Title:    "Receipt",
		Body:     strings.Repeat("b", 200),
		Brand:    "jp",
	}
	must(t, o.SMS().Send(ctx, m200))

	// Explicit locale overrides BrandLocale; missing locale falls back to DefaultLocale.
	eExplicit := receipt("e_explicit")
	eExplicit.Locale = "pt-br"
	eExplicit.Brand = "jp"
	must(t, o.Email().Send(ctx, eExplicit))

	eDefault := receipt("e_default")
	eDefault.Locale = ""
	must(t, o.Email().Send(ctx, eDefault))

	eInvalid := receipt("e_invalid")
	eInvalid.Locale = "not a locale!"
	must(t, o.Email().Send(ctx, eInvalid))

	n, err := o.Process(ctx)
	must(t, err)
	if n != 4 {
		t.Fatalf("claimed %d, want 4", n)
	}

	if got := sms.messages(); len(got) != 1 || got[0].Locale != "ja-JP" || len(got[0].Body) != 200 {
		t.Fatalf("sms delivered = %+v", got)
	}
	locales := map[string]string{}
	for _, m := range emailSpy.sent {
		locales[m.ID] = m.Locale
	}
	if locales["e_explicit"] != "pt-BR" || locales["e_default"] != "es" || locales["e_invalid"] != "es" {
		t.Fatalf("resolved email locales = %v, want pt-BR, es, es", locales)
	}
}
