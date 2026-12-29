package embedded_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"reflect"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	userintelligence "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	"github.com/open-rails/user-intelligence/server"
)

type spyMailSender struct {
	mu   sync.Mutex
	sent []message.Message
}

func (s *spyMailSender) Send(_ context.Context, m message.Message) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.sent = append(s.sent, m)
	return nil
}
func (s *spyMailSender) CheckHealth(context.Context) error { return nil }

type threadsParitySnap struct {
	FirstDecision    string
	DupDecision      string
	DupReason        string
	NotifiedCount    int
	NotifiedStatus   string
	InboundCreated1  bool
	InboundCreated2  bool
	InboundSameID    bool
	InboundMatched   bool
	ThreadLen        int
	ThreadDirections []string
	ThreadAuthors    []string
	HistoryTotal     int
	SensitiveMasked  bool
	ContextZeroPII   bool
	NotFoundErr      bool
	AfterEraseHist   int
}

func TestPostgresEmailHistoryThreadsEmbeddedVsRemoteParity(t *testing.T) {
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL email history/threads parity tests")
	}
	ctx := t.Context()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(pool.Close)

	const (
		replySecret = "whsec_MDEyMzQ1Njc4OWFiY2RlZjAxMjM0NTY3ODlhYmNkZWY="
		replyDomain = "reply.parity.example"
		scope       = "site-threads"
		svcKey      = "ui_svc_threads_parity_001"
		ingKey      = "ui_ing_threads_parity_001"
		cat         = "security-notice-2026-01"
	)

	makeSchema := func(t *testing.T, prefix string) string {
		t.Helper()
		schema := prefix + "_" + strings.ToLower(rand.Text())
		t.Cleanup(func() {
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = pool.Exec(cctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		})
		if err := userintelligence.Migrate(ctx, pool, schema); err != nil {
			t.Fatalf("Migrate: %v", err)
		}
		if err := userintelligence.Validate(ctx, pool, schema); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		return schema
	}

	runScenario := func(t *testing.T, c *client.Client, out *outbox.Outbox, spy *spyMailSender, advance func(time.Duration)) threadsParitySnap {
		t.Helper()
		userA := uuid.NewString()
		userB := uuid.NewString()

		// Seed profile for GetOutreachContext.
		_, err := c.UpsertProfile(ctx, client.ProfileUpsert{
			UserID: userA,
			Traits: map[string]any{"tier": "pro"},
			Consent: &profiles.Consent{
				EmailMarketing:    true,
				ProactiveOutreach: true,
			},
		})
		if err != nil {
			t.Fatalf("UpsertProfile: %v", err)
		}

		// 1. Dispatch transactional incident email with OncePerCategory + human author.
		d1, err := c.DispatchOutreach(ctx, client.DispatchOutreachRequest{
			UserID:          userA,
			Channel:         client.ChannelEmail,
			Category:        cat,
			Classification:  outbox.ClassificationTransactional,
			Destination:     "alice-secret@example.com",
			Title:           "Password Reset Incident Notice",
			Body:            "Private incident explanation for Alice.",
			OncePerCategory: true,
			AuthorKind:      client.AuthorKindHuman,
			AuthorID:        "staff-1",
		})
		if err != nil || d1.Decision != client.DecisionQueued || d1.ThreadID == "" {
			t.Fatalf("DispatchOutreach d1 = %+v err=%v", d1, err)
		}

		// Duplicate dispatch suppressed with already_notified_category.
		dDup, err := c.DispatchOutreach(ctx, client.DispatchOutreachRequest{
			UserID:          userA,
			Channel:         client.ChannelEmail,
			Category:        cat,
			Classification:  outbox.ClassificationTransactional,
			Destination:     "alice-secret@example.com",
			Title:           "Duplicate",
			Body:            "Should not send",
			OncePerCategory: true,
		})
		if err != nil {
			t.Fatalf("DispatchOutreach dup err: %v", err)
		}

		// Deliver d1 so signed Reply-To is captured by spyMailSender.
		if _, err := out.Process(ctx); err != nil {
			t.Fatalf("out.Process: %v", err)
		}
		spy.mu.Lock()
		if len(spy.sent) != 1 || spy.sent[0].ReplyTo == nil {
			spy.mu.Unlock()
			t.Fatalf("expected 1 sent email with signed ReplyTo, got %+v", spy.sent)
		}
		replyToAddr := spy.sent[0].ReplyTo.Email
		spy.mu.Unlock()

		// 2. CheckNotifiedCategory batch lookup.
		notified, err := c.CheckNotifiedCategory(ctx, cat, []string{userA, userB})
		if err != nil {
			t.Fatalf("CheckNotifiedCategory: %v", err)
		}

		// 3. Verify ListDeliveries carries ThreadID + AuthorKind + AuthorID + RFCMessageID.
		delivPage, err := c.ListDeliveries(ctx, client.ListDeliveriesOptions{UserID: userA, Category: cat})
		if err != nil || len(delivPage.Items) != 1 ||
			delivPage.Items[0].ThreadID != d1.ThreadID ||
			delivPage.Items[0].AuthorKind != client.AuthorKindHuman ||
			delivPage.Items[0].AuthorID != "staff-1" ||
			delivPage.Items[0].RFCMessageID == "" {
			t.Fatalf("ListDeliveries = %+v err=%v", delivPage, err)
		}

		// 4. Record inbound customer reply via signed Reply-To token + idempotent replay.
		advance(2 * time.Minute)
		inb1, err := c.RecordInboundMessage(ctx, client.InboundMessageRequest{
			ExternalID:   "inbound-ext-1",
			FromAddress:  "alice-secret@example.com",
			ToAddress:    replyToAddr,
			Subject:      "Re: Password Reset Incident Notice",
			BodyText:     "Customer inbound secret reply text",
			BodyHTML:     "<p>Customer inbound secret reply text</p>",
			RFCMessageID: "<alice-reply-1@mail.example.com>",
		})
		if err != nil {
			t.Fatalf("RecordInboundMessage 1: %v", err)
		}
		inb2, err := c.RecordInboundMessage(ctx, client.InboundMessageRequest{
			ExternalID:  "inbound-ext-1",
			FromAddress: "alice-secret@example.com",
			ToAddress:   "support@example.com",
			Subject:     "Replay",
			BodyText:    "Replay",
		})
		if err != nil {
			t.Fatalf("RecordInboundMessage replay: %v", err)
		}

		// 5. Sensitive OTP email (must be redacted in ListUserHistory).
		advance(2 * time.Minute)
		scopedOut, err := out.ForScope(scope)
		if err != nil {
			t.Fatalf("ForScope: %v", err)
		}
		if err := scopedOut.Email().Send(ctx, message.Message{
			To:        message.Recipient{UserID: userA, Email: "alice-secret@example.com"},
			Category:  "authkit.login_code",
			Title:     "TOP SECRET OTP TITLE",
			Body:      "TOP SECRET OTP CODE 776655",
			Sensitive: true,
		}); err != nil {
			t.Fatalf("sensitive Send: %v", err)
		}

		// 6. Follow-up LLM outbound reply on the same thread.
		advance(2 * time.Minute)
		d3, err := c.DispatchOutreach(ctx, client.DispatchOutreachRequest{
			UserID:         userA,
			Channel:        client.ChannelEmail,
			Category:       cat,
			Classification: outbox.ClassificationTransactional,
			Destination:    "alice-secret@example.com",
			ThreadID:       d1.ThreadID,
			InReplyTo:      "<alice-reply-1@mail.example.com>",
			Title:          "Re: Password Reset Incident Notice",
			Body:           "LLM drafted follow-up reply.",
			AuthorKind:     client.AuthorKindLLM,
			AuthorID:       "claude-drafter",
		})
		if err != nil || d3.ThreadID != d1.ThreadID {
			t.Fatalf("DispatchOutreach d3 = %+v err=%v", d3, err)
		}

		// 7. GetThread returns chronological ASC chain (d1 -> inb1 -> d3).
		th, err := c.GetThread(ctx, d1.ThreadID)
		if err != nil {
			t.Fatalf("GetThread: %v", err)
		}
		var dirs, authors []string
		for _, m := range th.Messages {
			dirs = append(dirs, m.Direction)
			authors = append(authors, m.AuthorKind+":"+m.AuthorID)
		}

		// 8. ListUserHistory paginates all 4 items and redacts sensitive row.
		h1, err := c.ListUserHistory(ctx, userA, client.ListUserHistoryOptions{Limit: 2})
		if err != nil || !h1.HasMore {
			t.Fatalf("ListUserHistory page 1 = %+v err=%v", h1, err)
		}
		h2, err := c.ListUserHistory(ctx, userA, client.ListUserHistoryOptions{Limit: 2, Cursor: h1.NextCursor})
		if err != nil || h2.HasMore {
			t.Fatalf("ListUserHistory page 2 = %+v err=%v", h2, err)
		}
		allHist := append(h1.Items, h2.Items...)
		sensitiveMasked := false
		for _, m := range allHist {
			if m.Sensitive {
				sensitiveMasked = m.Subject == "" && m.BodyText == "" && m.BodyHTML == "" &&
					len(m.Fields) == 0 && m.Link == nil && m.FromAddress == "" && m.ToAddress == ""
			}
		}

		// 9. GET /v1/outreach/context/{user_id} remains strictly zero-PII!
		ctxBundle, err := c.GetOutreachContext(ctx, userA, client.OutreachContextOptions{})
		if err != nil {
			t.Fatalf("GetOutreachContext: %v", err)
		}
		rawCtx, _ := json.Marshal(ctxBundle)
		ctxZeroPII := true
		for _, leak := range []string{
			"alice-secret@example.com",
			"Password Reset Incident Notice",
			"Private incident explanation",
			"Customer inbound secret reply",
			"LLM drafted follow-up",
			"TOP SECRET OTP",
		} {
			if strings.Contains(string(rawCtx), leak) {
				ctxZeroPII = false
				t.Errorf("GetOutreachContext leaked %q: %s", leak, string(rawCtx))
			}
		}

		// 10. Unknown thread returns ErrThreadNotFound / 404 APIError (no tracking wording).
		_, nfErr := c.GetThread(ctx, uuid.NewString())
		isNotFound := errors.Is(nfErr, outbox.ErrThreadNotFound) && !strings.Contains(nfErr.Error(), "tracking")
		var apiErr *client.APIError
		if errors.As(nfErr, &apiErr) && apiErr.StatusCode == http.StatusNotFound && apiErr.Message == "thread not found" {
			isNotFound = true
		}

		// 11. EraseUser wipes both outbound AND inbound history.
		if err := c.EraseUser(ctx, userA); err != nil {
			t.Fatalf("EraseUser: %v", err)
		}
		afterErase, err := c.ListUserHistory(ctx, userA, client.ListUserHistoryOptions{})
		if err != nil {
			t.Fatalf("ListUserHistory after erase: %v", err)
		}

		return threadsParitySnap{
			FirstDecision:    d1.Decision,
			DupDecision:      dDup.Decision,
			DupReason:        dDup.Reason,
			NotifiedCount:    len(notified),
			NotifiedStatus:   notified[userA].Status,
			InboundCreated1:  inb1.Created,
			InboundCreated2:  inb2.Created,
			InboundSameID:    inb1.Message.ID == inb2.Message.ID,
			InboundMatched:   inb1.Message.ThreadID == d1.ThreadID && inb1.Message.UserID == userA && inb1.Message.Category == cat,
			ThreadLen:        len(th.Messages),
			ThreadDirections: dirs,
			ThreadAuthors:    authors,
			HistoryTotal:     len(allHist),
			SensitiveMasked:  sensitiveMasked,
			ContextZeroPII:   ctxZeroPII,
			NotFoundErr:      isNotFound,
			AfterEraseHist:   len(afterErase.Items),
		}
	}

	var embSnap, remSnap threadsParitySnap

	t.Run("embedded", func(t *testing.T) {
		schema := makeSchema(t, "crm_th_emb")
		now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		nowFn := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
		advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }

		spy := &spyMailSender{}
		out, err := outbox.New(outbox.Config{
			Pool:          pool,
			Schema:        schema,
			Email:         spy,
			ReplyToSecret: replySecret,
			ReplyToDomain: replyDomain,
			Now:           nowFn,
		})
		if err != nil {
			t.Fatalf("outbox.New: %v", err)
		}
		eng, err := embedded.New(ctx, embedded.Config{
			Schema:         schema,
			SkipMigrations: true,
			Now:            nowFn,
		}, embedded.Deps{Postgres: pool, Outbox: out})
		if err != nil {
			t.Fatalf("embedded.New: %v", err)
		}
		embSnap = runScenario(t, eng.Scope(scope), out, spy, advance)
	})

	t.Run("remote", func(t *testing.T) {
		schema := makeSchema(t, "crm_th_rem")
		now := time.Date(2026, 12, 29, 10, 0, 0, 0, time.UTC)
		var mu sync.Mutex
		nowFn := func() time.Time { mu.Lock(); defer mu.Unlock(); return now }
		advance := func(d time.Duration) { mu.Lock(); now = now.Add(d); mu.Unlock() }

		spy := &spyMailSender{}
		out, err := outbox.New(outbox.Config{
			Pool:          pool,
			Schema:        schema,
			Email:         spy,
			ReplyToSecret: replySecret,
			ReplyToDomain: replyDomain,
			Now:           nowFn,
		})
		if err != nil {
			t.Fatalf("outbox.New: %v", err)
		}
		srv, err := server.NewPostgres(server.PostgresConfig{
			Pool:   pool,
			Schema: schema,
			Outbox: out,
			Keys: []server.APIKey{
				{Scope: scope, Secret: svcKey, Role: server.RoleService},
				{Scope: scope, Secret: ingKey, Role: server.RoleIngest},
			},
			Now: nowFn,
		})
		if err != nil {
			t.Fatalf("server.NewPostgres: %v", err)
		}
		ts := httptest.NewServer(srv)
		defer ts.Close()

		// Verify RoleIngest is rejected (403) on all 4 new /v1/outbox/... endpoints.
		for _, tc := range []struct {
			method string
			path   string
			body   string
		}{
			{http.MethodPost, "/v1/outbox/categories/check", `{"category":"` + cat + `","user_ids":["` + uuid.NewString() + `"]}`},
			{http.MethodPost, "/v1/outbox/inbound", `{"from_address":"a@b.com","body_text":"hi"}`},
			{http.MethodGet, "/v1/outbox/users/" + uuid.NewString() + "/history", ""},
			{http.MethodGet, "/v1/outbox/threads/" + uuid.NewString(), ""},
		} {
			var rdr *bytes.Reader
			if tc.body != "" {
				rdr = bytes.NewReader([]byte(tc.body))
			} else {
				rdr = bytes.NewReader(nil)
			}
			req, err := http.NewRequestWithContext(ctx, tc.method, ts.URL+tc.path, rdr)
			if err != nil {
				t.Fatal(err)
			}
			req.Header.Set("Authorization", "Bearer "+ingKey)
			if tc.body != "" {
				req.Header.Set("Content-Type", "application/json")
			}
			resp, err := ts.Client().Do(req)
			if err != nil {
				t.Fatal(err)
			}
			resp.Body.Close()
			if resp.StatusCode != http.StatusForbidden {
				t.Fatalf("%s %s with RoleIngest: status=%d, want 403", tc.method, tc.path, resp.StatusCode)
			}
		}

		c, err := client.New(client.Config{
			BaseURL:       ts.URL,
			APIKey:        svcKey,
			ExpectedScope: scope,
		})
		if err != nil {
			t.Fatalf("client.New: %v", err)
		}
		remSnap = runScenario(t, c, out, spy, advance)
	})

	want := threadsParitySnap{
		FirstDecision:    client.DecisionQueued,
		DupDecision:      client.DecisionSuppressed,
		DupReason:        client.ReasonAlreadyNotifiedCategory,
		NotifiedCount:    1,
		NotifiedStatus:   client.StatusSent,
		InboundCreated1:  true,
		InboundCreated2:  false,
		InboundSameID:    true,
		InboundMatched:   true,
		ThreadLen:        3,
		ThreadDirections: []string{client.DirectionOutbound, client.DirectionInbound, client.DirectionOutbound},
		ThreadAuthors:    []string{"human:staff-1", ":", "llm:claude-drafter"},
		HistoryTotal:     4,
		SensitiveMasked:  true,
		ContextZeroPII:   true,
		NotFoundErr:      true,
		AfterEraseHist:   0,
	}
	if !reflect.DeepEqual(embSnap, want) {
		t.Fatalf("embedded snapshot mismatch:\ngot:  %+v\nwant: %+v", embSnap, want)
	}
	if !reflect.DeepEqual(embSnap, remSnap) {
		t.Fatalf("embedded vs remote parity divergence:\nembedded: %+v\nremote:   %+v", embSnap, remSnap)
	}
}
