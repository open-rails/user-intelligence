package inbox_test

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
	carol = "c3a0d6b1-0f4e-4a7b-8c2d-9e1f0a3b5c7d"
	dave  = "0b1c2d3e-4f50-4617-8293-a4b5c6d7e8f9"
)

var (
	// commentsSecret signs the comments producer's deliveries.
	commentsSecret = webhook.NewSecret()
	// comments is app-visible and may publish remotely, into tenant-a.
	comments = inbox.Producer{Name: "comments", Origin: notify.OriginScope{System: "comments", Scope: "site"},
		Visibility: notify.VisibilityApp, Webhook: &inbox.Webhook{Scope: "tenant-a", Secrets: []string{commentsSecret}}}
	// billing is tenant-visible and in-process only.
	billing = inbox.Producer{Name: "billing", Origin: notify.OriginScope{System: "billing", Scope: "merchant"},
		Visibility: notify.VisibilityTenant}
)

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// database migrates a disposable inbox and feedback schema on the test
// database.
func database(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL inbox tests")
	}
	pool, err := pgxpool.New(t.Context(), dsn)
	must(t, err)
	t.Cleanup(pool.Close)
	schema := "crm_inbox_" + strings.ToLower(rand.Text())
	dropAfter(t, pool, schema)
	must(t, postgres.Migrate(t.Context(), pool, schema))
	must(t, feedbackpg.Migrate(t.Context(), pool, schema))
	return pool, schema
}

func dropAfter(t *testing.T, pool *pgxpool.Pool, schema string) {
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			t.Error(err)
		}
	})
}

// site is an inbox a host mounted at /api/inbox. Its Identify is a stand-in
// for the host's auth: a bearer token names a viewer.
type site struct {
	t       *testing.T
	url     string
	inbox   *inbox.Inbox
	handler http.Handler // the host's mux, the inbox at /api/inbox
}

func mount(t *testing.T, cfg inbox.Config, viewers map[string]inbox.Viewer) *site {
	t.Helper()
	in, err := inbox.New(cfg)
	must(t, err)
	identify := func(r *http.Request) (inbox.Viewer, error) {
		token, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		v, known := viewers[token]
		if !ok || !known {
			return inbox.Viewer{}, inbox.ErrUnauthenticated
		}
		return v, nil
	}
	mux := http.NewServeMux()
	mux.Handle("/api/inbox/", http.StripPrefix("/api/inbox", in.Handler(identify)))
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return &site{t: t, url: srv.URL + "/api/inbox", inbox: in, handler: mux}
}

type response struct {
	status int
	body   []byte
}

func (s *site) call(method, path, token string, body any) response {
	s.t.Helper()
	var reader io.Reader
	if body != nil {
		reader = bytes.NewReader(encode(s.t, body))
	}
	req, err := http.NewRequestWithContext(s.t.Context(), method, s.url+path, reader)
	must(s.t, err)
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	return s.do(req)
}

// deliver posts a batch to a producer route as a remote producer would,
// signed with secret at time at; an empty secret sends it unsigned.
func (s *site) deliver(producer, secret string, at time.Time, body any) response {
	s.t.Helper()
	raw := encode(s.t, body)
	req, err := http.NewRequestWithContext(s.t.Context(), "POST", s.url+"/notifications/"+producer, bytes.NewReader(raw))
	must(s.t, err)
	req.Header.Set("Content-Type", "application/json")
	if secret != "" {
		key, err := webhook.ParseSecret(secret)
		must(s.t, err)
		webhook.Sign(req.Header, key, "msg_"+rand.Text(), at, raw)
	}
	return s.do(req)
}

func (s *site) do(req *http.Request) response {
	s.t.Helper()
	res, err := http.DefaultClient.Do(req)
	must(s.t, err)
	defer res.Body.Close()
	raw, err := io.ReadAll(res.Body)
	must(s.t, err)
	return response{status: res.StatusCode, body: raw}
}

func encode(t *testing.T, body any) []byte {
	t.Helper()
	if raw, ok := body.([]byte); ok {
		return raw
	}
	raw, err := json.Marshal(body)
	must(t, err)
	return raw
}

// want checks the status and, for an error, its wire code.
func (r response) want(t *testing.T, status int, code string) response {
	t.Helper()
	if r.status != status {
		t.Fatalf("HTTP %d, want %d: %s", r.status, status, r.body)
	}
	if code != "" {
		var e struct {
			Error struct{ Code string } `json:"error"`
		}
		if err := json.Unmarshal(r.body, &e); err != nil || e.Error.Code != code {
			t.Fatalf("error %s, want code %q", r.body, code)
		}
	}
	return r
}

func decode[T any](t *testing.T, r response) T {
	t.Helper()
	var v T
	if err := json.Unmarshal(r.body, &v); err != nil {
		t.Fatalf("decode %s: %v", r.body, err)
	}
	return v
}

// list reads a viewer's inbox over HTTP.
func (s *site) list(token, query string) inbox.Page {
	s.t.Helper()
	return decode[inbox.Page](s.t, s.call("GET", "/me/notifications"+query, token, nil).want(s.t, http.StatusOK, ""))
}

func (s *site) publisher(scope, producer string) hnotify.Publisher {
	s.t.Helper()
	p, err := s.inbox.Publisher(scope, producer)
	must(s.t, err)
	return p
}

// sequence is the tests' producer clock: every change is newer than the last.
var sequence atomic.Int64

func next() int64 { return sequence.Add(1) }

func notice(recipient, id string) hnotify.Publication {
	return hnotify.Publication{RecipientID: recipient, ID: id, Sequence: next(), Kind: "comment.reply",
		Data: json.RawMessage(`{"title":"` + id + `"}`), CreatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}
}

func withdrawal(recipient, id string) hnotify.Withdrawal {
	return hnotify.Withdrawal{RecipientID: recipient, ID: id, Sequence: next()}
}

func publish(t *testing.T, p hnotify.Publisher, batch ...hnotify.Publication) {
	t.Helper()
	must(t, p.Publish(t.Context(), batch))
}

func withdraw(t *testing.T, p hnotify.Publisher, batch ...hnotify.Withdrawal) {
	t.Helper()
	must(t, p.Withdraw(t.Context(), batch))
}

func ids(page inbox.Page) []string {
	out := make([]string, len(page.Items))
	for i, n := range page.Items {
		out[i] = n.Origin.ID
	}
	return out
}
