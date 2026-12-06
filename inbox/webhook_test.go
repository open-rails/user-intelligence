package inbox_test

import (
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
)

// lostResponse drops a 204 after the receiver committed, while lose is set.
type lostResponse struct{ lose atomic.Bool }

func (l *lostResponse) RoundTrip(r *http.Request) (*http.Response, error) {
	res, err := http.DefaultTransport.RoundTrip(r)
	if err == nil && res.StatusCode == http.StatusNoContent && l.lose.Load() {
		res.Body.Close()
		return nil, errors.New("test: response lost after the receiver committed")
	}
	return res, err
}

// final reports whether a producer would give up on err rather than retry it.
func final(err error) bool {
	return errors.Is(err, hnotify.ErrInvalid) || errors.Is(err, hnotify.ErrConflict)
}

// A producer in another process publishes through the signed HTTP publisher
// and retries from its own queue, so its changes arrive late, twice or out of
// order. The inbox applies each only past its notice's sequence.
func TestSignedHTTPPublisher(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments}},
		map[string]inbox.Viewer{"alice": {Scope: "tenant-a", UserID: alice}})
	ctx := t.Context()
	lost := &lostResponse{}
	publisher := func(base, producer, secret string) hnotify.Publisher {
		t.Helper()
		p, err := webhook.NewPublisher(webhook.Config{BaseURL: base, Producer: producer, Secret: secret, HTTPClient: &http.Client{Transport: lost}})
		must(t, err)
		return p
	}
	sink := publisher(s.url, "comments", commentsSecret)
	retrying := func(left int) hnotify.Publication {
		n := notice(alice, "subscription:7:payment_method_failed")
		n.Data = json.RawMessage(fmt.Sprintf(`{"retries_left":%d}`, left))
		return n
	}
	only := func() inbox.Notification {
		t.Helper()
		got := s.list("alice", "").Items
		if len(got) != 1 {
			t.Fatalf("listed %d notices, want one: %+v", len(got), got)
		}
		return got[0]
	}

	t.Run("a retry after a lost response changes nothing", func(t *testing.T) {
		first := notice(alice, "lost:1")
		lost.lose.Store(true)
		if err := sink.Publish(ctx, []hnotify.Publication{first}); err == nil || final(err) {
			t.Fatalf("a lost response: %v", err)
		}
		lost.lose.Store(false)
		n := only()
		read := decode[inbox.Notification](t, s.call("PUT", "/me/notifications/"+n.ID+"/read", "alice", nil).want(t, http.StatusOK, ""))
		publish(t, sink, first)
		if got := only(); got.ID != n.ID || got.ReadAt == nil || got.Revision != read.Revision {
			t.Fatalf("the retry duplicated or reset the notice: %+v", got)
		}
		withdraw(t, sink, withdrawal(alice, "lost:1"))
	})

	t.Run("a retried older publish after a withdrawal stays withdrawn", func(t *testing.T) {
		failed := retrying(3)
		publish(t, sink, failed)
		resolved := withdrawal(alice, failed.ID)
		withdraw(t, sink, resolved)
		publish(t, sink, failed)
		withdraw(t, sink, resolved)
		if got := s.list("alice", ""); len(got.Items) != 0 {
			t.Fatalf("an older publish revived a withdrawn notice: %v", ids(got))
		}
	})

	t.Run("a newer publish after a withdrawal shows, unread; equal and older are ignored", func(t *testing.T) {
		again := retrying(2)
		publish(t, sink, again)
		n := only()
		if n.ReadAt != nil || string(n.Data) != `{"retries_left":2}` {
			t.Fatalf("a new problem after its withdrawal: %+v", n)
		}
		read := decode[inbox.Notification](t, s.call("PUT", "/me/notifications/"+n.ID+"/read", "alice", nil).want(t, http.StatusOK, ""))
		same := again
		same.Data = json.RawMessage(`{"retries_left":9}`)
		older := again
		older.Sequence, older.Data = again.Sequence-1, json.RawMessage(`{"retries_left":8}`)
		publish(t, sink, same)
		publish(t, sink, older)
		withdraw(t, sink, hnotify.Withdrawal{RecipientID: alice, ID: again.ID, Sequence: again.Sequence - 1})
		if got := only(); got.Revision != read.Revision || got.ReadAt == nil || string(got.Data) != `{"retries_left":2}` {
			t.Fatalf("an equal or older change applied: %+v", got)
		}
		update := retrying(1)
		publish(t, sink, update)
		if got := only(); got.ID != n.ID || got.ReadAt != nil || string(got.Data) != `{"retries_left":1}` {
			t.Fatalf("an update: %+v", got)
		}
		withdraw(t, sink, withdrawal(alice, update.ID))
	})

	t.Run("it joins no transaction", func(t *testing.T) {
		tx, err := pool.Begin(ctx)
		must(t, err)
		defer tx.Rollback(ctx)
		if err := sink.Publish(ctx, []hnotify.Publication{notice(alice, "tx")}, tx); !errors.Is(err, hnotify.ErrInvalid) {
			t.Fatalf("a transaction was accepted: %v", err)
		}
	})

	t.Run("the largest batch of HTML arrives whole", func(t *testing.T) {
		payload := json.RawMessage(`{"html":"` + strings.Repeat("<", 64<<10-len(`{"html":""}`)) + `"}`)
		large := make([]hnotify.Publication, hnotify.MaxMutations)
		for i := range large {
			large[i] = notice(alice, fmt.Sprintf("large:%d", i))
			large[i].Data = payload
		}
		publish(t, sink, large...)
		store, err := s.inbox.Store("tenant-a")
		must(t, err)
		page, err := store.List(ctx, notify.User(alice), notify.ListOptions{Limit: 100})
		must(t, err)
		if len(page.Items) != hnotify.MaxMutations {
			t.Fatalf("%d of %d delivered", len(page.Items), hnotify.MaxMutations)
		}
		if err := sink.Publish(ctx, append(large, notice(alice, "one-too-many"))); !errors.Is(err, hnotify.ErrInvalid) {
			t.Fatalf("an over-bound batch was sent: %v", err)
		}
		oversized := notice(alice, "oversized")
		oversized.Data = json.RawMessage(`{"html":"` + strings.Repeat("<", 64<<10) + `"}`)
		if err := sink.Publish(ctx, []hnotify.Publication{oversized}); !errors.Is(err, hnotify.ErrInvalid) {
			t.Fatalf("an over-bound payload was sent: %v", err)
		}
	})

	t.Run("only the inbox's own refusals are final", func(t *testing.T) {
		// The same inbox behind a host's 1 MiB body cap.
		capped := httptest.NewServer(http.MaxBytesHandler(s.handler, 1<<20))
		t.Cleanup(capped.Close)
		// Something other than the inbox answering in its place: a proxy that
		// caps bodies at 1 MiB, one that answers a bare 400, and the inbox's
		// own refusal.
		proxy := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			switch {
			case r.ContentLength > 1<<20:
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusRequestEntityTooLarge)
				_, _ = io.WriteString(w, `{"error":{"code":"body_too_large","message":"request body too large"}}`)
			case strings.HasPrefix(r.URL.Path, "/refusing/"):
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusBadRequest)
				_, _ = io.WriteString(w, `{"error":{"code":"invalid_request","message":"refused"}}`)
			default:
				http.Error(w, "Bad Request", http.StatusBadRequest)
			}
		}))
		t.Cleanup(proxy.Close)
		// About 1.2 MiB: within the inbox's bound, over the hosts' caps.
		big := make([]hnotify.Publication, 20)
		for i := range big {
			big[i] = notice(alice, fmt.Sprintf("big:%d", i))
			big[i].Data = json.RawMessage(`{"html":"` + strings.Repeat("<", 60<<10) + `"}`)
		}
		for _, c := range []struct {
			name   string
			sink   hnotify.Publisher
			batch  []hnotify.Publication
			answer string
		}{
			{"a host's body cap", publisher(capped.URL+"/api/inbox", "comments", commentsSecret), big, "500"},
			{"a proxy's 413", publisher(proxy.URL+"/api/inbox", "comments", commentsSecret), big, "413"},
			{"a proxy's 400", publisher(proxy.URL+"/api/inbox", "comments", commentsSecret), big[:1], "400"},
			{"another secret", publisher(s.url, "comments", webhook.NewSecret()), big[:1], inbox.CodeInvalidSignature},
			{"an undeclared producer", publisher(s.url, "undeclared", commentsSecret), big[:1], inbox.CodeForbidden},
		} {
			if err := c.sink.Publish(ctx, c.batch); err == nil || final(err) || !strings.Contains(err.Error(), c.answer) {
				t.Errorf("%s: %v, want a retryable %s", c.name, err, c.answer)
			}
		}
		page := s.list("alice", "?limit=100")
		if slices.ContainsFunc(page.Items, func(n inbox.Notification) bool { return strings.HasPrefix(n.Origin.ID, "big:") }) {
			t.Fatal("a refused batch reached the inbox")
		}
		refusing := publisher(proxy.URL+"/refusing", "comments", commentsSecret)
		if err := refusing.Publish(ctx, big[:1]); !errors.Is(err, hnotify.ErrInvalid) {
			t.Fatalf("the inbox's own refusal: %v", err)
		}
	})
}
