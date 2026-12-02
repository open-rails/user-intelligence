package inbox_test

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/webhook"
)

// A user reads, marks and dismisses only their own notifications.
func TestCustomerInboxOverHTTP(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments, billing}}, map[string]inbox.Viewer{
		"alice":   {Scope: "tenant-a", UserID: strings.ToUpper(alice)},
		"bob":     {Scope: "tenant-a", UserID: bob},
		"service": {Scope: "tenant-a"},
	})
	sink := s.publisher("tenant-a", "comments")
	publish(t, sink, notice(alice, "reply:1"))

	s.call("GET", "/me/notifications", "", nil).want(t, http.StatusUnauthorized, inbox.CodeUnauthenticated)
	s.call("GET", "/me/notifications", "service", nil).want(t, http.StatusUnauthorized, inbox.CodeUnauthenticated)
	if got := s.list("bob", "?recipient="+alice); len(got.Items) != 0 {
		t.Fatalf("a recipient query exposed another user: %+v", got)
	}
	page := s.list("alice", "")
	if len(page.Items) != 1 || page.NextCursor != "" {
		t.Fatalf("alice's inbox: %+v", page)
	}
	id := page.Items[0].ID

	// The wire carries the recipient's view, not the store's routing.
	var fields map[string]json.RawMessage
	must(t, json.Unmarshal(s.call("GET", "/me/notifications/"+id, "alice", nil).want(t, http.StatusOK, "").body, &fields))
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range fields {
			if !yield(k) {
				return
			}
		}
	})
	want := []string{"action_requested", "created_at", "data", "dismissed_at", "id", "kind", "origin", "read_at", "resolved_at", "revision", "severity", "status", "updated_at"}
	if !slices.Equal(keys, want) {
		t.Fatalf("wire fields %v, want %v", keys, want)
	}
	if string(fields["read_at"]) != "null" || string(fields["origin"]) != `{"system":"comments","scope":"site","id":"reply:1"}` {
		t.Fatalf("wire item: %s %s", fields["read_at"], fields["origin"])
	}

	for _, c := range []struct{ method, path string }{
		{"GET", "/me/notifications/" + id}, {"PUT", "/me/notifications/" + id + "/read"}, {"DELETE", "/me/notifications/" + id + "/read"},
		{"PUT", "/me/notifications/" + id + "/dismiss"}, {"DELETE", "/me/notifications/" + id + "/dismiss"},
	} {
		s.call(c.method, c.path, "bob", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)
	}

	read := decode[inbox.Notification](t, s.call("PUT", "/me/notifications/"+id+"/read", "alice", nil).want(t, http.StatusOK, ""))
	if read.ReadAt == nil || read.DismissedAt != nil {
		t.Fatalf("marked read: %+v", read)
	}
	// Publishing the same state again keeps the user's read state.
	publish(t, sink, notice(alice, "reply:1"))
	if got := s.list("alice", "?unread=true"); len(got.Items) != 0 {
		t.Fatalf("read item still unread: %+v", got)
	}
	dismissed := decode[inbox.Notification](t, s.call("PUT", "/me/notifications/"+id+"/dismiss", "alice", nil).want(t, http.StatusOK, ""))
	if dismissed.DismissedAt == nil || dismissed.ReadAt == nil {
		t.Fatalf("dismissed: %+v", dismissed)
	}
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("dismissed item still in the inbox: %+v", got)
	}
	if got := s.list("alice", "?dismissed=true"); len(got.Items) != 1 || got.Items[0].ID != id {
		t.Fatalf("archive: %+v", got)
	}
	restored := decode[inbox.Notification](t, s.call("DELETE", "/me/notifications/"+id+"/dismiss", "alice", nil).want(t, http.StatusOK, ""))
	unread := decode[inbox.Notification](t, s.call("DELETE", "/me/notifications/"+id+"/read", "alice", nil).want(t, http.StatusOK, ""))
	if restored.DismissedAt != nil || unread.ReadAt != nil {
		t.Fatalf("restored %+v, unread %+v", restored, unread)
	}
	if got := s.list("alice", "?unread=true"); len(got.Items) != 1 {
		t.Fatalf("unread filter: %+v", got)
	}

	for _, q := range []string{"?limit=0", "?limit=101", "?limit=x", "?unread=maybe", "?dismissed=2", "?cursor=garbage"} {
		s.call("GET", "/me/notifications"+q, "alice", nil).want(t, http.StatusBadRequest, inbox.CodeInvalidRequest)
	}
	s.call("GET", "/me/nothing", "alice", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)

	// Pages walk newest first and end with an empty cursor.
	for i, id := range []string{"reply:2", "reply:3", "reply:4"} {
		n := notice(alice, id)
		n.CreatedAt = n.CreatedAt.Add(time.Duration(i+1) * time.Minute)
		publish(t, sink, n)
	}
	var walked []string
	for cursor := ""; ; {
		got := s.list("alice", "?limit=1&cursor="+cursor)
		walked = append(walked, ids(got)...)
		if cursor = got.NextCursor; cursor == "" {
			break
		}
	}
	if !slices.Equal(walked, []string{"reply:4", "reply:3", "reply:2", "reply:1"}) {
		t.Fatalf("paged %v", walked)
	}
}

// A withdrawal hides a notification at once. Over the producer route, where
// deliveries arrive in any order, an equal or older sequence is ignored, a
// newer one reopens the notice unread, and a withdrawal can arrive before its
// publication.
func TestWithdrawalDisappears(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments}},
		map[string]inbox.Viewer{"alice": {Scope: "tenant-a", UserID: alice}})
	deliver := func(m notify.Mutation) {
		t.Helper()
		s.deliver("comments", commentsSecret, time.Now(), batch(m)).want(t, http.StatusNoContent, "")
	}
	withdrawn := func(id string, sequence int64) notify.Mutation {
		return notify.Mutation{Input: notify.Input{Recipient: notify.User(alice), Origin: notify.Origin{ID: id}}, Sequence: sequence, Withdrawn: true}
	}
	deliver(remote(alice, "reply:1", 1))
	id := s.list("alice", "").Items[0].ID
	s.call("PUT", "/me/notifications/"+id+"/read", "alice", nil).want(t, http.StatusOK, "")

	deliver(withdrawn("reply:1", 2))
	for _, q := range []string{"", "?dismissed=true", "?unread=true"} {
		if got := s.list("alice", q); len(got.Items) != 0 {
			t.Fatalf("withdrawn item listed (%s): %+v", q, got)
		}
	}
	s.call("GET", "/me/notifications/"+id, "alice", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)
	s.call("PUT", "/me/notifications/"+id+"/read", "alice", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)

	deliver(remote(alice, "reply:1", 1))
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("a delayed publication revived a withdrawal: %+v", got)
	}
	deliver(remote(alice, "reply:1", 3))
	got := s.list("alice", "")
	if len(got.Items) != 1 || got.Items[0].ID != id || got.Items[0].ReadAt != nil {
		t.Fatalf("a newer publication did not reopen it unread: %+v", got)
	}
	s.call("PUT", "/me/notifications/"+id+"/read", "alice", nil).want(t, http.StatusOK, "")
	same := remote(alice, "reply:1", 3)
	same.Data = json.RawMessage(`{"title":"other content, same sequence"}`)
	deliver(same)
	deliver(withdrawn("reply:1", 3))
	if got := s.list("alice", ""); len(got.Items) != 1 || got.Items[0].ReadAt == nil || string(got.Items[0].Data) != `{"title":"remote"}` {
		t.Fatalf("an equal sequence changed the notice: %+v", got)
	}

	deliver(withdrawn("reply:late", 2))
	deliver(remote(alice, "reply:late", 1))
	if got := s.list("alice", ""); !slices.Equal(ids(got), []string{"reply:1"}) {
		t.Fatalf("withdraw-before-publish lost its tombstone: %v", ids(got))
	}
}

// Tenants have separate inboxes; each app shows tenant-wide notifications and
// its own, never another app's.
func TestTenantAndAppIsolation(t *testing.T) {
	pool, schema := database(t)
	viewers := map[string]inbox.Viewer{
		"alice-a": {Scope: "tenant-a", UserID: alice},
		"alice-b": {Scope: "tenant-b", UserID: alice},
		"bob-a":   {Scope: "tenant-a", UserID: bob},
	}
	one := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments, billing}}, viewers)
	two := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-two", Producers: []inbox.Producer{comments, billing}}, viewers)

	publish(t, one.publisher("tenant-a", "comments"), notice(alice, "one:reply"))
	publish(t, two.publisher("tenant-a", "comments"), notice(alice, "two:reply"))
	publish(t, one.publisher("tenant-a", "billing"), notice(alice, "tenant:invoice"))
	publish(t, one.publisher("tenant-b", "billing"), notice(alice, "other-tenant:invoice"))

	if got := ids(one.list("alice-a", "")); !slices.Equal(slices.Sorted(slices.Values(got)), []string{"one:reply", "tenant:invoice"}) {
		t.Fatalf("app one shows %v", got)
	}
	if got := ids(two.list("alice-a", "")); !slices.Equal(slices.Sorted(slices.Values(got)), []string{"tenant:invoice", "two:reply"}) {
		t.Fatalf("app two shows %v", got)
	}
	if got := ids(one.list("alice-b", "")); !slices.Equal(got, []string{"other-tenant:invoice"}) {
		t.Fatalf("tenant b shows %v", got)
	}
	if got := one.list("bob-a", ""); len(got.Items) != 0 {
		t.Fatalf("bob sees %v", ids(got))
	}

	var appOne string
	for _, n := range one.list("alice-a", "").Items {
		if n.Origin.ID == "one:reply" {
			appOne = n.ID
		}
	}
	two.call("GET", "/me/notifications/"+appOne, "alice-a", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)
	two.call("PUT", "/me/notifications/"+appOne+"/dismiss", "alice-a", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)
	one.call("GET", "/me/notifications/"+appOne, "alice-b", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)
	one.call("GET", "/me/notifications/"+appOne, "alice-a", nil).want(t, http.StatusOK, "")

	// A cursor belongs to its app and tenant.
	cursor := one.list("alice-a", "?limit=1").NextCursor
	two.call("GET", "/me/notifications?limit=1&cursor="+cursor, "alice-a", nil).want(t, http.StatusBadRequest, inbox.CodeInvalidRequest)
	one.call("GET", "/me/notifications?limit=1&cursor="+cursor, "alice-b", nil).want(t, http.StatusBadRequest, inbox.CodeInvalidRequest)
}

func batch(ms ...notify.Mutation) map[string]any {
	return map[string]any{"mutations": ms}
}

func remote(recipient, id string, sequence int64) notify.Mutation {
	return notify.Mutation{Input: notify.Input{Recipient: notify.User(recipient), Origin: notify.Origin{ID: id}, Kind: "comment.reply",
		Data: json.RawMessage(`{"title":"remote"}`), CreatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}, Sequence: sequence}
}

// A remote producer publishes only under its own signature, into the scope its
// declaration names, within its binding. A stale timestamp is refused, and a
// redelivery changes nothing.
func TestRemoteProducerRoute(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments, billing}}, map[string]inbox.Viewer{
		"alice":   {Scope: "tenant-a", UserID: alice},
		"alice-b": {Scope: "tenant-b", UserID: alice},
		"service": {Scope: "tenant-b"},
	})
	body := batch(remote(alice, "remote:1", 1))
	now := time.Now()

	s.deliver("comments", "", now, body).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	// The host's own credential is no signature, and names no tenant here.
	s.call("POST", "/notifications/comments", "service", body).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	s.deliver("comments", webhook.NewSecret(), now, body).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	s.deliver("comments", commentsSecret, now.Add(-webhook.Tolerance-time.Minute), body).want(t, http.StatusUnauthorized, inbox.CodeStaleTimestamp)
	s.deliver("comments", commentsSecret, now.Add(webhook.Tolerance+time.Minute), body).want(t, http.StatusUnauthorized, inbox.CodeStaleTimestamp)
	s.deliver("billing", commentsSecret, now, body).want(t, http.StatusForbidden, inbox.CodeForbidden)
	s.deliver("unknown", commentsSecret, now, body).want(t, http.StatusForbidden, inbox.CodeForbidden)

	// A body other than the one signed.
	key, err := webhook.ParseSecret(commentsSecret)
	must(t, err)
	req, err := http.NewRequestWithContext(t.Context(), "POST", s.url+"/notifications/comments", strings.NewReader(string(encode(t, batch(remote(alice, "forged:body", 1))))))
	must(t, err)
	req.Header.Set("Content-Type", "application/json")
	webhook.Sign(req.Header, key, "msg_tampered", now, encode(t, body))
	s.do(req).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)

	// A body the receiver cannot decode retries rather than cancels: it may be
	// a newer sender's field.
	s.deliver("comments", commentsSecret, now, []byte(`{"mutations":[],"extra":1}`)).want(t, http.StatusBadRequest, inbox.CodeMalformed)
	s.deliver("comments", commentsSecret, now, []byte(`{"mutations":[]}{}`)).want(t, http.StatusBadRequest, inbox.CodeMalformed)
	huge := []byte(`{"mutations":[],"pad":"` + strings.Repeat("x", notify.MaxBatchBytes) + `"}`)
	s.deliver("comments", commentsSecret, now, huge).want(t, http.StatusRequestEntityTooLarge, inbox.CodeTooLarge)
	// The headers are checked before the body is read: an unsigned, malformed
	// or stale oversized request is refused as such, not read.
	s.deliver("comments", "", now, huge).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	s.deliver("comments", commentsSecret, now.Add(-webhook.Tolerance-time.Minute), huge).want(t, http.StatusUnauthorized, inbox.CodeStaleTimestamp)
	malformed, err := http.NewRequestWithContext(t.Context(), "POST", s.url+"/notifications/comments", strings.NewReader(string(huge)))
	must(t, err)
	malformed.Header.Set("Content-Type", "application/json")
	webhook.Sign(malformed.Header, key, "msg_malformed", now, huge)
	malformed.Header.Set(webhook.HeaderSignature, "v1,not-base64!")
	s.do(malformed).want(t, http.StatusUnauthorized, inbox.CodeInvalidSignature)
	req, err = http.NewRequestWithContext(t.Context(), "POST", s.url+"/notifications/comments", strings.NewReader(`{"mutations":[]}`))
	must(t, err)
	req.Header.Set("Content-Type", "text/plain")
	webhook.Sign(req.Header, key, "msg_text", now, []byte(`{"mutations":[]}`))
	s.do(req).want(t, http.StatusUnsupportedMediaType, inbox.CodeUnsupported)

	s.deliver("comments", commentsSecret, now, body).want(t, http.StatusNoContent, "")
	got := s.list("alice", "")
	if len(got.Items) != 1 || got.Items[0].Origin != (inbox.Origin{System: "comments", Scope: "site", ID: "remote:1"}) {
		t.Fatalf("remote publication: %+v", got)
	}
	if b := s.list("alice-b", ""); len(b.Items) != 0 {
		t.Fatalf("another tenant received %v", ids(b))
	}
	// A redelivery, under any id, changes nothing, even after it was read.
	read := decode[inbox.Notification](t, s.call("PUT", "/me/notifications/"+got.Items[0].ID+"/read", "alice", nil).want(t, http.StatusOK, ""))
	s.deliver("comments", commentsSecret, now, body).want(t, http.StatusNoContent, "")
	if again := s.list("alice", "").Items; len(again) != 1 || again[0].ReadAt == nil || again[0].Revision != read.Revision {
		t.Fatalf("a redelivery changed the notice: %+v", again)
	}

	for name, change := range map[string]func(*notify.Mutation){
		"forged origin":    func(m *notify.Mutation) { m.Origin.System = "billing" },
		"forged scope":     func(m *notify.Mutation) { m.Origin.Scope = "elsewhere" },
		"foreign app":      func(m *notify.Mutation) { m.AppID = "app-two" },
		"tenant claim":     func(m *notify.Mutation) { m.Visibility = notify.VisibilityTenant },
		"operator queue":   func(m *notify.Mutation) { m.Recipient.Audience = notify.AudienceOperator },
		"not a UUID":       func(m *notify.Mutation) { m.Recipient.ID = "customer-42" },
		"zero sequence":    func(m *notify.Mutation) { m.Sequence = 0 },
		"resolved publish": func(m *notify.Mutation) { m.Status = notify.StatusResolved },
		"NUL in data":      func(m *notify.Mutation) { m.Data = json.RawMessage(`{"title":"a\u0000b"}`) },
	} {
		t.Run(name, func(t *testing.T) {
			m := remote(alice, "forged:"+name, 1)
			change(&m)
			s.deliver("comments", commentsSecret, now, batch(m)).want(t, http.StatusBadRequest, inbox.CodeInvalidRequest)
		})
	}

	// The same origin redeclared tenant-wide conflicts with its app-visible notice.
	widened := comments
	widened.Visibility = notify.VisibilityTenant
	other := mount(t, inbox.Config{Pool: pool, Schema: schema, Producers: []inbox.Producer{widened}}, nil)
	other.deliver("comments", commentsSecret, now, batch(remote(alice, "remote:1", 2))).want(t, http.StatusConflict, inbox.CodeConflict)
	if got := ids(s.list("alice", "")); !slices.Equal(got, []string{"remote:1"}) {
		t.Fatalf("a refused batch changed the inbox: %v", got)
	}
}

// Producers are declared once, at New, with their whole binding.
func TestNewRefusesBadProducers(t *testing.T) {
	pool, schema := database(t)
	for name, p := range map[string]inbox.Producer{
		"bad name":      {Name: "Bad Name", Origin: comments.Origin, Visibility: notify.VisibilityTenant},
		"no origin":     {Name: "empty", Visibility: notify.VisibilityTenant},
		"no visibility": {Name: "unbound", Origin: comments.Origin},
		"app, no app":   comments,
		"no secret":     {Name: "unsigned", Origin: comments.Origin, Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Scope: "tenant-a"}},
		"short secret":  {Name: "short", Origin: comments.Origin, Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Scope: "tenant-a", Secrets: []string{"whsec_c2hvcnQ="}}},
		"no scope":      {Name: "nowhere", Origin: comments.Origin, Visibility: notify.VisibilityTenant, Webhook: &inbox.Webhook{Secrets: []string{commentsSecret}}},
	} {
		if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Producers: []inbox.Producer{p}}); err == nil {
			t.Errorf("%s: accepted %+v", name, p)
		}
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, AppID: "app", Producers: []inbox.Producer{comments, comments}}); err == nil {
		t.Error("a producer declared twice was accepted")
	}
	// A second name on billing's origin could withdraw or rewrite its items.
	impostor := comments
	impostor.Name, impostor.Origin = "impostor", billing.Origin
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, AppID: "app", Producers: []inbox.Producer{billing, impostor}}); err == nil {
		t.Error("two producers on one origin were accepted")
	}
	if _, err := inbox.New(inbox.Config{Pool: pool, Schema: "", Producers: nil}); err == nil {
		t.Error("an empty schema was accepted")
	}
	in, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, AppID: "app", Producers: []inbox.Producer{comments}})
	must(t, err)
	if _, err := in.Publisher("tenant-a", "billing"); err == nil {
		t.Error("an undeclared producer got a publisher")
	}
	if err := in.Apply(t.Context(), "tenant-a", "billing", nil); err == nil {
		t.Error("an undeclared producer's batch was applied")
	}
}
