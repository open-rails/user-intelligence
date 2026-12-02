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
)

// A user reads, marks and dismisses only their own notifications.
func TestCustomerInboxOverHTTP(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments, billing}}, map[string]inbox.Viewer{
		"alice":   {Scope: "tenant-a", UserID: strings.ToUpper(alice)},
		"bob":     {Scope: "tenant-a", UserID: bob},
		"service": {Scope: "tenant-a", Permissions: []string{publishComments}},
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

// A withdrawal hides a notification at once. On the producer route, where
// queued versions arrive in any order, an older delayed version never brings
// it back, a newer one reopens it unread, and a withdrawal can arrive before
// its publication.
func TestWithdrawalDisappears(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments}},
		map[string]inbox.Viewer{"alice": {Scope: "tenant-a", UserID: alice}, "service": {Scope: "tenant-a", Permissions: []string{publishComments}}})
	deliver := func(m notify.Mutation) {
		t.Helper()
		s.call("POST", "/notifications/comments", "service", batch(m)).want(t, http.StatusNoContent, "")
	}
	withdrawn := func(id string, revision int64) notify.Mutation {
		return notify.Mutation{Input: notify.Input{Recipient: notify.User(alice), Origin: notify.Origin{ID: id}}, Revision: revision, Withdrawn: true}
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

func remote(recipient, id string, revision int64) notify.Mutation {
	return notify.Mutation{Input: notify.Input{Recipient: notify.User(recipient), Origin: notify.Origin{ID: id}, Kind: "comment.reply",
		Data: json.RawMessage(`{"title":"remote"}`), CreatedAt: time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)}, Revision: revision}
}

// A remote producer publishes only as the producer its credential admits, in
// its credential's tenant, within the producer's binding.
func TestRemoteProducerRoute(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{comments, billing}}, map[string]inbox.Viewer{
		"alice":     {Scope: "tenant-a", UserID: alice},
		"alice-b":   {Scope: "tenant-b", UserID: alice},
		"service":   {Scope: "tenant-a", Permissions: []string{publishComments}},
		"service-b": {Scope: "tenant-b", Permissions: []string{publishComments}},
		"other":     {Scope: "tenant-a", Permissions: []string{"inbox:publish:other"}},
	})
	body := batch(remote(alice, "remote:1", 1))

	s.call("POST", "/notifications/comments", "", body).want(t, http.StatusUnauthorized, inbox.CodeUnauthenticated)
	s.call("POST", "/notifications/comments", "alice", body).want(t, http.StatusForbidden, inbox.CodeForbidden)
	s.call("POST", "/notifications/comments", "other", body).want(t, http.StatusForbidden, inbox.CodeForbidden)
	s.call("POST", "/notifications/billing", "service", body).want(t, http.StatusForbidden, inbox.CodeForbidden)
	s.call("POST", "/notifications/unknown", "service", body).want(t, http.StatusForbidden, inbox.CodeForbidden)
	// A body the receiver cannot decode retries rather than cancels: it may be
	// a newer sender's field.
	s.call("POST", "/notifications/comments", "service", []byte(`{"mutations":[],"extra":1}`)).want(t, http.StatusBadRequest, inbox.CodeMalformed)
	s.call("POST", "/notifications/comments", "service", []byte(`{"mutations":[]}{}`)).want(t, http.StatusBadRequest, inbox.CodeMalformed)
	huge := []byte(`{"mutations":[],"pad":"` + strings.Repeat("x", notify.MaxBatchBytes) + `"}`)
	s.call("POST", "/notifications/comments", "service", huge).want(t, http.StatusRequestEntityTooLarge, inbox.CodeTooLarge)

	req, err := http.NewRequestWithContext(t.Context(), "POST", s.url+"/notifications/comments", strings.NewReader(`{"mutations":[]}`))
	must(t, err)
	req.Header.Set("Authorization", "Bearer service")
	req.Header.Set("Content-Type", "text/plain")
	res, err := http.DefaultClient.Do(req)
	must(t, err)
	res.Body.Close()
	if res.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("a text/plain batch answered %d", res.StatusCode)
	}

	s.call("POST", "/notifications/comments", "service", body).want(t, http.StatusNoContent, "")
	got := s.list("alice", "")
	if len(got.Items) != 1 || got.Items[0].Origin != (inbox.Origin{System: "comments", Scope: "site", ID: "remote:1"}) {
		t.Fatalf("remote publication: %+v", got)
	}
	// The credential's tenant receives it, never another.
	s.call("POST", "/notifications/comments", "service-b", batch(remote(alice, "remote:b", 1))).want(t, http.StatusNoContent, "")
	if a, b := ids(s.list("alice", "")), ids(s.list("alice-b", "")); !slices.Equal(a, []string{"remote:1"}) || !slices.Equal(b, []string{"remote:b"}) {
		t.Fatalf("tenant a %v, tenant b %v", a, b)
	}

	for name, change := range map[string]func(*notify.Mutation){
		"forged origin":    func(m *notify.Mutation) { m.Origin.System = "billing" },
		"forged scope":     func(m *notify.Mutation) { m.Origin.Scope = "elsewhere" },
		"foreign app":      func(m *notify.Mutation) { m.AppID = "app-two" },
		"tenant claim":     func(m *notify.Mutation) { m.Visibility = notify.VisibilityTenant },
		"operator queue":   func(m *notify.Mutation) { m.Recipient.Audience = notify.AudienceOperator },
		"not a UUID":       func(m *notify.Mutation) { m.Recipient.ID = "customer-42" },
		"zero revision":    func(m *notify.Mutation) { m.Revision = 0 },
		"resolved publish": func(m *notify.Mutation) { m.Status = notify.StatusResolved },
		"NUL in data":      func(m *notify.Mutation) { m.Data = json.RawMessage(`{"title":"a\u0000b"}`) },
	} {
		t.Run(name, func(t *testing.T) {
			m := remote(alice, "forged:"+name, 1)
			change(&m)
			s.call("POST", "/notifications/comments", "service", batch(m)).want(t, http.StatusBadRequest, inbox.CodeInvalidRequest)
		})
	}
	conflict := remote(alice, "remote:1", 1)
	conflict.Data = json.RawMessage(`{"title":"changed"}`)
	s.call("POST", "/notifications/comments", "service", batch(conflict)).want(t, http.StatusConflict, inbox.CodeConflict)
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
		"spaced perm":   {Name: "spaced", Origin: comments.Origin, Visibility: notify.VisibilityTenant, Permission: " publish"},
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
