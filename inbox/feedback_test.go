package inbox_test

import (
	"encoding/json"
	"net/http"
	"slices"
	"strings"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/inbox"
)

var subscription = feedback.Subject{System: "openrails", Type: "subscription", ID: "sub_1"}

func cancellation(text string) map[string]any {
	return map[string]any{"prompt": "cancellation", "subject": subscription, "text": text}
}

func answers(t *testing.T, in *inbox.Inbox, scope string, o feedback.ListOptions) []feedback.Answer {
	t.Helper()
	store, err := in.Feedback(scope)
	must(t, err)
	page, err := store.List(t.Context(), o)
	must(t, err)
	return page.Answers
}

func texts(list []feedback.Answer) []string {
	out := make([]string, len(list))
	for i, a := range list {
		out[i] = a.Text
	}
	return out
}

// A signed-in customer's answers are recorded as theirs, each its own row
// beside the last, and staff list them through the Go API. No credential but
// the user's own sign-in answers.
func TestCustomerFeedbackOverHTTP(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one"}, map[string]inbox.Viewer{
		"alice":   {Scope: "tenant-a", UserID: strings.ToUpper(alice)},
		"alice-b": {Scope: "tenant-b", UserID: alice},
		"bob":     {Scope: "tenant-a", UserID: bob},
		"service": {Scope: "tenant-a"},
	})

	s.call("POST", "/me/feedback", "", cancellation("Anonymous.")).want(t, http.StatusUnauthorized, inbox.CodeUnauthenticated)
	s.call("POST", "/me/feedback", "service", cancellation("A service's words.")).want(t, http.StatusUnauthorized, inbox.CodeUnauthenticated)

	res := s.call("POST", "/me/feedback", "alice", cancellation("  Too expensive.  ")).want(t, http.StatusCreated, "")
	var fields map[string]json.RawMessage
	must(t, json.Unmarshal(res.body, &fields))
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range fields {
			if !yield(k) {
				return
			}
		}
	})
	if want := []string{"created_at", "id", "prompt", "subject", "text"}; !slices.Equal(keys, want) {
		t.Fatalf("wire fields %v, want %v", keys, want)
	}
	first := decode[inbox.Answer](t, res)
	if first.Text != "Too expensive." || first.Prompt != "cancellation" || first.Subject == nil || *first.Subject != subscription || first.CreatedAt.IsZero() {
		t.Fatalf("answer %+v", first)
	}
	second := decode[inbox.Answer](t, s.call("POST", "/me/feedback", "alice", cancellation("I read less now.")).want(t, http.StatusCreated, ""))
	general := decode[inbox.Answer](t, s.call("POST", "/me/feedback", "alice", map[string]any{"prompt": "general", "subject": nil, "text": "The reader is fast."}).want(t, http.StatusCreated, ""))
	if general.Subject != nil {
		t.Fatalf("an answer without a subject: %+v", general)
	}
	s.call("POST", "/me/feedback", "bob", cancellation("Found another site.")).want(t, http.StatusCreated, "")
	s.call("POST", "/me/feedback", "alice-b", cancellation("Another tenant.")).want(t, http.StatusCreated, "")

	// Both answers about one subject are kept, newest first, as alice's own.
	got := answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: alice, Subject: &subscription})
	if len(got) != 2 || got[0].ID != second.ID || got[1].ID != first.ID {
		t.Fatalf("alice's answers about the subscription: %+v", got)
	}
	for _, a := range got {
		if a.CustomerID != alice || a.Producer != feedback.ProducerCustomer || a.ErasedAt != nil {
			t.Fatalf("stored %+v", a)
		}
	}
	if got := texts(answers(t, s.inbox, "tenant-a", feedback.ListOptions{Prompt: "cancellation"})); !slices.Equal(got, []string{"Found another site.", "I read less now.", "Too expensive."}) {
		t.Fatalf("tenant a's cancellation answers: %q", got)
	}
	if got := texts(answers(t, s.inbox, "tenant-b", feedback.ListOptions{})); !slices.Equal(got, []string{"Another tenant."}) {
		t.Fatalf("tenant b's answers: %q", got)
	}

	// A host's importer records beside the customers.
	store, err := s.inbox.Feedback("tenant-a")
	must(t, err)
	imported, err := store.Record(t.Context(), feedback.Input{CustomerID: bob, Prompt: "cancellation", Subject: &subscription, Text: "Stated to the processor.", Producer: "openrails"})
	must(t, err)
	if got := answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: bob}); len(got) != 2 || got[0].ID != imported.ID || got[0].Producer != "openrails" {
		t.Fatalf("bob's answers: %+v", got)
	}

	for name, body := range map[string]any{
		"blank text":      cancellation(" \n "),
		"long text":       cancellation(strings.Repeat("x", feedback.MaxTextLength+1)),
		"no prompt":       map[string]any{"subject": subscription, "text": "Too expensive."},
		"bad prompt":      map[string]any{"prompt": "Cancel Reason", "text": "Too expensive."},
		"partial subject": map[string]any{"prompt": "cancellation", "subject": map[string]string{"system": "openrails", "id": "sub_1"}, "text": "x"},
		"subject field":   map[string]any{"prompt": "cancellation", "subject": map[string]string{"system": "openrails", "type": "subscription", "id": "sub_1", "customer": bob}, "text": "x"},
		"customer field":  map[string]any{"prompt": "cancellation", "text": "x", "customer_id": bob},
		"producer field":  map[string]any{"prompt": "cancellation", "text": "x", "producer": "openrails"},
		"two objects":     []byte(`{"prompt":"cancellation","text":"x"}{}`),
		"not JSON":        []byte(`prompt=cancellation`),
	} {
		t.Run(name, func(t *testing.T) {
			s.call("POST", "/me/feedback", "alice", body).want(t, http.StatusBadRequest, inbox.CodeInvalidRequest)
		})
	}
	huge := []byte(`{"prompt":"cancellation","text":"` + strings.Repeat("x", inbox.MaxFeedbackBytes) + `"}`)
	s.call("POST", "/me/feedback", "alice", huge).want(t, http.StatusRequestEntityTooLarge, inbox.CodeTooLarge)
	req, err := http.NewRequestWithContext(t.Context(), "POST", s.url+"/me/feedback", strings.NewReader(`{"prompt":"cancellation","text":"x"}`))
	must(t, err)
	req.Header.Set("Authorization", "Bearer alice")
	req.Header.Set("Content-Type", "text/plain")
	r, err := http.DefaultClient.Do(req)
	must(t, err)
	r.Body.Close()
	if r.StatusCode != http.StatusUnsupportedMediaType {
		t.Fatalf("a text/plain answer answered %d", r.StatusCode)
	}
	s.call("GET", "/me/feedback", "alice", nil).want(t, http.StatusNotFound, inbox.CodeNotFound)
	if got := answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: alice}); len(got) != 3 {
		t.Fatalf("a refused answer was recorded: %q", texts(got))
	}
}

// Erasing a user is one step: their inbox goes, delayed publications are
// fenced and their feedback keeps its rows without the words.
func TestEraseUserBlanksFeedback(t *testing.T) {
	pool, schema := database(t)
	s := mount(t, inbox.Config{Pool: pool, Schema: schema, AppID: "app-one", Producers: []inbox.Producer{billing}}, map[string]inbox.Viewer{
		"alice": {Scope: "tenant-a", UserID: alice},
		"bob":   {Scope: "tenant-a", UserID: bob},
	})
	sink := s.publisher("tenant-a", "billing")
	publish(t, sink, notice(alice, "invoice:1"), notice(bob, "invoice:2"))
	s.call("POST", "/me/feedback", "alice", cancellation("Too expensive.")).want(t, http.StatusCreated, "")
	s.call("POST", "/me/feedback", "alice", cancellation("I read less now.")).want(t, http.StatusCreated, "")
	s.call("POST", "/me/feedback", "bob", cancellation("Found another site.")).want(t, http.StatusCreated, "")

	must(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.inbox.EraseUserTx(t.Context(), tx, "tenant-a", strings.ToUpper(alice))
	}))
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("alice's inbox after erasure: %v", ids(got))
	}
	publish(t, sink, notice(alice, "invoice:3"))
	if got := s.list("alice", ""); len(got.Items) != 0 {
		t.Fatalf("a publication after erasure: %v", ids(got))
	}
	erased := answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: alice})
	if len(erased) != 2 {
		t.Fatalf("erasure removed rows: %+v", erased)
	}
	for _, a := range erased {
		if a.Text != "" || a.ErasedAt == nil || a.Prompt != "cancellation" || a.Subject != nil {
			t.Fatalf("erased answer %+v", a)
		}
	}
	// An erased user's late feedback submission is fenced with 403 forbidden.
	s.call("POST", "/me/feedback", "alice", cancellation("Late feedback after erasure.")).want(t, http.StatusForbidden, inbox.CodeForbidden)
	if afterFence := answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: alice}); len(afterFence) != 2 {
		t.Fatalf("erased user recorded new feedback after erasure: %+v", afterFence)
	}
	if got := texts(answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: bob})); !slices.Equal(got, []string{"Found another site."}) {
		t.Fatalf("bob's answers: %q", got)
	}
	if got := ids(s.list("bob", "")); !slices.Equal(got, []string{"invoice:2"}) {
		t.Fatalf("bob's inbox: %v", got)
	}

	must(t, s.inbox.EraseUser(t.Context(), "tenant-a", bob))
	if got := answers(t, s.inbox, "tenant-a", feedback.ListOptions{CustomerID: bob}); len(got) != 1 || got[0].Text != "" || got[0].ErasedAt == nil {
		t.Fatalf("bob's answers after erasure: %+v", got)
	}
	if got := s.list("bob", ""); len(got.Items) != 0 {
		t.Fatalf("bob's inbox after erasure: %v", ids(got))
	}
}
