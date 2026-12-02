package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"os"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/user-intelligence/feedback"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
)

var subscription = &feedback.Subject{System: "openrails", Type: "subscription", ID: "sub_1"}

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func database(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL feedback tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_feedback_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	check(t, Migrate(t.Context(), pool, schema))
	// Hosts using database/sql share the same migration ledger and table.
	db, err := sql.Open("pgx", url)
	check(t, err)
	defer db.Close()
	check(t, MigrateDB(t.Context(), db, schema))
	check(t, Validate(t.Context(), pool, schema))
	return pool, schema
}

func store(t *testing.T, pool *pgxpool.Pool, schema, scope string) *Store {
	t.Helper()
	s, err := New(pool, Config{Schema: schema, Scope: scope})
	check(t, err)
	return s
}

func answer(customer, text string, at time.Time) feedback.Input {
	return feedback.Input{CustomerID: customer, Prompt: "cancellation", Subject: subscription, Text: text, Producer: feedback.ProducerCustomer, CreatedAt: at}
}

func record(t *testing.T, s *Store, in feedback.Input) feedback.Answer {
	t.Helper()
	a, err := s.Record(t.Context(), in)
	check(t, err)
	return a
}

func list(t *testing.T, s *Store, o feedback.ListOptions) []string {
	t.Helper()
	page, err := s.List(t.Context(), o)
	check(t, err)
	out := make([]string, len(page.Answers))
	for i, a := range page.Answers {
		out[i] = a.Text
	}
	return out
}

// Every answer is its own row: a second answer about the same subject is
// kept beside the first, and List filters by customer, prompt, subject and
// time, newest first.
func TestAnswersAreAppendedAndListed(t *testing.T) {
	pool, schema := database(t)
	s := store(t, pool, schema, "tenant-a")
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)

	first := record(t, s, answer(strings.ToUpper(alice), "  Too expensive.\n", day))
	if first.CustomerID != alice || first.Text != "Too expensive." || !first.CreatedAt.Equal(day) || first.ErasedAt != nil || *first.Subject != *subscription || first.Producer != "customer" {
		t.Fatalf("stored %+v", first)
	}
	second := record(t, s, answer(alice, "I read less now.", day.Add(time.Hour)))
	if second.ID == first.ID {
		t.Fatal("a second answer overwrote the first")
	}
	other := answer(alice, "The reader is slow.", day.Add(2*time.Hour))
	other.Prompt, other.Subject = "reader", nil
	if a := record(t, s, other); a.Subject != nil {
		t.Fatalf("an answer without a subject read back %+v", a.Subject)
	}
	record(t, s, answer(bob, "Found another site.", day.Add(3*time.Hour)))
	now := record(t, s, feedback.Input{CustomerID: bob, Prompt: "cancellation", Text: "Recorded now.", Producer: "import"})
	if time.Since(now.CreatedAt) > time.Minute {
		t.Fatalf("a zero time was not now: %v", now.CreatedAt)
	}
	record(t, store(t, pool, schema, "tenant-b"), answer(alice, "Another tenant.", day))

	for name, c := range map[string]struct {
		o    feedback.ListOptions
		want []string
	}{
		"scope":    {feedback.ListOptions{}, []string{"Recorded now.", "Found another site.", "The reader is slow.", "I read less now.", "Too expensive."}},
		"customer": {feedback.ListOptions{CustomerID: alice}, []string{"The reader is slow.", "I read less now.", "Too expensive."}},
		"prompt":   {feedback.ListOptions{Prompt: "reader"}, []string{"The reader is slow."}},
		"subject":  {feedback.ListOptions{CustomerID: alice, Subject: subscription}, []string{"I read less now.", "Too expensive."}},
		"since":    {feedback.ListOptions{Since: day.Add(time.Hour), Before: day.Add(3 * time.Hour)}, []string{"The reader is slow.", "I read less now."}},
		"before":   {feedback.ListOptions{Prompt: "cancellation", Before: day.Add(time.Hour)}, []string{"Too expensive."}},
		"none":     {feedback.ListOptions{Subject: &feedback.Subject{System: "openrails", Type: "subscription", ID: "sub_2"}}, []string{}},
	} {
		if got := list(t, s, c.o); !slices.Equal(got, c.want) {
			t.Errorf("%s: %q, want %q", name, got, c.want)
		}
	}

	// Pages walk newest first; a cursor belongs to its scope and filters.
	var walked []string
	o := feedback.ListOptions{Subject: subscription, Limit: 1}
	for {
		page, err := s.List(t.Context(), o)
		check(t, err)
		for _, a := range page.Answers {
			walked = append(walked, a.Text)
		}
		if page.NextCursor == "" {
			break
		}
		o.Cursor = page.NextCursor
		if _, err := s.List(t.Context(), feedback.ListOptions{Cursor: o.Cursor, Limit: 1}); !errors.Is(err, feedback.ErrInvalid) {
			t.Fatalf("a cursor crossed filters: %v", err)
		}
		if _, err := store(t, pool, schema, "tenant-b").List(t.Context(), o); !errors.Is(err, feedback.ErrInvalid) {
			t.Fatalf("a cursor crossed scopes: %v", err)
		}
	}
	if !slices.Equal(walked, []string{"Found another site.", "I read less now.", "Too expensive."}) {
		t.Fatalf("paged %q", walked)
	}
}

func TestRecordRefusesInvalidAnswers(t *testing.T) {
	pool, schema := database(t)
	s := store(t, pool, schema, "tenant-a")
	for name, change := range map[string]func(*feedback.Input){
		"blank text":      func(in *feedback.Input) { in.Text = " \n\t" },
		"long text":       func(in *feedback.Input) { in.Text = strings.Repeat("é", feedback.MaxTextLength+1) },
		"NUL in text":     func(in *feedback.Input) { in.Text = "a\x00b" },
		"invalid UTF-8":   func(in *feedback.Input) { in.Text = "a\xffb" },
		"not a UUID":      func(in *feedback.Input) { in.CustomerID = "customer-42" },
		"bad answer ID":   func(in *feedback.Input) { in.ID = "answer-1" },
		"prompt":          func(in *feedback.Input) { in.Prompt = "Cancellation" },
		"no prompt":       func(in *feedback.Input) { in.Prompt = "" },
		"producer":        func(in *feedback.Input) { in.Producer = "" },
		"partial subject": func(in *feedback.Input) { in.Subject = &feedback.Subject{System: "openrails", ID: "sub_1"} },
		"subject system": func(in *feedback.Input) {
			in.Subject = &feedback.Subject{System: "Open Rails", Type: "subscription", ID: "sub_1"}
		},
		"long subject ID": func(in *feedback.Input) {
			in.Subject = &feedback.Subject{System: "openrails", Type: "subscription", ID: strings.Repeat("x", 513)}
		},
	} {
		in := answer(alice, "Too expensive.", time.Time{})
		change(&in)
		if _, err := s.Record(t.Context(), in); !errors.Is(err, feedback.ErrInvalid) {
			t.Errorf("%s: %v", name, err)
		}
	}
	// The longest answer fits, counted in characters.
	record(t, s, answer(alice, strings.Repeat("é", feedback.MaxTextLength), time.Time{}))
	if got := list(t, s, feedback.ListOptions{}); len(got) != 1 {
		t.Fatalf("listed %d answers", len(got))
	}
	for name, o := range map[string]feedback.ListOptions{
		"limit":    {Limit: 101},
		"customer": {CustomerID: "nobody"},
		"prompt":   {Prompt: "Bad Prompt"},
		"range":    {Since: time.Now(), Before: time.Now().Add(-time.Hour)},
		"cursor":   {Cursor: "garbage"},
	} {
		if _, err := s.List(t.Context(), o); !errors.Is(err, feedback.ErrInvalid) {
			t.Errorf("list %s: %v", name, err)
		}
	}
}

// An import that reruns with stable IDs records each answer once, and a
// replay never revives erased text.
func TestImportIDsAreIdempotent(t *testing.T) {
	pool, schema := database(t)
	s := store(t, pool, schema, "tenant-a")
	const id = "0193a6f2-0000-5000-8000-000000000001"
	in := answer(alice, "Imported reason.", time.Date(2025, 6, 1, 0, 0, 0, 0, time.UTC))
	in.ID, in.Producer = strings.ToUpper(id), "legacy-import"
	first := record(t, s, in)
	replay := record(t, s, in)
	if first.ID != id || !reflect.DeepEqual(replay, first) {
		t.Fatalf("first %+v, replay %+v", first, replay)
	}
	tx, err := pool.Begin(t.Context())
	check(t, err)
	again, err := s.RecordTx(t.Context(), tx, in)
	check(t, err)
	check(t, tx.Commit(t.Context()))
	if !reflect.DeepEqual(again, first) {
		t.Fatalf("replay in a transaction: %+v", again)
	}
	for name, change := range map[string]func(*feedback.Input){
		"another customer": func(in *feedback.Input) { in.CustomerID = bob },
		"another producer": func(in *feedback.Input) { in.Producer = "other-import" },
	} {
		other := in
		change(&other)
		if _, err := s.Record(t.Context(), other); !errors.Is(err, feedback.ErrConflict) {
			t.Errorf("%s reused the ID: %v", name, err)
		}
	}
	// The same ID is a separate answer in another scope.
	record(t, store(t, pool, schema, "tenant-b"), in)

	tx, err = pool.Begin(t.Context())
	check(t, err)
	check(t, s.EraseCustomerTx(t.Context(), tx, alice))
	check(t, tx.Commit(t.Context()))
	if after := record(t, s, in); after.Text != "" || after.ErasedAt == nil {
		t.Fatalf("a replay after erasure: %+v", after)
	}
	if got := list(t, s, feedback.ListOptions{}); !slices.Equal(got, []string{""}) {
		t.Fatalf("listed %q", got)
	}
}

// Erasure blanks one customer's words in one scope and stamps when; the rows
// stay, and every other answer is untouched.
func TestEraseCustomerBlanksText(t *testing.T) {
	pool, schema := database(t)
	a, b := store(t, pool, schema, "tenant-a"), store(t, pool, schema, "tenant-b")
	day := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	record(t, a, answer(alice, "First reason.", day))
	record(t, a, answer(alice, "Second reason.", day.Add(time.Hour)))
	record(t, a, answer(bob, "Bob's reason.", day))
	record(t, b, answer(alice, "Tenant b reason.", day))

	erase := func() {
		t.Helper()
		check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error { return a.EraseCustomerTx(t.Context(), tx, strings.ToUpper(alice)) }))
	}
	erase()
	page, err := a.List(t.Context(), feedback.ListOptions{CustomerID: alice})
	check(t, err)
	if len(page.Answers) != 2 {
		t.Fatalf("erasure removed rows: %+v", page.Answers)
	}
	erasedAt := *page.Answers[0].ErasedAt
	for _, x := range page.Answers {
		if x.Text != "" || x.ErasedAt == nil || *x.Subject != *subscription || x.Prompt != "cancellation" {
			t.Fatalf("erased answer %+v", x)
		}
	}
	if got := list(t, a, feedback.ListOptions{CustomerID: bob}); !slices.Equal(got, []string{"Bob's reason."}) {
		t.Fatalf("bob's answers: %q", got)
	}
	if got := list(t, b, feedback.ListOptions{CustomerID: alice}); !slices.Equal(got, []string{"Tenant b reason."}) {
		t.Fatalf("another tenant's answers: %q", got)
	}
	// Erasing again keeps the first instant.
	erase()
	page, err = a.List(t.Context(), feedback.ListOptions{CustomerID: alice})
	check(t, err)
	if !page.Answers[1].ErasedAt.Equal(erasedAt) {
		t.Fatalf("a second erasure moved erased_at: %v, was %v", page.Answers[1].ErasedAt, erasedAt)
	}
	if err := a.EraseCustomerTx(t.Context(), nil, alice); !errors.Is(err, feedback.ErrInvalid) {
		t.Fatalf("erasure without a transaction: %v", err)
	}
}

// The table refuses what Validate refuses, for writers that bypass the store.
func TestTableChecks(t *testing.T) {
	pool, schema := database(t)
	table := pgx.Identifier{schema, "feedback"}.Sanitize()
	insert := `INSERT INTO ` + table + ` (scope,customer_id,prompt,subject_system,subject_type,subject_id,text,producer,erased_at) VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)`
	ok := []any{"tenant-a", alice, "cancellation", "openrails", "subscription", "sub_1", "Too expensive.", "customer", nil}
	_, err := pool.Exec(t.Context(), insert, ok...)
	check(t, err)
	for name, change := range map[string]func([]any){
		"empty text":      func(v []any) { v[6] = "" },
		"erased, kept":    func(v []any) { v[8] = time.Now() },
		"long text":       func(v []any) { v[6] = strings.Repeat("x", feedback.MaxTextLength+1) },
		"prompt":          func(v []any) { v[2] = "Cancellation" },
		"producer":        func(v []any) { v[7] = "" },
		"partial subject": func(v []any) { v[5] = nil },
		"empty scope":     func(v []any) { v[0] = "" },
	} {
		row := slices.Clone(ok)
		change(row)
		if _, err := pool.Exec(t.Context(), insert, row...); err == nil {
			t.Errorf("%s: accepted", name)
		}
	}
}
