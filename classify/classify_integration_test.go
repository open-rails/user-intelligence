package classify_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/classify"
	"github.com/open-rails/user-intelligence/internal/pgtest"
	"github.com/open-rails/user-intelligence/provider"
	"github.com/open-rails/user-intelligence/provider/providertest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

const (
	tenant    = "doujins"
	chatModel = "test-chat"
	poll      = "poll-favourite-film-2026"
)

// canonical is what the model is expected to recognise: spellings, casing and
// abbreviations of one title mean the same thing.
var canonical = map[string]string{
	"dune part two":  "Dune: Part Two",
	"dune part 2":    "Dune: Part Two",
	"dune pt. two":   "Dune: Part Two",
	"dune: part two": "Dune: Part Two",
	"oppenheimer":    "Oppenheimer",
	"oppenheimer!":   "Oppenheimer",
}

type groupReply struct {
	GroupID    *string `json:"group_id"`
	Label      string  `json:"label"`
	Confidence float64 `json:"confidence"`
}

// grouper answers the way the prompt asks the model to: reuse an offered group
// whose label means the same thing, otherwise propose a canonical label.
func grouper(c providertest.ChatCall) providertest.Reply {
	message := c.User()
	_, answer, _ := strings.Cut(message, "answer: ")
	answer = strings.TrimSpace(answer)
	label, ok := canonical[strings.ToLower(answer)]
	if !ok {
		label = answer
	}
	for _, line := range strings.Split(message, "\n") {
		line = strings.TrimSpace(strings.TrimPrefix(strings.TrimSpace(line), "- "))
		id, existing, found := strings.Cut(line, ": ")
		if !found || len(id) != 36 {
			continue
		}
		if strings.EqualFold(strings.TrimSpace(existing), label) {
			return providertest.JSONCompletion(chatModel, groupReply{GroupID: &id, Label: existing, Confidence: 0.95})
		}
	}
	return providertest.JSONCompletion(chatModel, groupReply{Label: label, Confidence: 0.9})
}

type fixture struct {
	c      *classify.Classifier
	pool   *pgxpool.Pool
	schema string
	server *providertest.Server
}

func newFixture(t *testing.T, withProvider bool) *fixture {
	t.Helper()
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	cfg := classify.Config{Pool: pool, Schema: schema, Tenant: tenant}
	f := &fixture{pool: pool, schema: schema}
	if withProvider {
		f.server = providertest.Start(t, providertest.Options{APIKey: "k", Chat: grouper})
		client, err := provider.New(provider.Config{BaseURL: f.server.BaseURL, APIKey: "k", MaxAttempts: 1, Timeout: 10 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		cfg.Provider, cfg.Model = client, chatModel
	}
	c, err := classify.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	f.c = c
	return f
}

func item(id, text string, revision int64) classify.Item {
	return classify.Item{
		Namespace: poll, ItemID: id, SubjectID: "subject-" + id, Text: text, Revision: revision,
		Question: "What was your favourite film this year?",
	}
}

// The acceptance fixture: variants of one title converge to one group.
func TestVariantsOfOneAnswerConverge(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	answers := []struct{ id, text string }{
		{"a1", "Dune Part Two"},
		{"a2", "dune part 2"},
		{"a3", "DUNE: PART TWO"}, // identical once folded: grouped without a model call
		{"a4", "Oppenheimer"},
		{"a5", "oppenheimer!"}, // likewise
	}
	assigned := map[string]string{}
	for _, in := range answers {
		got, err := f.c.Classify(ctx, item(in.id, in.text, 1))
		if err != nil {
			t.Fatal(err)
		}
		assigned[in.id] = got.GroupID
		// Anything the model decided records which model and which prompt.
		if in.id == "a2" || in.id == "a4" {
			if got.Model == "" || got.PromptVersion == "" {
				t.Fatalf("%s has no provenance: %+v", in.id, got)
			}
		}
	}
	if assigned["a1"] != assigned["a2"] || assigned["a1"] != assigned["a3"] {
		t.Fatalf("Dune variants split: %+v", assigned)
	}
	if assigned["a4"] != assigned["a5"] {
		t.Fatalf("Oppenheimer variants split: %+v", assigned)
	}
	if assigned["a1"] == assigned["a4"] {
		t.Fatalf("different films merged: %+v", assigned)
	}
	groups, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 2 || groups[0].Count != 3 || groups[1].Count != 2 {
		t.Fatalf("groups %+v", groups)
	}
	if groups[0].Label != "Dune: Part Two" {
		t.Fatalf("label %q", groups[0].Label)
	}
}

// An answer identical to one already grouped costs nothing.
func TestIdenticalAnswerSkipsTheProvider(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	first, err := f.c.Classify(ctx, item("a1", "Dune Part Two", 1))
	if err != nil {
		t.Fatal(err)
	}
	before := len(f.server.Chats())
	second, err := f.c.Classify(ctx, item("a2", "dune  part   two!", 1))
	if err != nil {
		t.Fatal(err)
	}
	if second.GroupID != first.GroupID {
		t.Fatalf("identical answers split: %s %s", first.GroupID, second.GroupID)
	}
	if after := len(f.server.Chats()); after != before {
		t.Fatalf("provider called for an identical answer: %d -> %d", before, after)
	}
}

// Classify is called on every store and every retry; it must be idempotent by
// revision and must never let an older revision win.
func TestIdempotentByRevision(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	first, err := f.c.Classify(ctx, item("a1", "Dune Part Two", 2))
	if err != nil {
		t.Fatal(err)
	}
	calls := len(f.server.Chats())
	again, err := f.c.Classify(ctx, item("a1", "Dune Part Two", 2))
	if err != nil {
		t.Fatal(err)
	}
	if again.GroupID != first.GroupID || len(f.server.Chats()) != calls {
		t.Fatalf("retry reclassified: %+v vs %+v", again, first)
	}
	// An older revision is ignored, not applied.
	stale, err := f.c.Classify(ctx, item("a1", "Oppenheimer", 1))
	if err != nil {
		t.Fatal(err)
	}
	if stale.GroupID != first.GroupID {
		t.Fatalf("an older revision overwrote the assignment: %+v", stale)
	}
	// A newer revision does move the answer.
	edited, err := f.c.Classify(ctx, item("a1", "Oppenheimer", 3))
	if err != nil {
		t.Fatal(err)
	}
	if edited.GroupID == first.GroupID {
		t.Fatalf("an edit did not move the answer: %+v", edited)
	}
	groups, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || groups[0].Label != "Oppenheimer" || groups[0].Count != 1 {
		t.Fatalf("groups %+v", groups)
	}
}

// Re-clustering writes a new version; the answers and the old assignments are
// untouched.
func TestReclusterNeverEditsItems(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	answers := []classify.Item{
		item("a1", "Dune Part Two", 1),
		item("a2", "dune pt. two", 1),
		item("a3", "Oppenheimer", 1),
	}
	for _, in := range answers {
		if _, err := f.c.Classify(ctx, in); err != nil {
			t.Fatal(err)
		}
	}
	before, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	report, err := f.c.Recluster(ctx, poll, answers)
	if err != nil {
		t.Fatal(err)
	}
	if report.Version != 2 || report.Items != 3 {
		t.Fatalf("report %+v", report)
	}
	after, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	if len(after) != len(before) {
		t.Fatalf("grouping changed shape: %+v -> %+v", before, after)
	}
	for n := range after {
		if after[n].ID == before[n].ID {
			t.Fatalf("re-clustering reused a group row instead of writing a new version: %+v", after[n])
		}
		if after[n].Count != before[n].Count || after[n].Label != before[n].Label {
			t.Fatalf("counts moved: %+v -> %+v", before, after)
		}
	}
	// The previous version's rows are still there, unedited.
	var old int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM `+f.schema+`.classify_assignments
		WHERE tenant_id=$1 AND namespace=$2 AND version=1`, tenant, poll).Scan(&old); err != nil {
		t.Fatal(err)
	}
	if old != 3 {
		t.Fatalf("old assignments %d", old)
	}
}

func TestAdminMergeFoldsTwoGroups(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	a, err := f.c.Classify(ctx, item("a1", "Dune Part Two", 1))
	if err != nil {
		t.Fatal(err)
	}
	b, err := f.c.Classify(ctx, item("a2", "Oppenheimer", 1))
	if err != nil {
		t.Fatal(err)
	}
	if err := f.c.Merge(ctx, poll, a.GroupID, b.GroupID); err != nil {
		t.Fatal(err)
	}
	groups, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || groups[0].ID != a.GroupID || groups[0].Count != 2 {
		t.Fatalf("groups %+v", groups)
	}
}

// Without a provider the module still works: identical answers group, and a
// free-text poll is readable.
func TestWithoutAProviderIdenticalAnswersStillGroup(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, false)
	for id, text := range map[string]string{"a1": "Dune: Part Two", "a2": "dune part two", "a3": "Oppenheimer"} {
		if _, err := f.c.Classify(ctx, item(id, text, 1)); err != nil {
			t.Fatal(err)
		}
	}
	groups, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 2 || groups[0].Count != 2 {
		t.Fatalf("groups %+v", groups)
	}
}

func TestErasureRemovesASubjectsAssignments(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	if _, err := f.c.Classify(ctx, item("a1", "Dune Part Two", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := f.c.Classify(ctx, item("a2", "Oppenheimer", 1)); err != nil {
		t.Fatal(err)
	}
	deleted, err := f.c.EraseSubjects(ctx, tenant, []string{"subject-a1"})
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 1 {
		t.Fatalf("deleted %d", deleted)
	}
	if n, err := f.c.Retained(ctx, "subject-a1"); err != nil || n != 0 {
		t.Fatalf("retained %d %v", n, err)
	}
	groups, err := f.c.Groups(ctx, poll)
	if err != nil {
		t.Fatal(err)
	}
	if len(groups) != 1 || groups[0].Label != "Oppenheimer" {
		t.Fatalf("groups %+v", groups)
	}
}

// The text is ContentKit's; only a digest of it is kept here.
func TestAnswerTextIsNotStoredTwice(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, true)
	if _, err := f.c.Classify(ctx, item("a1", "Dune Part Two", 1)); err != nil {
		t.Fatal(err)
	}
	var n int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM `+f.schema+`.classify_assignments
		WHERE tenant_id=$1 AND text_digest = ''`, tenant).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 0 {
		t.Fatalf("%d assignments without a digest", n)
	}
	rows, err := f.pool.Query(ctx, `SELECT column_name FROM information_schema.columns
		WHERE table_schema = $1 AND table_name = 'classify_assignments'`, f.schema)
	if err != nil {
		t.Fatal(err)
	}
	defer rows.Close()
	for rows.Next() {
		var name string
		if err := rows.Scan(&name); err != nil {
			t.Fatal(err)
		}
		if name == "text" || name == "answer" {
			t.Fatalf("assignments store the answer text in %q", name)
		}
	}
}
