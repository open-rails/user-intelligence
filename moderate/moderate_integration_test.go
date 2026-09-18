package moderate_test

import (
	"context"
	"errors"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/internal/pgtest"
	"github.com/open-rails/user-intelligence/moderate"
	"github.com/open-rails/user-intelligence/provider"
	"github.com/open-rails/user-intelligence/provider/providertest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

const (
	tenant    = "doujins"
	chatModel = "test-chat"
)

type verdictReply struct {
	Decision   string  `json:"decision"`
	Reason     string  `json:"reason"`
	Confidence float64 `json:"confidence"`
	Theme      string  `json:"theme,omitempty"`
}

type fixture struct {
	m      *moderate.Moderator
	pool   *pgxpool.Pool
	schema string
	server *providertest.Server
}

// judge decides from the text alone, the way the real model is asked to.
func defaultJudge(c providertest.ChatCall) providertest.Reply {
	text := c.User()
	switch {
	case strings.Contains(text, "buy cheap"):
		return providertest.JSONCompletion(chatModel, verdictReply{Decision: "reject", Reason: "advertising", Confidence: 0.98})
	case strings.Contains(text, "barely spam"):
		return providertest.JSONCompletion(chatModel, verdictReply{Decision: "reject", Reason: "maybe advertising", Confidence: 0.55})
	case strings.Contains(text, "hmm"):
		return providertest.JSONCompletion(chatModel, verdictReply{Decision: "review", Reason: "cannot tell", Confidence: 0.4})
	case strings.Contains(text, "broken video"):
		return providertest.JSONCompletion(chatModel, verdictReply{Decision: "review", Reason: "the video does not play", Confidence: 0.9, Theme: "Broken Video!"})
	case strings.Contains(text, "missing pages"):
		return providertest.JSONCompletion(chatModel, verdictReply{Decision: "review", Reason: "pages are missing", Confidence: 0.9, Theme: "missing-pages"})
	default:
		return providertest.JSONCompletion(chatModel, verdictReply{Decision: "approve", Confidence: 0.95})
	}
}

func newFixture(t *testing.T, chat func(providertest.ChatCall) providertest.Reply, applier moderate.ProposalApplier) *fixture {
	t.Helper()
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	if chat == nil {
		chat = defaultJudge
	}
	server := providertest.Start(t, providertest.Options{APIKey: "k", Chat: chat})
	client, err := provider.New(provider.Config{BaseURL: server.BaseURL, APIKey: "k", MaxAttempts: 1, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	m, err := moderate.New(moderate.Config{
		Pool: pool, Schema: schema, Tenant: tenant, Provider: client, Model: chatModel, Applier: applier,
	})
	if err != nil {
		t.Fatal(err)
	}
	return &fixture{m: m, pool: pool, schema: schema, server: server}
}

func comment(actor, text string) moderate.Input {
	return moderate.Input{
		Namespace: moderate.NamespaceComments, SubjectType: "gallery", SubjectID: "42",
		Actor: actor, Text: text,
	}
}

func (f *fixture) state(t *testing.T, id string) (state, reason string) {
	t.Helper()
	if err := f.pool.QueryRow(context.Background(),
		`SELECT state, reason FROM `+f.schema+`.moderation_submissions WHERE id = $1`, id).
		Scan(&state, &reason); err != nil {
		t.Fatal(err)
	}
	return state, reason
}

func TestScreenApprovesHoldsAndRejects(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)

	ok, err := f.m.Screen(ctx, comment("u1", "great chapter, thanks"))
	if err != nil {
		t.Fatal(err)
	}
	if ok.Decision != moderate.DecisionApprove {
		t.Fatalf("verdict %+v", ok)
	}
	if state, _ := f.state(t, ok.SubmissionID); state != "approved" {
		t.Fatalf("state %q", state)
	}

	bad, err := f.m.Screen(ctx, comment("u2", "buy cheap watches at example.com"))
	if err != nil {
		t.Fatal(err)
	}
	if bad.Decision != moderate.DecisionReject {
		t.Fatalf("verdict %+v", bad)
	}
	// The owner's rule: an auto-reject always carries a reason the user reads.
	if bad.Reason == "" {
		t.Fatal("a reject reached the author without a reason")
	}
	if bad.PromptVersion == "" || bad.Model == "" {
		t.Fatalf("verdict has no provenance: %+v", bad)
	}

	unsure, err := f.m.Screen(ctx, comment("u3", "hmm, not sure about this"))
	if err != nil {
		t.Fatal(err)
	}
	if unsure.Decision != moderate.DecisionReview || unsure.Reason == "" {
		t.Fatalf("verdict %+v", unsure)
	}
}

// Auto-reject is rare: a low-confidence reject is a review, not a refusal.
func TestLowConfidenceRejectBecomesReview(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)
	v, err := f.m.Screen(ctx, comment("u1", "barely spam maybe"))
	if err != nil {
		t.Fatal(err)
	}
	if v.Decision != moderate.DecisionReview {
		t.Fatalf("a 0.55-confidence reject was enforced: %+v", v)
	}
	if v.Reason == "" {
		t.Fatal("review reached the author without a reason")
	}
}

// A provider outage holds the text; it never publishes unscreened and never
// fails the write.
func TestProviderFailureHoldsForReview(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, func(providertest.ChatCall) providertest.Reply {
		return providertest.Reply{Status: 503, Body: []byte(`{"error":{"message":"down","type":"server_error"}}`)}
	}, nil)
	v, err := f.m.Screen(ctx, comment("u1", "anything"))
	if err != nil {
		t.Fatal(err)
	}
	if v.Decision != moderate.DecisionReview {
		t.Fatalf("verdict %+v", v)
	}
	if state, reason := f.state(t, v.SubmissionID); state != "held" || reason == "" {
		t.Fatalf("state %q reason %q", state, reason)
	}
}

// A human decision is a verdict row beside the automatic one, and the
// disagreement is what the next few-shot set teaches.
func TestHumanDecisionJoinsTheLedgerAndTheFewShotSet(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)
	held, err := f.m.Screen(ctx, comment("u1", "hmm, not sure about this"))
	if err != nil {
		t.Fatal(err)
	}
	page, err := f.m.Queue(ctx, moderate.QueueQuery{Namespace: moderate.NamespaceComments})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].ID != held.SubmissionID {
		t.Fatalf("queue %+v", page.Items)
	}
	if page.Items[0].PromptVersion == "" {
		t.Fatalf("the reviewer cannot see which prompt decided: %+v", page.Items[0])
	}
	if _, err := f.m.Resolve(ctx, held.SubmissionID, moderate.Resolution{
		Decision: moderate.DecisionApprove, Reviewer: "operator-7",
	}); err != nil {
		t.Fatal(err)
	}
	if state, _ := f.state(t, held.SubmissionID); state != "approved" {
		t.Fatalf("state %q", state)
	}
	ledger, err := f.m.Verdicts(ctx, held.SubmissionID)
	if err != nil {
		t.Fatal(err)
	}
	if len(ledger) != 2 || ledger[0].Decision != moderate.DecisionReview || ledger[1].Decision != moderate.DecisionApprove {
		t.Fatalf("ledger %+v", ledger)
	}
	examples, err := f.m.FewShot(ctx, moderate.NamespaceComments, 5)
	if err != nil {
		t.Fatal(err)
	}
	if len(examples) != 1 || !examples[0].Disagreed || examples[0].Decision != moderate.DecisionApprove {
		t.Fatalf("few-shot %+v", examples)
	}
	// A resolved submission is out of the queue and cannot be resolved twice.
	if page, err := f.m.Queue(ctx, moderate.QueueQuery{}); err != nil || len(page.Items) != 0 {
		t.Fatalf("queue %+v %v", page.Items, err)
	}
	if _, err := f.m.Resolve(ctx, held.SubmissionID, moderate.Resolution{
		Decision: moderate.DecisionReject, Reviewer: "operator-7", Reason: "changed my mind",
	}); !errors.Is(err, moderate.ErrNotFound) {
		t.Fatalf("second resolve: %v", err)
	}
}

func TestRejectNeedsAReason(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)
	held, err := f.m.Screen(ctx, comment("u1", "hmm"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.m.Resolve(ctx, held.SubmissionID, moderate.Resolution{
		Decision: moderate.DecisionReject, Reviewer: "operator-7",
	}); err == nil {
		t.Fatal("a reject without a reason was accepted")
	}
}

// hostDescriptions is a real host applier: the compare-and-set lives in the
// host's own transaction, which is the only place it can be atomic.
type hostDescriptions struct {
	pool   *pgxpool.Pool
	schema string
}

func (h *hostDescriptions) Apply(ctx context.Context, p moderate.AppliedProposal) (int64, error) {
	var revision int64
	err := h.pool.QueryRow(ctx, `
		UPDATE `+h.schema+`.host_descriptions SET text = $3, revision = revision + 1
		WHERE subject_id = $1 AND revision = $2 RETURNING revision`,
		p.SubjectID, p.BaseRevision, p.Text).Scan(&revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return 0, moderate.ErrStaleRevision
	}
	return revision, err
}

func (h *hostDescriptions) read(t *testing.T, id string) (string, int64) {
	t.Helper()
	var text string
	var revision int64
	if err := h.pool.QueryRow(context.Background(),
		`SELECT text, revision FROM `+h.schema+`.host_descriptions WHERE subject_id = $1`, id).
		Scan(&text, &revision); err != nil {
		t.Fatal(err)
	}
	return text, revision
}

// An approved edit applies only while the revision it was written against is
// still current; otherwise it is recorded stale and never overwrites the newer
// text.
func TestProposalAppliesOnlyAgainstTheCurrentRevision(t *testing.T) {
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	if _, err := pool.Exec(ctx, `CREATE TABLE `+schema+`.host_descriptions (
		subject_id text PRIMARY KEY, revision bigint NOT NULL, text text NOT NULL)`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `INSERT INTO `+schema+`.host_descriptions VALUES ('42', 1, 'A short doujin.')`); err != nil {
		t.Fatal(err)
	}
	host := &hostDescriptions{pool: pool, schema: schema}
	server := providertest.Start(t, providertest.Options{APIKey: "k", Chat: defaultJudge})
	client, err := provider.New(provider.Config{BaseURL: server.BaseURL, APIKey: "k", MaxAttempts: 1})
	if err != nil {
		t.Fatal(err)
	}
	m, err := moderate.New(moderate.Config{
		Pool: pool, Schema: schema, Tenant: tenant, Provider: client, Model: chatModel, Applier: host,
	})
	if err != nil {
		t.Fatal(err)
	}

	// Two editors write against revision 1.
	first := moderate.ProposalInput{SubjectType: "gallery", SubjectID: "42", Actor: "u1",
		BaseRevision: 1, BaseText: "A short doujin.", ProposedText: "A short doujin by Kobayashi."}
	second := moderate.ProposalInput{SubjectType: "gallery", SubjectID: "42", Actor: "u2",
		BaseRevision: 1, BaseText: "A short doujin.", ProposedText: "A short doujin, colored."}

	vFirst, pFirst, err := m.Propose(ctx, first)
	if err != nil {
		t.Fatal(err)
	}
	vSecond, pSecond, err := m.Propose(ctx, second)
	if err != nil {
		t.Fatal(err)
	}
	// Descriptions never auto-apply: both wait for a human.
	if vFirst.Decision != moderate.DecisionReview || vSecond.Decision != moderate.DecisionReview {
		t.Fatalf("descriptions auto-decided: %+v %+v", vFirst, vSecond)
	}
	if len(pFirst.Diff()) == 0 {
		t.Fatal("proposal carries no diff for the reviewer")
	}

	if _, err := m.Resolve(ctx, pFirst.SubmissionID, moderate.Resolution{
		Decision: moderate.DecisionApprove, Reviewer: "operator-7",
	}); err != nil {
		t.Fatal(err)
	}
	if text, revision := host.read(t, "42"); text != first.ProposedText || revision != 2 {
		t.Fatalf("first edit not applied: %q @%d", text, revision)
	}

	// The second edit was written against revision 1, which is gone.
	if _, err := m.Resolve(ctx, pSecond.SubmissionID, moderate.Resolution{
		Decision: moderate.DecisionApprove, Reviewer: "operator-7",
	}); err != nil {
		t.Fatal(err)
	}
	if text, revision := host.read(t, "42"); text != first.ProposedText || revision != 2 {
		t.Fatalf("a stale edit overwrote current text: %q @%d", text, revision)
	}
	stale, err := m.Proposals(ctx, "stale", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(stale) != 1 || stale[0].ID != pSecond.ID {
		t.Fatalf("stale proposals %+v", stale)
	}
	if pending, err := m.Proposals(ctx, "pending", 10); err != nil || len(pending) != 0 {
		t.Fatalf("pending %+v %v", pending, err)
	}
}

// Reports are never rejected, and the same problem is one issue however many
// people report it.
func TestReportsCollapseIntoOneIssue(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)
	report := func(actor, text string) (moderate.Verdict, moderate.Issue) {
		t.Helper()
		v, issue, err := f.m.Report(ctx, moderate.ReportInput{
			SubjectType: "gallery", SubjectID: "42", Actor: actor, Text: text,
		})
		if err != nil {
			t.Fatal(err)
		}
		if v.Decision == moderate.DecisionReject {
			t.Fatalf("a report was rejected: %+v", v)
		}
		return v, issue
	}
	_, one := report("u1", "the broken video never loads")
	_, two := report("u2", "broken video again for me")
	if one.ID != two.ID {
		t.Fatalf("two issues for one problem: %s %s", one.ID, two.ID)
	}
	if two.ReportCount != 2 {
		t.Fatalf("report count %d", two.ReportCount)
	}
	if two.Theme != "broken-video" {
		t.Fatalf("theme %q was not normalized", two.Theme)
	}
	_, other := report("u3", "missing pages in chapter 3")
	if other.ID == one.ID {
		t.Fatalf("a different problem joined the same issue")
	}
	issues, err := f.m.Issues(ctx, "open", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(issues) != 2 {
		t.Fatalf("issues %+v", issues)
	}
	if err := f.m.CloseIssue(ctx, one.ID, "operator-7"); err != nil {
		t.Fatal(err)
	}
	if issues, err := f.m.Issues(ctx, "open", 10); err != nil || len(issues) != 1 {
		t.Fatalf("open after close %+v %v", issues, err)
	}
}

// Erasure leaves nothing of a subject, and an erased reporter stops inflating
// the operator's queue.
func TestErasureRemovesEverythingAboutASubject(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)
	if _, err := f.m.Screen(ctx, comment("u1", "great chapter")); err != nil {
		t.Fatal(err)
	}
	held, err := f.m.Screen(ctx, comment("u1", "hmm"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.m.Resolve(ctx, held.SubmissionID, moderate.Resolution{
		Decision: moderate.DecisionApprove, Reviewer: "operator-7",
	}); err != nil {
		t.Fatal(err)
	}
	if _, _, err := f.m.Report(ctx, moderate.ReportInput{
		SubjectType: "gallery", SubjectID: "42", Actor: "u1", Text: "the broken video never loads",
	}); err != nil {
		t.Fatal(err)
	}
	_, issue, err := f.m.Report(ctx, moderate.ReportInput{
		SubjectType: "gallery", SubjectID: "42", Actor: "u2", Text: "broken video for me too",
	})
	if err != nil {
		t.Fatal(err)
	}
	if issue.ReportCount != 2 {
		t.Fatalf("report count %d", issue.ReportCount)
	}
	if _, err := f.m.Screen(ctx, comment("u2", "great chapter")); err != nil {
		t.Fatal(err)
	}

	deleted, err := f.m.EraseSubjects(ctx, tenant, []string{"u1"})
	if err != nil {
		t.Fatal(err)
	}
	if deleted != 3 {
		t.Fatalf("deleted %d submissions", deleted)
	}
	if n, err := f.m.Retained(ctx, "u1"); err != nil || n != 0 {
		t.Fatalf("retained %d %v", n, err)
	}
	var verdicts int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM `+f.schema+`.moderation_verdicts v
		LEFT JOIN `+f.schema+`.moderation_submissions s ON s.id = v.submission_id
		WHERE s.id IS NULL`).Scan(&verdicts); err != nil {
		t.Fatal(err)
	}
	if verdicts != 0 {
		t.Fatalf("%d orphaned verdicts survived erasure", verdicts)
	}
	issues, err := f.m.Issues(ctx, "open", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(issues) != 1 || issues[0].ReportCount != 1 {
		t.Fatalf("issue count not recomputed: %+v", issues)
	}
	// Another subject is untouched.
	if n, err := f.m.Retained(ctx, "u2"); err != nil || n != 2 {
		t.Fatalf("other subject retained %d %v", n, err)
	}
}

func TestErasureRefusesAnotherTenant(t *testing.T) {
	f := newFixture(t, nil, nil)
	if _, err := f.m.EraseSubjects(context.Background(), "hentai0", []string{"u1"}); err == nil {
		t.Fatal("erased across tenants")
	}
}

// The provider is handed the text and an opaque id, never a name or a history.
func TestProviderSeesOnlyTextAndAnOpaqueSubject(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil, nil)
	if _, err := f.m.Screen(ctx, comment("6f1c2a8e-uuid", "great chapter")); err != nil {
		t.Fatal(err)
	}
	calls := f.server.Chats()
	if len(calls) != 1 {
		t.Fatalf("calls %d", len(calls))
	}
	sent := calls[0].User()
	if !strings.Contains(sent, "great chapter") {
		t.Fatalf("the text never reached the model: %q", sent)
	}
	if !strings.Contains(sent, "6f1c2a8e-uuid") {
		t.Fatalf("the opaque subject is expected in the prompt: %q", sent)
	}
	for _, leak := range []string{"@", "password", "email", "ip"} {
		if strings.Contains(strings.ToLower(sent), leak) {
			t.Fatalf("prompt carries %q: %q", leak, sent)
		}
	}
	if calls[0].SchemaName() != "moderation_verdict" {
		t.Fatalf("the call was not schema-constrained: %+v", calls[0])
	}
}
