package intelligence_test

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/contentkit/content"
	"github.com/open-rails/contentkit/contentref"
	"github.com/open-rails/contentkit/search"

	intelligence "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/embed"
	"github.com/open-rails/user-intelligence/internal/pgtest"
	"github.com/open-rails/user-intelligence/moderate"
	"github.com/open-rails/user-intelligence/provider"
	"github.com/open-rails/user-intelligence/provider/providertest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

const tenant = "doujins"

type actorKey struct{}

// The three mandatory ContentKit ports, as a host implements them.
type hostPorts struct{}

func (hostPorts) Actor(ctx context.Context) (content.Actor, bool) {
	a, ok := ctx.Value(actorKey{}).(content.Actor)
	return a, ok
}

func (hostPorts) Can(context.Context, content.Actor, string) (bool, error) { return true, nil }

func (hostPorts) Resolve(_ context.Context, ref contentref.ContentRef, _ content.Actor) (content.Resolution, error) {
	return content.Resolution{Ref: ref, Visible: true, Accessible: true}, nil
}

func (hostPorts) Operator(ctx context.Context) (string, bool) {
	a, ok := ctx.Value(actorKey{}).(content.Actor)
	return a.ID, ok
}

type verdictReply struct {
	Decision   string  `json:"decision"`
	Reason     string  `json:"reason"`
	Confidence float64 `json:"confidence"`
	Theme      string  `json:"theme,omitempty"`
}

type groupReply struct {
	GroupID    *string `json:"group_id"`
	Label      string  `json:"label"`
	Confidence float64 `json:"confidence"`
}

// chat answers both schemas the layer uses, from the text alone.
func chat(c providertest.ChatCall) providertest.Reply {
	message := c.User()
	if c.SchemaName() == "answer_group" {
		_, answer, _ := strings.Cut(message, "answer: ")
		answer = strings.TrimSpace(answer)
		label := answer
		if strings.Contains(strings.ToLower(answer), "dune") {
			label = "Dune: Part Two"
		}
		for _, line := range strings.Split(message, "\n") {
			id, existing, found := strings.Cut(strings.TrimPrefix(strings.TrimSpace(line), "- "), ": ")
			if found && len(id) == 36 && strings.EqualFold(existing, label) {
				return providertest.JSONCompletion("test-chat", groupReply{GroupID: &id, Label: existing, Confidence: 0.95})
			}
		}
		return providertest.JSONCompletion("test-chat", groupReply{Label: label, Confidence: 0.9})
	}
	switch {
	case strings.Contains(message, "buy cheap"):
		return providertest.JSONCompletion("test-chat", verdictReply{Decision: "reject", Reason: "advertising", Confidence: 0.99})
	case strings.Contains(message, "not sure"):
		return providertest.JSONCompletion("test-chat", verdictReply{Decision: "review", Reason: "cannot tell", Confidence: 0.3})
	default:
		return providertest.JSONCompletion("test-chat", verdictReply{Decision: "approve", Confidence: 0.95})
	}
}

type stack struct {
	kit    *content.Runtime
	ui     *intelligence.Runtime
	server *httptest.Server
	ops    *httptest.Server
}

// newStack runs the real pinned ContentKit over the real schema with this
// library registered on its ports. Nothing between the request and the
// database is a stand-in.
func newStack(t *testing.T) *stack {
	t.Helper()
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	if err := content.Migrate(ctx, pgtest.DB(t), schema); err != nil {
		t.Fatal(err)
	}
	server := providertest.Start(t, providertest.Options{APIKey: "k", Chat: chat})
	ui, err := intelligence.New(intelligence.Config{
		Pool: pool, Schema: schema, Tenant: tenant,
		Provider:  provider.Config{BaseURL: server.BaseURL, APIKey: "k", MaxAttempts: 1, Timeout: 10 * time.Second},
		ChatModel: "test-chat",
		Moderate:  &intelligence.ModerateConfig{},
		Classify:  &intelligence.ClassifyConfig{},
		Operator:  intelligence.OperatorFunc(hostPorts{}.Operator),
	})
	if err != nil {
		t.Fatal(err)
	}
	kit, err := content.New(ctx, content.Options{
		Pool: pool, Schema: schema, Tenant: tenant,
		Identity: hostPorts{}, Authz: hostPorts{}, Resolver: hostPorts{},
		Moderator:         ui.ContentModerator(),
		Classifier:        ui.AnswerClassifier(),
		PrivateDataEraser: ui.Privacy(),
		ContentKinds:      []string{"gallery"},
		Perms: content.Perms{
			PostWrite: "post.write", PollWrite: "poll.write",
			CommentModerate: "comment.moderate", ModerationReview: "moderation.review",
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	s := &stack{kit: kit, ui: ui}
	s.server = httptest.NewServer(withActor(kit.Handler()))
	s.ops = httptest.NewServer(withActor(ui.Handler()))
	t.Cleanup(s.server.Close)
	t.Cleanup(s.ops.Close)
	return s
}

// withActor is the host's authentication middleware: the actor reaches the
// ports through the request context, exactly as ContentKit expects.
func withActor(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
		if id := req.Header.Get("X-Test-Actor"); id != "" {
			req = req.WithContext(context.WithValue(req.Context(), actorKey{}, content.Actor{ID: id, Kind: "user"}))
		}
		next.ServeHTTP(w, req)
	})
}

func (s *stack) do(t *testing.T, base, method, path string, body any, actor string) (int, map[string]any) {
	t.Helper()
	var payload []byte
	if body != nil {
		var err error
		payload, err = json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
	}
	req, err := http.NewRequest(method, base+path, bytes.NewReader(payload))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Content-Type", "application/json")
	if actor != "" {
		req.Header.Set("X-Test-Actor", actor)
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

// A comment written through ContentKit is screened by this library, and the
// three outcomes land where they should.
func TestCommentsAreScreenedThroughTheContentKitPort(t *testing.T) {
	s := newStack(t)

	status, body := s.do(t, s.server.URL, "POST", "/gallery/42/comments", map[string]string{"body": "great chapter"}, "u1")
	if status != http.StatusCreated {
		t.Fatalf("approved comment: %d %v", status, body)
	}
	// A published comment carries no moderation state at all.
	if body["moderation"] != nil {
		t.Fatalf("moderation %v", body["moderation"])
	}

	status, body = s.do(t, s.server.URL, "POST", "/gallery/42/comments", map[string]string{"body": "buy cheap watches"}, "u2")
	if status != http.StatusUnprocessableEntity {
		t.Fatalf("rejected comment: %d %v", status, body)
	}
	// The owner's rule: the author is told why.
	if reason, _ := body["error"].(string); !strings.Contains(reason, "advertising") {
		t.Fatalf("reject reached the author without its reason: %v", body)
	}

	status, body = s.do(t, s.server.URL, "POST", "/gallery/42/comments", map[string]string{"body": "not sure about this"}, "u3")
	if status != http.StatusAccepted {
		t.Fatalf("held comment: %d %v", status, body)
	}
	if body["moderation"] != content.ModerationHeld {
		t.Fatalf("moderation %v", body["moderation"])
	}
	// ContentKit keeps the provenance this library stamped.
	held, err := s.kit.ListHeld(context.Background(), content.KindComment, "", 10)
	if err != nil {
		t.Fatal(err)
	}
	if len(held.Items) != 1 || held.Items[0].PromptVersion == "" || held.Items[0].Model == "" {
		t.Fatalf("held item lost its provenance: %+v", held.Items)
	}

	// The same decision is in this library's own queue, with its ledger.
	page, err := s.ui.Moderator().Queue(context.Background(), moderate.QueueQuery{})
	if err != nil {
		t.Fatal(err)
	}
	if len(page.Items) != 1 || page.Items[0].Text != "not sure about this" {
		t.Fatalf("review queue %+v", page.Items)
	}
}

// One page, behind the host's admin door: every operator route answers, and
// refuses an unauthenticated caller.
func TestOperatorRoutes(t *testing.T) {
	s := newStack(t)
	if status, _ := s.do(t, s.server.URL, "POST", "/gallery/42/comments",
		map[string]string{"body": "not sure about this"}, "u3"); status != http.StatusAccepted {
		t.Fatalf("held comment: %d", status)
	}
	page, err := s.ui.Moderator().Queue(context.Background(), moderate.QueueQuery{})
	if err != nil || len(page.Items) != 1 {
		t.Fatalf("queue %+v %v", page.Items, err)
	}
	id := page.Items[0].ID

	for _, path := range []string{
		"/review?namespace=comments",
		"/review/" + id + "/verdicts",
		"/review/fewshot?namespace=comments",
		"/proposals",
		"/issues",
	} {
		if status, body := s.do(t, s.ops.URL, "GET", path, nil, "operator-7"); status != http.StatusOK {
			t.Fatalf("GET %s: %d %v", path, status, body)
		}
		// Without an operator identity the route is closed.
		if status, _ := s.do(t, s.ops.URL, "GET", path, nil, ""); status != http.StatusUnauthorized {
			t.Fatalf("GET %s unauthenticated: %d", path, status)
		}
	}
	status, body := s.do(t, s.ops.URL, "POST", "/review/"+id+"/resolve",
		map[string]string{"decision": "reject", "reason": "off topic"}, "operator-7")
	if status != http.StatusOK {
		t.Fatalf("resolve: %d %v", status, body)
	}
	if status, _ := s.do(t, s.ops.URL, "POST", "/review/"+id+"/resolve",
		map[string]string{"decision": "reject", "reason": "again"}, "operator-7"); status != http.StatusNotFound {
		t.Fatalf("second resolve: %d", status)
	}
	// A reject without a reason never reaches an author.
	if status, _ := s.do(t, s.ops.URL, "POST", "/review/"+id+"/resolve",
		map[string]string{"decision": "reject"}, "operator-7"); status != http.StatusBadRequest {
		t.Fatalf("reasonless reject: %d", status)
	}
	if status, _ := s.do(t, s.ops.URL, "POST", "/issues/"+id+"/close", nil, "operator-7"); status != http.StatusNotFound {
		t.Fatalf("closing a non-issue: %d", status)
	}
}

// A free-text poll: ContentKit stores the answers and publishes the counts,
// this library decides which answers mean the same thing.
func TestFreeTextPollAnswersAreGrouped(t *testing.T) {
	s := newStack(t)
	status, poll := s.do(t, s.server.URL, "POST", "/polls", map[string]any{
		"kind": content.PollFreeText, "question": "Favourite film this year?", "language": "en",
	}, "admin")
	if status != http.StatusCreated {
		t.Fatalf("create poll: %d %v", status, poll)
	}
	id, _ := poll["id"].(string)
	if id == "" {
		t.Fatalf("poll %v", poll)
	}
	for actor, text := range map[string]string{
		"u1": "Dune Part Two",
		"u2": "dune part 2",
		"u3": "Oppenheimer",
	} {
		if status, body := s.do(t, s.server.URL, "POST", "/polls/"+id+"/answer",
			map[string]string{"text": text}, actor); status != http.StatusOK {
			t.Fatalf("answer %s: %d %v", actor, status, body)
		}
	}
	status, view := s.do(t, s.server.URL, "GET", "/polls/"+id, nil, "u1")
	if status != http.StatusOK {
		t.Fatalf("read poll: %d %v", status, view)
	}
	groups, _ := view["groups"].([]any)
	if len(groups) != 2 {
		t.Fatalf("ContentKit published %d groups: %v", len(groups), view["groups"])
	}
	counts := map[string]float64{}
	for _, g := range groups {
		row, _ := g.(map[string]any)
		label, _ := row["label"].(string)
		count, _ := row["count"].(float64)
		counts[label] = count
	}
	if counts["Dune: Part Two"] != 2 || counts["Oppenheimer"] != 1 {
		t.Fatalf("counts %v", counts)
	}
	// This library's own view of the same grouping agrees.
	mine, err := s.ui.Classifier().Groups(context.Background(), id)
	if err != nil {
		t.Fatal(err)
	}
	if len(mine) != 2 {
		t.Fatalf("classifier groups %+v", mine)
	}
	for _, g := range mine {
		if float64(g.Count) != counts[g.Label] {
			t.Fatalf("count disagrees with ContentKit for %q: %d vs %v", g.Label, g.Count, counts[g.Label])
		}
	}
}

// ContentKit refuses to register a retaining port without an eraser, and the
// erasure it drives clears every module.
func TestErasureThroughContentKit(t *testing.T) {
	ctx := context.Background()
	s := newStack(t)
	if status, _ := s.do(t, s.server.URL, "POST", "/gallery/42/comments",
		map[string]string{"body": "great chapter"}, "u1"); status != http.StatusCreated {
		t.Fatal("comment not created")
	}
	status, poll := s.do(t, s.server.URL, "POST", "/polls", map[string]any{
		"kind": content.PollFreeText, "question": "Favourite film this year?", "language": "en",
	}, "admin")
	if status != http.StatusCreated {
		t.Fatalf("create poll: %d %v", status, poll)
	}
	id, _ := poll["id"].(string)
	if status, _ := s.do(t, s.server.URL, "POST", "/polls/"+id+"/answer",
		map[string]string{"text": "Dune Part Two"}, "u1"); status != http.StatusOK {
		t.Fatal("answer not stored")
	}
	if n, err := s.ui.Moderator().Retained(ctx, "u1"); err != nil || n != 1 {
		t.Fatalf("retained %d %v", n, err)
	}
	if err := s.kit.EraseSubjects(ctx, []string{"u1"}); err != nil {
		t.Fatal(err)
	}
	if n, err := s.ui.Moderator().Retained(ctx, "u1"); err != nil || n != 0 {
		t.Fatalf("moderation retained %d %v", n, err)
	}
	if n, err := s.ui.Classifier().Retained(ctx, "u1"); err != nil || n != 0 {
		t.Fatalf("classification retained %d %v", n, err)
	}
}

func TestRetainingPortsRequireAnEraser(t *testing.T) {
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	if err := content.Migrate(ctx, pgtest.DB(t), schema); err != nil {
		t.Fatal(err)
	}
	ui, err := intelligence.New(intelligence.Config{
		Pool: pool, Schema: schema, Tenant: tenant, Moderate: &intelligence.ModerateConfig{},
	})
	if err != nil {
		t.Fatal(err)
	}
	_, err = content.New(ctx, content.Options{
		Pool: pool, Schema: schema, Tenant: tenant,
		Identity: hostPorts{}, Authz: hostPorts{}, Resolver: hostPorts{},
		Moderator: ui.ContentModerator(), ContentKinds: []string{"gallery"},
	})
	if err == nil || !strings.Contains(err.Error(), "PrivateDataEraser") {
		t.Fatalf("ContentKit accepted a retaining moderator without an eraser: %v", err)
	}
}

// A document published by ContentKit's worker becomes a semantic document and
// is findable through this library's own query API.
func TestDocumentSinkTakesContentKitDocuments(t *testing.T) {
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	server := providertest.Start(t, providertest.Options{
		APIKey: "k",
		Embed: func(c providertest.EmbedCall) providertest.Reply {
			vecs := make([][]float32, len(c.Input))
			for i, in := range c.Input {
				vecs[i] = providertest.Vector(16, in)
			}
			return providertest.Embedding(c.Model, vecs)
		},
	})
	ui, err := intelligence.New(intelligence.Config{
		Pool: pool, Schema: schema, Tenant: tenant,
		Provider: provider.Config{BaseURL: server.BaseURL, APIKey: "k", MaxAttempts: 1},
		Embed: &intelligence.EmbedConfig{
			Models: []embed.Model{{Name: "test-embed", Dims: 16}},
			Eligibility: embed.EligibilityFunc(func(_ context.Context, _ string, refs []embed.Ref) ([]embed.Ref, error) {
				return refs, nil
			}),
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := ui.Index().EnsureModels(ctx); err != nil {
		t.Fatal(err)
	}
	sink := ui.DocumentSink()
	if sink == nil {
		t.Fatal("no document sink")
	}
	key := search.DocumentKey{ContentRef: contentref.New(tenant, "gallery", "42"), Language: "en"}
	doc := search.PublishedDocument{
		KeywordDocument: search.KeywordDocument{DocumentKey: key, Title: "deep space station", Keywords: []string{"sci-fi"}},
		Version:         7,
	}
	if err := sink.Upsert(ctx, doc); err != nil {
		t.Fatal(err)
	}
	if _, err := ui.Worker().RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	hits, err := ui.Index().Search(ctx, "viewer", embed.Query{Text: "deep space station", Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 || hits[0].ContentID != "42" {
		t.Fatalf("hits %+v", hits)
	}
	// ContentKit's delete carries the version that must win.
	if err := sink.Delete(ctx, key, 8); err != nil {
		t.Fatal(err)
	}
	hits, err = ui.Index().Search(ctx, "viewer", embed.Query{Text: "deep space station", Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 0 {
		t.Fatalf("deleted document still found: %+v", hits)
	}
}
