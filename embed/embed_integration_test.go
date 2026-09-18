package embed_test

import (
	"context"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/embed"
	"github.com/open-rails/user-intelligence/internal/pgtest"
	"github.com/open-rails/user-intelligence/provider"
	"github.com/open-rails/user-intelligence/provider/providertest"
)

func TestMain(m *testing.M) { os.Exit(pgtest.Main(m)) }

const (
	tenant = "doujins"
	dims   = 32
	model  = "test-embed"
)

type fixture struct {
	idx    *embed.Index
	pool   *pgxpool.Pool
	schema string
	server *providertest.Server
	client *provider.OpenAI
	allow  map[embed.Ref]bool
}

// newFixture wires a real index on a real Postgres to a real HTTP provider
// client, pointed at the contract server. Nothing between the test and the
// database is stubbed.
func newFixture(t *testing.T, embedFn func(providertest.EmbedCall) providertest.Reply) *fixture {
	t.Helper()
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	f := &fixture{pool: pool, schema: schema, allow: map[embed.Ref]bool{}}
	if embedFn == nil {
		embedFn = func(c providertest.EmbedCall) providertest.Reply {
			vecs := make([][]float32, len(c.Input))
			for i, in := range c.Input {
				vecs[i] = providertest.Vector(dims, in)
			}
			return providertest.Embedding(c.Model, vecs)
		}
	}
	f.server = providertest.Start(t, providertest.Options{APIKey: "k", Embed: embedFn})
	client, err := provider.New(provider.Config{BaseURL: f.server.BaseURL, APIKey: "k", MaxAttempts: 1, Timeout: 10 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	f.client = client
	idx, err := embed.New(embed.Config{
		Pool: pool, Schema: schema, Tenant: tenant, Provider: client,
		Models: []embed.Model{{Name: model, Dims: dims}},
		Eligibility: embed.EligibilityFunc(func(_ context.Context, _ string, refs []embed.Ref) ([]embed.Ref, error) {
			out := make([]embed.Ref, 0, len(refs))
			for _, r := range refs {
				if denied, ok := f.allow[r]; !ok || denied {
					out = append(out, r)
				}
			}
			return out, nil
		}),
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := idx.EnsureModels(ctx); err != nil {
		t.Fatal(err)
	}
	f.idx = idx
	return f
}

func doc(id, language, title string, version int64) embed.Document {
	return embed.Document{
		Key:     embed.Key{Ref: embed.Ref{TenantID: tenant, ContentKind: "gallery", ContentID: id}, Language: language},
		Version: version,
		Title:   title,
	}
}

func (f *fixture) row(t *testing.T, id, language string) (version int64, deleted bool, embedded bool, text string) {
	t.Helper()
	var embeddedVersion *int64
	err := f.pool.QueryRow(context.Background(), `
		SELECT sink_version, deleted, embedded_version, text FROM `+f.schema+`.embed_documents
		WHERE tenant_id=$1 AND content_id=$2 AND language=$3 AND model=$4`,
		tenant, id, language, model).Scan(&version, &deleted, &embeddedVersion, &text)
	if err != nil {
		t.Fatalf("read row %s/%s: %v", id, language, err)
	}
	return version, deleted, embeddedVersion != nil && *embeddedVersion >= version, text
}

// The DocumentSink contract: deliveries are at-least-once and out of order, so
// only a strictly newer version may change anything.
func TestVersionFencing(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil)

	if err := f.idx.Put(ctx, doc("42", "en", "Cosmic Voyage", 3)); err != nil {
		t.Fatal(err)
	}
	if err := f.idx.Put(ctx, doc("42", "en", "stale title", 2)); err != nil {
		t.Fatal(err)
	}
	if v, _, _, text := f.row(t, "42", "en"); v != 3 || text != "Cosmic Voyage" {
		t.Fatalf("stale upsert applied: version %d text %q", v, text)
	}
	// A late delete below the current version cannot erase a newer upsert.
	if err := f.idx.Delete(ctx, doc("42", "en", "", 0).Key, 2); err != nil {
		t.Fatal(err)
	}
	if _, deleted, _, _ := f.row(t, "42", "en"); deleted {
		t.Fatal("stale delete removed a newer document")
	}
	// A newer delete tombstones and keeps the version.
	if err := f.idx.Delete(ctx, doc("42", "en", "", 0).Key, 5); err != nil {
		t.Fatal(err)
	}
	if v, deleted, _, _ := f.row(t, "42", "en"); !deleted || v != 5 {
		t.Fatalf("delete not recorded: version %d deleted %v", v, deleted)
	}
	// A late upsert cannot resurrect it.
	if err := f.idx.Put(ctx, doc("42", "en", "Resurrected", 4)); err != nil {
		t.Fatal(err)
	}
	if _, deleted, _, _ := f.row(t, "42", "en"); !deleted {
		t.Fatal("tombstone resurrected by a stale upsert")
	}
	// A newer upsert brings it back.
	if err := f.idx.Put(ctx, doc("42", "en", "Cosmic Voyage", 6)); err != nil {
		t.Fatal(err)
	}
	if v, deleted, _, _ := f.row(t, "42", "en"); deleted || v != 6 {
		t.Fatalf("newer upsert ignored: version %d deleted %v", v, deleted)
	}
	// An empty title is a deletion, per the sink contract.
	if err := f.idx.Put(ctx, doc("42", "en", "   ", 7)); err != nil {
		t.Fatal(err)
	}
	if _, deleted, _, _ := f.row(t, "42", "en"); !deleted {
		t.Fatal("empty title did not delete the document")
	}
}

func TestForeignTenantIsRefused(t *testing.T) {
	f := newFixture(t, nil)
	d := doc("42", "en", "x", 1)
	d.TenantID = "hentai0"
	err := f.idx.Put(context.Background(), d)
	if err == nil || !strings.Contains(err.Error(), "hentai0") {
		t.Fatalf("err %v", err)
	}
}

// The full path: a delivered document becomes a vector and is findable.
func TestBackfillThenSearch(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil)
	docs := map[string]string{
		"1": "deep space station crew",
		"2": "village bakery romance",
		"3": "deep space station repair",
	}
	for id, title := range docs {
		if err := f.idx.Put(ctx, doc(id, "en", title, 1)); err != nil {
			t.Fatal(err)
		}
	}
	if n, err := f.idx.Pending(ctx, model); err != nil || n != 3 {
		t.Fatalf("pending %d %v", n, err)
	}
	w := &embed.Worker{Index: f.idx, Batch: 10}
	res, err := w.RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Embedded != 3 {
		t.Fatalf("embedded %+v", res)
	}
	if n, err := f.idx.Pending(ctx, model); err != nil || n != 0 {
		t.Fatalf("pending after backfill %d %v", n, err)
	}
	hits, err := f.idx.Search(ctx, "viewer", embed.Query{Text: "deep space station", Limit: 2})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 2 {
		t.Fatalf("hits %+v", hits)
	}
	for _, h := range hits {
		if h.ContentID == "2" {
			t.Fatalf("unrelated document outranked a match: %+v", hits)
		}
	}

	// The host's eligibility join is not optional and not advisory.
	f.allow[embed.Ref{TenantID: tenant, ContentKind: "gallery", ContentID: "1"}] = false
	hits, err = f.idx.Search(ctx, "viewer", embed.Query{Text: "deep space station", Limit: 5})
	if err != nil {
		t.Fatal(err)
	}
	for _, h := range hits {
		if h.ContentID == "1" {
			t.Fatalf("ineligible content returned: %+v", hits)
		}
	}
}

// One work in four languages is one card.
func TestSearchFoldsLanguagesToOneCard(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil)
	for _, language := range []string{"en", "ja", "zh", "ko"} {
		if err := f.idx.Put(ctx, doc("42", language, "deep space station", 1)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := (&embed.Worker{Index: f.idx, Batch: 10}).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	hits, err := f.idx.Search(ctx, "viewer", embed.Query{Text: "deep space station", Limit: 10})
	if err != nil {
		t.Fatal(err)
	}
	if len(hits) != 1 {
		t.Fatalf("expected one card, got %+v", hits)
	}
	all, err := f.idx.Search(ctx, "viewer", embed.Query{Text: "deep space station", Limit: 10, AllVersions: true})
	if err != nil {
		t.Fatal(err)
	}
	if len(all) != 4 {
		t.Fatalf("expected every language, got %+v", all)
	}
}

// Redelivery of unchanged text must not cost a token.
func TestUnchangedTextIsNotReEmbedded(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, nil)
	if err := f.idx.Put(ctx, doc("42", "en", "same text", 1)); err != nil {
		t.Fatal(err)
	}
	if _, err := (&embed.Worker{Index: f.idx}).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	before := f.client.Stats().EmbedCalls
	if err := f.idx.Put(ctx, doc("42", "en", "same text", 2)); err != nil {
		t.Fatal(err)
	}
	if n, err := f.idx.Pending(ctx, model); err != nil || n != 0 {
		t.Fatalf("redelivery queued work: %d %v", n, err)
	}
	if _, err := (&embed.Worker{Index: f.idx}).RunOnce(ctx); err != nil {
		t.Fatal(err)
	}
	if after := f.client.Stats().EmbedCalls; after != before {
		t.Fatalf("provider called again: %d -> %d", before, after)
	}
	// Changed text does queue work.
	if err := f.idx.Put(ctx, doc("42", "en", "different text", 3)); err != nil {
		t.Fatal(err)
	}
	if n, err := f.idx.Pending(ctx, model); err != nil || n != 1 {
		t.Fatalf("changed text not queued: %d %v", n, err)
	}
}

// A document that changes while the provider call is in flight must not keep
// the vector of the text it no longer has.
func TestVectorOfAStaleTextIsDropped(t *testing.T) {
	ctx := context.Background()
	var f *fixture
	f = newFixture(t, func(c providertest.EmbedCall) providertest.Reply {
		// Mid-flight redelivery, exactly as a host edit would arrive.
		if err := f.idx.Put(ctx, doc("42", "en", "edited title", 2)); err != nil {
			t.Error(err)
		}
		vecs := make([][]float32, len(c.Input))
		for i, in := range c.Input {
			vecs[i] = providertest.Vector(dims, in)
		}
		return providertest.Embedding(c.Model, vecs)
	})
	if err := f.idx.Put(ctx, doc("42", "en", "original title", 1)); err != nil {
		t.Fatal(err)
	}
	res, err := (&embed.Worker{Index: f.idx}).RunOnce(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if res.Embedded != 0 {
		t.Fatalf("a stale vector was stored: %+v", res)
	}
	if n, err := f.idx.Pending(ctx, model); err != nil || n != 1 {
		t.Fatalf("the new text was not left queued: %d %v", n, err)
	}
}

// A document the provider cannot embed is parked, not retried forever.
func TestRepeatedFailuresDeadLetter(t *testing.T) {
	ctx := context.Background()
	f := newFixture(t, func(providertest.EmbedCall) providertest.Reply {
		return providertest.Reply{Status: 500, Body: []byte(`{"error":{"message":"boom","type":"server_error"}}`)}
	})
	if err := f.idx.Put(ctx, doc("42", "en", "doomed", 1)); err != nil {
		t.Fatal(err)
	}
	w := &embed.Worker{Index: f.idx, MaxAttempts: 2, Backoff: time.Millisecond}
	for range 2 {
		if _, err := w.RunOnce(ctx); err == nil {
			t.Fatal("expected the provider failure to surface")
		}
		time.Sleep(5 * time.Millisecond)
	}
	var n int
	if err := f.pool.QueryRow(ctx, `SELECT count(*) FROM `+f.schema+`.embed_dead_letters
		WHERE tenant_id=$1 AND content_id='42'`, tenant).Scan(&n); err != nil {
		t.Fatal(err)
	}
	if n != 1 {
		t.Fatalf("dead letters %d", n)
	}
}

func TestSearchRequiresEligibility(t *testing.T) {
	ctx := context.Background()
	pool, schema := pgtest.Schema(t, ctx)
	idx, err := embed.New(embed.Config{
		Pool: pool, Schema: schema, Tenant: tenant,
		Models: []embed.Model{{Name: model, Dims: dims}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := idx.Search(ctx, "viewer", embed.Query{Text: "x"}); err == nil ||
		!strings.Contains(err.Error(), "Eligibility") {
		t.Fatalf("err %v", err)
	}
}
