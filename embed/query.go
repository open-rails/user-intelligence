package embed

import (
	"context"
	"fmt"
	"math"
	"strconv"
	"strings"

	"github.com/open-rails/user-intelligence/provider"
)

// Query is one semantic request. Kinds and Languages are optional filters;
// MinScore is a raw cosine floor.
type Query struct {
	Text      string
	Kinds     []string
	Languages []string
	Model     string
	Limit     int
	MinScore  float64
	// Oversample multiplies Limit when reading candidates, leaving room for
	// the eligibility join and the per-content fold. 0 = 8.
	Oversample int
	// AllVersions returns every matching version of a work instead of the
	// best-scoring document per content id.
	AllVersions bool
}

// Hit is one result: the reference and its raw cosine score.
type Hit struct {
	Ref
	Language string
	Score    float64
}

const (
	defaultLimit      = 20
	maxLimit          = 200
	defaultOversample = 8
	maxCandidates     = 1000
)

// Search embeds the query, reads candidates, folds them to one card per
// content item and returns only what the host's Eligibility allows. Ranking
// against keyword results happens in the host, never here and never in
// ContentKit.
func (i *Index) Search(ctx context.Context, actor string, q Query) ([]Hit, error) {
	if i.eligibility == nil {
		return nil, fmt.Errorf("embed: an Eligibility port is required to search")
	}
	if i.provider == nil {
		return nil, fmt.Errorf("embed: no embedding provider is configured")
	}
	if strings.TrimSpace(q.Text) == "" {
		return nil, fmt.Errorf("embed: query text is required")
	}
	model := i.queryModel
	if q.Model != "" {
		m, ok := i.byName[q.Model]
		if !ok {
			return nil, fmt.Errorf("embed: model %q is not registered", q.Model)
		}
		model = m
	}
	limit := q.Limit
	if limit <= 0 {
		limit = defaultLimit
	} else if limit > maxLimit {
		limit = maxLimit
	}
	over := q.Oversample
	if over <= 0 {
		over = defaultOversample
	}
	candidates := min(limit*over, maxCandidates)

	resp, err := i.provider.Embed(ctx, provider.EmbedRequest{Model: model.Name, Input: []string{q.Text}, Dimensions: model.Dims})
	if err != nil {
		return nil, fmt.Errorf("embed: embed query: %w", err)
	}
	if len(resp.Vectors) != 1 || len(resp.Vectors[0]) != model.Dims {
		return nil, fmt.Errorf("embed: model %q returned %d dimensions, want %d", model.Name, len(resp.Vectors[0]), model.Dims)
	}
	vec := vectorLiteral(normalize(resp.Vectors[0]))

	half := "halfvec(" + strconv.Itoa(model.Dims) + ")"
	args := []any{vec, i.tenant, model.Name, q.MinScore, candidates}
	where := ""
	if len(q.Kinds) > 0 {
		args = append(args, q.Kinds)
		where += " AND content_kind = ANY($" + strconv.Itoa(len(args)) + "::text[])"
	}
	if len(q.Languages) > 0 {
		args = append(args, q.Languages)
		where += " AND language = ANY($" + strconv.Itoa(len(args)) + "::text[])"
	}
	sql := `SELECT content_kind, content_id, content_version_id, language,
			1 - ((embedding::` + half + `) <=> ($1::` + half + `)) AS score
		FROM ` + i.tables.documents + `
		WHERE tenant_id = $2 AND model = $3 AND deleted = false AND embedding IS NOT NULL` + where + `
		  AND 1 - ((embedding::` + half + `) <=> ($1::` + half + `)) >= $4
		ORDER BY (embedding::` + half + `) <=> ($1::` + half + `)
		LIMIT $5`

	rows, err := i.pool.Query(ctx, sql, args...)
	if err != nil {
		return nil, fmt.Errorf("embed: query: %w", err)
	}
	defer rows.Close()
	hits := make([]Hit, 0, candidates)
	for rows.Next() {
		h := Hit{Ref: Ref{TenantID: i.tenant}}
		if err := rows.Scan(&h.ContentKind, &h.ContentID, &h.ContentVersionID, &h.Language, &h.Score); err != nil {
			return nil, err
		}
		hits = append(hits, h)
	}
	if err := rows.Err(); err != nil {
		return nil, err
	}
	if !q.AllVersions {
		hits = foldByContent(hits)
	}
	return i.filter(ctx, actor, hits, limit)
}

// foldByContent keeps the best-scoring document per content item, so a work
// indexed in four languages is one card. Input is already score-ordered.
func foldByContent(in []Hit) []Hit {
	seen := make(map[string]struct{}, len(in))
	out := in[:0]
	for _, h := range in {
		k := h.ContentKind + "\x00" + h.ContentID
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, h)
	}
	return out
}

// filter applies the host's eligibility join, preserving score order.
func (i *Index) filter(ctx context.Context, actor string, hits []Hit, limit int) ([]Hit, error) {
	if len(hits) == 0 {
		return nil, nil
	}
	refs := make([]Ref, len(hits))
	for n, h := range hits {
		refs[n] = h.Ref
	}
	allowed, err := i.eligibility.Allow(ctx, actor, refs)
	if err != nil {
		return nil, fmt.Errorf("embed: eligibility: %w", err)
	}
	ok := make(map[Ref]struct{}, len(allowed))
	for _, r := range allowed {
		ok[r] = struct{}{}
	}
	out := make([]Hit, 0, limit)
	for _, h := range hits {
		if _, allow := ok[h.Ref]; !allow {
			continue
		}
		out = append(out, h)
		if len(out) == limit {
			break
		}
	}
	return out, nil
}

// vectorLiteral renders a pgvector text literal; the caller casts it.
func vectorLiteral(v []float32) string {
	var b strings.Builder
	b.WriteByte('[')
	for n, f := range v {
		if n > 0 {
			b.WriteByte(',')
		}
		b.WriteString(strconv.FormatFloat(float64(f), 'g', -1, 32))
	}
	b.WriteByte(']')
	return b.String()
}

// normalize makes cosine distance comparable across providers that return
// unnormalized vectors.
func normalize(v []float32) []float32 {
	var sum float64
	for _, f := range v {
		sum += float64(f) * float64(f)
	}
	if sum == 0 {
		return v
	}
	inv := 1 / math.Sqrt(sum)
	out := make([]float32, len(v))
	for n, f := range v {
		out[n] = float32(float64(f) * inv)
	}
	return out
}
