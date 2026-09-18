// Package classify groups free-text answers so a free-form poll can be read
// like a multiple-choice one. It stores group membership, never the answers:
// the text lives in ContentKit and only its digest is kept here. Assignments
// are versioned, so re-clustering writes a new version and never edits an
// item.
package classify

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"
	"unicode"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/prompt"
	"github.com/open-rails/user-intelligence/provider"
)

// promptID is the registered grouping prompt.
const promptID = "classify.groups"

// Item is one answer to group. Revision is the source's monotonic revision:
// an older revision never overwrites a newer assignment.
type Item struct {
	Namespace string
	ItemID    string
	SubjectID string
	Text      string
	Revision  int64
	// Question is shown to the model for context; it is not stored.
	Question string
}

// Assignment is the group an item is in.
type Assignment struct {
	GroupID       string  `json:"group_id"`
	Label         string  `json:"label"`
	Confidence    float64 `json:"confidence"`
	Version       int64   `json:"version"`
	Model         string  `json:"model,omitempty"`
	PromptVersion string  `json:"prompt_version,omitempty"`
}

// Group is one group with its current size.
type Group struct {
	ID    string `json:"id"`
	Label string `json:"label"`
	Count int    `json:"count"`
}

// Config builds a Classifier. Without a Provider the classifier still groups
// identical answers deterministically; it just cannot recognise that two
// different spellings mean the same thing.
type Config struct {
	Pool     *pgxpool.Pool
	Schema   string
	Tenant   string
	Provider provider.Chatter
	Model    string
	// Candidates is how many existing groups are offered to the model. 0 = 40.
	Candidates int
	// Timeout bounds one grouping call; 0 = 20s.
	Timeout time.Duration
	Logger  *slog.Logger
}

// Classifier is one tenant's grouping state.
type Classifier struct {
	pool       *pgxpool.Pool
	tenant     string
	provider   provider.Chatter
	model      string
	candidates int
	timeout    time.Duration
	log        *slog.Logger
	t          tables
}

type tables struct{ namespaces, groups, assignments string }

// New validates the configuration and binds the classifier to one tenant.
func New(cfg Config) (*Classifier, error) {
	if cfg.Pool == nil {
		return nil, fmt.Errorf("classify: pool is required")
	}
	if strings.TrimSpace(cfg.Tenant) == "" {
		return nil, fmt.Errorf("classify: tenant is required")
	}
	if cfg.Provider != nil && strings.TrimSpace(cfg.Model) == "" {
		return nil, fmt.Errorf("classify: a provider needs a model")
	}
	if _, err := prompt.Get(promptID); err != nil {
		return nil, err
	}
	schema := cfg.Schema
	if schema == "" {
		schema = "user_intelligence"
	}
	c := &Classifier{
		pool: cfg.Pool, tenant: cfg.Tenant, provider: cfg.Provider, model: cfg.Model,
		candidates: cfg.Candidates, timeout: cfg.Timeout, log: cfg.Logger,
		t: tables{
			namespaces:  pgx.Identifier{schema, "classify_namespaces"}.Sanitize(),
			groups:      pgx.Identifier{schema, "classify_groups"}.Sanitize(),
			assignments: pgx.Identifier{schema, "classify_assignments"}.Sanitize(),
		},
	}
	if c.log == nil {
		c.log = slog.Default()
	}
	if c.candidates <= 0 {
		c.candidates = 40
	}
	if c.timeout <= 0 {
		c.timeout = 20 * time.Second
	}
	return c, nil
}

// Classify places an answer in a group. It is idempotent by
// (namespace, item, revision): a retry returns the stored assignment without
// touching the provider, and an older revision never overwrites a newer one.
func (c *Classifier) Classify(ctx context.Context, in Item) (Assignment, error) {
	if strings.TrimSpace(in.Namespace) == "" || strings.TrimSpace(in.ItemID) == "" {
		return Assignment{}, fmt.Errorf("classify: namespace and item id are required")
	}
	text := strings.TrimSpace(in.Text)
	if text == "" {
		return Assignment{}, fmt.Errorf("classify: answer text is required")
	}
	if in.Revision <= 0 {
		return Assignment{}, fmt.Errorf("classify: item revision must be positive")
	}
	version, err := c.currentVersion(ctx, in.Namespace)
	if err != nil {
		return Assignment{}, err
	}
	digest := textDigest(text)

	if got, ok, err := c.existing(ctx, in, version); err != nil {
		return Assignment{}, err
	} else if ok && got.revision >= in.Revision {
		return got.assignment, nil
	}
	return c.assign(ctx, in, text, digest, version)
}

type storedAssignment struct {
	assignment Assignment
	revision   int64
}

func (c *Classifier) existing(ctx context.Context, in Item, version int64) (storedAssignment, bool, error) {
	var out storedAssignment
	err := c.pool.QueryRow(ctx, `
		SELECT a.group_id::text, g.label, a.confidence, a.version, a.model, a.prompt_version, a.source_revision
		FROM `+c.t.assignments+` a JOIN `+c.t.groups+` g ON g.id = a.group_id
		WHERE a.tenant_id=$1 AND a.namespace=$2 AND a.item_id=$3 AND a.version=$4`,
		c.tenant, in.Namespace, in.ItemID, version).
		Scan(&out.assignment.GroupID, &out.assignment.Label, &out.assignment.Confidence,
			&out.assignment.Version, &out.assignment.Model, &out.assignment.PromptVersion, &out.revision)
	if errors.Is(err, pgx.ErrNoRows) {
		return storedAssignment{}, false, nil
	}
	if err != nil {
		return storedAssignment{}, false, err
	}
	return out, true, nil
}

// assign resolves the group for an answer and stores it.
func (c *Classifier) assign(ctx context.Context, in Item, text, digest string, version int64) (Assignment, error) {
	a := Assignment{Version: version, Confidence: 1}

	// Deterministic first: an identical answer joins the group it already
	// built, at no cost and with no chance of a different verdict.
	if id, label, ok, err := c.byDigest(ctx, in.Namespace, version, digest); err != nil {
		return Assignment{}, err
	} else if ok {
		a.GroupID, a.Label = id, label
	}
	if a.GroupID == "" {
		resolved, err := c.resolve(ctx, in, text, version)
		if err != nil {
			return Assignment{}, err
		}
		a = resolved
		a.Version = version
	}
	if err := c.store(ctx, in, digest, a); err != nil {
		return Assignment{}, err
	}
	return a, nil
}

// resolve asks the model which group an answer belongs to, creating one when
// none fits. Without a provider the answer becomes its own group, which still
// collapses exact duplicates.
func (c *Classifier) resolve(ctx context.Context, in Item, text string, version int64) (Assignment, error) {
	groups, err := c.candidateGroups(ctx, in.Namespace, version)
	if err != nil {
		return Assignment{}, err
	}
	if c.provider == nil {
		id, label, err := c.ensureGroup(ctx, in.Namespace, version, text, text)
		return Assignment{GroupID: id, Label: label, Confidence: 1}, err
	}
	p, err := prompt.Get(promptID)
	if err != nil {
		return Assignment{}, err
	}
	call, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	resp, cerr := c.provider.Chat(call, provider.ChatRequest{
		Model: c.model, System: p.Text, User: groupingMessage(in.Question, groups, text),
		Schema:    &provider.Schema{Name: "answer_group", Definition: groupSchema()},
		MaxTokens: 200,
	})
	if cerr != nil {
		// A grouping failure must not lose the answer: it becomes its own
		// group and a later re-cluster folds it in.
		c.log.Warn("classify: provider failed; answer kept as its own group", "namespace", in.Namespace, "error", cerr)
		id, label, err := c.ensureGroup(ctx, in.Namespace, version, text, text)
		return Assignment{GroupID: id, Label: label, PromptVersion: p.Ref()}, err
	}
	var out struct {
		GroupID    *string `json:"group_id"`
		Label      string  `json:"label"`
		Confidence float64 `json:"confidence"`
	}
	if err := json.Unmarshal([]byte(resp.Text), &out); err != nil {
		c.log.Warn("classify: unreadable grouping", "namespace", in.Namespace, "error", err)
		id, label, err := c.ensureGroup(ctx, in.Namespace, version, text, text)
		return Assignment{GroupID: id, Label: label, Model: resp.Model, PromptVersion: p.Ref()}, err
	}
	label := strings.TrimSpace(out.Label)
	if out.GroupID != nil {
		if g, ok := groups[*out.GroupID]; ok {
			return Assignment{GroupID: *out.GroupID, Label: g, Confidence: out.Confidence,
				Model: resp.Model, PromptVersion: p.Ref()}, nil
		}
	}
	if label == "" {
		label = text
	}
	id, stored, err := c.ensureGroup(ctx, in.Namespace, version, label, text)
	return Assignment{GroupID: id, Label: stored, Confidence: out.Confidence,
		Model: resp.Model, PromptVersion: p.Ref()}, err
}

// store writes the assignment under a revision compare-and-set.
func (c *Classifier) store(ctx context.Context, in Item, digest string, a Assignment) error {
	_, err := c.pool.Exec(ctx, `
		INSERT INTO `+c.t.assignments+`
			(tenant_id, namespace, item_id, version, group_id, subject_id, source_revision,
			 confidence, model, prompt_version, text_digest)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)
		ON CONFLICT (tenant_id, namespace, item_id, version) DO UPDATE SET
			group_id = EXCLUDED.group_id, subject_id = EXCLUDED.subject_id,
			source_revision = EXCLUDED.source_revision, confidence = EXCLUDED.confidence,
			model = EXCLUDED.model, prompt_version = EXCLUDED.prompt_version,
			text_digest = EXCLUDED.text_digest
		WHERE EXCLUDED.source_revision > `+c.t.assignments+`.source_revision`,
		c.tenant, in.Namespace, in.ItemID, a.Version, a.GroupID, in.SubjectID, in.Revision,
		a.Confidence, a.Model, a.PromptVersion, digest)
	if err != nil {
		return fmt.Errorf("classify: store assignment: %w", err)
	}
	return nil
}

// byDigest finds the group an identical answer already joined.
func (c *Classifier) byDigest(ctx context.Context, namespace string, version int64, digest string) (string, string, bool, error) {
	var id, label string
	err := c.pool.QueryRow(ctx, `
		SELECT g.id::text, g.label FROM `+c.t.assignments+` a JOIN `+c.t.groups+` g ON g.id = a.group_id
		WHERE a.tenant_id=$1 AND a.namespace=$2 AND a.version=$3 AND a.text_digest=$4
		LIMIT 1`, c.tenant, namespace, version, digest).Scan(&id, &label)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", false, nil
	}
	if err != nil {
		return "", "", false, err
	}
	return id, label, true, nil
}

// ensureGroup returns the group for a label, creating it when new. Two
// concurrent creations of one label converge on a single row.
func (c *Classifier) ensureGroup(ctx context.Context, namespace string, version int64, label, canonical string) (string, string, error) {
	label = truncate(strings.TrimSpace(label), 120)
	if label == "" {
		return "", "", fmt.Errorf("classify: group label is required")
	}
	key := labelKey(label)
	var id, stored string
	err := c.pool.QueryRow(ctx, `
		INSERT INTO `+c.t.groups+` (tenant_id, namespace, version, label, label_key, canonical_text)
		VALUES ($1,$2,$3,$4,$5,$6)
		ON CONFLICT (tenant_id, namespace, version, label_key) DO UPDATE SET label = `+c.t.groups+`.label
		RETURNING id::text, label`,
		c.tenant, namespace, version, label, key, truncate(canonical, 400)).Scan(&id, &stored)
	if err != nil {
		return "", "", fmt.Errorf("classify: ensure group: %w", err)
	}
	return id, stored, nil
}

// candidateGroups are the biggest groups of the version, offered to the model.
func (c *Classifier) candidateGroups(ctx context.Context, namespace string, version int64) (map[string]string, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT g.id::text, g.label, count(a.item_id)
		FROM `+c.t.groups+` g
		LEFT JOIN `+c.t.assignments+` a ON a.group_id = g.id
		WHERE g.tenant_id=$1 AND g.namespace=$2 AND g.version=$3 AND g.merged_into IS NULL
		GROUP BY g.id, g.label
		ORDER BY count(a.item_id) DESC, g.label
		LIMIT $4`, c.tenant, namespace, version, c.candidates)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := map[string]string{}
	for rows.Next() {
		var id, label string
		var n int
		if err := rows.Scan(&id, &label, &n); err != nil {
			return nil, err
		}
		out[id] = label
	}
	return out, rows.Err()
}

// Groups returns the current groups of a namespace with their sizes.
func (c *Classifier) Groups(ctx context.Context, namespace string) ([]Group, error) {
	version, err := c.currentVersion(ctx, namespace)
	if err != nil {
		return nil, err
	}
	return c.groupsAt(ctx, namespace, version)
}

func (c *Classifier) groupsAt(ctx context.Context, namespace string, version int64) ([]Group, error) {
	rows, err := c.pool.Query(ctx, `
		SELECT g.id::text, g.label, count(a.item_id)
		FROM `+c.t.groups+` g
		LEFT JOIN `+c.t.assignments+` a ON a.group_id = g.id AND a.version = g.version
		WHERE g.tenant_id=$1 AND g.namespace=$2 AND g.version=$3 AND g.merged_into IS NULL
		GROUP BY g.id, g.label
		HAVING count(a.item_id) > 0
		ORDER BY count(a.item_id) DESC, g.label`, c.tenant, namespace, version)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := []Group{}
	for rows.Next() {
		var g Group
		if err := rows.Scan(&g.ID, &g.Label, &g.Count); err != nil {
			return nil, err
		}
		out = append(out, g)
	}
	return out, rows.Err()
}

// currentVersion reads (and creates) the namespace's group version.
func (c *Classifier) currentVersion(ctx context.Context, namespace string) (int64, error) {
	var version int64
	err := c.pool.QueryRow(ctx, `
		INSERT INTO `+c.t.namespaces+` (tenant_id, namespace) VALUES ($1,$2)
		ON CONFLICT (tenant_id, namespace) DO UPDATE SET current_version = `+c.t.namespaces+`.current_version
		RETURNING current_version`, c.tenant, namespace).Scan(&version)
	if err != nil {
		return 0, fmt.Errorf("classify: namespace version: %w", err)
	}
	return version, nil
}

func groupingMessage(question string, groups map[string]string, text string) string {
	var b strings.Builder
	if q := strings.TrimSpace(question); q != "" {
		fmt.Fprintf(&b, "question: %s\n", q)
	}
	b.WriteString("existing groups:\n")
	if len(groups) == 0 {
		b.WriteString("- (none yet)\n")
	}
	for id, label := range groups {
		fmt.Fprintf(&b, "- %s: %s\n", id, label)
	}
	fmt.Fprintf(&b, "\nanswer: %s", text)
	return b.String()
}

func groupSchema() json.RawMessage {
	return json.RawMessage(`{"type":"object","additionalProperties":false,` +
		`"required":["group_id","label","confidence"],` +
		`"properties":{"group_id":{"type":["string","null"]},"label":{"type":"string"},` +
		`"confidence":{"type":"number"}}}`)
}

// textDigest is the exact-duplicate key: case, spacing and punctuation folded.
func textDigest(text string) string {
	sum := sha256.Sum256([]byte(labelKey(text)))
	return hex.EncodeToString(sum[:])
}

// labelKey folds a label to its comparison form.
func labelKey(s string) string {
	var b strings.Builder
	var space bool
	for _, r := range strings.ToLower(strings.TrimSpace(s)) {
		switch {
		case unicode.IsLetter(r) || unicode.IsDigit(r):
			b.WriteRune(r)
			space = false
		default:
			if !space && b.Len() > 0 {
				b.WriteByte(' ')
				space = true
			}
		}
	}
	return strings.TrimSpace(b.String())
}

func truncate(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n])
	}
	return s
}
