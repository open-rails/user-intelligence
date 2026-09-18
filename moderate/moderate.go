// Package moderate screens user text before it publishes and keeps the record
// of why. It owns submissions and an append-only verdict ledger, a review
// queue a human resolves, description proposals fenced by a subject revision,
// and the operator issues that "please fix" reports collapse into.
package moderate

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/open-rails/user-intelligence/prompt"
	"github.com/open-rails/user-intelligence/provider"
)

// Decision is the outcome of one screening.
type Decision string

const (
	DecisionApprove Decision = "approve"
	DecisionReject  Decision = "reject"
	DecisionReview  Decision = "review"
)

// ReasonUnsure is what an author sees when the screening was not confident.
// Every non-approve outcome carries a reason; this is the fallback.
const ReasonUnsure = "held for review"

// Input is one text to screen. The provider sees Text and nothing else that
// identifies anyone: Actor is an opaque subject id used for the record, not
// for the prompt.
type Input struct {
	Namespace   string
	SubjectType string
	SubjectID   string
	ItemID      string // the existing host item on an edit
	Actor       string
	Title       string
	Text        string
}

// Verdict is one screening outcome with its provenance.
type Verdict struct {
	SubmissionID  string
	Decision      Decision
	Reason        string
	Model         string
	PromptVersion string
	Confidence    float64
	Theme         string // reports only
}

// Config builds a Moderator.
type Config struct {
	Pool     *pgxpool.Pool
	Schema   string
	Tenant   string
	Provider provider.Chatter
	Model    string
	// Policies replaces DefaultPolicies entirely when non-empty.
	Policies []Policy
	Applier  ProposalApplier
	Logger   *slog.Logger
	// Timeout bounds one screening call; 0 = 20s.
	Timeout time.Duration
}

// Moderator is one tenant's moderation state.
type Moderator struct {
	pool     *pgxpool.Pool
	schema   string
	tenant   string
	provider provider.Chatter
	model    string
	policies map[string]Policy
	applier  ProposalApplier
	log      *slog.Logger
	timeout  time.Duration
	t        tables
}

type tables struct{ submissions, verdicts, proposals, issues, issueReports string }

// New validates the configuration and binds the moderator to one tenant.
func New(cfg Config) (*Moderator, error) {
	if cfg.Pool == nil {
		return nil, fmt.Errorf("moderate: pool is required")
	}
	if strings.TrimSpace(cfg.Tenant) == "" {
		return nil, fmt.Errorf("moderate: tenant is required")
	}
	if cfg.Provider != nil && strings.TrimSpace(cfg.Model) == "" {
		return nil, fmt.Errorf("moderate: a provider needs a model")
	}
	schema := cfg.Schema
	if schema == "" {
		schema = "user_intelligence"
	}
	m := &Moderator{
		pool: cfg.Pool, schema: schema, tenant: cfg.Tenant,
		provider: cfg.Provider, model: cfg.Model, applier: cfg.Applier,
		log: cfg.Logger, timeout: cfg.Timeout,
		policies: map[string]Policy{},
		t: tables{
			submissions:  pgx.Identifier{schema, "moderation_submissions"}.Sanitize(),
			verdicts:     pgx.Identifier{schema, "moderation_verdicts"}.Sanitize(),
			proposals:    pgx.Identifier{schema, "moderation_proposals"}.Sanitize(),
			issues:       pgx.Identifier{schema, "operator_issues"}.Sanitize(),
			issueReports: pgx.Identifier{schema, "operator_issue_reports"}.Sanitize(),
		},
	}
	if m.log == nil {
		m.log = slog.Default()
	}
	if m.timeout <= 0 {
		m.timeout = 20 * time.Second
	}
	policies := cfg.Policies
	if len(policies) == 0 {
		policies = DefaultPolicies()
	}
	for _, p := range policies {
		if err := p.validate(); err != nil {
			return nil, err
		}
		if _, err := prompt.Get(p.Prompt); err != nil {
			return nil, err
		}
		m.policies[p.Namespace] = p
	}
	return m, nil
}

// Policy returns a namespace's policy.
func (m *Moderator) Policy(namespace string) (Policy, bool) {
	p, ok := m.policies[namespace]
	return p, ok
}

// Screen records the submission, asks the policy's model about it and stores
// the verdict. The returned decision is what the caller enforces: approve
// publishes, reject refuses with the reason, review holds the item.
//
// A provider failure is not an error here: the submission is already recorded
// and held, which is exactly what a failure should produce.
func (m *Moderator) Screen(ctx context.Context, in Input) (Verdict, error) {
	policy, ok := m.policies[in.Namespace]
	if !ok {
		return Verdict{}, fmt.Errorf("moderate: no policy for namespace %q", in.Namespace)
	}
	text := strings.TrimSpace(in.Text)
	if in.Title != "" {
		text = strings.TrimSpace(strings.TrimSpace(in.Title) + "\n" + text)
	}
	if text == "" {
		return Verdict{}, fmt.Errorf("moderate: text is required")
	}
	if r := []rune(text); len(r) > policy.maxRunes() {
		text = string(r[:policy.maxRunes()])
	}
	id, err := m.record(ctx, in, text)
	if err != nil {
		return Verdict{}, err
	}
	v := m.judge(ctx, policy, in, text)
	v.SubmissionID = id
	if err := m.commit(ctx, v); err != nil {
		return Verdict{}, err
	}
	return v, nil
}

// record inserts the submission, held until a verdict says otherwise.
func (m *Moderator) record(ctx context.Context, in Input, text string) (string, error) {
	sum := sha256.Sum256([]byte(text))
	var id string
	err := m.pool.QueryRow(ctx, `
		INSERT INTO `+m.t.submissions+`
			(tenant_id, namespace, subject_type, subject_id, item_id, actor, text, text_digest, state, reason)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,'held',$9)
		RETURNING id::text`,
		m.tenant, in.Namespace, in.SubjectType, in.SubjectID, in.ItemID, in.Actor, text,
		hex.EncodeToString(sum[:]), ReasonUnsure).Scan(&id)
	if err != nil {
		return "", fmt.Errorf("moderate: record submission: %w", err)
	}
	return id, nil
}

// judge runs the policy's model. Without a provider, or when the provider
// fails, the verdict is review: nothing publishes unscreened.
func (m *Moderator) judge(ctx context.Context, policy Policy, in Input, text string) Verdict {
	p, err := prompt.Get(policy.Prompt)
	if err != nil {
		m.log.Error("moderate: prompt missing", "prompt", policy.Prompt, "error", err)
		return Verdict{Decision: DecisionReview, Reason: ReasonUnsure}
	}
	if m.provider == nil {
		return Verdict{Decision: DecisionReview, Reason: ReasonUnsure, PromptVersion: p.Ref()}
	}
	call, cancel := context.WithTimeout(ctx, m.timeout)
	defer cancel()
	user := m.userMessage(call, policy, in, text)
	resp, err := m.provider.Chat(call, provider.ChatRequest{
		Model: m.model, System: p.Text, User: user,
		Schema:    &provider.Schema{Name: "moderation_verdict", Definition: verdictSchema(policy.Theme)},
		MaxTokens: 300,
	})
	if err != nil {
		m.log.Warn("moderate: provider failed; holding for review", "namespace", policy.Namespace, "error", err)
		return Verdict{Decision: DecisionReview, Reason: ReasonUnsure, PromptVersion: p.Ref()}
	}
	var out struct {
		Decision   string  `json:"decision"`
		Reason     string  `json:"reason"`
		Confidence float64 `json:"confidence"`
		Theme      string  `json:"theme"`
	}
	if err := json.Unmarshal([]byte(resp.Text), &out); err != nil {
		m.log.Warn("moderate: unreadable verdict; holding for review", "namespace", policy.Namespace, "error", err)
		return Verdict{Decision: DecisionReview, Reason: ReasonUnsure, Model: resp.Model, PromptVersion: p.Ref()}
	}
	decision, reason := policy.decide(Decision(out.Decision), strings.TrimSpace(out.Reason), out.Confidence)
	return Verdict{
		Decision: decision, Reason: reason, Model: resp.Model, PromptVersion: p.Ref(),
		Confidence: out.Confidence, Theme: themeSlug(out.Theme),
	}
}

// userMessage carries the text, the opaque subject and the few-shot set. It
// never carries a username, an address or a history.
func (m *Moderator) userMessage(ctx context.Context, policy Policy, in Input, text string) string {
	var b strings.Builder
	fmt.Fprintf(&b, "subject_type: %s\n", in.SubjectType)
	if in.Actor != "" {
		fmt.Fprintf(&b, "author: %s\n", in.Actor)
	} else {
		b.WriteString("author: anonymous\n")
	}
	if policy.FewShot > 0 {
		if examples, err := m.FewShot(ctx, policy.Namespace, policy.FewShot); err != nil {
			m.log.Warn("moderate: few-shot lookup failed", "error", err)
		} else if len(examples) > 0 {
			b.WriteString("\nrecent human decisions on this site:\n")
			for _, e := range examples {
				fmt.Fprintf(&b, "- %q -> %s", truncate(e.Text, 200), e.Decision)
				if e.Reason != "" {
					fmt.Fprintf(&b, " (%s)", e.Reason)
				}
				b.WriteByte('\n')
			}
		}
	}
	b.WriteString("\ntext to judge:\n")
	b.WriteString(text)
	return b.String()
}

// commit stores the verdict row and moves the submission to its state.
func (m *Moderator) commit(ctx context.Context, v Verdict) error {
	tx, err := m.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if err := appendVerdict(ctx, tx, m.t.verdicts, v, ""); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE `+m.t.submissions+` SET state = $2, reason = $3, updated_at = now()
		WHERE id = $1`, v.SubmissionID, state(v.Decision), v.Reason); err != nil {
		return fmt.Errorf("moderate: store state: %w", err)
	}
	return tx.Commit(ctx)
}

func appendVerdict(ctx context.Context, tx pgx.Tx, table string, v Verdict, reviewer string) error {
	_, err := tx.Exec(ctx, `
		INSERT INTO `+table+` (submission_id, decision, reason, model, prompt_version, confidence, reviewer)
		VALUES ($1,$2,$3,$4,$5,$6,$7)`,
		v.SubmissionID, string(v.Decision), v.Reason, v.Model, v.PromptVersion, v.Confidence, reviewer)
	if err != nil {
		return fmt.Errorf("moderate: append verdict: %w", err)
	}
	return nil
}

// state maps a decision to the submission's stored state.
func state(d Decision) string {
	switch d {
	case DecisionApprove:
		return "approved"
	case DecisionReject:
		return "rejected"
	default:
		return "held"
	}
}

func verdictSchema(theme bool) json.RawMessage {
	required := `["decision","reason","confidence"]`
	props := `"decision":{"type":"string","enum":["approve","reject","review"]},` +
		`"reason":{"type":"string"},"confidence":{"type":"number"}`
	if theme {
		required = `["decision","reason","confidence","theme"]`
		props += `,"theme":{"type":"string"}`
	}
	return json.RawMessage(`{"type":"object","additionalProperties":false,"required":` + required +
		`,"properties":{` + props + `}}`)
}

// themeSlug normalizes a model-chosen theme so duplicates collapse.
func themeSlug(in string) string {
	in = strings.ToLower(strings.TrimSpace(in))
	var b strings.Builder
	var dash bool
	for _, r := range in {
		switch {
		case r >= 'a' && r <= 'z', r >= '0' && r <= '9':
			b.WriteRune(r)
			dash = false
		default:
			if !dash && b.Len() > 0 {
				b.WriteByte('-')
				dash = true
			}
		}
	}
	return strings.Trim(b.String(), "-")
}

func truncate(s string, n int) string {
	if r := []rune(s); len(r) > n {
		return string(r[:n]) + "…"
	}
	return s
}
