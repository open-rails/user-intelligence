package embed

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/open-rails/user-intelligence/provider"
)

// Worker turns delivered documents into vectors. It is the only component
// that spends provider tokens on the index, so it is batched, leased and
// bounded: a document that keeps failing is dead-lettered instead of retried
// forever, and a document whose text has not changed is never re-embedded.
type Worker struct {
	Index       *Index
	Batch       int           // documents per provider call; 0 = 32
	Lease       time.Duration // claim window; 0 = 2m
	MaxAttempts int           // 0 = 5
	Interval    time.Duration // Run's idle pause; 0 = 5s
	Backoff     time.Duration // pause after a failed attempt; 0 = 30s
}

// Result counts one pass.
type Result struct {
	Claimed      int
	Embedded     int
	Failed       int
	DeadLettered int
}

type claim struct {
	key      Key
	model    Model
	text     string
	digest   string
	version  int64
	attempts int
}

func (w *Worker) batch() int {
	if w.Batch > 0 {
		return w.Batch
	}
	return 32
}

func (w *Worker) lease() time.Duration {
	if w.Lease > 0 {
		return w.Lease
	}
	return 2 * time.Minute
}

func (w *Worker) maxAttempts() int {
	if w.MaxAttempts > 0 {
		return w.MaxAttempts
	}
	return 5
}

func (w *Worker) backoff() time.Duration {
	if w.Backoff > 0 {
		return w.Backoff
	}
	return 30 * time.Second
}

// Run works until ctx ends, pausing Interval whenever a pass finds nothing.
func (w *Worker) Run(ctx context.Context) error {
	interval := w.Interval
	if interval <= 0 {
		interval = 5 * time.Second
	}
	for {
		res, err := w.RunOnce(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			w.Index.log.Warn("embed backfill pass failed", "error", err)
		}
		if res.Claimed > 0 && err == nil {
			continue // drain before pausing
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-time.After(interval):
		}
	}
}

// RunOnce claims one batch per model and embeds it.
func (w *Worker) RunOnce(ctx context.Context) (Result, error) {
	if w.Index == nil {
		return Result{}, fmt.Errorf("embed: worker needs an index")
	}
	if w.Index.provider == nil {
		return Result{}, fmt.Errorf("embed: no embedding provider is configured")
	}
	var total Result
	for _, m := range w.Index.models {
		res, err := w.runModel(ctx, m)
		total.Claimed += res.Claimed
		total.Embedded += res.Embedded
		total.Failed += res.Failed
		total.DeadLettered += res.DeadLettered
		if err != nil {
			return total, err
		}
	}
	return total, nil
}

func (w *Worker) runModel(ctx context.Context, m Model) (Result, error) {
	claims, err := w.claim(ctx, m)
	if err != nil || len(claims) == 0 {
		return Result{}, err
	}
	res := Result{Claimed: len(claims)}
	texts := make([]string, len(claims))
	for n, c := range claims {
		texts[n] = c.text
	}
	resp, perr := w.Index.provider.Embed(ctx, provider.EmbedRequest{Model: m.Name, Input: texts, Dimensions: m.Dims})
	if perr != nil {
		res.Failed = len(claims)
		res.DeadLettered = w.fail(ctx, claims, perr)
		return res, fmt.Errorf("embed: provider: %w", perr)
	}
	if len(resp.Vectors) != len(claims) {
		err := fmt.Errorf("provider returned %d vectors for %d documents", len(resp.Vectors), len(claims))
		res.Failed = len(claims)
		res.DeadLettered = w.fail(ctx, claims, err)
		return res, err
	}
	for n, c := range claims {
		vec := resp.Vectors[n]
		if len(vec) != m.Dims {
			err := fmt.Errorf("model %q returned %d dimensions, want %d", m.Name, len(vec), m.Dims)
			res.Failed++
			res.DeadLettered += w.fail(ctx, claims[n:n+1], err)
			continue
		}
		stored, err := w.store(ctx, c, normalize(vec))
		if err != nil {
			res.Failed++
			w.Index.log.Warn("embed store failed", "content_id", c.key.ContentID, "error", err)
			continue
		}
		if stored {
			res.Embedded++
		}
	}
	return res, nil
}

// claim leases a batch of stale documents. Attempts is incremented here, so a
// worker that dies mid-call still burns an attempt and the lease expires
// instead of stranding the row.
func (w *Worker) claim(ctx context.Context, m Model) ([]claim, error) {
	t := w.Index.tables.documents
	rows, err := w.Index.pool.Query(ctx, `
		WITH ready AS (
			SELECT tenant_id, content_kind, content_id, content_version_id, language, model
			FROM `+t+`
			WHERE tenant_id = $1 AND model = $2 AND deleted = false
			  AND (embedded_version IS NULL OR embedded_version < sink_version)
			  AND next_attempt_at <= now()
			ORDER BY next_attempt_at
			LIMIT $3
			FOR UPDATE SKIP LOCKED
		)
		UPDATE `+t+` d
		SET attempts = d.attempts + 1, next_attempt_at = now() + make_interval(secs => $4::double precision), updated_at = now()
		FROM ready r
		WHERE d.tenant_id = r.tenant_id AND d.content_kind = r.content_kind AND d.content_id = r.content_id
		  AND d.content_version_id = r.content_version_id AND d.language = r.language AND d.model = r.model
		RETURNING d.content_kind, d.content_id, d.content_version_id, d.language, d.text, d.text_digest,
		          d.sink_version, d.attempts`,
		w.Index.tenant, m.Name, w.batch(), w.lease().Seconds())
	if err != nil {
		return nil, fmt.Errorf("embed: claim: %w", err)
	}
	defer rows.Close()
	var out []claim
	for rows.Next() {
		c := claim{model: m, key: Key{Ref: Ref{TenantID: w.Index.tenant}}}
		if err := rows.Scan(&c.key.ContentKind, &c.key.ContentID, &c.key.ContentVersionID, &c.key.Language,
			&c.text, &c.digest, &c.version, &c.attempts); err != nil {
			return nil, err
		}
		out = append(out, c)
	}
	return out, rows.Err()
}

// store writes the vector only while the claimed delivery is still current: a
// newer document landed mid-flight means this vector is already stale.
func (w *Worker) store(ctx context.Context, c claim, vec []float32) (bool, error) {
	tag, err := w.Index.pool.Exec(ctx, `
		UPDATE `+w.Index.tables.documents+`
		SET embedding = $7::halfvec, embedded_version = $8, embedded_digest = $9, embedded_at = now(),
		    attempts = 0, next_attempt_at = now(), last_error = NULL, updated_at = now()
		WHERE tenant_id=$1 AND content_kind=$2 AND content_id=$3 AND content_version_id=$4 AND language=$5
		  AND model=$6 AND sink_version = $8 AND text_digest = $9 AND deleted = false`,
		c.key.TenantID, c.key.ContentKind, c.key.ContentID, c.key.ContentVersionID, c.key.Language,
		c.model.Name, vectorLiteral(vec), c.version, c.digest)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() == 1, nil
}

// fail records the error and dead-letters whatever has run out of attempts.
func (w *Worker) fail(ctx context.Context, claims []claim, cause error) int {
	if ctx.Err() != nil {
		ctx = context.WithoutCancel(ctx)
		var deadline context.CancelFunc
		ctx, deadline = context.WithTimeout(ctx, 10*time.Second)
		defer deadline()
	}
	msg := cause.Error()
	if len(msg) > 1000 {
		msg = msg[:1000]
	}
	var dead int
	for _, c := range claims {
		if c.attempts >= w.maxAttempts() {
			if err := w.deadLetter(ctx, c, msg); err != nil && !errors.Is(err, context.Canceled) {
				w.Index.log.Warn("embed dead-letter failed", "content_id", c.key.ContentID, "error", err)
				continue
			}
			dead++
			continue
		}
		if _, err := w.Index.pool.Exec(ctx, `
			UPDATE `+w.Index.tables.documents+`
			SET last_error = $7, next_attempt_at = now() + make_interval(secs => $8::double precision), updated_at = now()
			WHERE tenant_id=$1 AND content_kind=$2 AND content_id=$3 AND content_version_id=$4
			  AND language=$5 AND model=$6`,
			c.key.TenantID, c.key.ContentKind, c.key.ContentID, c.key.ContentVersionID, c.key.Language,
			c.model.Name, msg, w.backoff().Seconds()); err != nil {
			w.Index.log.Warn("embed failure record failed", "content_id", c.key.ContentID, "error", err)
		}
	}
	return dead
}

// deadLetter parks the document: the row stops being claimed until a new
// delivery resets its attempts, and an operator can see what never embedded.
func (w *Worker) deadLetter(ctx context.Context, c claim, msg string) error {
	tx, err := w.Index.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	if _, err := tx.Exec(ctx, `
		INSERT INTO `+w.Index.tables.deadLetters+`
			(tenant_id, content_kind, content_id, content_version_id, language, model, sink_version, attempts, error)
		VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9)
		ON CONFLICT (tenant_id, content_kind, content_id, content_version_id, language, model)
		DO UPDATE SET sink_version = EXCLUDED.sink_version, attempts = EXCLUDED.attempts,
		              error = EXCLUDED.error, failed_at = now()`,
		c.key.TenantID, c.key.ContentKind, c.key.ContentID, c.key.ContentVersionID, c.key.Language,
		c.model.Name, c.version, c.attempts, msg); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `
		UPDATE `+w.Index.tables.documents+`
		SET last_error = $7, next_attempt_at = now() + interval '24 hours', updated_at = now()
		WHERE tenant_id=$1 AND content_kind=$2 AND content_id=$3 AND content_version_id=$4
		  AND language=$5 AND model=$6`,
		c.key.TenantID, c.key.ContentKind, c.key.ContentID, c.key.ContentVersionID, c.key.Language,
		c.model.Name, msg); err != nil {
		return err
	}
	return tx.Commit(ctx)
}
