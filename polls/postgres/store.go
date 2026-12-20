// Package postgres stores single-select and multi-select polls on a host-owned
// PostgreSQL pool. Hosts migrate explicitly before use; this package never owns
// the host's pool.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/polls"
)

// Config binds a polls store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store persists and queries poll questions, options, and votes across scopes
// in one PostgreSQL schema.
type Store struct {
	pool      *pgxpool.Pool
	readPool  *pgxpool.Pool
	questions string
	options   string
	votes     string
	now       func() time.Time
}

// Compile-time checks that *Store satisfies all polls store interfaces.
var (
	_ polls.Store             = (*Store)(nil)
	_ polls.AdminStore        = (*Store)(nil)
	_ polls.QuestionPublisher = (*Store)(nil)
	_ polls.AppScopedCloser   = (*Store)(nil)
	_ polls.DraftDeleter      = (*Store)(nil)
	_ polls.QuestionUpdater   = (*Store)(nil)
	_ polls.QuestionReopener  = (*Store)(nil)
)

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", polls.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = pool
	}
	return &Store{
		pool:      pool,
		readPool:  readPool,
		questions: schema + `.poll_questions`,
		options:   schema + `.poll_options`,
		votes:     schema + `.poll_votes`,
		now:       now,
	}, nil
}

const questionColumns = `id::text,scope,app_id,question,language,max_choices,allow_vote_change,is_active,live_at,closes_at,subject_system,subject_type,subject_id,total_voters,created_at,updated_at`
const aliasedQuestionColumns = `q.id::text,q.scope,q.app_id,q.question,q.language,q.max_choices,q.allow_vote_change,q.is_active,q.live_at,q.closes_at,q.subject_system,q.subject_type,q.subject_id,q.total_voters,q.created_at,q.updated_at`

func (s *Store) optionsJSONSubquery(scopeExpr, qidExpr string) string {
	return `COALESCE((
	SELECT json_agg(
		json_build_object(
			'id', o.id::text,
			'question_id', o.question_id::text,
			'label', o.label,
			'image_key', o.image_key,
			'position', o.position,
			'vote_count', o.vote_count
		) ORDER BY o.position ASC, o.id ASC
	)
	FROM ` + s.options + ` o
	WHERE o.scope = ` + scopeExpr + ` AND o.question_id = ` + qidExpr + `
), '[]'::json)`
}

func finalizeQuestionStats(q *polls.Question) {
	if q.Options == nil {
		q.Options = []polls.Option{}
	}
	if q.ViewerChoices == nil {
		q.ViewerChoices = []string{}
	}
	var totalVotes int64
	for i := range q.Options {
		totalVotes += q.Options[i].VoteCount
		q.Options[i].VoterShare = polls.ComputeVoterShare(q.Options[i].VoteCount, q.TotalVoters)
	}
	q.TotalVotes = totalVotes
}

func scanHydratedQuestion(row pgx.Row, withChoices bool) (polls.Question, error) {
	var (
		q       polls.Question
		subSys  *string
		subType *string
		subID   *string
		optsRaw []byte
		choices []string
	)
	dest := []any{
		&q.ID,
		&q.Scope,
		&q.AppID,
		&q.Question,
		&q.Language,
		&q.MaxChoices,
		&q.AllowVoteChange,
		&q.IsActive,
		&q.LiveAt,
		&q.ClosesAt,
		&subSys,
		&subType,
		&subID,
		&q.TotalVoters,
		&q.CreatedAt,
		&q.UpdatedAt,
		&optsRaw,
	}
	if withChoices {
		dest = append(dest, &choices)
	}
	if err := row.Scan(dest...); err != nil {
		return polls.Question{}, err
	}
	q.LiveAt = q.LiveAt.UTC()
	q.CreatedAt = q.CreatedAt.UTC()
	q.UpdatedAt = q.UpdatedAt.UTC()
	if q.ClosesAt != nil {
		c := q.ClosesAt.UTC()
		q.ClosesAt = &c
	}
	if subID != nil && subSys != nil && subType != nil {
		q.Subject = &polls.Subject{System: *subSys, Type: *subType, ID: *subID}
	}
	if len(optsRaw) > 0 {
		if err := json.Unmarshal(optsRaw, &q.Options); err != nil {
			return polls.Question{}, fmt.Errorf("polls: decode options: %w", err)
		}
	}
	q.ViewerChoices = choices
	finalizeQuestionStats(&q)
	return q, nil
}

func scanQuestion(row pgx.Row) (polls.Question, error) {
	var q polls.Question
	var subSys, subType, subID *string
	err := row.Scan(
		&q.ID,
		&q.Scope,
		&q.AppID,
		&q.Question,
		&q.Language,
		&q.MaxChoices,
		&q.AllowVoteChange,
		&q.IsActive,
		&q.LiveAt,
		&q.ClosesAt,
		&subSys,
		&subType,
		&subID,
		&q.TotalVoters,
		&q.CreatedAt,
		&q.UpdatedAt,
	)
	if err != nil {
		return polls.Question{}, err
	}
	q.LiveAt = q.LiveAt.UTC()
	q.CreatedAt = q.CreatedAt.UTC()
	q.UpdatedAt = q.UpdatedAt.UTC()
	if q.ClosesAt != nil {
		c := q.ClosesAt.UTC()
		q.ClosesAt = &c
	}
	if subID != nil && subSys != nil && subType != nil {
		q.Subject = &polls.Subject{System: *subSys, Type: *subType, ID: *subID}
	}
	q.Options = []polls.Option{}
	q.ViewerChoices = []string{}
	return q, nil
}

// CreateQuestion validates and creates a poll question and its ordered options
// atomically in a single transaction.
func (s *Store) CreateQuestion(ctx context.Context, in polls.CreateQuestionInput) (polls.Question, error) {
	in, err := polls.ValidateCreateQuestion(in)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	liveAt := in.LiveAt
	if liveAt.IsZero() {
		liveAt = now
	}
	if in.ClosesAt != nil && !in.ClosesAt.After(liveAt) {
		return polls.Question{}, fmt.Errorf("%w: closes_at must be after live_at", polls.ErrInvalid)
	}

	var idArg, subSys, subType, subID any
	if in.ID != "" {
		idArg = in.ID
	}
	if in.Subject != nil {
		subSys, subType, subID = in.Subject.System, in.Subject.Type, in.Subject.ID
	}

	var created polls.Question
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q, err := scanQuestion(tx.QueryRow(ctx,
			`INSERT INTO `+s.questions+` (
	scope,app_id,id,question,language,max_choices,allow_vote_change,is_active,
	live_at,closes_at,subject_system,subject_type,subject_id,created_at,updated_at
) VALUES (
	$1,$2,coalesce($3::uuid,uuidv7()),$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$14
) RETURNING `+questionColumns,
			in.Scope, in.AppID, idArg, in.Question, in.Language, in.MaxChoices, in.AllowVoteChange, *in.IsActive,
			liveAt, in.ClosesAt, subSys, subType, subID, now,
		))
		if err != nil {
			return fmt.Errorf("polls: create question: %w", err)
		}

		optIDs := make([]*string, len(in.Options))
		optPositions := make([]int, len(in.Options))
		optLabels := make([]string, len(in.Options))
		optImageKeys := make([]string, len(in.Options))
		for i, o := range in.Options {
			if o.ID != "" {
				id := o.ID
				optIDs[i] = &id
			}
			optPositions[i] = i
			optLabels[i] = o.Label
			optImageKeys[i] = o.ImageKey
		}
		optRows, err := tx.Query(ctx,
			`INSERT INTO `+s.options+` (scope,id,question_id,position,label,image_key)
SELECT $1, coalesce(v.id, uuidv7()), $2, v.pos, v.label, v.image_key
FROM unnest($3::uuid[], $4::int[], $5::text[], $6::text[]) AS v(id, pos, label, image_key)
RETURNING id::text,question_id::text,label,image_key,position`,
			q.Scope, q.ID, optIDs, optPositions, optLabels, optImageKeys,
		)
		if err != nil {
			return fmt.Errorf("polls: create options: %w", err)
		}
		opts, err := pgx.CollectRows(optRows, func(row pgx.CollectableRow) (polls.Option, error) {
			var opt polls.Option
			err := row.Scan(&opt.ID, &opt.QuestionID, &opt.Label, &opt.ImageKey, &opt.Position)
			return opt, err
		})
		if err != nil {
			return fmt.Errorf("polls: scan created options: %w", err)
		}
		q.Options = opts
		created = q
		return nil
	})
	if err != nil {
		return polls.Question{}, err
	}
	return created, nil
}

// CloseQuestion marks a question inactive and closes it immediately, returning
// the updated question with final counts in 1 round-trip.
func (s *Store) CloseQuestion(ctx context.Context, scope, questionID string) (polls.Question, error) {
	return s.CloseQuestionForApp(ctx, scope, "", questionID)
}

// CloseQuestionForApp marks a question inactive and closes it immediately,
// enforcing app_id isolation when appID is non-empty.
func (s *Store) CloseQuestionForApp(ctx context.Context, scope, appID, questionID string) (polls.Question, error) {
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return polls.Question{}, err
	}
	appID, err = polls.ValidateAppID(appID)
	if err != nil {
		return polls.Question{}, err
	}
	qid, err := polls.ValidateUUID("question_id", questionID)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	args := []any{scope, qid, now}
	where := `scope = $1 AND id = $2 AND deleted_at IS NULL`
	if appID != "" {
		args = append(args, appID)
		where += ` AND app_id = $4`
	}

	closed, err := scanHydratedQuestion(s.pool.QueryRow(ctx,
		`WITH upd AS (
	UPDATE `+s.questions+`
	SET is_active = false,
	    live_at = CASE
	        WHEN (closes_at IS NULL OR closes_at > $3) AND $3 <= live_at THEN $3 - interval '1 microsecond'
	        ELSE live_at
	    END,
	    closes_at = CASE
	        WHEN closes_at IS NOT NULL AND closes_at <= $3 THEN closes_at
	        ELSE $3
	    END,
	    updated_at = $3
	WHERE `+where+`
	RETURNING `+questionColumns+`
)
SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id::uuid")+`
FROM upd q`,
		args...,
	), false)
	if errors.Is(err, pgx.ErrNoRows) {
		return polls.Question{}, polls.ErrNotFound
	}
	if err != nil {
		return polls.Question{}, fmt.Errorf("polls: close question: %w", err)
	}
	return closed, nil
}

// PublishQuestion transitions an unpublished draft (is_active=false AND
// closes_at IS NULL AND deleted_at IS NULL) to active (is_active=true),
// advancing live_at to now when live_at is in the past or at now while
// preserving future scheduled live_at values. Enforces app_id when non-empty.
// Returns polls.ErrNotFound if the question does not exist in scope/app, or
// polls.ErrNotDraft if it is already active or closed.
func (s *Store) PublishQuestion(ctx context.Context, scope, appID, questionID string) (polls.Question, error) {
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return polls.Question{}, err
	}
	appID, err = polls.ValidateAppID(appID)
	if err != nil {
		return polls.Question{}, err
	}
	qid, err := polls.ValidateUUID("question_id", questionID)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	args := []any{scope, qid, now}
	where := `scope = $1 AND id = $2 AND deleted_at IS NULL AND is_active = false AND closes_at IS NULL`
	if appID != "" {
		args = append(args, appID)
		where += ` AND app_id = $4`
	}

	published, err := scanHydratedQuestion(s.pool.QueryRow(ctx,
		`WITH upd AS (
	UPDATE `+s.questions+`
	SET is_active = true,
	    live_at = CASE WHEN live_at <= $3 THEN $3 ELSE live_at END,
	    updated_at = $3
	WHERE `+where+`
	RETURNING `+questionColumns+`
)
SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id::uuid")+`
FROM upd q`,
		args...,
	), false)
	if errors.Is(err, pgx.ErrNoRows) {
		exists, checkErr := s.questionExists(ctx, scope, appID, qid)
		if checkErr != nil {
			return polls.Question{}, fmt.Errorf("polls: check publish target: %w", checkErr)
		}
		if exists {
			return polls.Question{}, polls.ErrNotDraft
		}
		return polls.Question{}, polls.ErrNotFound
	}
	if err != nil {
		return polls.Question{}, fmt.Errorf("polls: publish question: %w", err)
	}
	return published, nil
}

// DeleteDraftQuestion soft-deletes an unpublished zero-vote draft question
// (is_active=false AND closes_at IS NULL AND total_voters = 0). Enforces
// app_id when non-empty. Returns polls.ErrNotFound if missing or
// polls.ErrNotDraft if active, closed, or already carrying votes.
func (s *Store) DeleteDraftQuestion(ctx context.Context, scope, appID, questionID string) error {
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return err
	}
	appID, err = polls.ValidateAppID(appID)
	if err != nil {
		return err
	}
	qid, err := polls.ValidateUUID("question_id", questionID)
	if err != nil {
		return err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	args := []any{scope, qid, now}
	where := `scope = $1 AND id = $2 AND deleted_at IS NULL AND is_active = false AND closes_at IS NULL AND total_voters = 0`
	if appID != "" {
		args = append(args, appID)
		where += ` AND app_id = $4`
	}

	tag, err := s.pool.Exec(ctx,
		`UPDATE `+s.questions+` SET deleted_at = $3, updated_at = $3 WHERE `+where,
		args...,
	)
	if err != nil {
		return fmt.Errorf("polls: delete draft question: %w", err)
	}
	if tag.RowsAffected() > 0 {
		return nil
	}
	exists, checkErr := s.questionExists(ctx, scope, appID, qid)
	if checkErr != nil {
		return fmt.Errorf("polls: check delete draft target: %w", checkErr)
	}
	if exists {
		return polls.ErrNotDraft
	}
	return polls.ErrNotFound
}

// UpdateQuestion updates an existing non-deleted poll question atomically in a
// single transaction. Metadata fields (Question, Language, AllowVoteChange,
// ClosesAt) may be edited subject to state invariants; Options and MaxChoices
// may only be edited on unpublished zero-vote drafts so live or voted polls
// never corrupt existing vote records.
func (s *Store) UpdateQuestion(ctx context.Context, in polls.UpdateQuestionInput) (polls.Question, error) {
	in, err := polls.ValidateUpdateQuestion(in)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	var updated polls.Question
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		loadArgs := []any{in.Scope, in.QuestionID}
		loadWhere := `q.scope=$1 AND q.id=$2 AND q.deleted_at IS NULL`
		if in.AppID != "" {
			loadArgs = append(loadArgs, in.AppID)
			loadWhere += ` AND q.app_id=$3`
		}
		q, err := scanHydratedQuestion(tx.QueryRow(ctx,
			`SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id")+`
FROM `+s.questions+` q
WHERE `+loadWhere+`
FOR NO KEY UPDATE OF q`,
			loadArgs...,
		), false)
		if errors.Is(err, pgx.ErrNoRows) {
			return polls.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("polls: load question for update: %w", err)
		}

		isDraft := !q.IsActive && q.ClosesAt == nil && q.TotalVoters == 0
		if (in.Options != nil || in.MaxChoices != nil) && !isDraft {
			return polls.ErrNotDraft
		}

		question := q.Question
		if in.Question != nil {
			question = *in.Question
		}
		language := q.Language
		if in.Language != nil {
			language = *in.Language
		}
		allowVoteChange := q.AllowVoteChange
		if in.AllowVoteChange != nil {
			allowVoteChange = *in.AllowVoteChange
		}
		maxChoices := q.MaxChoices
		if in.MaxChoices != nil {
			maxChoices = *in.MaxChoices
		}
		optCount := len(q.Options)
		if in.Options != nil {
			optCount = len(in.Options)
		}
		if maxChoices < 1 || maxChoices > optCount {
			return fmt.Errorf("%w: max_choices must be between 1 and %d", polls.ErrInvalid, optCount)
		}

		closesAt := q.ClosesAt
		if in.ClosesAt.Set {
			if in.ClosesAt.Value == nil {
				if !q.IsActive && q.ClosesAt != nil {
					return fmt.Errorf("%w: cannot clear closes_at on a closed poll; reopen instead", polls.ErrInvalid)
				}
				closesAt = nil
			} else {
				if !q.IsActive && q.ClosesAt == nil {
					return fmt.Errorf("%w: cannot set closes_at on a draft poll", polls.ErrInvalid)
				}
				if !in.ClosesAt.Value.After(q.LiveAt) {
					return fmt.Errorf("%w: closes_at must be after live_at", polls.ErrInvalid)
				}
				c := *in.ClosesAt.Value
				closesAt = &c
			}
		}

		updArgs := []any{in.Scope, in.QuestionID, question, language, maxChoices, allowVoteChange, closesAt, now}
		updWhere := `scope=$1 AND id=$2 AND deleted_at IS NULL`
		if in.AppID != "" {
			updArgs = append(updArgs, in.AppID)
			updWhere += ` AND app_id=$9`
		}
		res, err := scanQuestion(tx.QueryRow(ctx,
			`UPDATE `+s.questions+`
SET question=$3, language=$4, max_choices=$5, allow_vote_change=$6, closes_at=$7, updated_at=$8
WHERE `+updWhere+`
RETURNING `+questionColumns,
			updArgs...,
		))
		if err != nil {
			return fmt.Errorf("polls: update question: %w", err)
		}

		if in.Options != nil {
			if _, err := tx.Exec(ctx, `DELETE FROM `+s.options+` WHERE scope=$1 AND question_id=$2`, in.Scope, in.QuestionID); err != nil {
				return fmt.Errorf("polls: replace options delete: %w", err)
			}
			optIDs := make([]*string, len(in.Options))
			optPositions := make([]int, len(in.Options))
			optLabels := make([]string, len(in.Options))
			optImageKeys := make([]string, len(in.Options))
			for i, o := range in.Options {
				if o.ID != "" {
					id := o.ID
					optIDs[i] = &id
				}
				optPositions[i] = i
				optLabels[i] = o.Label
				optImageKeys[i] = o.ImageKey
			}
			optRows, err := tx.Query(ctx,
				`INSERT INTO `+s.options+` (scope,id,question_id,position,label,image_key)
SELECT $1, coalesce(v.id, uuidv7()), $2, v.pos, v.label, v.image_key
FROM unnest($3::uuid[], $4::int[], $5::text[], $6::text[]) AS v(id, pos, label, image_key)
RETURNING id::text,question_id::text,label,image_key,position`,
				res.Scope, res.ID, optIDs, optPositions, optLabels, optImageKeys,
			)
			if err != nil {
				return fmt.Errorf("polls: replace options insert: %w", err)
			}
			opts, err := pgx.CollectRows(optRows, func(row pgx.CollectableRow) (polls.Option, error) {
				var opt polls.Option
				err := row.Scan(&opt.ID, &opt.QuestionID, &opt.Label, &opt.ImageKey, &opt.Position)
				return opt, err
			})
			if err != nil {
				return fmt.Errorf("polls: scan replaced options: %w", err)
			}
			res.Options = opts
		} else {
			res.Options = q.Options
		}
		finalizeQuestionStats(&res)
		updated = res
		return nil
	})
	if err != nil {
		return polls.Question{}, err
	}
	return updated, nil
}

// ReopenQuestion transitions a closed poll (closes_at IS NOT NULL AND
// (is_active = false OR closes_at <= now)) back to active (is_active = true),
// clearing closes_at if it is in the past or setting an optional future
// closes_at. Enforces app_id when non-empty. Returns polls.ErrNotFound if
// missing or polls.ErrNotClosed if the poll is a draft or already open.
func (s *Store) ReopenQuestion(ctx context.Context, scope, appID, questionID string, closesAt *time.Time) (polls.Question, error) {
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return polls.Question{}, err
	}
	appID, err = polls.ValidateAppID(appID)
	if err != nil {
		return polls.Question{}, err
	}
	qid, err := polls.ValidateUUID("question_id", questionID)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	var closesArg *time.Time
	if closesAt != nil {
		if closesAt.IsZero() {
			return polls.Question{}, fmt.Errorf("%w: closes_at must be nonzero when set", polls.ErrInvalid)
		}
		c := closesAt.UTC().Truncate(time.Microsecond)
		if !c.After(now) {
			return polls.Question{}, fmt.Errorf("%w: closes_at must be in the future", polls.ErrInvalid)
		}
		closesArg = &c
	}

	args := []any{scope, qid, now, closesArg}
	where := `scope = $1 AND id = $2 AND deleted_at IS NULL AND closes_at IS NOT NULL AND (is_active = false OR closes_at <= $3)`
	if appID != "" {
		args = append(args, appID)
		where += ` AND app_id = $5`
	}

	reopened, err := scanHydratedQuestion(s.pool.QueryRow(ctx,
		`WITH upd AS (
	UPDATE `+s.questions+`
	SET is_active = true,
	    closes_at = CASE
	        WHEN $4::timestamptz IS NOT NULL THEN $4::timestamptz
	        WHEN closes_at IS NOT NULL AND closes_at <= $3 THEN NULL
	        ELSE closes_at
	    END,
	    updated_at = $3
	WHERE `+where+`
	RETURNING `+questionColumns+`
)
SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id::uuid")+`
FROM upd q`,
		args...,
	), false)
	if errors.Is(err, pgx.ErrNoRows) {
		exists, checkErr := s.questionExists(ctx, scope, appID, qid)
		if checkErr != nil {
			return polls.Question{}, fmt.Errorf("polls: check reopen target: %w", checkErr)
		}
		if exists {
			return polls.Question{}, polls.ErrNotClosed
		}
		return polls.Question{}, polls.ErrNotFound
	}
	if err != nil {
		return polls.Question{}, fmt.Errorf("polls: reopen question: %w", err)
	}
	return reopened, nil
}

func (s *Store) questionExists(ctx context.Context, scope, appID, qid string) (bool, error) {
	args := []any{scope, qid}
	where := `scope = $1 AND id = $2 AND deleted_at IS NULL`
	if appID != "" {
		args = append(args, appID)
		where += ` AND app_id = $3`
	}
	var exists bool
	err := s.pool.QueryRow(ctx, `SELECT EXISTS(SELECT 1 FROM `+s.questions+` WHERE `+where+`)`, args...).Scan(&exists)
	return exists, err
}

// GetQuestion returns one non-deleted question in scope with option counts,
// unique voter totals, voter shares, and viewer_choices in 1 read-pool query.
func (s *Store) GetQuestion(ctx context.Context, scope, questionID string, viewer polls.ViewerRef) (polls.Question, error) {
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return polls.Question{}, err
	}
	qid, err := polls.ValidateUUID("question_id", questionID)
	if err != nil {
		return polls.Question{}, err
	}
	uid, vhash, err := polls.ValidateViewerRef(scope, viewer)
	if err != nil {
		return polls.Question{}, err
	}
	appID, err := polls.ValidateAppID(viewer.AppID)
	if err != nil {
		return polls.Question{}, err
	}

	args := []any{scope, qid}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	choicesExpr := `'{}'::text[]`
	if uid != "" {
		uidArg := arg(uid)
		choicesExpr = `COALESCE(ARRAY(
	SELECT v.option_id::text
	FROM ` + s.votes + ` v
	JOIN ` + s.options + ` o ON o.scope = v.scope AND o.id = v.option_id
	WHERE v.scope = q.scope AND v.question_id = q.id AND v.user_id = ` + uidArg + `
	ORDER BY o.position ASC, o.id ASC
), '{}'::text[])`
	} else if len(vhash) > 0 {
		vhashArg := arg(vhash)
		choicesExpr = `COALESCE(ARRAY(
	SELECT v.option_id::text
	FROM ` + s.votes + ` v
	JOIN ` + s.options + ` o ON o.scope = v.scope AND o.id = v.option_id
	WHERE v.scope = q.scope AND v.question_id = q.id AND v.visitor_hash = ` + vhashArg + `
	ORDER BY o.position ASC, o.id ASC
), '{}'::text[])`
	}
	where := `q.scope=$1 AND q.id=$2 AND q.deleted_at IS NULL`
	if appID != "" {
		where += ` AND q.app_id=` + arg(appID)
	}

	q, err := scanHydratedQuestion(s.readPool.QueryRow(ctx,
		`SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id")+`, `+choicesExpr+`
FROM `+s.questions+` q
WHERE `+where,
		args...,
	), true)
	if errors.Is(err, pgx.ErrNoRows) {
		return polls.Question{}, polls.ErrNotFound
	}
	if err != nil {
		return polls.Question{}, fmt.Errorf("polls: get question: %w", err)
	}
	return q, nil
}

// ListQuestions lists a newest-first cursor-paginated page of questions in
// scope (ordered live_at DESC, id DESC), defaulting to active, live, open
// questions with exact vote stats and viewer_choices.
func (s *Store) ListQuestions(ctx context.Context, opts polls.ListQuestionsOptions) (polls.QuestionPage, error) {
	page := polls.QuestionPage{Items: []polls.Question{}}
	scope, err := polls.ValidateScope(opts.Scope)
	if err != nil {
		return page, err
	}
	appID, err := polls.ValidateAppID(opts.AppID)
	if err != nil {
		return page, err
	}
	lang, err := polls.ValidateLanguage(opts.Language)
	if err != nil {
		return page, err
	}
	subj, err := polls.ValidateSubject(opts.Subject)
	if err != nil {
		return page, err
	}
	uid, vhash, err := polls.ValidateViewerRef(scope, opts.Viewer)
	if err != nil {
		return page, err
	}
	if opts.Limit < 0 || opts.Limit > polls.MaxListLimit {
		return page, fmt.Errorf("%w: limit must be 0-%d", polls.ErrInvalid, polls.MaxListLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = polls.DefaultListLimit
	}

	monthStart, monthEnd, monthCanonical, err := polls.ParseMonth(opts.Month)
	if err != nil {
		return page, err
	}
	fp := polls.QuestionFilterFingerprintWithApp(appID, lang, subj, opts.IncludeClosed, opts.IncludeInactive, monthCanonical)
	var cur *polls.QuestionCursor
	if rawCur := opts.Cursor; rawCur != "" {
		c, cerr := polls.DecodeQuestionCursor(rawCur, scope, fp)
		if cerr != nil {
			return page, cerr
		}
		cur = &c
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND deleted_at IS NULL`
	if appID != "" {
		where += ` AND app_id=` + arg(appID)
	}
	if !opts.IncludeInactive {
		where += ` AND live_at<=` + arg(now)
		if opts.IncludeClosed {
			// Match customer GetQuestion visibility: include active and closed
			// polls (closes_at IS NOT NULL) while hiding unpublished drafts
			// (is_active=false AND closes_at IS NULL).
			where += ` AND (is_active=true OR closes_at IS NOT NULL)`
		} else {
			where += ` AND is_active=true`
		}
	}
	if !opts.IncludeClosed {
		where += ` AND (closes_at IS NULL OR closes_at>` + arg(now) + `)`
	}
	if monthCanonical != "" {
		where += ` AND live_at>=` + arg(monthStart) + ` AND live_at<` + arg(monthEnd)
	}
	if lang != "" {
		where += ` AND language=` + arg(lang)
	}
	if subj != nil {
		where += ` AND subject_system=` + arg(subj.System) +
			` AND subject_type=` + arg(subj.Type) +
			` AND subject_id=` + arg(subj.ID)
	}
	if cur != nil {
		where += ` AND (live_at, id) < (` + arg(cur.LiveAt) + `::timestamptz, ` + arg(cur.ID) + `::uuid)`
	}

	choicesExpr := `'{}'::text[]`
	if uid != "" {
		uidArg := arg(uid)
		choicesExpr = `COALESCE(ARRAY(
	SELECT v.option_id::text
	FROM ` + s.votes + ` v
	JOIN ` + s.options + ` o ON o.scope = v.scope AND o.id = v.option_id
	WHERE v.scope = q.scope AND v.question_id = q.id::uuid AND v.user_id = ` + uidArg + `
	ORDER BY o.position ASC, o.id ASC
), '{}'::text[])`
	} else if len(vhash) > 0 {
		vhashArg := arg(vhash)
		choicesExpr = `COALESCE(ARRAY(
	SELECT v.option_id::text
	FROM ` + s.votes + ` v
	JOIN ` + s.options + ` o ON o.scope = v.scope AND o.id = v.option_id
	WHERE v.scope = q.scope AND v.question_id = q.id::uuid AND v.visitor_hash = ` + vhashArg + `
	ORDER BY o.position ASC, o.id ASC
), '{}'::text[])`
	}
	limitArg := arg(limit + 1)

	rows, err := s.readPool.Query(ctx,
		`WITH page AS (
	SELECT `+questionColumns+`
	FROM `+s.questions+`
	WHERE `+where+`
	ORDER BY live_at DESC, id DESC
	LIMIT `+limitArg+`
)
SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id::uuid")+`, `+choicesExpr+`
FROM page q
ORDER BY q.live_at DESC, q.id DESC`,
		args...,
	)
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, fmt.Errorf("polls: list questions: %w", err)
	}
	out, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (polls.Question, error) {
		return scanHydratedQuestion(row, true)
	})
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, fmt.Errorf("polls: list questions scan: %w", err)
	}
	if len(out) > limit {
		out = out[:limit]
		last := out[limit-1]
		page.NextCursor = polls.EncodeQuestionCursor(scope, fp, last.LiveAt, last.ID)
		page.HasMore = true
	}
	if out == nil {
		out = []polls.Question{}
	}
	page.Items = out
	return page, nil
}

// Vote atomically records or replaces a viewer's option selections inside a
// single Postgres transaction. It acquires FOR NO KEY UPDATE on the question
// row so concurrent submissions serialize cleanly while maintaining exact
// denormalized total_voters and per-option vote_count totals without deadlocks.
func (s *Store) Vote(ctx context.Context, in polls.VoteInput) (polls.Question, error) {
	v, err := polls.ValidateVote(in)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	var updated polls.Question
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		loadArgs := []any{v.Scope, v.QuestionID}
		loadWhere := `q.scope=$1 AND q.id=$2 AND q.deleted_at IS NULL`
		if v.AppID != "" {
			loadArgs = append(loadArgs, v.AppID)
			loadWhere += ` AND q.app_id=$3`
		}
		q, err := scanHydratedQuestion(tx.QueryRow(ctx,
			`SELECT `+aliasedQuestionColumns+`, `+s.optionsJSONSubquery("q.scope", "q.id")+`
FROM `+s.questions+` q
WHERE `+loadWhere+`
FOR NO KEY UPDATE OF q`,
			loadArgs...,
		), false)
		if errors.Is(err, pgx.ErrNoRows) {
			return polls.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("polls: load question for vote: %w", err)
		}

		if !q.IsOpen(now) {
			return polls.ErrPollClosed
		}
		if len(v.OptionIDs) > q.MaxChoices {
			return fmt.Errorf("%w: selected %d, max_choices is %d", polls.ErrTooManyChoices, len(v.OptionIDs), q.MaxChoices)
		}

		// Verify all submitted option IDs belong to this question in this scope.
		validOpts := make(map[string]int, len(q.Options))
		for i, opt := range q.Options {
			validOpts[opt.ID] = i
		}
		selectedSet := make(map[string]struct{}, len(v.OptionIDs))
		for _, oid := range v.OptionIDs {
			if _, ok := validOpts[oid]; !ok {
				return fmt.Errorf("%w: option %q does not belong to question", polls.ErrInvalidOption, oid)
			}
			selectedSet[oid] = struct{}{}
		}

		// Check or clear existing selections for this actor using the
		// (scope, question_id, user_id|visitor_hash) partial indexes.
		var prevOptionIDs []string
		var hadPrev bool
		if !q.AllowVoteChange {
			var exists bool
			if v.UserID != "" {
				err = tx.QueryRow(ctx,
					`SELECT EXISTS(SELECT 1 FROM `+s.votes+` WHERE scope=$1 AND question_id=$2 AND user_id=$3)`,
					v.Scope, v.QuestionID, v.UserID,
				).Scan(&exists)
			} else {
				err = tx.QueryRow(ctx,
					`SELECT EXISTS(SELECT 1 FROM `+s.votes+` WHERE scope=$1 AND question_id=$2 AND visitor_hash=$3)`,
					v.Scope, v.QuestionID, v.VisitorHash,
				).Scan(&exists)
			}
			if err != nil {
				return fmt.Errorf("polls: check existing vote: %w", err)
			}
			if exists {
				return polls.ErrAlreadyVoted
			}
		} else {
			var delRows pgx.Rows
			if v.UserID != "" {
				delRows, err = tx.Query(ctx,
					`DELETE FROM `+s.votes+` WHERE scope=$1 AND question_id=$2 AND user_id=$3 RETURNING option_id::text`,
					v.Scope, v.QuestionID, v.UserID,
				)
			} else {
				delRows, err = tx.Query(ctx,
					`DELETE FROM `+s.votes+` WHERE scope=$1 AND question_id=$2 AND visitor_hash=$3 RETURNING option_id::text`,
					v.Scope, v.QuestionID, v.VisitorHash,
				)
			}
			if err != nil {
				return fmt.Errorf("polls: clear previous vote: %w", err)
			}
			prevOptionIDs, err = pgx.CollectRows(delRows, pgx.RowTo[string])
			if err != nil {
				return fmt.Errorf("polls: scan previous vote: %w", err)
			}
			hadPrev = len(prevOptionIDs) > 0
		}

		// Compute exact net vote_count deltas for affected options.
		deltas := make(map[string]int64, len(prevOptionIDs)+len(v.OptionIDs))
		for _, oid := range prevOptionIDs {
			deltas[oid]--
		}
		for _, oid := range v.OptionIDs {
			deltas[oid]++
		}
		changedIDs := make([]string, 0, len(deltas))
		for oid, d := range deltas {
			if d != 0 {
				changedIDs = append(changedIDs, oid)
			}
		}
		slices.Sort(changedIDs)
		changedDeltas := make([]int64, len(changedIDs))
		for i, oid := range changedIDs {
			changedDeltas[i] = deltas[oid]
		}

		var userArg, visitorArg any
		if v.UserID != "" {
			userArg = v.UserID
		} else {
			visitorArg = v.VisitorHash
		}
		var voterDelta int64
		if !hadPrev {
			voterDelta = 1
		}

		// Insert votes, update affected option vote_counts, and increment
		// total_voters in 1 CTE returning the updated counts directly.
		var updatedOptsRaw []byte
		if err := tx.QueryRow(ctx,
			`WITH ins_votes AS (
	INSERT INTO `+s.votes+` (scope,question_id,option_id,user_id,visitor_hash,created_at)
	SELECT $1,$2,oid,$4,$5,$6 FROM unnest($3::uuid[]) AS oid
),
opt_upd AS (
	UPDATE `+s.options+` o
	SET vote_count = o.vote_count + d.delta
	FROM unnest($7::uuid[], $8::bigint[]) AS d(option_id, delta)
	WHERE o.scope = $1 AND o.question_id = $2 AND o.id = d.option_id
	RETURNING o.id::text AS id, o.vote_count
),
q_upd AS (
	UPDATE `+s.questions+`
	SET total_voters = total_voters + $9::bigint
	WHERE scope = $1 AND id = $2 AND $9::bigint > 0
	RETURNING total_voters
)
SELECT
	COALESCE((SELECT total_voters FROM q_upd), $10::bigint),
	COALESCE((SELECT json_agg(json_build_object('id', id, 'vote_count', vote_count)) FROM opt_upd), '[]'::json)`,
			v.Scope, v.QuestionID, v.OptionIDs, userArg, visitorArg, now,
			changedIDs, changedDeltas, voterDelta, q.TotalVoters,
		).Scan(&q.TotalVoters, &updatedOptsRaw); err != nil {
			return fmt.Errorf("polls: apply vote: %w", err)
		}

		var optCounts []struct {
			ID        string `json:"id"`
			VoteCount int64  `json:"vote_count"`
		}
		if len(updatedOptsRaw) > 0 {
			if err := json.Unmarshal(updatedOptsRaw, &optCounts); err != nil {
				return fmt.Errorf("polls: decode updated vote counts: %w", err)
			}
		}
		for _, oc := range optCounts {
			if idx, ok := validOpts[oc.ID]; ok {
				q.Options[idx].VoteCount = oc.VoteCount
			}
		}
		q.ViewerChoices = make([]string, 0, len(selectedSet))
		for _, opt := range q.Options {
			if _, ok := selectedSet[opt.ID]; ok {
				q.ViewerChoices = append(q.ViewerChoices, opt.ID)
			}
		}
		finalizeQuestionStats(&q)
		updated = q
		return nil
	})
	if err != nil {
		return polls.Question{}, err
	}
	return updated, nil
}

// EraseUserTx atomically deletes all poll votes cast by userID in scope and
// decrements the affected questions' total_voters and options' vote_count
// inside the host's account-erasure transaction. Satisfies inbox.UserEraser.
func (s *Store) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", polls.ErrInvalid)
	}
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return err
	}
	uid, err := polls.ValidateUserID(userID)
	if err != nil {
		return err
	}

	// Lock affected questions in canonical ID order first so concurrent Vote
	// and EraseUserTx transactions never invert lock acquisition order.
	lockRows, err := tx.Query(ctx,
		`SELECT id::text FROM `+s.questions+`
WHERE scope = $1
  AND id IN (SELECT DISTINCT question_id FROM `+s.votes+` WHERE scope = $1 AND user_id = $2)
ORDER BY id ASC
FOR NO KEY UPDATE`,
		scope, uid,
	)
	if err != nil {
		return fmt.Errorf("polls: lock questions for erasure: %w", err)
	}
	lockedIDs, err := pgx.CollectRows(lockRows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("polls: lock questions rows: %w", err)
	}
	if len(lockedIDs) == 0 {
		return nil
	}

	if _, err := tx.Exec(ctx,
		`WITH deleted AS (
	DELETE FROM `+s.votes+`
	WHERE scope = $1 AND user_id = $2 AND question_id = ANY($3::uuid[])
	RETURNING question_id, option_id
),
opt_dec AS (
	UPDATE `+s.options+` o
	SET vote_count = o.vote_count - d.cnt
	FROM (
		SELECT option_id, count(*)::bigint AS cnt
		FROM deleted
		GROUP BY option_id
	) d
	WHERE o.scope = $1 AND o.id = d.option_id
)
UPDATE `+s.questions+` q
SET total_voters = q.total_voters - 1
FROM (
	SELECT DISTINCT question_id
	FROM deleted
) d
WHERE q.scope = $1 AND q.id = d.question_id`,
		scope, uid, lockedIDs,
	); err != nil {
		return fmt.Errorf("polls: erase votes: %w", err)
	}
	return nil
}

// EraseVisitorHashesTx atomically deletes anonymous pre-login poll votes
// matching any of hashes (32-byte SHA-256 digests from polls.HashVisitor) in
// scope and decrements the affected questions' total_voters and options'
// vote_count inside the host's account-erasure transaction.
func (s *Store) EraseVisitorHashesTx(ctx context.Context, tx pgx.Tx, scope string, hashes [][]byte) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", polls.ErrInvalid)
	}
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(hashes) == 0 {
		return nil
	}
	unique := make([][]byte, 0, len(hashes))
	seen := make(map[string]struct{}, len(hashes))
	for _, h := range hashes {
		if len(h) != 32 {
			return fmt.Errorf("%w: visitor hash must be 32 bytes", polls.ErrInvalid)
		}
		key := string(h)
		if _, dup := seen[key]; dup {
			continue
		}
		seen[key] = struct{}{}
		cp := make([]byte, 32)
		copy(cp, h)
		unique = append(unique, cp)
	}

	// Lock affected questions in canonical ID order first so concurrent Vote
	// and erasure transactions never invert lock acquisition order.
	lockRows, err := tx.Query(ctx,
		`SELECT id::text FROM `+s.questions+`
WHERE scope = $1
  AND id IN (SELECT DISTINCT question_id FROM `+s.votes+` WHERE scope = $1 AND visitor_hash = ANY($2::bytea[]))
ORDER BY id ASC
FOR NO KEY UPDATE`,
		scope, unique,
	)
	if err != nil {
		return fmt.Errorf("polls: lock questions for visitor erasure: %w", err)
	}
	lockedIDs, err := pgx.CollectRows(lockRows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("polls: lock questions rows: %w", err)
	}
	if len(lockedIDs) == 0 {
		return nil
	}

	if _, err := tx.Exec(ctx,
		`WITH deleted AS (
	DELETE FROM `+s.votes+`
	WHERE scope = $1 AND visitor_hash = ANY($2::bytea[]) AND question_id = ANY($3::uuid[])
	RETURNING question_id, option_id, visitor_hash
),
opt_dec AS (
	UPDATE `+s.options+` o
	SET vote_count = o.vote_count - d.cnt
	FROM (
		SELECT option_id, count(*)::bigint AS cnt
		FROM deleted
		GROUP BY option_id
	) d
	WHERE o.scope = $1 AND o.id = d.option_id
)
UPDATE `+s.questions+` q
SET total_voters = q.total_voters - d.voters
FROM (
	SELECT question_id, count(DISTINCT visitor_hash)::bigint AS voters
	FROM deleted
	GROUP BY question_id
) d
WHERE q.scope = $1 AND q.id = d.question_id`,
		scope, unique, lockedIDs,
	); err != nil {
		return fmt.Errorf("polls: erase visitor votes: %w", err)
	}
	return nil
}
