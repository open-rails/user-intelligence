// Package postgres stores single-select and multi-select polls on a host-owned
// PostgreSQL pool. Hosts migrate explicitly before use; this package never owns
// the host's pool.
package postgres

import (
	"context"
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

// Compile-time checks that *Store satisfies polls.Store and polls.AdminStore.
var (
	_ polls.Store      = (*Store)(nil)
	_ polls.AdminStore = (*Store)(nil)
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

const questionColumns = `id::text,scope,question,language,max_choices,allow_vote_change,is_active,live_at,closes_at,subject_system,subject_type,subject_id,total_voters,created_at,updated_at`

type querier interface {
	Query(ctx context.Context, sql string, args ...any) (pgx.Rows, error)
	QueryRow(ctx context.Context, sql string, args ...any) pgx.Row
}

func scanQuestion(row pgx.Row) (polls.Question, error) {
	var q polls.Question
	var subSys, subType, subID *string
	err := row.Scan(
		&q.ID,
		&q.Scope,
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
	scope,id,question,language,max_choices,allow_vote_change,is_active,
	live_at,closes_at,subject_system,subject_type,subject_id,created_at,updated_at
) VALUES (
	$1,coalesce($2::uuid,uuidv7()),$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$13
) RETURNING `+questionColumns,
			in.Scope, idArg, in.Question, in.Language, in.MaxChoices, in.AllowVoteChange, *in.IsActive,
			liveAt, in.ClosesAt, subSys, subType, subID, now,
		))
		if err != nil {
			return fmt.Errorf("polls: create question: %w", err)
		}

		opts := make([]polls.Option, 0, len(in.Options))
		for i, o := range in.Options {
			var optIDArg any
			if o.ID != "" {
				optIDArg = o.ID
			}
			var opt polls.Option
			if err := tx.QueryRow(ctx,
				`INSERT INTO `+s.options+` (scope,id,question_id,position,label,image_key)
VALUES ($1,coalesce($2::uuid,uuidv7()),$3,$4,$5,$6)
RETURNING id::text,question_id::text,label,image_key,position`,
				q.Scope, optIDArg, q.ID, i, o.Label, o.ImageKey,
			).Scan(&opt.ID, &opt.QuestionID, &opt.Label, &opt.ImageKey, &opt.Position); err != nil {
				return fmt.Errorf("polls: create option %d: %w", i, err)
			}
			opts = append(opts, opt)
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
// the updated question with final counts.
func (s *Store) CloseQuestion(ctx context.Context, scope, questionID string) (polls.Question, error) {
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return polls.Question{}, err
	}
	qid, err := polls.ValidateUUID("question_id", questionID)
	if err != nil {
		return polls.Question{}, err
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	var closed polls.Question
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		q, err := scanQuestion(tx.QueryRow(ctx,
			`UPDATE `+s.questions+`
SET is_active = false,
    closes_at = CASE
        WHEN closes_at IS NOT NULL AND closes_at <= $3 THEN closes_at
        WHEN $3 > live_at THEN $3
        ELSE closes_at
    END,
    updated_at = $3
WHERE scope = $1 AND id = $2 AND deleted_at IS NULL
RETURNING `+questionColumns,
			scope, qid, now,
		))
		if errors.Is(err, pgx.ErrNoRows) {
			return polls.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("polls: close question: %w", err)
		}
		list := []polls.Question{q}
		if err := s.hydrateQuestions(ctx, tx, scope, list, "", nil); err != nil {
			return err
		}
		closed = list[0]
		return nil
	})
	if err != nil {
		return polls.Question{}, err
	}
	return closed, nil
}

// GetQuestion returns one non-deleted question in scope with option counts,
// unique voter totals, voter shares, and viewer_choices.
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

	var result polls.Question
	err = pgx.BeginTxFunc(ctx, s.readPool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		q, err := scanQuestion(tx.QueryRow(ctx,
			`SELECT `+questionColumns+` FROM `+s.questions+` WHERE scope=$1 AND id=$2 AND deleted_at IS NULL`,
			scope, qid,
		))
		if errors.Is(err, pgx.ErrNoRows) {
			return polls.ErrNotFound
		}
		if err != nil {
			return fmt.Errorf("polls: get question: %w", err)
		}
		list := []polls.Question{q}
		if err := s.hydrateQuestions(ctx, tx, scope, list, uid, vhash); err != nil {
			return err
		}
		result = list[0]
		return nil
	})
	if err != nil {
		return polls.Question{}, err
	}
	return result, nil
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
	fp := polls.QuestionFilterFingerprintForOptions(lang, subj, opts.IncludeClosed, opts.IncludeInactive, monthCanonical)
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

	var out []polls.Question
	err = pgx.BeginTxFunc(ctx, s.readPool, pgx.TxOptions{
		IsoLevel:   pgx.RepeatableRead,
		AccessMode: pgx.ReadOnly,
	}, func(tx pgx.Tx) error {
		rows, err := tx.Query(ctx,
			`SELECT `+questionColumns+` FROM `+s.questions+` WHERE `+where+` ORDER BY live_at DESC, id DESC LIMIT `+arg(limit+1),
			args...,
		)
		if err != nil {
			return fmt.Errorf("polls: list questions: %w", err)
		}
		out, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (polls.Question, error) {
			return scanQuestion(row)
		})
		if err != nil {
			return fmt.Errorf("polls: list questions scan: %w", err)
		}
		if len(out) > limit {
			out = out[:limit]
			last := out[limit-1]
			page.NextCursor = polls.EncodeQuestionCursor(scope, fp, last.LiveAt, last.ID)
			page.HasMore = true
		}
		if len(out) == 0 {
			out = []polls.Question{}
			return nil
		}
		return s.hydrateQuestions(ctx, tx, scope, out, uid, vhash)
	})
	if err != nil {
		return polls.QuestionPage{Items: []polls.Question{}}, err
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
		q, err := scanQuestion(tx.QueryRow(ctx,
			`SELECT `+questionColumns+` FROM `+s.questions+` WHERE scope=$1 AND id=$2 AND deleted_at IS NULL FOR NO KEY UPDATE`,
			v.Scope, v.QuestionID,
		))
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
		optRows, err := tx.Query(ctx,
			`SELECT id::text FROM `+s.options+` WHERE scope=$1 AND question_id=$2`,
			v.Scope, v.QuestionID,
		)
		if err != nil {
			return fmt.Errorf("polls: load question options: %w", err)
		}
		validOpts := make(map[string]struct{})
		for optRows.Next() {
			var oid string
			if err := optRows.Scan(&oid); err != nil {
				optRows.Close()
				return fmt.Errorf("polls: scan question option: %w", err)
			}
			validOpts[oid] = struct{}{}
		}
		if err := optRows.Err(); err != nil {
			return fmt.Errorf("polls: question option rows: %w", err)
		}
		for _, oid := range v.OptionIDs {
			if _, ok := validOpts[oid]; !ok {
				return fmt.Errorf("%w: option %q does not belong to question", polls.ErrInvalidOption, oid)
			}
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

		var userArg, visitorArg any
		if v.UserID != "" {
			userArg = v.UserID
		} else {
			visitorArg = v.VisitorHash
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO `+s.votes+` (scope,question_id,option_id,user_id,visitor_hash,created_at)
SELECT $1,$2,oid,$4,$5,$6 FROM unnest($3::uuid[]) AS oid`,
			v.Scope, v.QuestionID, v.OptionIDs, userArg, visitorArg, now,
		); err != nil {
			return fmt.Errorf("polls: insert vote: %w", err)
		}

		// Apply exact net vote_count deltas to affected options only.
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
		if len(changedIDs) > 0 {
			slices.Sort(changedIDs)
			changedDeltas := make([]int64, len(changedIDs))
			for i, oid := range changedIDs {
				changedDeltas[i] = deltas[oid]
			}
			if _, err := tx.Exec(ctx,
				`UPDATE `+s.options+` o
SET vote_count = o.vote_count + d.delta
FROM unnest($3::uuid[], $4::bigint[]) AS d(option_id, delta)
WHERE o.scope = $1 AND o.question_id = $2 AND o.id = d.option_id`,
				v.Scope, v.QuestionID, changedIDs, changedDeltas,
			); err != nil {
				return fmt.Errorf("polls: update option vote counts: %w", err)
			}
		}

		if !hadPrev {
			if err := tx.QueryRow(ctx,
				`UPDATE `+s.questions+` SET total_voters = total_voters + 1 WHERE scope=$1 AND id=$2 RETURNING total_voters`,
				v.Scope, v.QuestionID,
			).Scan(&q.TotalVoters); err != nil {
				return fmt.Errorf("polls: increment total_voters: %w", err)
			}
		}

		list := []polls.Question{q}
		if err := s.hydrateQuestions(ctx, tx, v.Scope, list, v.UserID, v.VisitorHash); err != nil {
			return err
		}
		updated = list[0]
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

func (s *Store) hydrateQuestions(ctx context.Context, q querier, scope string, questions []polls.Question, userID string, visitorHash []byte) error {
	if len(questions) == 0 {
		return nil
	}
	ids := make([]string, len(questions))
	idxByID := make(map[string]int, len(questions))
	for i := range questions {
		ids[i] = questions[i].ID
		idxByID[questions[i].ID] = i
		questions[i].Options = []polls.Option{}
		questions[i].ViewerChoices = []string{}
		questions[i].TotalVotes = 0
	}

	// 1. Load ordered options with maintained vote_count for all questions.
	optRows, err := q.Query(ctx,
		`SELECT id::text,question_id::text,label,image_key,position,vote_count
FROM `+s.options+`
WHERE scope=$1 AND question_id = ANY($2::uuid[])
ORDER BY question_id ASC, position ASC, id ASC`,
		scope, ids,
	)
	if err != nil {
		return fmt.Errorf("polls: load options: %w", err)
	}
	for optRows.Next() {
		var opt polls.Option
		if err := optRows.Scan(&opt.ID, &opt.QuestionID, &opt.Label, &opt.ImageKey, &opt.Position, &opt.VoteCount); err != nil {
			optRows.Close()
			return fmt.Errorf("polls: scan option: %w", err)
		}
		if idx, ok := idxByID[opt.QuestionID]; ok {
			questions[idx].TotalVotes += opt.VoteCount
			opt.VoterShare = polls.ComputeVoterShare(opt.VoteCount, questions[idx].TotalVoters)
			questions[idx].Options = append(questions[idx].Options, opt)
		}
	}
	if err := optRows.Err(); err != nil {
		return fmt.Errorf("polls: option rows: %w", err)
	}

	// 2. Load viewer_choices if a viewer was provided, ordered by option position.
	if userID != "" || len(visitorHash) > 0 {
		var choiceRows pgx.Rows
		if userID != "" {
			choiceRows, err = q.Query(ctx,
				`SELECT question_id::text, option_id::text
FROM `+s.votes+`
WHERE scope=$1 AND question_id = ANY($2::uuid[]) AND user_id=$3`,
				scope, ids, userID,
			)
		} else {
			choiceRows, err = q.Query(ctx,
				`SELECT question_id::text, option_id::text
FROM `+s.votes+`
WHERE scope=$1 AND question_id = ANY($2::uuid[]) AND visitor_hash=$3`,
				scope, ids, visitorHash,
			)
		}
		if err != nil {
			return fmt.Errorf("polls: load viewer choices: %w", err)
		}
		selectedByQuestion := make(map[int]map[string]struct{})
		for choiceRows.Next() {
			var qid, oid string
			if err := choiceRows.Scan(&qid, &oid); err != nil {
				choiceRows.Close()
				return fmt.Errorf("polls: scan viewer choice: %w", err)
			}
			if idx, ok := idxByID[qid]; ok {
				set := selectedByQuestion[idx]
				if set == nil {
					set = make(map[string]struct{})
					selectedByQuestion[idx] = set
				}
				set[oid] = struct{}{}
			}
		}
		if err := choiceRows.Err(); err != nil {
			return fmt.Errorf("polls: viewer choice rows: %w", err)
		}
		for idx, set := range selectedByQuestion {
			for _, opt := range questions[idx].Options {
				if _, ok := set[opt.ID]; ok {
					questions[idx].ViewerChoices = append(questions[idx].ViewerChoices, opt.ID)
				}
			}
		}
	}

	return nil
}
