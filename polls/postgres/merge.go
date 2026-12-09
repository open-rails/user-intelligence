package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/polls"
)

// MergeUserTx atomically merges poll_votes in scope from sourceUserID to
// targetUserID inside tx. Non-conflicting votes (questions target has not voted
// on) are re-pointed to targetUserID; conflicting votes (questions target has
// already voted on) are deleted from sourceUserID while decrementing the
// affected options' vote_count and questions' total_voters so denormalized
// counters remain exact.
func (s *Store) MergeUserTx(ctx context.Context, tx pgx.Tx, scope, sourceUserID, targetUserID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", polls.ErrInvalid)
	}
	scope, err := polls.ValidateScope(scope)
	if err != nil {
		return err
	}
	srcUID, err := polls.ValidateUserID(sourceUserID)
	if err != nil {
		return fmt.Errorf("source_user_id: %w", err)
	}
	tgtUID, err := polls.ValidateUserID(targetUserID)
	if err != nil {
		return fmt.Errorf("target_user_id: %w", err)
	}
	if srcUID == tgtUID {
		return fmt.Errorf("%w: source_user_id and target_user_id must differ", polls.ErrInvalid)
	}

	// Lock all questions where source voted in canonical ascending ID order so
	// concurrent Vote / EraseUserTx / MergeUserTx transactions never deadlock.
	lockRows, err := tx.Query(ctx,
		`SELECT id::text FROM `+s.questions+`
WHERE scope = $1
  AND id IN (SELECT DISTINCT question_id FROM `+s.votes+` WHERE scope = $1 AND user_id = $2)
ORDER BY id ASC
FOR NO KEY UPDATE`,
		scope, srcUID,
	)
	if err != nil {
		return fmt.Errorf("polls: lock questions for merge: %w", err)
	}
	lockedIDs, err := pgx.CollectRows(lockRows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("polls: lock questions rows: %w", err)
	}
	if len(lockedIDs) == 0 {
		return nil
	}

	// Find which of those questions target has already voted on.
	conflictRows, err := tx.Query(ctx,
		`SELECT DISTINCT question_id::text FROM `+s.votes+`
WHERE scope = $1 AND user_id = $2 AND question_id = ANY($3::uuid[])`,
		scope, tgtUID, lockedIDs,
	)
	if err != nil {
		return fmt.Errorf("polls: find conflicting votes for merge: %w", err)
	}
	conflictList, err := pgx.CollectRows(conflictRows, pgx.RowTo[string])
	if err != nil {
		return fmt.Errorf("polls: collect conflicting votes: %w", err)
	}
	conflictSet := make(map[string]struct{}, len(conflictList))
	for _, qid := range conflictList {
		conflictSet[qid] = struct{}{}
	}

	var moveIDs []string
	for _, qid := range lockedIDs {
		if _, dup := conflictSet[qid]; !dup {
			moveIDs = append(moveIDs, qid)
		}
	}

	// Re-point non-conflicting source votes directly to target (totals unchanged).
	if len(moveIDs) > 0 {
		if _, err := tx.Exec(ctx,
			`UPDATE `+s.votes+`
SET user_id = $3
WHERE scope = $1 AND user_id = $2 AND question_id = ANY($4::uuid[])`,
			scope, srcUID, tgtUID, moveIDs,
		); err != nil {
			return fmt.Errorf("polls: repoint merged votes: %w", err)
		}
	}

	// Delete conflicting source votes and decrement denormalized counters.
	if len(conflictList) > 0 {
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
			scope, srcUID, conflictList,
		); err != nil {
			return fmt.Errorf("polls: drop conflicting merged votes: %w", err)
		}
	}

	return nil
}
