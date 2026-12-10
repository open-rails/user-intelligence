package postgres

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/behavior"
)

// MergeUserTx atomically re-points all behavior_events and
// behavior_visitor_links in scope from sourceUserID to targetUserID inside tx.
func (s *Store) MergeUserTx(ctx context.Context, tx pgx.Tx, scope, sourceUserID, targetUserID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", behavior.ErrInvalid)
	}
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return err
	}
	srcUID, err := behavior.ValidateUserID(sourceUserID)
	if err != nil {
		return fmt.Errorf("source_user_id: %w", err)
	}
	tgtUID, err := behavior.ValidateUserID(targetUserID)
	if err != nil {
		return fmt.Errorf("target_user_id: %w", err)
	}
	if srcUID == tgtUID {
		return fmt.Errorf("%w: source_user_id and target_user_id must differ", behavior.ErrInvalid)
	}

	if _, err := tx.Exec(ctx,
		`UPDATE `+s.events+` SET user_id=$3 WHERE scope=$1 AND user_id=$2`,
		scope, srcUID, tgtUID,
	); err != nil {
		return fmt.Errorf("behavior: merge events: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE `+s.links+` SET user_id=$3 WHERE scope=$1 AND user_id=$2`,
		scope, srcUID, tgtUID,
	); err != nil {
		return fmt.Errorf("behavior: merge visitor links: %w", err)
	}

	now := s.now().UTC().Truncate(time.Microsecond)
	nextSeq := s.readingStateNextSeqExpr()
	if _, err := tx.Exec(ctx,
		`INSERT INTO `+s.readingState+` AS tgt (
	scope,user_id,content_id,content_kind,version_id,day,last_seen,outcome,furthest,position,hidden,deleted_at,updated_at,change_seq
)
SELECT
	scope,$3::uuid,content_id,content_kind,version_id,day,last_seen,outcome,furthest,position,hidden,NULL,$4::timestamptz,`+nextSeq+`
FROM `+s.readingState+`
WHERE scope=$1 AND user_id=$2::uuid AND deleted_at IS NULL
ON CONFLICT (scope, user_id, content_id) DO UPDATE SET
	deleted_at = NULL,
	content_kind = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.content_kind
		WHEN tgt.content_kind <> '' THEN tgt.content_kind
		ELSE EXCLUDED.content_kind
	END,
	version_id = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.version_id
		WHEN EXCLUDED.version_id <> '' AND (tgt.last_seen IS NULL OR (EXCLUDED.last_seen IS NOT NULL AND EXCLUDED.last_seen >= tgt.last_seen)) THEN EXCLUDED.version_id
		ELSE tgt.version_id
	END,
	day = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.day
		WHEN tgt.day IS NULL THEN EXCLUDED.day
		WHEN EXCLUDED.day IS NULL THEN tgt.day
		ELSE LEAST(tgt.day, EXCLUDED.day)
	END,
	last_seen = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.last_seen
		WHEN tgt.last_seen IS NULL THEN EXCLUDED.last_seen
		WHEN EXCLUDED.last_seen IS NULL THEN tgt.last_seen
		ELSE GREATEST(tgt.last_seen, EXCLUDED.last_seen)
	END,
	outcome = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.outcome
		ELSE GREATEST(tgt.outcome, EXCLUDED.outcome)
	END,
	furthest = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.furthest
		ELSE GREATEST(tgt.furthest, EXCLUDED.furthest)
	END,
	position = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.position
		WHEN EXCLUDED.position IS NOT NULL AND (tgt.position IS NULL OR (EXCLUDED.last_seen IS NOT NULL AND (tgt.last_seen IS NULL OR EXCLUDED.last_seen >= tgt.last_seen))) THEN EXCLUDED.position
		ELSE tgt.position
	END,
	hidden = CASE
		WHEN tgt.deleted_at IS NOT NULL THEN EXCLUDED.hidden
		ELSE (tgt.hidden OR EXCLUDED.hidden)
	END,
	updated_at = EXCLUDED.updated_at,
	change_seq = `+nextSeq,
		scope, srcUID, tgtUID, now,
	); err != nil {
		return fmt.Errorf("behavior: merge reading state: %w", err)
	}
	if _, err := tx.Exec(ctx,
		`DELETE FROM `+s.readingState+` WHERE scope=$1 AND user_id=$2::uuid`,
		scope, srcUID,
	); err != nil {
		return fmt.Errorf("behavior: delete merged source reading state: %w", err)
	}
	return nil
}
