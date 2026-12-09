package postgres

import (
	"context"
	"fmt"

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
	return nil
}
