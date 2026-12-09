package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/feedback"
)

// MergeCustomerTx atomically re-points all feedback answers in this store's
// scope from sourceCustomerID to targetCustomerID inside tx.
func (s *Store) MergeCustomerTx(ctx context.Context, tx pgx.Tx, sourceCustomerID, targetCustomerID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", feedback.ErrInvalid)
	}
	srcID, err := feedback.CustomerID(sourceCustomerID)
	if err != nil {
		return err
	}
	tgtID, err := feedback.CustomerID(targetCustomerID)
	if err != nil {
		return err
	}
	if srcID == tgtID {
		return fmt.Errorf("%w: source and target customer IDs must differ", feedback.ErrInvalid)
	}
	if _, err := tx.Exec(ctx,
		`UPDATE `+s.table+` SET customer_id=$3 WHERE scope=$1 AND customer_id=$2`,
		s.scope, srcID, tgtID,
	); err != nil {
		return fmt.Errorf("feedback: merge customer answers: %w", err)
	}
	return nil
}
