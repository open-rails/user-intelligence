package notify

import (
	"fmt"

	"github.com/jackc/pgx/v5"
	hnotify "github.com/open-rails/helpers/notify"
)

// Publications validates a producer's batch (hnotify.ValidatePublications)
// and returns it as unbound mutations: Producer.Bind stamps the origin scope
// and visibility.
func Publications(batch []hnotify.Publication) ([]Mutation, error) {
	batch, err := hnotify.ValidatePublications(batch)
	if err != nil {
		return nil, err
	}
	out := make([]Mutation, len(batch))
	for i, item := range batch {
		out[i] = Mutation{Input: Input{Recipient: User(item.RecipientID), Origin: Origin{ID: item.ID},
			Kind: item.Kind, Data: item.Data, CreatedAt: item.CreatedAt, ActionRequested: item.ActionRequested, Severity: item.Severity}, Sequence: item.Sequence}
	}
	return out, nil
}

// Withdrawals is Publications for a batch of withdrawals.
func Withdrawals(batch []hnotify.Withdrawal) ([]Mutation, error) {
	batch, err := hnotify.ValidateWithdrawals(batch)
	if err != nil {
		return nil, err
	}
	out := make([]Mutation, len(batch))
	for i, item := range batch {
		out[i] = Mutation{Input: Input{Recipient: User(item.RecipientID), Origin: Origin{ID: item.ID}}, Sequence: item.Sequence, Withdrawn: true}
	}
	return out, nil
}

// OneTx returns the transaction a Publisher call joins: nil to open its own,
// or the one non-nil transaction supplied.
func OneTx(tx []pgx.Tx) (pgx.Tx, error) {
	if len(tx) > 1 || len(tx) == 1 && tx[0] == nil {
		return nil, fmt.Errorf("%w: omit the transaction or supply exactly one non-nil transaction", hnotify.ErrInvalid)
	}
	if len(tx) == 0 {
		return nil, nil
	}
	return tx[0], nil
}
