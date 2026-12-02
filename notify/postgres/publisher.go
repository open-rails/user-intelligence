package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/notify"
)

// Publisher is producer p's in-process channel into this store: each batch is
// bound to p (Producer.Bind), numbered and applied at once, each notice under
// its lock, so commit order is version order. Omit the transaction to apply in
// a new one; a supplied transaction must be on this store's database, and a
// refused batch rolls back only its own savepoint.
func (s *Store) Publisher(p notify.Producer) (notify.Publisher, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if !s.visible(notify.Input{Visibility: p.Visibility, AppID: p.AppID}) {
		return nil, fmt.Errorf("%w: producer app %q outside the store's app %q", notify.ErrMisconfigured, p.AppID, s.appID)
	}
	return &publisher{store: s, producer: p}, nil
}

type publisher struct {
	store    *Store
	producer notify.Producer
}

func (p *publisher) Publish(ctx context.Context, batch []notify.Publication, tx ...pgx.Tx) error {
	changes, err := notify.Publications(batch)
	if err != nil {
		return err
	}
	return p.apply(ctx, changes, tx)
}

func (p *publisher) Withdraw(ctx context.Context, batch []notify.Withdrawal, tx ...pgx.Tx) error {
	changes, err := notify.Withdrawals(batch)
	if err != nil {
		return err
	}
	return p.apply(ctx, changes, tx)
}

func (p *publisher) apply(ctx context.Context, changes []notify.Mutation, transactions []pgx.Tx) error {
	tx, err := notify.OneTx(transactions)
	if err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	for i := range changes {
		changes[i].Revision = 1 // Bind validates a numbered mutation; apply numbers it.
	}
	bound, err := p.producer.Bind(changes)
	if err != nil {
		return err
	}
	apply := func(batch pgx.Tx) error { return p.store.apply(ctx, batch, bound, true) }
	if tx == nil {
		return pgx.BeginFunc(ctx, p.store.pool, apply)
	}
	return pgx.BeginFunc(ctx, tx, apply)
}
