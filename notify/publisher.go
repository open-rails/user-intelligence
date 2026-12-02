package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Publisher is the producer-facing inbox channel. A notice is current state
// under a deterministic ID the producer builds: Publish shows or replaces its
// content, Withdraw removes it. Each change carries the producer's Sequence for
// that notice, strictly increasing in the producer's commit order; the inbox
// applies a change only past the notice's stored sequence, so a delayed or
// retried older change never undoes a newer one and a replay changes nothing.
// The receiving host binds the producer's origin and visibility
// (Producer.Bind). Each batch accepts at most MaxMutations notices, each at
// most once.
//
// Omit tx to apply the batch on its own. A transport on the inbox's database
// (inbox.Inbox.Publisher) joins one supplied non-nil transaction; one over the
// network refuses it (ErrInvalid). An error wrapping ErrInvalid or ErrConflict
// is the batch's own fault and no retry fixes it; retry any other.
type Publisher interface {
	Publish(context.Context, []Publication, ...pgx.Tx) error
	Withdraw(context.Context, []Withdrawal, ...pgx.Tx) error
}

// Publication describes one user's current notification. ID is the exact
// deterministic producer ID, not an inbox item ID or a wildcard pattern.
// Sequence orders it among the notice's changes; it is positive.
type Publication struct {
	RecipientID     string
	ID              string
	Sequence        int64
	Kind            string
	Data            json.RawMessage
	CreatedAt       time.Time
	ActionRequested bool
	Severity        string
}

// Withdrawal hides one exact producer identity, including one never published.
// The inbox keeps it as a tombstone with its Sequence, so an older publication
// cannot revive the notice; a newer one shows it again.
type Withdrawal struct {
	RecipientID string
	ID          string
	Sequence    int64
}

// ValidatePublication normalizes a publication before durable acceptance,
// including its recipient's canonical ID (CanonicalID).
func ValidatePublication(in Publication) (Publication, error) {
	w, err := ValidateWithdrawal(Withdrawal{RecipientID: in.RecipientID, ID: in.ID, Sequence: in.Sequence})
	if err != nil {
		return in, err
	}
	content, err := validateContent(Input{Kind: in.Kind, Data: in.Data, CreatedAt: in.CreatedAt, ActionRequested: in.ActionRequested, Severity: in.Severity})
	if err != nil {
		return in, err
	}
	in.RecipientID, in.Data, in.CreatedAt = w.RecipientID, content.Data, content.CreatedAt
	return in, nil
}

// ValidateWithdrawal checks an exact producer identity and its sequence and
// returns it with the recipient's canonical ID.
func ValidateWithdrawal(in Withdrawal) (Withdrawal, error) {
	id, err := CanonicalID(in.RecipientID)
	if err != nil {
		return in, err
	}
	if !validText(in.ID) {
		return in, fmt.Errorf("%w: exact ID required", ErrInvalid)
	}
	if in.Sequence < 1 {
		return in, fmt.Errorf("%w: positive producer sequence required", ErrInvalid)
	}
	in.RecipientID = id
	return in, nil
}

// Publications validates a producer's batch and returns it as unbound
// mutations: Producer.Bind stamps the origin scope and visibility.
func Publications(batch []Publication) ([]Mutation, error) {
	if len(batch) > MaxMutations {
		return nil, fmt.Errorf("%w: at most %d publications", ErrInvalid, MaxMutations)
	}
	out := make([]Mutation, len(batch))
	for i, item := range batch {
		item, err := ValidatePublication(item)
		if err != nil {
			return nil, err
		}
		out[i] = Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: item.RecipientID}, Origin: Origin{ID: item.ID},
			Kind: item.Kind, Data: item.Data, CreatedAt: item.CreatedAt, ActionRequested: item.ActionRequested, Severity: item.Severity}, Sequence: item.Sequence}
	}
	if err := distinct(out); err != nil {
		return nil, err
	}
	return out, nil
}

// Withdrawals is Publications for a batch of withdrawals.
func Withdrawals(batch []Withdrawal) ([]Mutation, error) {
	if len(batch) > MaxMutations {
		return nil, fmt.Errorf("%w: at most %d withdrawals", ErrInvalid, MaxMutations)
	}
	out := make([]Mutation, len(batch))
	for i, item := range batch {
		item, err := ValidateWithdrawal(item)
		if err != nil {
			return nil, err
		}
		out[i] = Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: item.RecipientID}, Origin: Origin{ID: item.ID}}, Sequence: item.Sequence, Withdrawn: true}
	}
	if err := distinct(out); err != nil {
		return nil, err
	}
	return out, nil
}

// distinct refuses a batch that names one notice twice: each gets one change.
func distinct(batch []Mutation) error {
	seen := make(map[[2]string]bool, len(batch))
	for _, m := range batch {
		key := [2]string{m.Recipient.ID, m.Origin.ID}
		if seen[key] {
			return fmt.Errorf("%w: notice %q named twice in one batch", ErrInvalid, m.Origin.ID)
		}
		seen[key] = true
	}
	return nil
}

// OneTx returns the transaction a Publisher call joins: nil to open its own,
// or the one non-nil transaction supplied.
func OneTx(tx []pgx.Tx) (pgx.Tx, error) {
	if len(tx) > 1 || len(tx) == 1 && tx[0] == nil {
		return nil, fmt.Errorf("%w: omit the transaction or supply exactly one non-nil transaction", ErrInvalid)
	}
	if len(tx) == 0 {
		return nil, nil
	}
	return tx[0], nil
}
