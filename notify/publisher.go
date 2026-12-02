package notify

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

// Publisher is the producer-facing inbox channel. The receiving host binds the
// producer's origin and visibility (Producer.Bind). Each batch accepts at most
// MaxMutations exact identities. Retries reuse the producer's revision; older
// revisions never undo a newer publication or withdrawal. Producers do not read
// the inbox to decide what to publish.
//
// Omit tx to durably accept the batch in a new transaction. Supplying one
// non-nil transaction from the publisher's source database joins the batch to
// the producer's own change. Acceptance does not require the destination to be
// online.
type Publisher interface {
	Publish(context.Context, []Publication, ...pgx.Tx) error
	Withdraw(context.Context, []Withdrawal, ...pgx.Tx) error
}

// Publication describes one user's current notification. ID is the exact
// deterministic producer ID, not an inbox item ID or a wildcard pattern.
type Publication struct {
	RecipientID     string
	ID              string
	Revision        int64
	Kind            string
	Data            json.RawMessage
	CreatedAt       time.Time
	ActionRequested bool
	Severity        string
}

// Withdrawal hides one exact producer identity, including one not yet delivered.
// The retained revision prevents an older queued publication from reviving it.
type Withdrawal struct {
	RecipientID string
	ID          string
	Revision    int64
}

// ValidatePublication normalizes a publication before durable acceptance,
// including its recipient's canonical ID (CanonicalID).
func ValidatePublication(in Publication) (Publication, error) {
	w, err := ValidateWithdrawal(Withdrawal{RecipientID: in.RecipientID, ID: in.ID, Revision: in.Revision})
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

// ValidateWithdrawal checks an exact producer identity and its durable revision
// and returns it with the recipient's canonical ID.
func ValidateWithdrawal(in Withdrawal) (Withdrawal, error) {
	id, err := CanonicalID(in.RecipientID)
	if err != nil {
		return in, err
	}
	if !validText(in.ID) || in.Revision < 1 {
		return in, fmt.Errorf("%w: exact ID and positive revision required", ErrInvalid)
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
			Kind: item.Kind, Data: item.Data, CreatedAt: item.CreatedAt, ActionRequested: item.ActionRequested, Severity: item.Severity}, Revision: item.Revision}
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
		out[i] = Mutation{Input: Input{Recipient: Recipient{Audience: AudienceUser, ID: item.RecipientID}, Origin: Origin{ID: item.ID}}, Revision: item.Revision, Withdrawn: true}
	}
	return out, nil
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
