package notify

import "fmt"

// MaxMutations bounds one atomic publication/withdrawal batch.
const MaxMutations = 100

// MaxBatchBytes bounds one encoded batch on the wire: MaxMutations payloads of
// 64 KiB each, with room for their envelopes.
const MaxBatchBytes = 8 << 20

// Mutation is one change to an exact producer identity's current state.
// Sequence is the producer's order for that notice (Publication.Sequence);
// retries reuse it. A newer publication replaces the payload, while Withdrawn
// hides the item even if it has not arrived yet. Neither IDs nor withdrawals
// interpret wildcards.
type Mutation struct {
	Input
	Sequence  int64 `json:"sequence"`
	Withdrawn bool  `json:"withdrawn,omitempty"`
}

// ValidateMutation validates and normalizes one bound producer mutation.
// Withdrawal needs only recipient, origin and visibility; payload fields are
// dropped.
func ValidateMutation(in Mutation) (Mutation, error) {
	if in.Sequence < 1 {
		return in, fmt.Errorf("%w: positive producer sequence required", ErrInvalid)
	}
	if !in.Withdrawn {
		var err error
		in.Input, err = validate(in.Input)
		return in, err
	}
	identity, err := validateIdentity(in.Input)
	if err != nil {
		return in, err
	}
	in.Input = Input{Recipient: identity.Recipient, Origin: Origin{System: identity.Origin.System,
		Scope: identity.Origin.Scope, ID: identity.Origin.ID}, Visibility: identity.Visibility, AppID: identity.AppID}
	return in, nil
}
