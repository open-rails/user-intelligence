package notify

import (
	"errors"
	"testing"
	"time"
)

func TestPublisherUsesHostScopedRecipientIDs(t *testing.T) {
	for _, test := range []struct {
		name      string
		recipient string
		valid     bool
	}{
		{"opaque", "site:customer-42", true},
		{"canonical UUID", "e75c6e8f-7ef2-4489-a2d1-a798eecc8aba", true},
		{"alternate UUID spelling", "E75C6E8F-7EF2-4489-A2D1-A798EECC8ABA", false},
		{"zero UUID", "00000000-0000-0000-0000-000000000000", false},
		{"empty", " ", false},
		{"NUL", "site\x00customer", false},
	} {
		t.Run(test.name, func(t *testing.T) {
			withdraw := Withdrawal{RecipientID: test.recipient, ID: "issue", Revision: 1}
			in := Publication{RecipientID: withdraw.RecipientID, ID: withdraw.ID, Revision: withdraw.Revision,
				Kind: "receipt", CreatedAt: time.Date(2026, 10, 11, 0, 0, 0, 0, time.UTC)}
			out, publishErr := ValidatePublication(in)
			withdrawErr := ValidateWithdrawal(withdraw)
			if test.valid {
				if publishErr != nil || withdrawErr != nil || out.RecipientID != in.RecipientID {
					t.Fatalf("changed valid recipient %q to %q: publish %v, withdraw %v", in.RecipientID, out.RecipientID, publishErr, withdrawErr)
				}
			} else if !errors.Is(publishErr, ErrInvalid) || !errors.Is(withdrawErr, ErrInvalid) {
				t.Fatalf("accepted invalid recipient %q: publish %v, withdraw %v", in.RecipientID, publishErr, withdrawErr)
			}
		})
	}
}
