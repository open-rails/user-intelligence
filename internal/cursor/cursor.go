// Package cursor provides scope- and filter-bound keyset pagination cursors
// encoded as unpadded base64url JSON with SHA-256 filter fingerprints.
package cursor

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
)

// DefaultMaxLen bounds encoded cursor strings unless a caller overrides it.
const DefaultMaxLen = 1024

// ErrInvalid indicates a malformed, oversized, or scope/filter-mismatched cursor.
var ErrInvalid = errors.New("invalid cursor")

// Keyset is a scope- and filter-bound (time, id) keyset pagination cursor.
type Keyset struct {
	Scope  string    `json:"s"`
	Filter string    `json:"f"`
	At     time.Time `json:"t"`
	ID     string    `json:"id"`
}

// Fingerprint returns a deterministic lowercase hex SHA-256 digest over the
// JSON encoding of parts so cursors cannot cross filter boundaries.
func Fingerprint(parts ...any) string {
	b, _ := json.Marshal(parts)
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// Encode encodes a scope- and filter-bound (at, id) keyset cursor as unpadded
// base64url JSON.
func Encode(scope, filter string, at time.Time, id string) string {
	b, _ := json.Marshal(Keyset{
		Scope:  scope,
		Filter: filter,
		At:     at.UTC(),
		ID:     id,
	})
	return base64.RawURLEncoding.EncodeToString(b)
}

// Decode decodes and verifies an unpadded base64url keyset cursor against
// scope and filter. When maxLen <= 0, DefaultMaxLen is enforced. When
// requireUUID is true, ID must be a valid UUID; otherwise ID must be non-empty.
func Decode(raw, scope, filter string, maxLen int, requireUUID bool) (Keyset, error) {
	if maxLen <= 0 {
		maxLen = DefaultMaxLen
	}
	if len(raw) > maxLen {
		return Keyset{}, ErrInvalid
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return Keyset{}, ErrInvalid
	}
	var c Keyset
	if err := json.Unmarshal(b, &c); err != nil {
		return Keyset{}, ErrInvalid
	}
	if c.Scope != scope || c.Filter != filter || c.At.IsZero() {
		return Keyset{}, ErrInvalid
	}
	if requireUUID {
		if uuid.Validate(c.ID) != nil {
			return Keyset{}, ErrInvalid
		}
	} else if c.ID == "" {
		return Keyset{}, ErrInvalid
	}
	c.At = c.At.UTC()
	return c, nil
}
