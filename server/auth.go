package server

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"unicode/utf8"
)

// Role controls which routes an API key may invoke on the standalone server.
type Role string

const (
	// RoleService grants host backend server-to-server access across customer
	// endpoints and acting on behalf of a user via X-UI-User-Id / X-UI-Anonymous-Id.
	RoleService Role = "service"
	// RoleIngest grants browser/edge telemetry ingest access for events,
	// identify, and public poll endpoints.
	RoleIngest Role = "ingest"
	// RoleAdmin grants operator/admin access (polls management, feedback listing,
	// outreach analytics, profile management/erasure, funnel evaluation).
	RoleAdmin Role = "admin"
)

// Valid reports whether r is a supported API key role.
func (r Role) Valid() bool {
	switch r {
	case RoleService, RoleIngest, RoleAdmin:
		return true
	default:
		return false
	}
}

// Protocol HTTP headers for standalone server scope binding and user delegation.
const (
	HeaderExpectedScope = "X-UI-Expected-Scope"
	HeaderBoundScope    = "X-UI-Bound-Scope"
	HeaderUserID        = "X-UI-User-Id"
	HeaderAnonymousID   = "X-UI-Anonymous-Id"
)

// Wire error codes returned in {"error":{"code":"...","message":"..."}}.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeForbidden       = "forbidden"
	CodeScopeMismatch   = "scope_mismatch"
	CodeNotFound        = "not_found"
	CodeInvalidRequest  = "invalid_request"
	CodeConflict        = "conflict"
	CodeTooLarge        = "payload_too_large"
	CodeUnsupported     = "unsupported_media_type"
	CodeNotConfigured   = "not_configured"
	CodeNotReady        = "not_ready"
	CodeInternal        = "internal_error"
)

// APIKey configures one scope-bound bearer API key. Provide either Secret
// (hashed with SHA-256 at startup) or pre-hashed hex SHA-256 SecretHash.
type APIKey struct {
	Scope      string `json:"scope"`
	Secret     string `json:"secret,omitempty"`
	SecretHash string `json:"secret_hash,omitempty"`
	Role       Role   `json:"role"`
	Name       string `json:"name,omitempty"`
}

type compiledKey struct {
	scope string
	role  Role
	name  string
	hash  [sha256.Size]byte
}

func compileAPIKeys(keys []APIKey) ([]compiledKey, error) {
	if len(keys) == 0 {
		return nil, errors.New("server: at least one API key is required")
	}
	out := make([]compiledKey, 0, len(keys))
	for i, k := range keys {
		scope := strings.TrimSpace(k.Scope)
		if scope == "" || len(scope) > 512 || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
			return nil, fmt.Errorf("server: api key %d has invalid scope", i)
		}
		if !k.Role.Valid() {
			return nil, fmt.Errorf("server: api key %d has invalid role %q", i, k.Role)
		}
		hasSecret := k.Secret != ""
		hasHash := strings.TrimSpace(k.SecretHash) != ""
		if hasSecret == hasHash {
			return nil, fmt.Errorf("server: api key %d must set exactly one of secret or secret_hash", i)
		}
		var digest [sha256.Size]byte
		if hasSecret {
			digest = sha256.Sum256([]byte(k.Secret))
		} else {
			rawHash := strings.ToLower(strings.TrimSpace(k.SecretHash))
			b, err := hex.DecodeString(rawHash)
			if err != nil || len(b) != sha256.Size {
				return nil, fmt.Errorf("server: api key %d secret_hash must be a 64-character hex SHA-256", i)
			}
			copy(digest[:], b)
		}
		out = append(out, compiledKey{
			scope: scope,
			role:  k.Role,
			name:  strings.TrimSpace(k.Name),
			hash:  digest,
		})
	}
	return out, nil
}

// ParseAPIKeysEnv parses UI_API_KEYS from either a JSON array of APIKey objects
// or a comma-separated list of "scope:role:secret" entries.
func ParseAPIKeysEnv(raw string) ([]APIKey, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, errors.New("server: UI_API_KEYS is required")
	}
	if strings.HasPrefix(raw, "[") {
		var keys []APIKey
		if err := json.Unmarshal([]byte(raw), &keys); err != nil {
			return nil, fmt.Errorf("server: parse UI_API_KEYS JSON: %w", err)
		}
		return keys, nil
	}
	parts := strings.Split(raw, ",")
	keys := make([]APIKey, 0, len(parts))
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		fields := strings.SplitN(p, ":", 3)
		if len(fields) != 3 {
			return nil, fmt.Errorf("server: UI_API_KEYS entry %d must have format scope:role:secret", i)
		}
		keys = append(keys, APIKey{
			Scope:  strings.TrimSpace(fields[0]),
			Role:   Role(strings.TrimSpace(fields[1])),
			Secret: strings.TrimSpace(fields[2]),
		})
	}
	if len(keys) == 0 {
		return nil, errors.New("server: UI_API_KEYS contained no entries")
	}
	return keys, nil
}

func bearerToken(r *http.Request) (string, bool) {
	auth := strings.TrimSpace(r.Header.Get("Authorization"))
	if len(auth) < 7 || !strings.EqualFold(auth[:7], "Bearer ") {
		return "", false
	}
	tok := strings.TrimSpace(auth[7:])
	if tok == "" {
		return "", false
	}
	return tok, true
}

// authenticate validates the bearer token against all compiled keys in constant
// time without early exit on match.
func (s *Server) authenticate(r *http.Request) (compiledKey, bool) {
	tok, ok := bearerToken(r)
	if !ok {
		return compiledKey{}, false
	}
	got := sha256.Sum256([]byte(tok))
	matchedIdx := -1
	for i := range s.keys {
		if subtle.ConstantTimeCompare(got[:], s.keys[i].hash[:]) == 1 {
			matchedIdx = i
		}
	}
	if matchedIdx < 0 {
		return compiledKey{}, false
	}
	return s.keys[matchedIdx], true
}
