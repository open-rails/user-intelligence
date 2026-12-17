// Package querytoken implements scope-bound frontend discovery query tokens for
// direct browser calls (/v1/search, /v1/recommend, /v1/rankings) with
// non-bypassable server-side forced_filters and locked actor identity.
//
// Primary format: compact asymmetric JWS ("discovery+jwt", ML-DSA-65 / EdDSA /
// ES256 / RS256) verified via JWKS or an in-process PublicKeyProvider (such as
// AuthKit's keys.Source) with zero shared secrets.
//
// Optional fallback format: HMAC-SHA256 signed "uiqt_..." tokens for external
// hosts without JWKS.
package querytoken

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"slices"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
)

const (
	// Prefix identifies every wire-encoded query token.
	Prefix = "uiqt_"
	// MinSecretBytes is the minimum HMAC-SHA256 key length in bytes (256 bits).
	MinSecretBytes = 32
	// DefaultTTL is stamped onto Claims.ExpiresAt when Sign receives ExpiresAt == 0.
	DefaultTTL = 15 * time.Minute
	// MaxTTL is the maximum permitted lifetime (ExpiresAt - IssuedAt) of a token.
	MaxTTL = 24 * time.Hour
	// MaxClockSkew is the clock drift tolerance applied to IssuedAt and ExpiresAt.
	MaxClockSkew = 60 * time.Second
	// MaxTokenBytes bounds the total wire length of a token (accommodating
	// post-quantum ML-DSA-87 signatures plus 512-entry forced_filters).
	MaxTokenBytes = 65536

	EndpointSearch    = "search"
	EndpointRecommend = "recommend"
	EndpointRankings  = "rankings"
	EndpointSimilar   = "similar"
)

var (
	// ErrInvalidToken indicates a malformed token or invalid claim values.
	ErrInvalidToken = errors.New("querytoken: invalid token")
	// ErrInvalidSignature indicates the HMAC-SHA256 signature failed verification
	// (including when no signing key is configured for the token's scope).
	ErrInvalidSignature = errors.New("querytoken: invalid signature")
	// ErrExpired indicates the token's ExpiresAt (+ MaxClockSkew) is in the past.
	ErrExpired = errors.New("querytoken: token expired")
	// ErrEndpointNotAllowed indicates the token's AllowedEndpoints does not permit
	// the requested discovery endpoint.
	ErrEndpointNotAllowed = errors.New("querytoken: endpoint not allowed")
	// ErrInvalidConfig indicates invalid signing key configuration.
	ErrInvalidConfig = errors.New("querytoken: invalid configuration")
)

// SigningKey binds an HMAC-SHA256 secret (>= MinSecretBytes) to a single tenant
// scope. Multiple keys may share a Scope to enable zero-downtime key rotation.
type SigningKey struct {
	Scope  string
	Secret []byte // >= MinSecretBytes
	Name   string // optional rotation label
}

// Claims are the signed payload carried inside a discovery query token.
type Claims struct {
	Issuer           string          `json:"-"` // populated for asymmetric discovery+jwt tokens
	Scope            string          `json:"scope"`
	System           string          `json:"system,omitempty"` // optional system lock (must satisfy catalog.ValidKey)
	UserID           string          `json:"user_id,omitempty"`
	AnonymousID      string          `json:"anonymous_id,omitempty"`
	ForcedFilters    *catalog.Filter `json:"forced_filters,omitempty"`
	AllowedEndpoints []string        `json:"allowed_endpoints,omitempty"` // empty = all 4 ("search","recommend","rankings","similar")
	IssuedAt         int64           `json:"iat"`
	ExpiresAt        int64           `json:"exp"`
}

// AllowsEndpoint reports whether c authorizes calls to ep ("search",
// "recommend", "rankings", or "similar"). Unknown endpoints always return false.
func (c Claims) AllowsEndpoint(ep string) bool {
	norm := strings.ToLower(strings.TrimSpace(ep))
	if !isKnownEndpoint(norm) {
		return false
	}
	if len(c.AllowedEndpoints) == 0 {
		return true
	}
	for _, allowed := range c.AllowedEndpoints {
		if strings.ToLower(strings.TrimSpace(allowed)) == norm {
			return true
		}
	}
	return false
}

func isKnownEndpoint(ep string) bool {
	switch ep {
	case EndpointSearch, EndpointRecommend, EndpointRankings, EndpointSimilar:
		return true
	default:
		return false
	}
}

func validateSigningKey(k SigningKey) (SigningKey, error) {
	scope, err := catalog.ValidateScope(k.Scope)
	if err != nil {
		return SigningKey{}, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	if len(k.Secret) < MinSecretBytes {
		return SigningKey{}, fmt.Errorf("%w: signing secret for scope %q must be at least %d bytes", ErrInvalidConfig, scope, MinSecretBytes)
	}
	secretCopy := make([]byte, len(k.Secret))
	copy(secretCopy, k.Secret)
	return SigningKey{
		Scope:  scope,
		Secret: secretCopy,
		Name:   strings.TrimSpace(k.Name),
	}, nil
}

// ParseSigningKeysEnv parses UI_QUERY_TOKEN_KEYS from either a JSON array
// ([{"scope":"...","secret":"...","name":"..."}]) or a comma-separated list of
// "scope:secret" entries. An empty or whitespace-only value returns (nil, nil).
func ParseSigningKeysEnv(raw string) ([]SigningKey, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	if strings.HasPrefix(raw, "[") {
		type rawKey struct {
			Scope  string `json:"scope"`
			Secret string `json:"secret"`
			Name   string `json:"name,omitempty"`
		}
		dec := json.NewDecoder(strings.NewReader(raw))
		dec.DisallowUnknownFields()
		var parsed []rawKey
		if err := dec.Decode(&parsed); err != nil || dec.Decode(&struct{}{}) != io.EOF {
			return nil, fmt.Errorf("%w: parse UI_QUERY_TOKEN_KEYS JSON: malformed array", ErrInvalidConfig)
		}
		if len(parsed) == 0 {
			return nil, fmt.Errorf("%w: UI_QUERY_TOKEN_KEYS contained no entries", ErrInvalidConfig)
		}
		out := make([]SigningKey, 0, len(parsed))
		for i, rk := range parsed {
			k, err := validateSigningKey(SigningKey{
				Scope:  rk.Scope,
				Secret: []byte(rk.Secret),
				Name:   rk.Name,
			})
			if err != nil {
				return nil, fmt.Errorf("entry %d: %w", i, err)
			}
			out = append(out, k)
		}
		return out, nil
	}

	parts := strings.Split(raw, ",")
	out := make([]SigningKey, 0, len(parts))
	for i, p := range parts {
		p = strings.TrimSpace(p)
		if p == "" {
			continue
		}
		fields := strings.SplitN(p, ":", 2)
		if len(fields) != 2 {
			return nil, fmt.Errorf("%w: UI_QUERY_TOKEN_KEYS entry %d must have format scope:secret", ErrInvalidConfig, i)
		}
		k, err := validateSigningKey(SigningKey{
			Scope:  strings.TrimSpace(fields[0]),
			Secret: []byte(strings.TrimSpace(fields[1])),
		})
		if err != nil {
			return nil, fmt.Errorf("entry %d: %w", i, err)
		}
		out = append(out, k)
	}
	if len(out) == 0 {
		return nil, fmt.Errorf("%w: UI_QUERY_TOKEN_KEYS contained no entries", ErrInvalidConfig)
	}
	return out, nil
}

func computeMAC(secret []byte, payloadB64 string) []byte {
	mac := hmac.New(sha256.New, secret)
	mac.Write([]byte(Prefix))
	mac.Write([]byte("."))
	mac.Write([]byte(payloadB64))
	return mac.Sum(nil)
}

func normalizeAllowedEndpoints(eps []string) ([]string, error) {
	if len(eps) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(eps))
	out := make([]string, 0, len(eps))
	for _, raw := range eps {
		ep := strings.ToLower(strings.TrimSpace(raw))
		if !isKnownEndpoint(ep) {
			return nil, fmt.Errorf("%w: unknown allowed_endpoint %q", ErrInvalidToken, raw)
		}
		if _, dup := seen[ep]; dup {
			continue
		}
		seen[ep] = struct{}{}
		out = append(out, ep)
	}
	slices.Sort(out)
	return out, nil
}

func normalizeClaimsFields(c Claims) (Claims, error) {
	scope, err := catalog.ValidateScope(c.Scope)
	if err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	c.Scope = scope

	if sys := strings.TrimSpace(c.System); sys != "" {
		if !catalog.ValidKey(sys) {
			return Claims{}, fmt.Errorf("%w: invalid system %q", ErrInvalidToken, c.System)
		}
		c.System = sys
	} else {
		c.System = ""
	}

	if u := strings.TrimSpace(c.UserID); u != "" {
		uid, err := behavior.ValidateUserID(u)
		if err != nil {
			return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
		}
		c.UserID = uid
	} else {
		c.UserID = ""
	}

	if a := strings.TrimSpace(c.AnonymousID); a != "" {
		if c.AnonymousID != a {
			return Claims{}, fmt.Errorf("%w: anonymous_id must not contain leading or trailing whitespace", ErrInvalidToken)
		}
		anon, err := behavior.ValidateVisitorToken(a)
		if err != nil {
			return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
		}
		c.AnonymousID = anon
	} else {
		c.AnonymousID = ""
	}

	if c.ForcedFilters != nil {
		norm, err := c.ForcedFilters.Normalize()
		if err != nil {
			return Claims{}, fmt.Errorf("%w: forced_filters: %v", ErrInvalidToken, err)
		}
		c.ForcedFilters = norm
	}

	eps, err := normalizeAllowedEndpoints(c.AllowedEndpoints)
	if err != nil {
		return Claims{}, err
	}
	c.AllowedEndpoints = eps
	return c, nil
}

// Signer mints HMAC-SHA256 signed query tokens bound to a single scope.
type Signer struct {
	key SigningKey
	now func() time.Time
}

// NewSigner constructs a Signer for key.
func NewSigner(key SigningKey) (*Signer, error) {
	valid, err := validateSigningKey(key)
	if err != nil {
		return nil, err
	}
	return &Signer{
		key: valid,
		now: time.Now,
	}, nil
}

// WithNow overrides the clock used by Sign (primarily for deterministic tests).
func (s *Signer) WithNow(now func() time.Time) *Signer {
	if now != nil {
		s.now = now
	}
	return s
}

// Sign validates and normalizes claims, stamps Scope/IssuedAt/ExpiresAt when
// omitted, and returns a signed wire token ("uiqt_<payload>.<sig>").
func (s *Signer) Sign(claims Claims) (string, error) {
	if s == nil {
		return "", fmt.Errorf("%w: signer is nil", ErrInvalidConfig)
	}
	if strings.TrimSpace(claims.Scope) == "" {
		claims.Scope = s.key.Scope
	} else if strings.TrimSpace(claims.Scope) != s.key.Scope {
		return "", fmt.Errorf("%w: claims scope %q does not match signer scope %q", ErrInvalidToken, claims.Scope, s.key.Scope)
	}

	norm, err := normalizeClaimsFields(claims)
	if err != nil {
		return "", err
	}

	nowUnix := s.now().UTC().Unix()
	if norm.IssuedAt == 0 {
		norm.IssuedAt = nowUnix
	}
	if norm.IssuedAt <= 0 {
		return "", fmt.Errorf("%w: iat must be positive", ErrInvalidToken)
	}
	if norm.ExpiresAt == 0 {
		norm.ExpiresAt = norm.IssuedAt + int64(DefaultTTL/time.Second)
	}
	if norm.ExpiresAt <= norm.IssuedAt {
		return "", fmt.Errorf("%w: exp must be greater than iat", ErrInvalidToken)
	}
	if norm.ExpiresAt-norm.IssuedAt > int64(MaxTTL/time.Second) {
		return "", fmt.Errorf("%w: token TTL exceeds %s", ErrInvalidToken, MaxTTL)
	}

	payloadJSON, err := json.Marshal(norm)
	if err != nil {
		return "", fmt.Errorf("%w: marshal claims: %v", ErrInvalidToken, err)
	}
	payloadB64 := base64.RawURLEncoding.EncodeToString(payloadJSON)
	sig := computeMAC(s.key.Secret, payloadB64)
	sigB64 := base64.RawURLEncoding.EncodeToString(sig)

	token := Prefix + payloadB64 + "." + sigB64
	if len(token) > MaxTokenBytes {
		return "", fmt.Errorf("%w: token exceeds %d bytes", ErrInvalidToken, MaxTokenBytes)
	}
	return token, nil
}

// VerifierConfig configures a Verifier with asymmetric JWKS/Provider issuers
// and/or optional HMAC-SHA256 signing keys.
type VerifierConfig struct {
	Issuers  []IssuerConfig
	HMACKeys []SigningKey
}

// Verifier validates asymmetric ("discovery+jwt") and/or HMAC ("uiqt_...") query
// tokens against scope-bound keys.
type Verifier struct {
	byScope map[string][]SigningKey
	issuers map[issuerKey]*compiledIssuer
	now     func() time.Time
}

// NewVerifier constructs a Verifier from one or more scope-bound HMAC
// SigningKeys. For asymmetric JWS/JWKS verification (or mixed mode), use
// NewVerifierWithConfig.
func NewVerifier(keys ...SigningKey) (*Verifier, error) {
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: at least one signing key is required", ErrInvalidConfig)
	}
	return NewVerifierWithConfig(VerifierConfig{HMACKeys: keys})
}

// NewVerifierWithConfig constructs a Verifier configured with asymmetric
// issuers and/or HMAC signing keys.
func NewVerifierWithConfig(cfg VerifierConfig) (*Verifier, error) {
	if len(cfg.Issuers) == 0 && len(cfg.HMACKeys) == 0 {
		return nil, fmt.Errorf("%w: at least one issuer or signing key is required", ErrInvalidConfig)
	}
	byScope := make(map[string][]SigningKey)
	for i, k := range cfg.HMACKeys {
		valid, err := validateSigningKey(k)
		if err != nil {
			return nil, fmt.Errorf("key %d: %w", i, err)
		}
		byScope[valid.Scope] = append(byScope[valid.Scope], valid)
	}
	nowFn := time.Now
	issuers := make(map[issuerKey]*compiledIssuer, len(cfg.Issuers))
	for i, ic := range cfg.Issuers {
		ci, err := compileIssuer(ic, nowFn)
		if err != nil {
			return nil, fmt.Errorf("issuer %d: %w", i, err)
		}
		k := issuerKey{scope: ci.scope, issuer: ci.issuer}
		if _, dup := issuers[k]; dup {
			return nil, fmt.Errorf("%w: duplicate issuer %q for scope %q", ErrInvalidConfig, ci.issuer, ci.scope)
		}
		issuers[k] = ci
	}
	return &Verifier{
		byScope: byScope,
		issuers: issuers,
		now:     nowFn,
	}, nil
}

// WithNow overrides the clock used by Verify/VerifyContext (primarily for
// deterministic tests).
func (v *Verifier) WithNow(now func() time.Time) *Verifier {
	if now != nil {
		v.now = now
		for _, ci := range v.issuers {
			ci.setNow(now)
		}
	}
	return v
}

// Verify checks the token using context.Background(). Callers with an HTTP
// request context should prefer VerifyContext so remote JWKS fetches honor
// request cancellation and deadlines.
func (v *Verifier) Verify(token string) (Claims, error) {
	return v.VerifyContext(context.Background(), token)
}

// VerifyContext checks the wire format, cryptographic signature (asymmetric
// JWS/JWKS for "discovery+jwt" or per-scope HMAC-SHA256 for "uiqt_..."), clock
// bounds, and claim hygiene, returning canonicalized Claims on success.
func (v *Verifier) VerifyContext(ctx context.Context, token string) (Claims, error) {
	if v == nil || (len(v.byScope) == 0 && len(v.issuers) == 0) {
		return Claims{}, fmt.Errorf("%w: verifier is not configured", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if token == "" || len(token) > MaxTokenBytes {
		return Claims{}, fmt.Errorf("%w: empty or oversized token", ErrInvalidToken)
	}
	if strings.ContainsAny(token, " \t\r\n") {
		return Claims{}, fmt.Errorf("%w: token must not contain whitespace", ErrInvalidToken)
	}
	if strings.HasPrefix(token, Prefix) {
		return v.verifyHMAC(token)
	}
	if strings.Count(token, ".") == 2 {
		return v.verifyAsymmetric(ctx, token)
	}
	return Claims{}, fmt.Errorf("%w: unrecognized token format", ErrInvalidToken)
}

// VerifyParsedContext verifies a ParsedToken returned by ParseToken without
// re-splitting the compact JWS or re-decoding the JWS protected header.
func (v *Verifier) VerifyParsedContext(ctx context.Context, parsed ParsedToken) (Claims, error) {
	if v == nil || (len(v.byScope) == 0 && len(v.issuers) == 0) {
		return Claims{}, fmt.Errorf("%w: verifier is not configured", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if parsed.raw == "" {
		return Claims{}, fmt.Errorf("%w: empty parsed token", ErrInvalidToken)
	}
	if parsed.isHMAC {
		return v.verifyHMAC(parsed.raw)
	}
	return v.verifyAsymmetricParsed(ctx, parsed)
}

func (v *Verifier) verifyHMAC(token string) (Claims, error) {
	rest, ok := strings.CutPrefix(token, Prefix)
	if !ok {
		return Claims{}, fmt.Errorf("%w: missing %q prefix", ErrInvalidToken, Prefix)
	}
	payloadB64, sigB64, ok := strings.Cut(rest, ".")
	if !ok || payloadB64 == "" || sigB64 == "" || strings.Contains(sigB64, ".") {
		return Claims{}, fmt.Errorf("%w: malformed token structure", ErrInvalidToken)
	}

	sig, err := base64.RawURLEncoding.Strict().DecodeString(sigB64)
	if err != nil || len(sig) != sha256.Size {
		return Claims{}, fmt.Errorf("%w: malformed signature encoding", ErrInvalidToken)
	}
	payloadJSON, err := base64.RawURLEncoding.Strict().DecodeString(payloadB64)
	if err != nil || len(payloadJSON) == 0 {
		return Claims{}, fmt.Errorf("%w: malformed payload encoding", ErrInvalidToken)
	}

	var claims Claims
	dec := json.NewDecoder(bytes.NewReader(payloadJSON))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&claims); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		return Claims{}, fmt.Errorf("%w: malformed claims JSON", ErrInvalidToken)
	}

	scope, err := catalog.ValidateScope(claims.Scope)
	if err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}
	claims.Scope = scope

	scopeKeys := v.byScope[scope]
	if len(scopeKeys) == 0 {
		return Claims{}, ErrInvalidSignature
	}
	matched := false
	for _, k := range scopeKeys {
		expected := computeMAC(k.Secret, payloadB64)
		if hmac.Equal(sig, expected) {
			matched = true
		}
	}
	if !matched {
		return Claims{}, ErrInvalidSignature
	}

	if err := v.validateTimestamps(claims); err != nil {
		return Claims{}, err
	}

	norm, err := normalizeClaimsFields(claims)
	if err != nil {
		return Claims{}, err
	}
	return norm, nil
}

func (v *Verifier) validateTimestamps(claims Claims) error {
	nowUnix := v.now().UTC().Unix()
	skew := int64(MaxClockSkew / time.Second)
	if claims.IssuedAt <= 0 || claims.ExpiresAt <= 0 || claims.ExpiresAt <= claims.IssuedAt {
		return fmt.Errorf("%w: invalid iat/exp timestamps", ErrInvalidToken)
	}
	if claims.ExpiresAt-claims.IssuedAt > int64(MaxTTL/time.Second) {
		return fmt.Errorf("%w: token TTL exceeds %s", ErrInvalidToken, MaxTTL)
	}
	if claims.IssuedAt > nowUnix+skew {
		return fmt.Errorf("%w: token issued in the future", ErrInvalidToken)
	}
	if nowUnix > claims.ExpiresAt+skew {
		return ErrExpired
	}
	return nil
}
