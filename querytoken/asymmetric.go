package querytoken

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	_ "crypto/sha256"
	_ "crypto/sha512"
	"encoding/asn1"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-rails/user-intelligence/catalog"
)

const (
	// TokenType is the required JWS header "typ" for asymmetric query tokens
	// (RFC 8725 explicit typing). Enforcing this prevents token confusion with
	// AuthKit access tokens ("at+jwt"/"JWT").
	TokenType = "discovery+jwt"
	// Audience is the required JWT "aud" claim for asymmetric discovery query tokens.
	// Enforcing this prevents cross-service token replay.
	Audience = "user-intelligence"

	minRSABits  = 2048
	maxIssuerLen = 512
)

// AsymmetricKey signs JWS signing inputs with one asymmetric private key.
// github.com/open-rails/authkit/keys.Signer satisfies this interface directly
// without coupling querytoken to AuthKit.
type AsymmetricKey interface {
	Algorithm() string
	KID() string
	Public() crypto.PublicKey
	Sign(ctx context.Context, signingInput []byte) ([]byte, error)
}

// KeyProvider returns the current ordered asymmetric signing keys. Index 0 is
// the active signing key; reading dynamically on every Sign call enables
// zero-downtime key rotation.
type KeyProvider interface {
	SigningKeys() []AsymmetricKey
}

// PublicKey binds a verification key to its key ID and optional JWS algorithm.
// When Algorithm is non-empty, only tokens naming that exact alg verify with Key.
type PublicKey struct {
	KID       string
	Algorithm string
	Key       crypto.PublicKey
}

// PublicKeyProvider supplies live verification keys (for example from an
// in-process AuthKit keys.Source in embedded hosts).
type PublicKeyProvider interface {
	PublicKeys(ctx context.Context) ([]PublicKey, error)
}

type jwsAlgorithm struct {
	name    string
	accepts func(pub crypto.PublicKey) bool
	sign    func(key crypto.Signer, input []byte) ([]byte, error)
	verify  func(pub crypto.PublicKey, input, sig []byte) bool
}

var jwsAlgorithms = []jwsAlgorithm{
	mldsaAlg("ML-DSA-44", mldsa.MLDSA44()),
	mldsaAlg("ML-DSA-65", mldsa.MLDSA65()),
	mldsaAlg("ML-DSA-87", mldsa.MLDSA87()),
	eddsaAlg(),
	ecdsaAlg("ES256", elliptic.P256(), crypto.SHA256),
	ecdsaAlg("ES384", elliptic.P384(), crypto.SHA384),
	ecdsaAlg("ES512", elliptic.P521(), crypto.SHA512),
	rsaPKCS1Alg("RS256", crypto.SHA256),
	rsaPKCS1Alg("RS384", crypto.SHA384),
	rsaPKCS1Alg("RS512", crypto.SHA512),
	rsaPSSAlg("PS256", crypto.SHA256),
	rsaPSSAlg("PS384", crypto.SHA384),
	rsaPSSAlg("PS512", crypto.SHA512),
}

func lookupJWSAlgorithm(name string) (jwsAlgorithm, bool) {
	for _, a := range jwsAlgorithms {
		if a.name == name {
			return a, true
		}
	}
	return jwsAlgorithm{}, false
}

func defaultJWSAlgorithm(pub crypto.PublicKey) string {
	for _, name := range []string{"ML-DSA-44", "ML-DSA-65", "ML-DSA-87", "EdDSA", "ES256", "ES384", "ES512", "RS256"} {
		if a, ok := lookupJWSAlgorithm(name); ok && a.accepts(pub) {
			return name
		}
	}
	return ""
}

func hashDigest(h crypto.Hash, input []byte) []byte {
	d := h.New()
	d.Write(input)
	return d.Sum(nil)
}

func isValidRSAPublicKey(pub crypto.PublicKey) bool {
	k, ok := pub.(*rsa.PublicKey)
	if !ok || k == nil || k.N == nil {
		return false
	}
	return k.N.BitLen() >= minRSABits && k.E >= 3 && k.E%2 == 1
}

func rsaPKCS1Alg(name string, h crypto.Hash) jwsAlgorithm {
	return jwsAlgorithm{
		name:    name,
		accepts: isValidRSAPublicKey,
		sign: func(key crypto.Signer, input []byte) ([]byte, error) {
			return key.Sign(rand.Reader, hashDigest(h, input), h)
		},
		verify: func(pub crypto.PublicKey, input, sig []byte) bool {
			return rsa.VerifyPKCS1v15(pub.(*rsa.PublicKey), h, hashDigest(h, input), sig) == nil
		},
	}
}

func rsaPSSAlg(name string, h crypto.Hash) jwsAlgorithm {
	return jwsAlgorithm{
		name:    name,
		accepts: isValidRSAPublicKey,
		sign: func(key crypto.Signer, input []byte) ([]byte, error) {
			return key.Sign(rand.Reader, hashDigest(h, input), &rsa.PSSOptions{
				SaltLength: rsa.PSSSaltLengthEqualsHash,
				Hash:       h,
			})
		},
		verify: func(pub crypto.PublicKey, input, sig []byte) bool {
			return rsa.VerifyPSS(pub.(*rsa.PublicKey), h, hashDigest(h, input), sig, &rsa.PSSOptions{
				SaltLength: rsa.PSSSaltLengthEqualsHash,
			}) == nil
		},
	}
}

func ecdsaAlg(name string, curve elliptic.Curve, h crypto.Hash) jwsAlgorithm {
	size := (curve.Params().BitSize + 7) / 8
	return jwsAlgorithm{
		name: name,
		accepts: func(pub crypto.PublicKey) bool {
			k, ok := pub.(*ecdsa.PublicKey)
			return ok && k != nil && k.Curve == curve
		},
		sign: func(key crypto.Signer, input []byte) ([]byte, error) {
			der, err := key.Sign(rand.Reader, hashDigest(h, input), h)
			if err != nil {
				return nil, err
			}
			var rs struct{ R, S *big.Int }
			if rest, err := asn1.Unmarshal(der, &rs); err != nil || len(rest) != 0 || rs.R == nil || rs.S == nil || rs.R.Sign() <= 0 || rs.S.Sign() <= 0 {
				return nil, errors.New("querytoken: malformed ECDSA signature")
			}
			if len(rs.R.Bytes()) > size || len(rs.S.Bytes()) > size {
				return nil, errors.New("querytoken: ECDSA signature component exceeds curve size")
			}
			out := make([]byte, 2*size)
			rs.R.FillBytes(out[:size])
			rs.S.FillBytes(out[size:])
			return out, nil
		},
		verify: func(pub crypto.PublicKey, input, sig []byte) bool {
			if len(sig) != 2*size {
				return false
			}
			r := new(big.Int).SetBytes(sig[:size])
			s := new(big.Int).SetBytes(sig[size:])
			return ecdsa.Verify(pub.(*ecdsa.PublicKey), hashDigest(h, input), r, s)
		},
	}
}

func eddsaAlg() jwsAlgorithm {
	return jwsAlgorithm{
		name: "EdDSA",
		accepts: func(pub crypto.PublicKey) bool {
			k, ok := pub.(ed25519.PublicKey)
			return ok && len(k) == ed25519.PublicKeySize
		},
		sign: func(key crypto.Signer, input []byte) ([]byte, error) {
			return key.Sign(rand.Reader, input, crypto.Hash(0))
		},
		verify: func(pub crypto.PublicKey, input, sig []byte) bool {
			return ed25519.Verify(pub.(ed25519.PublicKey), input, sig)
		},
	}
}

func mldsaAlg(name string, params mldsa.Parameters) jwsAlgorithm {
	return jwsAlgorithm{
		name: name,
		accepts: func(pub crypto.PublicKey) bool {
			k, ok := pub.(*mldsa.PublicKey)
			return ok && k != nil && k.Parameters() == params
		},
		sign: func(key crypto.Signer, input []byte) ([]byte, error) {
			return key.Sign(rand.Reader, input, &mldsa.Options{})
		},
		verify: func(pub crypto.PublicKey, input, sig []byte) bool {
			return mldsa.Verify(pub.(*mldsa.PublicKey), input, sig, nil) == nil
		},
	}
}

// NewAsymmetricKey wraps a standard library crypto.Signer (e.g. *mldsa.PrivateKey,
// ed25519.PrivateKey, *ecdsa.PrivateKey, or *rsa.PrivateKey) as an AsymmetricKey.
// When alg is "", the key's default JWS algorithm is selected (ML-DSA-44/65/87,
// EdDSA, ES256/384/512 by curve, or RS256 for RSA).
func NewAsymmetricKey(kid, alg string, key crypto.Signer) (AsymmetricKey, error) {
	if kid == "" || kid != strings.TrimSpace(kid) {
		return nil, fmt.Errorf("%w: kid is required without surrounding whitespace", ErrInvalidConfig)
	}
	if key == nil {
		return nil, fmt.Errorf("%w: signing key is nil", ErrInvalidConfig)
	}
	pub := key.Public()
	if alg == "" {
		alg = defaultJWSAlgorithm(pub)
	}
	a, ok := lookupJWSAlgorithm(alg)
	if !ok {
		return nil, fmt.Errorf("%w: unsupported asymmetric algorithm %q", ErrInvalidConfig, alg)
	}
	if !a.accepts(pub) {
		return nil, fmt.Errorf("%w: key type %T is not valid for %s", ErrInvalidConfig, pub, alg)
	}
	return &stdlibAsymmetricKey{
		kid: kid,
		alg: a,
		key: key,
		pub: pub,
	}, nil
}

type stdlibAsymmetricKey struct {
	kid string
	alg jwsAlgorithm
	key crypto.Signer
	pub crypto.PublicKey
}

func (k *stdlibAsymmetricKey) Algorithm() string        { return k.alg.name }
func (k *stdlibAsymmetricKey) KID() string              { return k.kid }
func (k *stdlibAsymmetricKey) Public() crypto.PublicKey { return k.pub }

func (k *stdlibAsymmetricKey) Sign(_ context.Context, signingInput []byte) ([]byte, error) {
	return k.alg.sign(k.key, signingInput)
}

type staticKeyProvider struct {
	keys []AsymmetricKey
}

func (p staticKeyProvider) SigningKeys() []AsymmetricKey { return p.keys }

func validateIssuerString(raw string) (string, error) {
	iss := strings.TrimSpace(raw)
	if iss == "" || len(iss) > maxIssuerLen || !utf8.ValidString(iss) || strings.ContainsRune(iss, 0) {
		return "", fmt.Errorf("%w: issuer must be 1-%d valid UTF-8 bytes without NUL", ErrInvalidConfig, maxIssuerLen)
	}
	return iss, nil
}

// AsymmetricSigner mints compact 3-part JWS discovery query tokens ("discovery+jwt")
// bound to a single tenant scope and issuer.
type AsymmetricSigner struct {
	scope    string
	issuer   string
	provider KeyProvider
	now      func() time.Time
}

// NewAsymmetricSigner constructs an AsymmetricSigner that reads the active
// signing key dynamically from provider.SigningKeys()[0] on every Sign call.
func NewAsymmetricSigner(scope, issuer string, provider KeyProvider) (*AsymmetricSigner, error) {
	validScope, err := catalog.ValidateScope(scope)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	validIssuer, err := validateIssuerString(issuer)
	if err != nil {
		return nil, err
	}
	if provider == nil {
		return nil, fmt.Errorf("%w: key provider is required", ErrInvalidConfig)
	}
	return &AsymmetricSigner{
		scope:    validScope,
		issuer:   validIssuer,
		provider: provider,
		now:      time.Now,
	}, nil
}

// NewStaticAsymmetricSigner constructs an AsymmetricSigner backed by a single
// fixed AsymmetricKey.
func NewStaticAsymmetricSigner(scope, issuer string, key AsymmetricKey) (*AsymmetricSigner, error) {
	if key == nil {
		return nil, fmt.Errorf("%w: asymmetric key is required", ErrInvalidConfig)
	}
	if err := validateAsymmetricKey(key); err != nil {
		return nil, err
	}
	return NewAsymmetricSigner(scope, issuer, staticKeyProvider{keys: []AsymmetricKey{key}})
}

func validateAsymmetricKey(key AsymmetricKey) error {
	if key == nil {
		return fmt.Errorf("%w: asymmetric key is nil", ErrInvalidConfig)
	}
	kid := key.KID()
	if kid == "" || kid != strings.TrimSpace(kid) {
		return fmt.Errorf("%w: asymmetric key kid must be set without surrounding whitespace", ErrInvalidConfig)
	}
	a, ok := lookupJWSAlgorithm(key.Algorithm())
	if !ok {
		return fmt.Errorf("%w: unsupported asymmetric algorithm %q", ErrInvalidConfig, key.Algorithm())
	}
	if !a.accepts(key.Public()) {
		return fmt.Errorf("%w: key %q (%T) is not valid for %s", ErrInvalidConfig, kid, key.Public(), a.name)
	}
	return nil
}

// WithNow overrides the clock used by Sign (primarily for deterministic tests).
func (s *AsymmetricSigner) WithNow(now func() time.Time) *AsymmetricSigner {
	if now != nil {
		s.now = now
	}
	return s
}

type jwsHeader struct {
	Alg string `json:"alg"`
	KID string `json:"kid"`
	Typ string `json:"typ"`
}

type jwsPayload struct {
	Iss              string          `json:"iss"`
	Aud              string          `json:"aud"`
	Scope            string          `json:"scope"`
	System           string          `json:"system,omitempty"`
	Sub              string          `json:"sub,omitempty"`
	Anon             string          `json:"anon,omitempty"`
	ForcedFilters    *catalog.Filter `json:"forced_filters,omitempty"`
	AllowedEndpoints []string        `json:"allowed_endpoints,omitempty"`
	Iat              int64           `json:"iat"`
	Exp              int64           `json:"exp"`
}

// Sign validates and normalizes claims, stamps Scope/IssuedAt/ExpiresAt when
// omitted, signs with provider.SigningKeys()[0], and returns a compact 3-part
// JWS (<b64url(header)>.<b64url(payload)>.<b64url(sig)>).
func (s *AsymmetricSigner) Sign(ctx context.Context, claims Claims) (string, error) {
	if s == nil || s.provider == nil {
		return "", fmt.Errorf("%w: asymmetric signer is nil", ErrInvalidConfig)
	}
	if ctx == nil {
		ctx = context.Background()
	}

	keys := s.provider.SigningKeys()
	if len(keys) == 0 || keys[0] == nil {
		return "", fmt.Errorf("%w: key provider returned no active signing key", ErrInvalidConfig)
	}
	active := keys[0]
	if err := validateAsymmetricKey(active); err != nil {
		return "", err
	}

	if strings.TrimSpace(claims.Scope) == "" {
		claims.Scope = s.scope
	} else if strings.TrimSpace(claims.Scope) != s.scope {
		return "", fmt.Errorf("%w: claims scope %q does not match signer scope %q", ErrInvalidToken, claims.Scope, s.scope)
	}
	if iss := strings.TrimSpace(claims.Issuer); iss != "" && iss != s.issuer {
		return "", fmt.Errorf("%w: claims issuer %q does not match signer issuer %q", ErrInvalidToken, claims.Issuer, s.issuer)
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

	headerJSON, err := json.Marshal(jwsHeader{
		Alg: active.Algorithm(),
		KID: active.KID(),
		Typ: TokenType,
	})
	if err != nil {
		return "", fmt.Errorf("%w: marshal header: %v", ErrInvalidToken, err)
	}
	payloadJSON, err := json.Marshal(jwsPayload{
		Iss:              s.issuer,
		Aud:              Audience,
		Scope:            norm.Scope,
		System:           norm.System,
		Sub:              norm.UserID,
		Anon:             norm.AnonymousID,
		ForcedFilters:    norm.ForcedFilters,
		AllowedEndpoints: norm.AllowedEndpoints,
		Iat:              norm.IssuedAt,
		Exp:              norm.ExpiresAt,
	})
	if err != nil {
		return "", fmt.Errorf("%w: marshal claims: %v", ErrInvalidToken, err)
	}

	signingInput := base64.RawURLEncoding.EncodeToString(headerJSON) + "." + base64.RawURLEncoding.EncodeToString(payloadJSON)
	sig, err := active.Sign(ctx, []byte(signingInput))
	if err != nil {
		return "", fmt.Errorf("querytoken: sign: %w", err)
	}
	if len(sig) == 0 {
		return "", errors.New("querytoken: signer returned empty signature")
	}

	token := signingInput + "." + base64.RawURLEncoding.EncodeToString(sig)
	if len(token) > MaxTokenBytes {
		return "", fmt.Errorf("%w: token exceeds %d bytes", ErrInvalidToken, MaxTokenBytes)
	}
	return token, nil
}

// ParsedToken holds pre-split wire segments and the decoded JWS protected
// header from ParseToken so middleware can distinguish query tokens from API
// keys / AuthKit access tokens and pass the parsed token straight into
// Verifier.VerifyParsedContext without decoding the JWS header twice.
type ParsedToken struct {
	raw        string
	isHMAC     bool
	headerB64  string
	payloadB64 string
	sigB64     string
	header     jwsHeader
	headerErr  error
}

// ParseToken inspects tok once and reports whether it is a User Intelligence
// discovery query token: either a legacy HMAC token starting with "uiqt_" or a
// compact 3-part JWS whose decoded header declares typ == "discovery+jwt".
// AuthKit access tokens ("at+jwt" / "JWT") and API keys return (zero, false).
func ParseToken(tok string) (ParsedToken, bool) {
	if tok == "" || len(tok) > MaxTokenBytes || strings.ContainsAny(tok, " \t\r\n") {
		return ParsedToken{}, false
	}
	if strings.HasPrefix(tok, Prefix) {
		return ParsedToken{raw: tok, isHMAC: true}, true
	}
	headerB64, rest, ok := strings.Cut(tok, ".")
	if !ok || headerB64 == "" {
		return ParsedToken{}, false
	}
	payloadB64, sigB64, ok := strings.Cut(rest, ".")
	if !ok || payloadB64 == "" || sigB64 == "" || strings.Contains(sigB64, ".") {
		return ParsedToken{}, false
	}
	rawHeader, err := base64.RawURLEncoding.Strict().DecodeString(headerB64)
	if err != nil || len(rawHeader) == 0 {
		return ParsedToken{}, false
	}
	var hdr jwsHeader
	hdrDec := json.NewDecoder(bytes.NewReader(rawHeader))
	hdrDec.DisallowUnknownFields()
	if err := hdrDec.Decode(&hdr); err != nil || hdrDec.Decode(&struct{}{}) != io.EOF {
		var loose struct {
			Typ string `json:"typ"`
		}
		if json.Unmarshal(rawHeader, &loose) == nil && loose.Typ == TokenType {
			return ParsedToken{
				raw:        tok,
				headerB64:  headerB64,
				payloadB64: payloadB64,
				sigB64:     sigB64,
				headerErr:  fmt.Errorf("%w: malformed JWS header JSON", ErrInvalidToken),
			}, true
		}
		return ParsedToken{}, false
	}
	if hdr.Typ != TokenType {
		return ParsedToken{}, false
	}
	return ParsedToken{
		raw:        tok,
		headerB64:  headerB64,
		payloadB64: payloadB64,
		sigB64:     sigB64,
		header:     hdr,
	}, true
}

// IsQueryToken reports whether tok is a User Intelligence discovery query token:
// either a legacy HMAC token starting with "uiqt_" or a compact 3-part JWS
// whose decoded header declares typ == "discovery+jwt".
//
// AuthKit access tokens ("at+jwt" / "JWT") and API keys return false.
func IsQueryToken(tok string) bool {
	_, ok := ParseToken(tok)
	return ok
}

func (v *Verifier) verifyAsymmetric(ctx context.Context, token string) (Claims, error) {
	headerB64, rest, ok := strings.Cut(token, ".")
	if !ok || headerB64 == "" {
		return Claims{}, fmt.Errorf("%w: malformed JWS structure", ErrInvalidToken)
	}
	payloadB64, sigB64, ok := strings.Cut(rest, ".")
	if !ok || payloadB64 == "" || sigB64 == "" || strings.Contains(sigB64, ".") {
		return Claims{}, fmt.Errorf("%w: malformed JWS structure", ErrInvalidToken)
	}

	headerJSON, err := base64.RawURLEncoding.Strict().DecodeString(headerB64)
	if err != nil || len(headerJSON) == 0 {
		return Claims{}, fmt.Errorf("%w: malformed JWS header encoding", ErrInvalidToken)
	}
	var hdr jwsHeader
	hdrDec := json.NewDecoder(bytes.NewReader(headerJSON))
	hdrDec.DisallowUnknownFields()
	if err := hdrDec.Decode(&hdr); err != nil || hdrDec.Decode(&struct{}{}) != io.EOF {
		return Claims{}, fmt.Errorf("%w: malformed JWS header JSON", ErrInvalidToken)
	}
	return v.verifyAsymmetricParsed(ctx, ParsedToken{
		raw:        token,
		headerB64:  headerB64,
		payloadB64: payloadB64,
		sigB64:     sigB64,
		header:     hdr,
	})
}

func (v *Verifier) verifyAsymmetricParsed(ctx context.Context, pt ParsedToken) (Claims, error) {
	if pt.headerErr != nil {
		return Claims{}, pt.headerErr
	}
	hdr := pt.header
	if hdr.Typ != TokenType {
		return Claims{}, fmt.Errorf("%w: unsupported JWS typ %q", ErrInvalidToken, hdr.Typ)
	}
	if hdr.KID == "" || hdr.KID != strings.TrimSpace(hdr.KID) {
		return Claims{}, fmt.Errorf("%w: missing or invalid JWS kid", ErrInvalidToken)
	}
	alg, ok := lookupJWSAlgorithm(hdr.Alg)
	if !ok {
		return Claims{}, fmt.Errorf("%w: unsupported JWS alg %q", ErrInvalidToken, hdr.Alg)
	}

	sig, err := base64.RawURLEncoding.Strict().DecodeString(pt.sigB64)
	if err != nil || len(sig) == 0 {
		return Claims{}, fmt.Errorf("%w: malformed JWS signature encoding", ErrInvalidToken)
	}
	payloadJSON, err := base64.RawURLEncoding.Strict().DecodeString(pt.payloadB64)
	if err != nil || len(payloadJSON) == 0 {
		return Claims{}, fmt.Errorf("%w: malformed JWS payload encoding", ErrInvalidToken)
	}

	var payload jwsPayload
	payDec := json.NewDecoder(bytes.NewReader(payloadJSON))
	payDec.DisallowUnknownFields()
	if err := payDec.Decode(&payload); err != nil || payDec.Decode(&struct{}{}) != io.EOF {
		return Claims{}, fmt.Errorf("%w: malformed JWS payload JSON", ErrInvalidToken)
	}
	if payload.Aud != Audience {
		return Claims{}, fmt.Errorf("%w: invalid audience %q", ErrInvalidToken, payload.Aud)
	}
	if payload.Iss == "" || payload.Iss != strings.TrimSpace(payload.Iss) {
		return Claims{}, fmt.Errorf("%w: missing or invalid issuer", ErrInvalidToken)
	}

	scope, err := catalog.ValidateScope(payload.Scope)
	if err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidToken, err)
	}

	issuerEntry, ok := v.issuers[issuerKey{scope: scope, issuer: payload.Iss}]
	if !ok {
		return Claims{}, ErrInvalidSignature
	}

	pubKey, found, err := issuerEntry.lookupKey(ctx, hdr.KID)
	if err != nil {
		return Claims{}, fmt.Errorf("%w: %v", ErrInvalidSignature, err)
	}
	if !found {
		return Claims{}, ErrInvalidSignature
	}
	if pubKey.Algorithm != "" && pubKey.Algorithm != hdr.Alg {
		return Claims{}, ErrInvalidSignature
	}

	signingInput := make([]byte, len(pt.headerB64)+1+len(pt.payloadB64))
	copy(signingInput, pt.headerB64)
	signingInput[len(pt.headerB64)] = '.'
	copy(signingInput[len(pt.headerB64)+1:], pt.payloadB64)
	if !alg.accepts(pubKey.Key) || !alg.verify(pubKey.Key, signingInput, sig) {
		return Claims{}, ErrInvalidSignature
	}

	claims := Claims{
		Issuer:           payload.Iss,
		Scope:            scope,
		System:           payload.System,
		UserID:           payload.Sub,
		AnonymousID:      payload.Anon,
		ForcedFilters:    payload.ForcedFilters,
		AllowedEndpoints: payload.AllowedEndpoints,
		IssuedAt:         payload.Iat,
		ExpiresAt:        payload.Exp,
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
