package outbox

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base32"
	"errors"
	"fmt"
	"net/mail"
	"regexp"
	"strings"
	"unicode/utf8"

	"github.com/google/uuid"
)

// ErrInvalidReplyToToken indicates a missing, malformed, tampered, or
// wrong-scope Reply-To correlation token. Matches errors.Is(err, ErrInvalidToken).
var ErrInvalidReplyToToken error = domainError{msg: "outbox: invalid reply-to token", target: ErrInvalidToken}

const (
	// DefaultReplyToLocalPartPrefix is the default "+" tag prefix for signed
	// Reply-To addresses (reply+<token>@<domain>).
	DefaultReplyToLocalPartPrefix = "reply"

	replyToPurpose       = "user-intelligence outbox reply-to"
	replyToTokenVersion  = byte(0x01)
	replyToSigBytes      = 16
	replyToTokenRawBytes = 1 + 16 + replyToSigBytes // 33 bytes -> 53 unpadded base32 chars
	replyToTokenLen      = 53
	maxEmailAddrLen      = 320
	maxReplyPrefix       = 10 // 10 + 1('+') + 53 = 64, RFC 5321's local-part limit
	maxReplyToNameBytes  = 255
)

var (
	replyToBase32   = base32.StdEncoding.WithPadding(base32.NoPadding)
	replyPrefixRe   = regexp.MustCompile(`^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$`)
	replyDomainRe   = regexp.MustCompile(`^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$`)
	headerAddressRe = regexp.MustCompile(`([^\s<>()"',;:@\x00]+)@[a-zA-Z0-9.-]+`)
)

func validateDomainHost(raw string) (string, error) {
	d := strings.ToLower(strings.TrimSpace(raw))
	if d == "" {
		return "", nil
	}
	if len(d) > 253 || !replyDomainRe.MatchString(d) {
		return "", fmt.Errorf("invalid domain %q", raw)
	}
	return d, nil
}

// ReplyToClaims holds the authenticated correlation fields verified from a
// signed Reply-To address token. Tokens carry only the version, 16-byte thread
// UUID, and 16-byte scope-bound HMAC-SHA256 tag (never plaintext scope or PII).
type ReplyToClaims struct {
	Scope    string
	ThreadID string
}

type replyToSigner struct {
	domain string
	prefix string
	name   string
	keys   [][]byte
}

func newReplyToSigner(secret string, previous []string, domain, prefix, name string) (*replyToSigner, error) {
	secret = strings.TrimSpace(secret)
	domainRaw := strings.TrimSpace(domain)
	prefixRaw := strings.TrimSpace(prefix)
	name = strings.TrimSpace(name)

	if secret == "" && len(previous) == 0 && domainRaw == "" && prefixRaw == "" && name == "" {
		return nil, nil
	}
	if secret == "" {
		return nil, errors.New("outbox: ReplyToSecret is required when ReplyToDomain, ReplyToLocalPartPrefix, ReplyToName, or ReplyToPreviousSecrets is set")
	}
	if name != "" && domainRaw == "" {
		return nil, errors.New("outbox: ReplyToDomain is required when ReplyToName is set")
	}
	primary, err := parseSigningSecret(secret)
	if err != nil {
		return nil, fmt.Errorf("outbox: ReplyToSecret: %w", err)
	}
	keys := [][]byte{primary}
	for i, prev := range previous {
		k, err := parseSigningSecret(strings.TrimSpace(prev))
		if err != nil {
			return nil, fmt.Errorf("outbox: ReplyToPreviousSecrets[%d]: %w", i, err)
		}
		keys = append(keys, k)
	}
	cleanDomain, err := validateDomainHost(domainRaw)
	if err != nil {
		return nil, fmt.Errorf("outbox: ReplyToDomain: %w", err)
	}
	cleanPrefix := prefixRaw
	if cleanPrefix == "" {
		cleanPrefix = DefaultReplyToLocalPartPrefix
	}
	if len(cleanPrefix) > maxReplyPrefix || !replyPrefixRe.MatchString(cleanPrefix) {
		return nil, fmt.Errorf("outbox: invalid ReplyToLocalPartPrefix %q", prefix)
	}
	if len(name) > maxReplyToNameBytes || !utf8.ValidString(name) || strings.ContainsAny(name, "\r\n\x00") {
		return nil, fmt.Errorf("outbox: invalid ReplyToName %q", name)
	}
	return &replyToSigner{
		domain: cleanDomain,
		prefix: cleanPrefix,
		name:   name,
		keys:   keys,
	}, nil
}

func replyToMAC(key []byte, scope string, threadUUID []byte) []byte {
	h := hmac.New(sha256.New, key)
	_, _ = h.Write([]byte(replyToPurpose))
	_, _ = h.Write([]byte{0, replyToTokenVersion})
	_, _ = h.Write([]byte(scope))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write(threadUUID)
	return h.Sum(nil)[:replyToSigBytes]
}

func mintReplyToTokenWithKey(key []byte, scope, threadID string) (string, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return "", fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	parsedThread, err := uuid.Parse(strings.TrimSpace(threadID))
	if err != nil {
		return "", fmt.Errorf("%w: thread_id must be a valid UUID", ErrInvalid)
	}
	var buf [replyToTokenRawBytes]byte
	buf[0] = replyToTokenVersion
	copy(buf[1:17], parsedThread[:])
	copy(buf[17:33], replyToMAC(key, scope, parsedThread[:]))
	return strings.ToLower(replyToBase32.EncodeToString(buf[:])), nil
}

func (s *replyToSigner) mintAddress(scope, threadID string) (string, error) {
	if s == nil || s.domain == "" {
		return "", fmt.Errorf("%w: reply-to domain is not configured", ErrInvalid)
	}
	tok, err := mintReplyToTokenWithKey(s.keys[0], scope, threadID)
	if err != nil {
		return "", err
	}
	addr := s.prefix + "+" + tok + "@" + s.domain
	if parsed, perr := mail.ParseAddress(addr); len(addr) > maxEmailAddrLen || perr != nil || parsed.Address != addr {
		return "", fmt.Errorf("%w: invalid minted reply-to address", ErrInvalid)
	}
	return addr, nil
}

// verifyReplyToTokenWithKeys finds a token signed for scope in a bare token or
// in a raw address header of any length, however malformed the rest of it is,
// and returns the claims and the address (or token) that carried it.
func verifyReplyToTokenWithKeys(keys [][]byte, scope, tokenOrHeader string) (ReplyToClaims, string, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return ReplyToClaims{}, "", fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	if raw := strings.TrimSpace(tokenOrHeader); !strings.ContainsRune(raw, '@') {
		if claims, ok := verifyRawReplyToken(keys, scope, raw); ok {
			return claims, raw, nil
		}
		return ReplyToClaims{}, "", ErrInvalidReplyToToken
	}
	for _, m := range headerAddressRe.FindAllStringSubmatch(tokenOrHeader, -1) {
		local := m[1]
		if claims, ok := verifyRawReplyToken(keys, scope, local[strings.LastIndexByte(local, '+')+1:]); ok {
			return claims, m[0], nil
		}
	}
	return ReplyToClaims{}, "", ErrInvalidReplyToToken
}

func verifyRawReplyToken(keys [][]byte, scope, token string) (ReplyToClaims, bool) {
	norm := strings.ToUpper(strings.TrimSpace(token))
	if len(norm) != replyToTokenLen {
		return ReplyToClaims{}, false
	}
	raw, err := replyToBase32.DecodeString(norm)
	if err != nil || len(raw) != replyToTokenRawBytes || raw[0] != replyToTokenVersion {
		return ReplyToClaims{}, false
	}
	threadBytes := raw[1:17]
	sig := raw[17:33]
	matched := false
	for _, key := range keys {
		if hmac.Equal(sig, replyToMAC(key, scope, threadBytes)) {
			matched = true
			break
		}
	}
	if !matched {
		return ReplyToClaims{}, false
	}
	tid, err := uuid.FromBytes(threadBytes)
	if err != nil {
		return ReplyToClaims{}, false
	}
	return ReplyToClaims{
		Scope:    scope,
		ThreadID: tid.String(),
	}, true
}

// MintReplyToToken returns a fixed 53-character lowercase base32 HMAC-SHA256
// correlation token ([version:1B][thread_id:16B][mac:16B]) cryptographically
// bound to (scope, threadID) under secret without embedding plaintext scope or
// user PII.
func MintReplyToToken(secret, scope, threadID string) (string, error) {
	key, err := parseSigningSecret(strings.TrimSpace(secret))
	if err != nil {
		return "", fmt.Errorf("%w: reply-to secret: %v", ErrInvalid, err)
	}
	return mintReplyToTokenWithKey(key, scope, threadID)
}

// MintReplyToAddress returns an RFC 5321-safe, case-insensitive, zero-PII
// signed Reply-To address (<prefix>+<53-char-base32>@<domain>, local-part <= 64
// bytes) cryptographically bound to (scope, threadID). When localPartPrefix is
// empty, DefaultReplyToLocalPartPrefix ("reply") is used.
func MintReplyToAddress(secret, domain, localPartPrefix, scope, threadID string) (string, error) {
	s, err := newReplyToSigner(secret, nil, domain, localPartPrefix, "")
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return s.mintAddress(scope, threadID)
}

// VerifyReplyToToken verifies a signed Reply-To token (or extracts and verifies
// the token from a full Reply-To/To address header, case-insensitively) bound to
// scope against secret and optional previousSecrets using constant-time
// HMAC-SHA256 comparison. Returns ErrInvalidReplyToToken on any mismatch.
func VerifyReplyToToken(secret, scope, tokenOrAddress string, previousSecrets ...string) (ReplyToClaims, error) {
	primary, err := parseSigningSecret(strings.TrimSpace(secret))
	if err != nil {
		return ReplyToClaims{}, fmt.Errorf("%w: reply-to secret: %v", ErrInvalid, err)
	}
	keys := make([][]byte, 0, 1+len(previousSecrets))
	keys = append(keys, primary)
	for i, prev := range previousSecrets {
		k, err := parseSigningSecret(strings.TrimSpace(prev))
		if err != nil {
			return ReplyToClaims{}, fmt.Errorf("%w: previous secret %d: %v", ErrInvalid, i, err)
		}
		keys = append(keys, k)
	}
	claims, _, err := verifyReplyToTokenWithKeys(keys, scope, tokenOrAddress)
	return claims, err
}

// MintReplyToAddress mints a signed Reply-To address using this Outbox's
// configured ReplyToSecret, ReplyToDomain, and ReplyToLocalPartPrefix.
func (o *Outbox) MintReplyToAddress(scope, threadID string) (string, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return "", err
	}
	if o.replyTo == nil || o.replyTo.domain == "" {
		return "", fmt.Errorf("%w: reply-to signing is not configured", ErrInvalid)
	}
	return o.replyTo.mintAddress(scope, threadID)
}

// VerifyReplyToAddress verifies a signed Reply-To address or token using this
// Outbox's configured ReplyToSecret / ReplyToPreviousSecrets and enforces that
// the token is cryptographically bound to scope. Returns ErrInvalidReplyToToken
// on any mismatch.
func (o *Outbox) VerifyReplyToAddress(scope, tokenOrAddress string) (ReplyToClaims, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return ReplyToClaims{}, err
	}
	if o.replyTo == nil {
		return ReplyToClaims{}, ErrInvalidReplyToToken
	}
	claims, _, err := verifyReplyToTokenWithKeys(o.replyTo.keys, scope, tokenOrAddress)
	return claims, err
}
