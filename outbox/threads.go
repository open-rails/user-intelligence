package outbox

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base32"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/message/email"
	"github.com/open-rails/user-intelligence/internal/cursor"
)

type domainError struct {
	msg    string
	target error
}

func (e domainError) Error() string   { return e.msg }
func (e domainError) Is(t error) bool { return t == e.target }

var (
	// ErrThreadNotFound indicates no outbound or inbound messages exist for the
	// requested thread ID in scope. Matches errors.Is(err, ErrNotFound).
	ErrThreadNotFound error = domainError{msg: "outbox: thread not found", target: ErrNotFound}
	// ErrInvalidReplyToToken indicates a missing, malformed, tampered, or
	// wrong-scope Reply-To correlation token. Matches errors.Is(err, ErrInvalidToken).
	ErrInvalidReplyToToken error = domainError{msg: "outbox: invalid reply-to token", target: ErrInvalidToken}
)

// Message directions, author kinds, sort orders, and category-dedupe reasons.
const (
	DirectionOutbound = "outbound"
	DirectionInbound  = "inbound"

	AuthorKindSystem = "system"
	AuthorKindHuman  = "human"
	AuthorKindLLM    = "llm"

	OrderDesc = "desc"
	OrderAsc  = "asc"

	// ReasonAlreadyNotifiedCategory is returned in DispatchResult.Reason when
	// OncePerCategory suppresses a duplicate send for (scope, user_id, category).
	ReasonAlreadyNotifiedCategory = "already_notified_category"

	// MaxCheckNotifiedCategoryBatchSize bounds userIDs passed to CheckNotifiedCategory.
	MaxCheckNotifiedCategoryBatchSize = 1000

	// DefaultReplyToLocalPartPrefix is the default "+" tag prefix for signed
	// Reply-To addresses (reply+<token>@<domain>).
	DefaultReplyToLocalPartPrefix = "reply"

	// FieldData keys attached to non-sensitive outbound emails when delivered so
	// custom message.Senders can emit RFC-5322 threading headers without
	// changing helpers/message.Message. Stripped before storing content JSON.
	FieldThreadID     = "thread_id"
	FieldRFCMessageID = "rfc_message_id"
	FieldInReplyTo    = "in_reply_to"
	FieldReferences   = "references"

	replyToPurpose       = "user-intelligence outbox reply-to"
	replyToTokenVersion  = byte(0x01)
	replyToSigBytes      = 16
	replyToTokenRawBytes = 1 + 16 + replyToSigBytes // 33 bytes -> 53 unpadded base32 chars
	replyToTokenLen      = 53
	maxLocalPartLen      = 64 // RFC 5321 §4.5.3.1.1
	maxEmailAddrLen      = 320
	maxReplyPrefix       = 10 // 10 + 1('+') + 53 = 64
	maxReplyToNameBytes  = 255
	maxRFCMessageID      = 512
	maxReferencesBytes   = 8192
	maxCorrelationRFCIDs = 64
	maxAuthorIDBytes     = 255
	maxSubjectBytes      = 998
)

var (
	replyToBase32   = base32.StdEncoding.WithPadding(base32.NoPadding)
	categoryRe      = regexp.MustCompile(`^[a-z][a-z0-9_-]*(\.[a-z][a-z0-9_-]*)*$`)
	replyPrefixRe   = regexp.MustCompile(`^[a-zA-Z0-9_-]+(?:\.[a-zA-Z0-9_-]+)*$`)
	replyDomainRe   = regexp.MustCompile(`^[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?(?:\.[a-zA-Z0-9](?:[a-zA-Z0-9-]{0,61}[a-zA-Z0-9])?)*$`)
	rfcAngleTokenRe = regexp.MustCompile(`<([^<>\s]+)>`)
)

// ValidCategory reports whether category is a valid outbox category identifier:
// 1-128 ASCII bytes of dot-separated lowercase alphanumeric/underscore/hyphen
// segments, each starting with a lowercase letter (for example
// "openrails.receipt", "security-notice-2026-01", or
// "billing-migration-2026").
func ValidCategory(category string) bool {
	return len(category) > 0 && len(category) <= 128 && categoryRe.MatchString(category)
}

// ValidAuthorKind reports whether kind is one of "system", "human", or "llm".
func ValidAuthorKind(kind string) bool {
	switch kind {
	case AuthorKindSystem, AuthorKindHuman, AuthorKindLLM:
		return true
	default:
		return false
	}
}

func validateOutboxMessage(m message.Message) error {
	if !ValidCategory(m.Category) {
		return fmt.Errorf("%w: invalid category %q", ErrInvalid, m.Category)
	}
	probe := m
	probe.Category = strings.ReplaceAll(m.Category, "-", "_")
	return probe.Validate()
}

// sendViaTransport delivers m through sender while preserving hyphenated
// categories in the database and for custom senders, and falling back to an
// underscore-normalized category copy for helpers/message transports whose
// internal Validate rejects hyphens.
func sendViaTransport(ctx context.Context, sender message.Sender, m message.Message) error {
	if strings.ContainsRune(m.Category, '-') {
		if _, isHelpersEmail := sender.(*email.Sender); isHelpersEmail {
			cp := m
			cp.Category = strings.ReplaceAll(cp.Category, "-", "_")
			return sender.Send(ctx, cp)
		}
	}
	err := sender.Send(ctx, m)
	if err != nil && strings.ContainsRune(m.Category, '-') && strings.Contains(err.Error(), "message: category ") {
		cp := m
		cp.Category = strings.ReplaceAll(cp.Category, "-", "_")
		return sender.Send(ctx, cp)
	}
	return err
}

func newUUIDv7() string {
	if id, err := uuid.NewV7(); err == nil {
		return id.String()
	}
	return uuid.NewString()
}

func categoryLockKey(schema, scope, userID, category string) int64 {
	h := sha256.New()
	_, _ = h.Write([]byte("outbox:once_per_category"))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(schema))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(scope))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(userID))
	_, _ = h.Write([]byte{0})
	_, _ = h.Write([]byte(category))
	sum := h.Sum(nil)
	return int64(binary.BigEndian.Uint64(sum[:8]))
}

func validateRFCHeaderValue(field, raw string, maxBytes int) (string, error) {
	v := strings.TrimSpace(raw)
	if v == "" {
		return "", nil
	}
	if len(v) > maxBytes || !utf8.ValidString(v) || strings.ContainsAny(v, "\r\n\x00") {
		return "", fmt.Errorf("%w: invalid %s", ErrInvalid, field)
	}
	return v, nil
}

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

// EmailThreadHeaders carries RFC-5322 threading headers attached to ctx during
// non-sensitive email delivery so custom transports can emit Message-ID,
// In-Reply-To, and References headers without modifying helpers/message.Message.
type EmailThreadHeaders struct {
	ThreadID     string
	RFCMessageID string
	InReplyTo    string
	References   string
}

type emailThreadHeadersKey struct{}

func withEmailThreadHeaders(ctx context.Context, h EmailThreadHeaders) context.Context {
	return context.WithValue(ctx, emailThreadHeadersKey{}, h)
}

// EmailThreadHeadersFromContext returns the threading headers attached to ctx
// during delivery of a non-sensitive email, if any.
func EmailThreadHeadersFromContext(ctx context.Context) EmailThreadHeaders {
	if ctx == nil {
		return EmailThreadHeaders{}
	}
	v, _ := ctx.Value(emailThreadHeadersKey{}).(EmailThreadHeaders)
	return v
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
	if len(cleanPrefix) > maxReplyPrefix || !replyPrefixRe.MatchString(cleanPrefix) || len(cleanPrefix)+1+replyToTokenLen > maxLocalPartLen {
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
	localPart := s.prefix + "+" + tok
	if len(localPart) > maxLocalPartLen {
		return "", fmt.Errorf("%w: minted reply-to local-part exceeds %d bytes", ErrInvalid, maxLocalPartLen)
	}
	addr := localPart + "@" + s.domain
	if len(addr) > maxEmailAddrLen {
		return "", fmt.Errorf("%w: minted reply-to address exceeds %d bytes", ErrInvalid, maxEmailAddrLen)
	}
	parsed, err := mail.ParseAddress(addr)
	if err != nil || parsed.Address != addr {
		return "", fmt.Errorf("%w: invalid minted reply-to address", ErrInvalid)
	}
	return addr, nil
}

func verifyReplyToTokenWithKeys(keys [][]byte, scope, tokenOrAddress string) (ReplyToClaims, error) {
	scope = strings.TrimSpace(scope)
	if !validScope(scope) {
		return ReplyToClaims{}, fmt.Errorf("%w: invalid scope", ErrInvalid)
	}
	raw := strings.TrimSpace(tokenOrAddress)
	if raw == "" || strings.ContainsAny(raw, "\r\n\x00") {
		return ReplyToClaims{}, ErrInvalidReplyToToken
	}
	candidates := extractReplyTokenCandidates(raw)
	for _, cand := range candidates {
		claims, ok := verifyRawReplyToken(keys, scope, cand)
		if ok {
			return claims, nil
		}
	}
	return ReplyToClaims{}, ErrInvalidReplyToToken
}

func extractReplyTokenCandidates(raw string) []string {
	if !strings.ContainsRune(raw, '@') {
		return []string{raw}
	}
	var addrs []string
	if list, err := mail.ParseAddressList(raw); err == nil && len(list) > 0 {
		for _, a := range list {
			if a != nil && a.Address != "" {
				addrs = append(addrs, a.Address)
			}
		}
	} else if single, err := mail.ParseAddress(raw); err == nil && single != nil && single.Address != "" {
		addrs = append(addrs, single.Address)
	} else if matches := rfcAngleTokenRe.FindAllStringSubmatch(raw, -1); len(matches) > 0 {
		for _, m := range matches {
			if strings.ContainsRune(m[1], '@') {
				addrs = append(addrs, m[1])
			}
		}
	} else {
		addrs = append(addrs, strings.Trim(raw, "<> "))
	}
	out := make([]string, 0, len(addrs))
	for _, a := range addrs {
		local, _, ok := strings.Cut(a, "@")
		if !ok || local == "" {
			continue
		}
		if _, afterPlus, hasPlus := strings.Cut(local, "+"); hasPlus && afterPlus != "" {
			out = append(out, afterPlus)
		} else {
			out = append(out, local)
		}
	}
	return out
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

func (s *replyToSigner) verifyAddressForScope(scope, addr string) (ReplyToClaims, bool) {
	if s == nil || len(s.keys) == 0 {
		return ReplyToClaims{}, false
	}
	claims, err := verifyReplyToTokenWithKeys(s.keys, scope, addr)
	if err != nil {
		return ReplyToClaims{}, false
	}
	return claims, true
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
	cleanDomain, err := validateDomainHost(domain)
	if err != nil || cleanDomain == "" {
		return "", fmt.Errorf("%w: valid reply-to domain is required", ErrInvalid)
	}
	prefix := strings.TrimSpace(localPartPrefix)
	if prefix == "" {
		prefix = DefaultReplyToLocalPartPrefix
	}
	if len(prefix) > maxReplyPrefix || !replyPrefixRe.MatchString(prefix) {
		return "", fmt.Errorf("%w: invalid reply-to local-part prefix %q", ErrInvalid, localPartPrefix)
	}
	tok, err := MintReplyToToken(secret, scope, threadID)
	if err != nil {
		return "", err
	}
	localPart := prefix + "+" + tok
	if len(localPart) > maxLocalPartLen {
		return "", fmt.Errorf("%w: minted reply-to local-part exceeds %d bytes", ErrInvalid, maxLocalPartLen)
	}
	addr := localPart + "@" + cleanDomain
	if len(addr) > maxEmailAddrLen {
		return "", fmt.Errorf("%w: minted reply-to address exceeds %d bytes", ErrInvalid, maxEmailAddrLen)
	}
	parsed, err := mail.ParseAddress(addr)
	if err != nil || parsed.Address != addr {
		return "", fmt.Errorf("%w: invalid minted reply-to address", ErrInvalid)
	}
	return addr, nil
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
	return verifyReplyToTokenWithKeys(keys, scope, tokenOrAddress)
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
	claims, ok := o.replyTo.verifyAddressForScope(scope, tokenOrAddress)
	if !ok {
		return ReplyToClaims{}, ErrInvalidReplyToToken
	}
	return claims, nil
}

// CategoryReceipt summarizes a user's active or sent delivery for a category.
type CategoryReceipt struct {
	DeliveryID string     `json:"delivery_id"`
	ThreadID   string     `json:"thread_id,omitempty"`
	Channel    string     `json:"channel"`
	Status     string     `json:"status"`
	SentAt     *time.Time `json:"sent_at,omitempty"`
	CreatedAt  time.Time  `json:"created_at"`
}

// CheckNotifiedCategory returns a map of canonical user IDs (from userIDs) that
// already have an active or sent outbox record (status IN queued, sending, sent,
// held) for (scope, category). Failed, aborted, suppressed, and discarded rows
// are excluded so retries remain eligible. Uses ReadPool when configured.
func (o *Outbox) CheckNotifiedCategory(ctx context.Context, scope, category string, userIDs []string) (map[string]CategoryReceipt, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return nil, err
	}
	category = strings.TrimSpace(category)
	if !ValidCategory(category) {
		return nil, fmt.Errorf("%w: invalid category %q", ErrInvalid, category)
	}
	if len(userIDs) == 0 || len(userIDs) > MaxCheckNotifiedCategoryBatchSize {
		return nil, fmt.Errorf("%w: user_ids must contain 1-%d entries", ErrInvalid, MaxCheckNotifiedCategoryBatchSize)
	}
	normUIDs := make([]string, 0, len(userIDs))
	seen := make(map[string]struct{}, len(userIDs))
	for _, raw := range userIDs {
		uid := canonicalUserID(raw)
		if uid == "" || len(uid) > 512 || !utf8.ValidString(uid) || strings.ContainsRune(uid, 0) {
			return nil, fmt.Errorf("%w: invalid user_id %q", ErrInvalid, raw)
		}
		if _, dup := seen[uid]; dup {
			continue
		}
		seen[uid] = struct{}{}
		normUIDs = append(normUIDs, uid)
	}

	rows, err := o.readPool.Query(ctx,
		`SELECT DISTINCT ON (user_id)
	user_id,
	id::text,
	coalesce(thread_id::text, ''),
	channel,
	status,
	sent_at,
	created_at
FROM `+o.table+`
WHERE scope=$1
  AND category=$2
  AND user_id = ANY($3::text[])
  AND status IN ('queued','sending','sent','held')
ORDER BY user_id,
  CASE status
    WHEN 'sent' THEN 1
    WHEN 'sending' THEN 2
    WHEN 'queued' THEN 3
    WHEN 'held' THEN 4
    ELSE 5
  END,
  created_at DESC,
  id DESC`,
		scope, category, normUIDs,
	)
	if err != nil {
		return nil, fmt.Errorf("outbox: check notified category: %w", err)
	}
	defer rows.Close()

	out := make(map[string]CategoryReceipt)
	for rows.Next() {
		var (
			uid string
			rec CategoryReceipt
		)
		if err := rows.Scan(&uid, &rec.DeliveryID, &rec.ThreadID, &rec.Channel, &rec.Status, &rec.SentAt, &rec.CreatedAt); err != nil {
			return nil, fmt.Errorf("outbox: scan category receipt: %w", err)
		}
		rec.CreatedAt = rec.CreatedAt.UTC()
		if rec.SentAt != nil {
			t := rec.SentAt.UTC()
			rec.SentAt = &t
		}
		out[uid] = rec
	}
	if err := rows.Err(); err != nil {
		return nil, fmt.Errorf("outbox: iterate category receipts: %w", err)
	}
	return out, nil
}

// InboundMessageRequest records one inbound customer email reply in
// outbox_inbound_messages, correlating it to an existing outbound thread when
// possible.
type InboundMessageRequest struct {
	ExternalID   string    `json:"external_id,omitempty"`
	ThreadID     string    `json:"thread_id,omitempty"`
	UserID       string    `json:"user_id,omitempty"`
	Category     string    `json:"category,omitempty"`
	FromAddress  string    `json:"from_address,omitempty"`
	ToAddress    string    `json:"to_address,omitempty"`
	Subject      string    `json:"subject,omitempty"`
	BodyText     string    `json:"body_text,omitempty"`
	BodyHTML     string    `json:"body_html,omitempty"`
	RFCMessageID string    `json:"rfc_message_id,omitempty"`
	InReplyTo    string    `json:"in_reply_to,omitempty"`
	References   string    `json:"references,omitempty"`
	ReceivedAt   time.Time `json:"received_at,omitempty"`
}

// InboundMessage is one persisted inbound customer reply in outbox_inbound_messages.
type InboundMessage struct {
	ID           string    `json:"id"`
	ThreadID     string    `json:"thread_id"`
	UserID       string    `json:"user_id,omitempty"`
	Category     string    `json:"category,omitempty"`
	FromAddress  string    `json:"from_address,omitempty"`
	ToAddress    string    `json:"to_address,omitempty"`
	Subject      string    `json:"subject,omitempty"`
	BodyText     string    `json:"body_text,omitempty"`
	BodyHTML     string    `json:"body_html,omitempty"`
	RFCMessageID string    `json:"rfc_message_id,omitempty"`
	InReplyTo    string    `json:"in_reply_to,omitempty"`
	References   string    `json:"references,omitempty"`
	ExternalID   string    `json:"external_id,omitempty"`
	ReceivedAt   time.Time `json:"received_at"`
	CreatedAt    time.Time `json:"created_at"`
}

// RecordInboundMessageResult is returned by Outbox.RecordInboundMessage.
// Created is false when ExternalID matched an existing inbound message in scope.
type RecordInboundMessageResult struct {
	Message InboundMessage `json:"message"`
	Created bool           `json:"created"`
}

func scanInboundMessage(row pgx.Row) (InboundMessage, error) {
	var m InboundMessage
	err := row.Scan(
		&m.ID, &m.ThreadID, &m.UserID, &m.Category,
		&m.FromAddress, &m.ToAddress, &m.Subject, &m.BodyText, &m.BodyHTML,
		&m.RFCMessageID, &m.InReplyTo, &m.References, &m.ExternalID,
		&m.ReceivedAt, &m.CreatedAt,
	)
	if err == nil {
		m.ReceivedAt = m.ReceivedAt.UTC()
		m.CreatedAt = m.CreatedAt.UTC()
	}
	return m, err
}

const inboundSelectCols = `id::text,coalesce(thread_id::text,''),coalesce(user_id,''),coalesce(category,''),
coalesce(from_address,''),coalesce(to_address,''),coalesce(subject,''),coalesce(body_text,''),coalesce(body_html,''),
coalesce(rfc_message_id,''),coalesce(in_reply_to,''),coalesce(references_header,''),coalesce(external_id,''),
received_at,created_at`

// RecordInboundMessage persists an inbound customer reply in scope with
// ExternalID idempotency and deterministic thread/user/category correlation:
//  1. Verified signed Reply-To token extracted from ToAddress (never cross-scope),
//  2. InReplyTo or References matching an outbound outbox.rfc_message_id or
//     prior inbound rfc_message_id in the same scope,
//  3. Explicit caller-supplied ThreadID / UserID / Category,
//  4. Fresh UUIDv7 thread_id if none matched or was provided.
func (o *Outbox) RecordInboundMessage(ctx context.Context, scope string, req InboundMessageRequest) (RecordInboundMessageResult, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	extID, err := validateRFCHeaderValue("external_id", req.ExternalID, 512)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	var reqThreadID string
	if rawTID := strings.TrimSpace(req.ThreadID); rawTID != "" {
		parsed, perr := uuid.Parse(rawTID)
		if perr != nil {
			return RecordInboundMessageResult{}, fmt.Errorf("%w: invalid thread_id %q", ErrInvalid, req.ThreadID)
		}
		reqThreadID = parsed.String()
	}
	reqUserID := canonicalUserID(req.UserID)
	if len(reqUserID) > 512 || !utf8.ValidString(reqUserID) || strings.ContainsRune(reqUserID, 0) {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: invalid user_id", ErrInvalid)
	}
	reqCategory := strings.TrimSpace(req.Category)
	if reqCategory != "" && !ValidCategory(reqCategory) {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: invalid category %q", ErrInvalid, req.Category)
	}
	fromAddr, err := validateRFCHeaderValue("from_address", req.FromAddress, maxEmailAddrLen)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	toAddr, err := validateRFCHeaderValue("to_address", req.ToAddress, maxEmailAddrLen)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	subject, err := validateRFCHeaderValue("subject", req.Subject, maxSubjectBytes)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	if !utf8.ValidString(req.BodyText) || strings.ContainsRune(req.BodyText, 0) {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: body_text must be valid UTF-8 without NUL bytes", ErrInvalid)
	}
	if !utf8.ValidString(req.BodyHTML) || strings.ContainsRune(req.BodyHTML, 0) {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: body_html must be valid UTF-8 without NUL bytes", ErrInvalid)
	}
	rfcMsgID, err := validateRFCHeaderValue("rfc_message_id", req.RFCMessageID, maxRFCMessageID)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	inReplyTo, err := validateRFCHeaderValue("in_reply_to", req.InReplyTo, maxRFCMessageID)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	references := strings.TrimSpace(req.References)
	if references != "" {
		if len(references) > maxReferencesBytes || !utf8.ValidString(references) || strings.ContainsRune(references, 0) {
			return RecordInboundMessageResult{}, fmt.Errorf("%w: invalid references (max %d bytes)", ErrInvalid, maxReferencesBytes)
		}
		references = strings.Join(strings.Fields(references), " ")
	}
	if fromAddr == "" && toAddr == "" && subject == "" && strings.TrimSpace(req.BodyText) == "" && strings.TrimSpace(req.BodyHTML) == "" {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: inbound message must include address, subject, or body", ErrInvalid)
	}

	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	receivedAt := now
	if !req.ReceivedAt.IsZero() {
		receivedAt = req.ReceivedAt.UTC().Truncate(time.Microsecond)
	}

	// Fast-path idempotency check when ExternalID is provided.
	if extID != "" {
		existing, serr := scanInboundMessage(o.cfg.Pool.QueryRow(ctx,
			`SELECT `+inboundSelectCols+` FROM `+o.inbound+` WHERE scope=$1 AND external_id=$2`,
			scope, extID,
		))
		if serr == nil {
			return RecordInboundMessageResult{Message: existing, Created: false}, nil
		}
		if !errors.Is(serr, pgx.ErrNoRows) {
			return RecordInboundMessageResult{}, fmt.Errorf("outbox: lookup inbound external_id: %w", serr)
		}
	}

	var resolvedThreadID, resolvedUserID, resolvedCategory string

	// Precedence 1: Verified signed Reply-To token extracted from ToAddress (same scope only).
	if o.replyTo != nil && toAddr != "" {
		if claims, ok := o.replyTo.verifyAddressForScope(scope, toAddr); ok {
			resolvedThreadID = claims.ThreadID
			uid, cat, lerr := o.lookupThreadMetadata(ctx, scope, resolvedThreadID)
			if lerr != nil {
				return RecordInboundMessageResult{}, lerr
			}
			resolvedUserID = uid
			resolvedCategory = cat
		}
	}

	// Precedence 2: In-Reply-To or References matching outbound outbox or prior inbound rfc_message_id in scope.
	if resolvedThreadID == "" && (inReplyTo != "" || references != "") {
		tid, uid, cat, merr := o.correlateByRFCMessageIDs(ctx, scope, inReplyTo, references)
		if merr != nil {
			return RecordInboundMessageResult{}, merr
		}
		if tid != "" {
			resolvedThreadID = tid
		}
		if resolvedUserID == "" && uid != "" {
			resolvedUserID = uid
		}
		if resolvedCategory == "" && cat != "" {
			resolvedCategory = cat
		}
	}

	// Precedence 3: Explicit caller-supplied ThreadID / UserID / Category.
	if resolvedThreadID == "" && reqThreadID != "" {
		resolvedThreadID = reqThreadID
		if resolvedUserID == "" || resolvedCategory == "" {
			uid, cat, lerr := o.lookupThreadMetadata(ctx, scope, resolvedThreadID)
			if lerr != nil {
				return RecordInboundMessageResult{}, lerr
			}
			if resolvedUserID == "" {
				resolvedUserID = uid
			}
			if resolvedCategory == "" {
				resolvedCategory = cat
			}
		}
	}
	if resolvedUserID == "" && reqUserID != "" {
		resolvedUserID = reqUserID
	}
	if resolvedCategory == "" && reqCategory != "" {
		resolvedCategory = reqCategory
	}

	// Always ensure every inbound message belongs to a thread.
	if resolvedThreadID == "" {
		resolvedThreadID = newUUIDv7()
	}

	rowID := newUUIDv7()
	var bodyTextPtr, bodyHTMLPtr *string
	if req.BodyText != "" {
		s := req.BodyText
		bodyTextPtr = &s
	}
	if req.BodyHTML != "" {
		s := req.BodyHTML
		bodyHTMLPtr = &s
	}

	inserted, err := scanInboundMessage(o.cfg.Pool.QueryRow(ctx,
		`INSERT INTO `+o.inbound+` (
	scope, id, thread_id, user_id, category,
	from_address, to_address, subject, body_text, body_html,
	rfc_message_id, in_reply_to, references_header, external_id,
	received_at, created_at
) VALUES (
	$1, $2::uuid, $3::uuid, $4, $5,
	$6, $7, $8, $9, $10,
	$11, $12, $13, $14,
	$15, $16
)
ON CONFLICT (scope, external_id) WHERE external_id IS NOT NULL DO NOTHING
RETURNING `+inboundSelectCols,
		scope, rowID, resolvedThreadID, text(resolvedUserID), text(resolvedCategory),
		text(fromAddr), text(toAddr), text(subject), bodyTextPtr, bodyHTMLPtr,
		text(rfcMsgID), text(inReplyTo), text(references), text(extID),
		receivedAt, now,
	))
	if errors.Is(err, pgx.ErrNoRows) && extID != "" {
		existing, serr := scanInboundMessage(o.cfg.Pool.QueryRow(ctx,
			`SELECT `+inboundSelectCols+` FROM `+o.inbound+` WHERE scope=$1 AND external_id=$2`,
			scope, extID,
		))
		if serr != nil {
			return RecordInboundMessageResult{}, fmt.Errorf("outbox: load existing inbound message: %w", serr)
		}
		return RecordInboundMessageResult{Message: existing, Created: false}, nil
	}
	if err != nil {
		return RecordInboundMessageResult{}, fmt.Errorf("outbox: insert inbound message: %w", err)
	}
	return RecordInboundMessageResult{Message: inserted, Created: true}, nil
}

func (o *Outbox) lookupThreadMetadata(ctx context.Context, scope, threadID string) (userID, category string, err error) {
	err = o.cfg.Pool.QueryRow(ctx,
		`SELECT coalesce(user_id,''), category FROM `+o.table+`
WHERE scope=$1 AND thread_id=$2::uuid
ORDER BY created_at DESC, id DESC
LIMIT 1`,
		scope, threadID,
	).Scan(&userID, &category)
	if errors.Is(err, pgx.ErrNoRows) {
		err = o.cfg.Pool.QueryRow(ctx,
			`SELECT coalesce(user_id,''), coalesce(category,'') FROM `+o.inbound+`
WHERE scope=$1 AND thread_id=$2::uuid
ORDER BY received_at DESC, id DESC
LIMIT 1`,
			scope, threadID,
		).Scan(&userID, &category)
		if errors.Is(err, pgx.ErrNoRows) {
			return "", "", nil
		}
	}
	if err != nil {
		return "", "", fmt.Errorf("outbox: lookup thread metadata: %w", err)
	}
	return userID, category, nil
}

// extractRFCMessageIDs extracts normalized bare RFC-5322 message IDs from a
// header value (handling both "<id@domain>" tokens and bare whitespace-separated
// values).
func extractRFCMessageIDs(header string) []string {
	header = strings.TrimSpace(header)
	if header == "" {
		return nil
	}
	var raw []string
	if matches := rfcAngleTokenRe.FindAllStringSubmatch(header, -1); len(matches) > 0 {
		for _, m := range matches {
			if tok := strings.TrimSpace(m[1]); tok != "" {
				raw = append(raw, tok)
			}
		}
	} else {
		for _, field := range strings.Fields(header) {
			tok := strings.Trim(field, "<>")
			if tok != "" {
				raw = append(raw, tok)
			}
		}
	}
	return raw
}

func (o *Outbox) correlateByRFCMessageIDs(ctx context.Context, scope, inReplyTo, references string) (threadID, userID, category string, err error) {
	// Priority order: In-Reply-To first, then References right-to-left (most
	// recent ancestor first), capped to maxCorrelationRFCIDs.
	ordered := make([]string, 0, 8)
	seen := make(map[string]struct{})
	addBare := func(bare string) {
		if bare == "" || len(ordered) >= maxCorrelationRFCIDs {
			return
		}
		if _, dup := seen[bare]; dup {
			return
		}
		seen[bare] = struct{}{}
		ordered = append(ordered, bare)
	}
	for _, id := range extractRFCMessageIDs(inReplyTo) {
		addBare(id)
	}
	refs := extractRFCMessageIDs(references)
	for i := len(refs) - 1; i >= 0; i-- {
		addBare(refs[i])
	}
	if len(ordered) == 0 {
		return "", "", "", nil
	}

	priority := make(map[string]int, len(ordered)*2)
	variants := make([]string, 0, len(ordered)*2)
	for idx, bare := range ordered {
		bracketed := "<" + bare + ">"
		priority[bare] = idx
		priority[bracketed] = idx
		variants = append(variants, bare, bracketed)
	}

	type match struct {
		prio     int
		source   int // 0 = outbound, 1 = inbound
		threadID string
		userID   string
		category string
	}
	var best *match
	consider := func(rfcID string, source int, tid, uid, cat string) {
		p, ok := priority[rfcID]
		if !ok {
			return
		}
		if best == nil || p < best.prio || (p == best.prio && source < best.source) {
			best = &match{prio: p, source: source, threadID: tid, userID: uid, category: cat}
		}
	}

	scanTable := func(query string, source int, label string) error {
		rows, qerr := o.cfg.Pool.Query(ctx, query, scope, variants)
		if qerr != nil {
			return fmt.Errorf("outbox: correlate %s rfc_message_id: %w", label, qerr)
		}
		defer rows.Close()
		for rows.Next() {
			var rfcID, tid, uid, cat string
			if serr := rows.Scan(&rfcID, &tid, &uid, &cat); serr != nil {
				return fmt.Errorf("outbox: scan %s rfc correlation: %w", label, serr)
			}
			consider(rfcID, source, tid, uid, cat)
		}
		if rerr := rows.Err(); rerr != nil {
			return fmt.Errorf("outbox: iterate %s rfc correlation: %w", label, rerr)
		}
		return nil
	}

	// Check outbound outbox rows first.
	if err := scanTable(
		`SELECT rfc_message_id, coalesce(thread_id::text,''), coalesce(user_id,''), category
FROM `+o.table+`
WHERE scope=$1 AND rfc_message_id = ANY($2::text[])
ORDER BY created_at DESC, id DESC`,
		0, "outbound",
	); err != nil {
		return "", "", "", err
	}

	// Check prior inbound messages in the same scope as fallback (or higher-priority InReplyTo match).
	if best == nil || best.prio > 0 {
		if err := scanTable(
			`SELECT rfc_message_id, coalesce(thread_id::text,''), coalesce(user_id,''), coalesce(category,'')
FROM `+o.inbound+`
WHERE scope=$1 AND rfc_message_id = ANY($2::text[])
ORDER BY received_at DESC, id DESC`,
			1, "inbound",
		); err != nil {
			return "", "", "", err
		}
	}

	if best == nil {
		return "", "", "", nil
	}
	return best.threadID, best.userID, best.category, nil
}

// CommunicationMessage is a unified outbound or inbound message returned by
// ListUserHistory and GetThread. For outbound rows with Sensitive == true,
// Subject, BodyText, BodyHTML, Fields, Link, FromAddress, and ToAddress are
// always redacted (empty).
type CommunicationMessage struct {
	ID             string          `json:"id"`
	Direction      string          `json:"direction"`
	ThreadID       string          `json:"thread_id,omitempty"`
	UserID         string          `json:"user_id,omitempty"`
	Channel        string          `json:"channel"`
	Category       string          `json:"category,omitempty"`
	Classification string          `json:"classification,omitempty"`
	Sensitive      bool            `json:"sensitive"`
	AuthorKind     string          `json:"author_kind,omitempty"`
	AuthorID       string          `json:"author_id,omitempty"`
	Status         string          `json:"status,omitempty"`
	Subject        string          `json:"subject,omitempty"`
	BodyText       string          `json:"body_text,omitempty"`
	BodyHTML       string          `json:"body_html,omitempty"`
	Fields         []message.Field `json:"fields,omitempty"`
	Link           *message.Link   `json:"link,omitempty"`
	FromAddress    string          `json:"from_address,omitempty"`
	ToAddress      string          `json:"to_address,omitempty"`
	RFCMessageID   string          `json:"rfc_message_id,omitempty"`
	InReplyTo      string          `json:"in_reply_to,omitempty"`
	SentAt         *time.Time      `json:"sent_at,omitempty"`
	ReceivedAt     *time.Time      `json:"received_at,omitempty"`
	OpenedAt       *time.Time      `json:"opened_at,omitempty"`
	ClickedAt      *time.Time      `json:"clicked_at,omitempty"`
	CreatedAt      time.Time       `json:"created_at"`
}

// ListUserHistoryOptions filters Outbox.ListUserHistory.
type ListUserHistoryOptions struct {
	// Scope optionally overrides the Outbox's configured Scope.
	Scope     string
	UserID    string
	ThreadID  string
	Category  string
	Channel   string
	Direction string // "", "outbound", or "inbound"
	Since     time.Time
	Before    time.Time
	// Limit is 1-100; 0 defaults to 20.
	Limit  int
	Cursor string
	// Order is "desc" (default, newest first) or "asc" (oldest first).
	Order string
}

// UserHistoryPage is one cursor-paginated page of unified outbound and inbound
// communication history for a user.
type UserHistoryPage struct {
	Items      []CommunicationMessage `json:"items"`
	NextCursor string                 `json:"next_cursor"`
	HasMore    bool                   `json:"has_more"`
}

// Thread is one chronologically ordered (ASC) bidirectional conversation chain
// combining outbound outbox deliveries and inbound replies sharing ThreadID.
type Thread struct {
	ThreadID string                 `json:"thread_id"`
	UserID   string                 `json:"user_id,omitempty"`
	Category string                 `json:"category,omitempty"`
	Messages []CommunicationMessage `json:"messages"`
}

type scannedCommRow struct {
	msg    CommunicationMessage
	sortAt time.Time
}

func scanCommunicationRow(row pgx.Row) (scannedCommRow, error) {
	var (
		out      scannedCommRow
		outAddr  string
		rawJSON  []byte
		inbFrom  string
		inbTo    string
		inbSubj  string
		inbText  string
		inbHTML  string
		m        = &out.msg
	)
	err := row.Scan(
		&m.Direction,
		&m.ID,
		&m.ThreadID,
		&m.UserID,
		&m.Channel,
		&m.Category,
		&m.Classification,
		&m.Sensitive,
		&m.AuthorKind,
		&m.AuthorID,
		&m.Status,
		&outAddr,
		&rawJSON,
		&inbFrom,
		&inbTo,
		&inbSubj,
		&inbText,
		&inbHTML,
		&m.RFCMessageID,
		&m.InReplyTo,
		&m.SentAt,
		&m.ReceivedAt,
		&m.OpenedAt,
		&m.ClickedAt,
		&m.CreatedAt,
		&out.sortAt,
	)
	if err != nil {
		return scannedCommRow{}, err
	}
	m.CreatedAt = m.CreatedAt.UTC()
	out.sortAt = out.sortAt.UTC()
	if m.SentAt != nil {
		t := m.SentAt.UTC()
		m.SentAt = &t
	}
	if m.ReceivedAt != nil {
		t := m.ReceivedAt.UTC()
		m.ReceivedAt = &t
	}
	if m.OpenedAt != nil {
		t := m.OpenedAt.UTC()
		m.OpenedAt = &t
	}
	if m.ClickedAt != nil {
		t := m.ClickedAt.UTC()
		m.ClickedAt = &t
	}
	if m.Direction == DirectionOutbound {
		if !m.Sensitive {
			m.ToAddress = outAddr
			if len(rawJSON) > 0 {
				var c content
				if uerr := json.Unmarshal(rawJSON, &c); uerr == nil {
					m.Subject = c.Title
					m.BodyText = c.Body
					m.Fields = c.Fields
					m.Link = c.Link
					if c.From != nil {
						m.FromAddress = c.From.Email
					}
				}
			}
		} else {
			// Defense-in-depth: never expose sensitive content or addresses.
			m.Subject = ""
			m.BodyText = ""
			m.BodyHTML = ""
			m.Fields = nil
			m.Link = nil
			m.FromAddress = ""
			m.ToAddress = ""
		}
	} else {
		m.FromAddress = inbFrom
		m.ToAddress = inbTo
		m.Subject = inbSubj
		m.BodyText = inbText
		m.BodyHTML = inbHTML
	}
	return out, nil
}

const commOutboundSelectPrefix = `SELECT
	'outbound'::text AS direction,
	id,
	coalesce(thread_id::text, '') AS thread_id,
	coalesce(user_id, '') AS user_id,
	channel,
	category,
	classification,
	sensitive,
	author_kind,
	coalesce(author_id, '') AS author_id,
	status,
	CASE WHEN sensitive THEN '' ELSE coalesce(address, '') END AS out_address,
	CASE WHEN sensitive THEN NULL ELSE content END AS out_content,
	''::text AS inb_from,
	''::text AS inb_to,
	''::text AS inb_subject,
	''::text AS inb_body_text,
	''::text AS inb_body_html,
	coalesce(rfc_message_id, '') AS rfc_message_id,
	coalesce(in_reply_to, '') AS in_reply_to,
	sent_at,
	NULL::timestamptz AS received_at,
	opened_at,
	clicked_at,
	created_at,
	created_at AS sort_at
FROM `

const commInboundSelectPrefix = `SELECT
	'inbound'::text AS direction,
	id,
	coalesce(thread_id::text, '') AS thread_id,
	coalesce(user_id, '') AS user_id,
	'email'::text AS channel,
	coalesce(category, '') AS category,
	''::text AS classification,
	false AS sensitive,
	''::text AS author_kind,
	''::text AS author_id,
	'received'::text AS status,
	''::text AS out_address,
	NULL::jsonb AS out_content,
	coalesce(from_address, '') AS inb_from,
	coalesce(to_address, '') AS inb_to,
	coalesce(subject, '') AS inb_subject,
	coalesce(body_text, '') AS inb_body_text,
	coalesce(body_html, '') AS inb_body_html,
	coalesce(rfc_message_id, '') AS rfc_message_id,
	coalesce(in_reply_to, '') AS in_reply_to,
	NULL::timestamptz AS sent_at,
	received_at,
	NULL::timestamptz AS opened_at,
	NULL::timestamptz AS clicked_at,
	created_at,
	received_at AS sort_at
FROM `

const commOuterSelectCols = `direction, id::text, thread_id, user_id, channel, category, classification, sensitive,
author_kind, author_id, status, out_address, out_content, inb_from, inb_to, inb_subject, inb_body_text, inb_body_html,
rfc_message_id, in_reply_to, sent_at, received_at, opened_at, clicked_at, created_at, sort_at`

// ListUserHistory returns a cursor-paginated unified page of outbound deliveries
// and inbound customer replies for one user in scope. Sensitive outbound rows
// never expose subject, body, fields, link, or addresses. Uses ReadPool when configured.
func (o *Outbox) ListUserHistory(ctx context.Context, opts ListUserHistoryOptions) (UserHistoryPage, error) {
	page := UserHistoryPage{Items: []CommunicationMessage{}}
	scope, err := o.resolveScope(opts.Scope)
	if err != nil {
		return page, err
	}
	uid := canonicalUserID(opts.UserID)
	if uid == "" || len(uid) > 512 || !utf8.ValidString(uid) || strings.ContainsRune(uid, 0) {
		return page, fmt.Errorf("%w: user_id is required", ErrInvalid)
	}
	var tid string
	if rawTID := strings.TrimSpace(opts.ThreadID); rawTID != "" {
		parsed, perr := uuid.Parse(rawTID)
		if perr != nil {
			return page, fmt.Errorf("%w: invalid thread_id %q", ErrInvalid, opts.ThreadID)
		}
		tid = parsed.String()
	}
	cat := strings.TrimSpace(opts.Category)
	if cat != "" && (len(cat) > 128 || !utf8.ValidString(cat) || strings.ContainsRune(cat, 0)) {
		return page, fmt.Errorf("%w: invalid category", ErrInvalid)
	}
	ch := strings.ToLower(strings.TrimSpace(opts.Channel))
	if ch != "" && !ValidChannel(ch) {
		return page, fmt.Errorf("%w: channel must be email, sms, or discord_dm", ErrInvalid)
	}
	dir := strings.ToLower(strings.TrimSpace(opts.Direction))
	if dir != "" && dir != DirectionOutbound && dir != DirectionInbound {
		return page, fmt.Errorf("%w: direction must be outbound or inbound", ErrInvalid)
	}
	order := strings.ToLower(strings.TrimSpace(opts.Order))
	if order == "" {
		order = OrderDesc
	}
	if order != OrderDesc && order != OrderAsc {
		return page, fmt.Errorf("%w: order must be desc or asc", ErrInvalid)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = 20
	}
	if limit < 1 || limit > 100 {
		return page, fmt.Errorf("%w: limit must be 1-100", ErrInvalid)
	}
	var since, before time.Time
	if !opts.Since.IsZero() {
		since = opts.Since.UTC()
	}
	if !opts.Before.IsZero() {
		before = opts.Before.UTC()
	}
	if !since.IsZero() && !before.IsZero() && !since.Before(before) {
		return page, fmt.Errorf("%w: since must precede before", ErrInvalid)
	}

	filter := cursor.Fingerprint("user_history", uid, tid, cat, ch, dir, order, since, before)
	var cur *cursor.Keyset
	if rawCur := strings.TrimSpace(opts.Cursor); rawCur != "" {
		c, derr := cursor.Decode(rawCur, scope, filter, 0, true)
		if derr != nil {
			return page, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		cur = &c
	}

	includeOutbound := dir != DirectionInbound
	includeInbound := dir != DirectionOutbound && (ch == "" || ch == ChannelEmail)
	if !includeOutbound && !includeInbound {
		return page, nil
	}

	args := []any{scope, uid}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}

	var tidArg, catArg, chArg, sinceArg, beforeArg, curAtArg, curIDArg string
	if tid != "" {
		tidArg = arg(tid)
	}
	if cat != "" {
		catArg = arg(cat)
	}
	if ch != "" {
		chArg = arg(ch)
	}
	if !since.IsZero() {
		sinceArg = arg(since)
	}
	if !before.IsZero() {
		beforeArg = arg(before)
	}
	if cur != nil {
		curAtArg = arg(cur.At)
		curIDArg = arg(cur.ID)
	}

	op := "<"
	orderDir := "DESC"
	if order == OrderAsc {
		op = ">"
		orderDir = "ASC"
	}

	buildArm := func(prefix, tbl, tsCol string, isOutbound bool) string {
		where := `scope=$1 AND user_id=$2`
		if tidArg != "" {
			where += ` AND thread_id=` + tidArg + `::uuid`
		}
		if catArg != "" {
			where += ` AND category=` + catArg
		}
		if isOutbound && chArg != "" {
			where += ` AND channel=` + chArg
		}
		if sinceArg != "" {
			where += ` AND ` + tsCol + `>=` + sinceArg
		}
		if beforeArg != "" {
			where += ` AND ` + tsCol + `<` + beforeArg
		}
		if cur != nil {
			where += ` AND (` + tsCol + `, id) ` + op + ` (` + curAtArg + `::timestamptz, ` + curIDArg + `::uuid)`
		}
		return prefix + tbl + ` WHERE ` + where
	}

	var arms []string
	if includeOutbound {
		arms = append(arms, buildArm(commOutboundSelectPrefix, o.table, "created_at", true))
	}
	if includeInbound {
		arms = append(arms, buildArm(commInboundSelectPrefix, o.inbound, "received_at", false))
	}

	query := `SELECT ` + commOuterSelectCols + ` FROM (` + strings.Join(arms, ` UNION ALL `) + `) AS combined
ORDER BY sort_at ` + orderDir + `, id ` + orderDir + `
LIMIT ` + arg(limit+1)

	rows, err := o.readPool.Query(ctx, query, args...)
	if err != nil {
		return page, fmt.Errorf("outbox: list user history: %w", err)
	}
	scanned, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (scannedCommRow, error) {
		return scanCommunicationRow(row)
	})
	if err != nil {
		return page, fmt.Errorf("outbox: scan user history: %w", err)
	}
	if len(scanned) > limit {
		scanned = scanned[:limit]
		last := scanned[limit-1]
		page.NextCursor = cursor.Encode(scope, filter, last.sortAt, last.msg.ID)
		page.HasMore = true
	}
	items := make([]CommunicationMessage, len(scanned))
	for i, s := range scanned {
		items[i] = s.msg
	}
	page.Items = items
	return page, nil
}

// GetThread returns one chronologically ordered (ASC) bidirectional email
// thread combining outbound outbox rows and inbound customer replies sharing
// (scope, threadID). Returns ErrNotFound when no messages exist for threadID in
// scope. Sensitive outbound rows never expose subject, body, fields, link, or
// addresses. Uses ReadPool when configured.
func (o *Outbox) GetThread(ctx context.Context, scope, threadID string) (Thread, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return Thread{}, err
	}
	parsedTID, err := uuid.Parse(strings.TrimSpace(threadID))
	if err != nil {
		return Thread{}, fmt.Errorf("%w: invalid thread_id %q", ErrInvalid, threadID)
	}
	tid := parsedTID.String()

	query := `SELECT ` + commOuterSelectCols + ` FROM (
	` + commOutboundSelectPrefix + o.table + ` WHERE scope=$1 AND thread_id=$2::uuid
	UNION ALL
	` + commInboundSelectPrefix + o.inbound + ` WHERE scope=$1 AND thread_id=$2::uuid
) AS combined
ORDER BY sort_at ASC, id ASC`

	rows, err := o.readPool.Query(ctx, query, scope, tid)
	if err != nil {
		return Thread{}, fmt.Errorf("outbox: get thread: %w", err)
	}
	scanned, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (scannedCommRow, error) {
		return scanCommunicationRow(row)
	})
	if err != nil {
		return Thread{}, fmt.Errorf("outbox: scan thread: %w", err)
	}
	if len(scanned) == 0 {
		return Thread{}, fmt.Errorf("%w: %s", ErrThreadNotFound, tid)
	}

	th := Thread{
		ThreadID: tid,
		Messages: make([]CommunicationMessage, len(scanned)),
	}
	for i, s := range scanned {
		th.Messages[i] = s.msg
		if th.UserID == "" && s.msg.UserID != "" {
			th.UserID = s.msg.UserID
		}
		if th.Category == "" && s.msg.Category != "" {
			th.Category = s.msg.Category
		}
	}
	return th, nil
}
