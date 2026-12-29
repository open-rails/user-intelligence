package outbox

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
)

// How an inbound message was matched to its thread, strongest first.
const (
	// MatchedByToken is a signed Reply-To address in ToAddress.
	MatchedByToken = "token"
	// MatchedByExplicit is the caller's ThreadID, or its UserID alone.
	MatchedByExplicit = "explicit"
	// MatchedByHeader is an In-Reply-To or References header naming a stored
	// inbound message: a claim by whoever sent the mail, not proof.
	MatchedByHeader = "header"
	// MatchedByStaleToken is a signed Reply-To address whose thread holds
	// nothing any more, because its user was erased or it expired. The message
	// starts a new thread and names no user unless the caller did.
	MatchedByStaleToken = "stale_token"
	// MatchedByNone is a message nothing matched, in a new thread.
	MatchedByNone = "none"
)

// Limits RecordInboundMessage truncates to.
const (
	// MaxInboundBodyBytes bounds each of BodyText and BodyHTML.
	MaxInboundBodyBytes = 256 << 10

	maxHeaderBytes      = 998 // RFC 5322's line limit
	maxReferencesBytes  = 8192
	maxExternalIDBytes  = 512
	maxCorrelationIDs   = 64
	maxCorrelationBytes = 64 << 10
)

var angleTokenRe = regexp.MustCompile(`<([^<>\s]+)>`)

// InboundMessageRequest records one inbound customer email reply in
// outbox_inbound_messages, correlating it to an existing outbound thread when
// possible.
//
// The caller vouches for ExternalID, ThreadID, UserID and Category. The rest is
// the mail as it arrived: pass it raw. It is never refused for its content, but
// made valid UTF-8 without NUL and truncated: headers to 998 bytes, References
// to 8192, each body to MaxInboundBodyBytes.
type InboundMessageRequest struct {
	// ExternalID makes recording idempotent, such as the provider's event ID.
	ExternalID  string `json:"external_id,omitempty"`
	ThreadID    string `json:"thread_id,omitempty"`
	UserID      string `json:"user_id,omitempty"`
	Category    string `json:"category,omitempty"`
	FromAddress string `json:"from_address,omitempty"`
	// ToAddress is the whole To header, or the envelope recipient. When it
	// holds a signed Reply-To address, only that address is kept.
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
	ID       string `json:"id"`
	ThreadID string `json:"thread_id"`
	UserID   string `json:"user_id,omitempty"`
	Category string `json:"category,omitempty"`
	// MatchedBy is a MatchedBy constant.
	MatchedBy string `json:"matched_by"`
	// MatchConflict reports that the caller's ThreadID or UserID, the signed
	// address or the headers disagreed; the strongest was followed.
	MatchConflict bool   `json:"match_conflict"`
	FromAddress   string `json:"from_address,omitempty"`
	ToAddress     string `json:"to_address,omitempty"`
	Subject       string `json:"subject,omitempty"`
	BodyText      string `json:"body_text,omitempty"`
	// BodyHTML is the sender's own markup, untrusted: sanitize it before
	// rendering it anywhere.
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

const inboundSelectCols = `id::text,thread_id::text,coalesce(user_id,''),coalesce(category,''),matched_by,match_conflict,
coalesce(from_address,''),coalesce(to_address,''),coalesce(subject,''),coalesce(body_text,''),coalesce(body_html,''),
coalesce(rfc_message_id,''),coalesce(in_reply_to,''),coalesce(references_header,''),coalesce(external_id,''),
received_at,created_at`

func scanInboundMessage(row pgx.Row) (InboundMessage, error) {
	var m InboundMessage
	err := row.Scan(
		&m.ID, &m.ThreadID, &m.UserID, &m.Category, &m.MatchedBy, &m.MatchConflict,
		&m.FromAddress, &m.ToAddress, &m.Subject, &m.BodyText, &m.BodyHTML,
		&m.RFCMessageID, &m.InReplyTo, &m.References, &m.ExternalID,
		&m.ReceivedAt, &m.CreatedAt,
	)
	m.ReceivedAt = m.ReceivedAt.UTC()
	m.CreatedAt = m.CreatedAt.UTC()
	return m, err
}

func (o *Outbox) inboundByExternalID(ctx context.Context, q queryRower, scope, externalID string) (InboundMessage, bool, error) {
	m, err := scanInboundMessage(q.QueryRow(ctx,
		`SELECT `+inboundSelectCols+` FROM `+o.inbound+` WHERE scope=$1 AND external_id=$2`, scope, externalID))
	if errors.Is(err, pgx.ErrNoRows) {
		return InboundMessage{}, false, nil
	}
	if err != nil {
		return InboundMessage{}, false, fmt.Errorf("outbox: lookup inbound external_id: %w", err)
	}
	return m, true, nil
}

// truncate cuts s to max bytes without splitting a character.
func truncate(s string, max int) string {
	if len(s) <= max {
		return s
	}
	for max > 0 && !utf8.RuneStart(s[max]) {
		max--
	}
	return s[:max]
}

// cleanBody is untrusted text as PostgreSQL stores it: valid UTF-8 without NUL.
func cleanBody(s string, max int) string {
	s = strings.ToValidUTF8(truncate(s, max), "\uFFFD")
	return truncate(strings.ReplaceAll(s, "\x00", ""), max)
}

// cleanHeader is an untrusted header on one line.
func cleanHeader(s string, max int) string {
	s = strings.Map(func(r rune) rune {
		if unicode.IsControl(r) {
			return ' '
		}
		return r
	}, strings.ToValidUTF8(s, "\uFFFD"))
	return strings.TrimSpace(truncate(strings.Join(strings.Fields(s), " "), max))
}

// cleanAddress is cleanHeader, but an over-long header keeps its address, which
// EraseAddress looks for, rather than its display name.
func cleanAddress(raw string) string {
	v := cleanHeader(raw, 3*len(raw)+1)
	if len(v) <= maxHeaderBytes {
		return v
	}
	for _, m := range angleTokenRe.FindAllStringSubmatch(v, -1) {
		if strings.ContainsRune(m[1], '@') && len(m[1]) <= maxHeaderBytes {
			return m[1]
		}
	}
	return cleanHeader(v, maxHeaderBytes)
}

// externalID is an idempotency key as stored. One that does not fit is hashed:
// truncating it could merge two messages.
func externalID(raw string) string {
	v := strings.TrimSpace(raw)
	if len(v) > maxExternalIDBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
		sum := sha256.Sum256([]byte(v))
		return "sha256:" + hex.EncodeToString(sum[:])
	}
	return v
}

// messageIDs are the bare RFC 5322 message IDs a mail answers, nearest first.
func messageIDs(inReplyTo, references string) []string {
	parse := func(header string) []string {
		header = cleanBody(header, maxCorrelationBytes)
		var ids []string
		for _, m := range angleTokenRe.FindAllStringSubmatch(header, -1) {
			ids = append(ids, m[1])
		}
		if ids == nil {
			for _, f := range strings.Fields(header) {
				if f = strings.Trim(f, "<>"); f != "" {
					ids = append(ids, f)
				}
			}
		}
		return ids
	}
	ids := parse(inReplyTo)
	refs := parse(references)
	for i := len(refs) - 1; i >= 0; i-- {
		ids = append(ids, refs[i])
	}
	return ids[:min(len(ids), maxCorrelationIDs)]
}

// threadByMessageIDs finds the thread of the stored inbound message nearest in
// ids, empty for none. A userID leaves out other users' messages. Outbound
// mail is not matched: its transport chooses a Message-ID the outbox never sees.
func (o *Outbox) threadByMessageIDs(ctx context.Context, q queryRower, scope string, ids []string, userID string) (string, error) {
	if len(ids) == 0 {
		return "", nil
	}
	variants := make([]string, 0, 2*len(ids))
	for _, id := range ids {
		variants = append(variants, id, "<"+id+">")
	}
	var threadID string
	err := q.QueryRow(ctx,
		`SELECT thread_id::text FROM `+o.inbound+`
WHERE scope=$1 AND rfc_message_id = ANY($2::text[]) AND ($3::text='' OR user_id IS NULL OR user_id=$3::text)
ORDER BY array_position($2::text[], rfc_message_id), received_at DESC, id DESC
LIMIT 1`,
		scope, variants, userID,
	).Scan(&threadID)
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return "", fmt.Errorf("outbox: match message IDs: %w", err)
	}
	return threadID, nil
}

// inboundClaims is what an inbound message says about where it belongs.
type inboundClaims struct {
	tokenThread, thread, user, category string
	messageIDs                          []string
}

type inboundMatch struct {
	threadID, userID, category, by string
	conflict, exists               bool
}

// matchInbound picks the message's thread by its strongest claim and locks it.
// The thread's owner, when it has one, is the message's user.
func (o *Outbox) matchInbound(ctx context.Context, tx pgx.Tx, scope string, c inboundClaims) (inboundMatch, error) {
	m := inboundMatch{by: MatchedByNone}
	var st threadState
	var err error
	if c.tokenThread != "" {
		if st, err = o.lockThread(ctx, tx, scope, c.tokenThread, c.user); err != nil {
			return m, err
		}
		if st.exists {
			m.by, m.threadID = MatchedByToken, c.tokenThread
			m.conflict = c.thread != "" && c.thread != c.tokenThread
		} else {
			m.by = MatchedByStaleToken
			if c.thread == c.tokenThread {
				c.thread = ""
			}
		}
	}
	if m.threadID == "" && c.thread != "" {
		if st, err = o.lockThread(ctx, tx, scope, c.thread, c.user); err != nil {
			return m, err
		}
		m.by, m.threadID = MatchedByExplicit, c.thread
	}
	if m.by != MatchedByToken {
		named, err := o.threadByMessageIDs(ctx, tx, scope, c.messageIDs, "")
		if err != nil {
			return m, err
		}
		switch {
		case named == "":
		case m.threadID != "":
			m.conflict = m.conflict || named != m.threadID
		default:
			hst, err := o.lockThread(ctx, tx, scope, named, c.user)
			if err != nil {
				return m, err
			}
			if hst.owner != "" && c.user != "" && hst.owner != c.user {
				m.conflict = true
			} else if hst.exists {
				st, m.by, m.threadID = hst, MatchedByHeader, named
			}
		}
	}
	m.exists, m.userID, m.category = st.exists, st.owner, st.category
	if m.userID == "" {
		m.userID = c.user
	} else if c.user != "" && c.user != m.userID {
		m.conflict = true
	}
	if m.category == "" {
		m.category = c.category
	}
	if m.threadID == "" {
		m.threadID = newUUIDv7()
		if m.by == MatchedByNone && c.user != "" {
			m.by = MatchedByExplicit
		}
	}
	return m, nil
}

// RecordInboundMessage persists an inbound customer reply in scope, once per
// ExternalID, in the thread its strongest claim names:
//  1. a signed Reply-To address anywhere in ToAddress (never cross-scope),
//  2. the caller's ThreadID,
//  3. In-Reply-To or References naming an earlier inbound message, unless that
//     message is of another user than the caller's UserID,
//  4. else a new thread.
//
// A thread belongs to one user: a message in it is that user's, whatever UserID
// says, and one in a thread of no user makes it UserID's. MatchedBy and
// MatchConflict record the outcome. Mail to a signed address whose thread was
// erased or expired starts a new thread of no user (MatchedByStaleToken), so a
// late reply never rebuilds an erased user's record.
func (o *Outbox) RecordInboundMessage(ctx context.Context, scope string, req InboundMessageRequest) (RecordInboundMessageResult, error) {
	scope, err := o.resolveScope(scope)
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	claims := inboundClaims{user: canonicalUserID(req.UserID), category: strings.TrimSpace(req.Category),
		messageIDs: messageIDs(req.InReplyTo, req.References)}
	if claims.thread, err = parseThreadID(req.ThreadID); err != nil {
		return RecordInboundMessageResult{}, err
	}
	if len(claims.user) > 512 || !utf8.ValidString(claims.user) || strings.ContainsRune(claims.user, 0) {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: invalid user_id", ErrInvalid)
	}
	if claims.category != "" && !ValidCategory(claims.category) {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: invalid category %q", ErrInvalid, req.Category)
	}
	to := req.ToAddress
	if o.replyTo != nil {
		if token, address, verr := verifyReplyToTokenWithKeys(o.replyTo.keys, scope, req.ToAddress); verr == nil {
			claims.tokenThread, to = token.ThreadID, address
		}
	}
	extID, from, to, subject := externalID(req.ExternalID), cleanAddress(req.FromAddress), cleanAddress(to), cleanHeader(req.Subject, maxHeaderBytes)
	bodyText, bodyHTML := cleanBody(req.BodyText, MaxInboundBodyBytes), cleanBody(req.BodyHTML, MaxInboundBodyBytes)
	if from == "" && to == "" && subject == "" && strings.TrimSpace(bodyText) == "" && strings.TrimSpace(bodyHTML) == "" {
		return RecordInboundMessageResult{}, fmt.Errorf("%w: inbound message must include address, subject, or body", ErrInvalid)
	}
	now := o.cfg.Now().UTC().Truncate(time.Microsecond)
	receivedAt := now
	if !req.ReceivedAt.IsZero() {
		receivedAt = req.ReceivedAt.UTC().Truncate(time.Microsecond)
	}

	if extID != "" {
		if m, found, err := o.inboundByExternalID(ctx, o.cfg.Pool, scope, extID); err != nil || found {
			return RecordInboundMessageResult{Message: m}, err
		}
	}
	var res RecordInboundMessageResult
	err = o.inTx(ctx, func(tx pgx.Tx) error {
		match, err := o.matchInbound(ctx, tx, scope, claims)
		if err != nil {
			return err
		}
		res.Message, err = scanInboundMessage(tx.QueryRow(ctx,
			`INSERT INTO `+o.inbound+` (
	scope, id, thread_id, user_id, category, matched_by, match_conflict,
	from_address, to_address, subject, body_text, body_html,
	rfc_message_id, in_reply_to, references_header, external_id,
	received_at, created_at
) VALUES (
	$1, $2::uuid, $3::uuid, $4, $5, $6, $7,
	$8, $9, $10, nullif($11::text,''), nullif($12::text,''),
	$13, $14, $15, $16,
	$17, $18
)
ON CONFLICT (scope, external_id) WHERE external_id IS NOT NULL DO NOTHING
RETURNING `+inboundSelectCols,
			scope, newUUIDv7(), match.threadID, text(match.userID), text(match.category), match.by, match.conflict,
			text(from), text(to), text(subject), bodyText, bodyHTML,
			text(cleanHeader(req.RFCMessageID, maxHeaderBytes)), text(cleanHeader(req.InReplyTo, maxHeaderBytes)),
			text(cleanHeader(req.References, maxReferencesBytes)), text(extID),
			receivedAt, now,
		))
		if errors.Is(err, pgx.ErrNoRows) {
			res.Message, _, err = o.inboundByExternalID(ctx, tx, scope, extID)
			return err
		}
		if err != nil {
			return fmt.Errorf("outbox: insert inbound message: %w", err)
		}
		res.Created = true
		if match.exists && match.userID != "" {
			return o.claimThread(ctx, tx, scope, match.threadID, match.userID)
		}
		return nil
	})
	if err != nil {
		return RecordInboundMessageResult{}, err
	}
	return res, nil
}
