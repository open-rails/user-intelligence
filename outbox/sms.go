package outbox

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"unicode/utf16"

	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/internal/locale"
)

const (
	// DefaultSMSMaxLength is the default maximum SMS body length (one standard
	// GSM-7 SMS segment, 160 characters).
	DefaultSMSMaxLength = 160
	// MaxSMSLength is the upper bound for configurable SMSMaxLength.
	MaxSMSLength = 1600
)

var (
	// ErrInvalidPhone indicates a phone number that is not valid E.164.
	ErrInvalidPhone = errors.New("outbox: phone must be E.164 (e.g. +14155550100)")
	// ErrSMSTooLong indicates a rendered SMS exceeds the configured length limit.
	ErrSMSTooLong = errors.New("outbox: sms exceeds maximum length")
)

// SMSMessage is a concise plain-text SMS handed to an SMSSender transport.
type SMSMessage struct {
	// ID is the producer's stable message ID, if any.
	ID string
	// To is the recipient's E.164 phone number (e.g., "+14155550100").
	To string
	// Body is the rendered plain-text SMS body, bounded by the configured max length.
	Body string
	// Category is the namespaced message category (e.g., "openrails.payment_method_failed").
	Category string
	// Locale is the resolved BCP-47 language tag (e.g., "en", "ja", "es").
	Locale string
	// Sensitive marks a secret (such as a one-time code).
	Sensitive bool
}

// SMSSender delivers concise plain-text SMS messages through any host SMS
// provider (such as Twilio, Amazon SNS, or a custom gateway). CheckHealth
// reports without sending whether Send would reach the provider.
type SMSSender interface {
	Send(ctx context.Context, msg SMSMessage) error
	CheckHealth(ctx context.Context) error
}

// SMSOption configures NewSMSSender.
type SMSOption func(*smsSenderAdapter) error

// WithSMSMaxLength sets the maximum rendered SMS length (1..MaxSMSLength).
// Default is DefaultSMSMaxLength (160).
func WithSMSMaxLength(maxLen int) SMSOption {
	return func(a *smsSenderAdapter) error {
		if maxLen < 1 || maxLen > MaxSMSLength {
			return fmt.Errorf("outbox: SMS max length must be 1-%d", MaxSMSLength)
		}
		a.maxLength = maxLen
		return nil
	}
}

// WithSMSDomain sets the site host appended as "@domain #code" for messages
// containing a message.FieldCode field (WebOTP).
func WithSMSDomain(domain string) SMSOption {
	return func(a *smsSenderAdapter) error {
		d := strings.TrimSpace(domain)
		if strings.ContainsAny(d, " \t\r\n\x00") {
			return fmt.Errorf("outbox: invalid SMS domain %q", domain)
		}
		a.domain = d
		return nil
	}
}

type smsSenderAdapter struct {
	transport SMSSender
	maxLength int
	domain    string
}

var _ message.Sender = (*smsSenderAdapter)(nil)

// NewSMSSender wraps a vendor-neutral SMSSender as a message.Sender, formatting
// messages into concise plain text and enforcing E.164 phone and SMS length
// bounds before calling transport.Send.
func NewSMSSender(transport SMSSender, opts ...SMSOption) (message.Sender, error) {
	if transport == nil {
		return nil, errors.New("outbox: an SMSSender transport is required")
	}
	a := &smsSenderAdapter{
		transport: transport,
		maxLength: DefaultSMSMaxLength,
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(a); err != nil {
			return nil, err
		}
	}
	return a, nil
}

func (a *smsSenderAdapter) Send(ctx context.Context, m message.Message) error {
	to := strings.TrimSpace(m.To.Phone)
	if to == "" {
		return message.ErrNoAddress
	}
	if !ValidE164(to) {
		return fmt.Errorf("%w: %q", ErrInvalidPhone, to)
	}
	if err := m.Validate(); err != nil {
		return err
	}
	body := FormatSMS(m, a.domain)
	if err := checkSMSBody(body, a.maxLength); err != nil {
		return err
	}
	return a.transport.Send(ctx, SMSMessage{
		ID:        m.ID,
		To:        to,
		Body:      body,
		Category:  m.Category,
		Locale:    locale.Resolve(m.Locale),
		Sensitive: m.Sensitive,
	})
}

func (a *smsSenderAdapter) CheckHealth(ctx context.Context) error {
	return a.transport.CheckHealth(ctx)
}

// ValidE164 reports whether phone is a valid E.164 phone number: a leading '+'
// followed by a non-zero digit and 7-15 ASCII digits in total.
func ValidE164(phone string) bool {
	phone = strings.TrimSpace(phone)
	if len(phone) < 8 || len(phone) > 16 || phone[0] != '+' || phone[1] < '1' || phone[1] > '9' {
		return false
	}
	for i := 1; i < len(phone); i++ {
		if phone[i] < '0' || phone[i] > '9' {
			return false
		}
	}
	return true
}

// FormatSMS renders m as concise plain text suitable for SMS: the body (or
// title when body is empty), shown fields (skipping a code already present in
// the body), the link URL, and "@domain #code" when both a code field and
// domain are present.
func FormatSMS(m message.Message, domain string) string {
	first := strings.TrimSpace(m.Body)
	if first == "" {
		first = strings.TrimSpace(m.Title)
	}
	lines := []string{first}
	for _, f := range m.Shown() {
		val := strings.TrimSpace(f.Value)
		if val == "" {
			continue
		}
		if f.Type == message.FieldCode && strings.Contains(first, val) {
			continue
		}
		if lbl := strings.TrimSpace(f.Label); lbl != "" {
			lines = append(lines, lbl+": "+val)
		} else {
			lines = append(lines, val)
		}
	}
	if m.Link != nil {
		if u := strings.TrimSpace(m.Link.URL); u != "" {
			lines = append(lines, u)
		}
	}
	if code := strings.TrimSpace(m.Code()); code != "" {
		if d := strings.TrimSpace(domain); d != "" {
			lines = append(lines, "", "@"+d+" #"+code)
		}
	}
	return strings.Join(lines, "\n")
}

func checkSMSBody(body string, maxLen int) error {
	if strings.TrimSpace(body) == "" {
		return errors.New("outbox: sms body must not be empty")
	}
	if strings.ContainsRune(body, 0) {
		return errors.New("outbox: sms body must not contain NUL bytes")
	}
	if n := SMSLength(body); n > maxLen {
		return fmt.Errorf("%w: %d characters (max %d)", ErrSMSTooLong, n, maxLen)
	}
	return nil
}

// IsGSM7 reports whether every rune in s belongs to the GSM 03.38 7-bit basic
// or extension alphabet.
func IsGSM7(s string) bool {
	for _, r := range s {
		if !isGSM7Basic(r) && !isGSM7Ext(r) {
			return false
		}
	}
	return true
}

// SMSLength returns the SMS character length of s: GSM-7 septets when IsGSM7(s)
// is true (basic characters count as 1, extension characters such as €[]{}^~\|
// count as 2), or UTF-16 code units when s contains non-GSM-7 Unicode runes.
func SMSLength(s string) int {
	gsm := 0
	isGSM := true
	utf16Len := 0
	for _, r := range s {
		if r1, r2 := utf16.EncodeRune(r); r1 != '\uFFFD' || r2 != '\uFFFD' {
			utf16Len += 2
		} else {
			utf16Len++
		}
		if isGSM {
			switch {
			case isGSM7Basic(r):
				gsm++
			case isGSM7Ext(r):
				gsm += 2
			default:
				isGSM = false
			}
		}
	}
	if isGSM {
		return gsm
	}
	return utf16Len
}

func isGSM7Basic(r rune) bool {
	if (r >= 'A' && r <= 'Z') || (r >= 'a' && r <= 'z') || (r >= '0' && r <= '9') {
		return true
	}
	switch r {
	case '@', '£', '$', '¥', 'è', 'é', 'ù', 'ì', 'ò', 'Ç', '\n', 'Ø', 'ø', '\r',
		'Å', 'å', 'Δ', '_', 'Φ', 'Γ', 'Λ', 'Ω', 'Π', 'Ψ', 'Σ', 'Θ', 'Ξ',
		'Æ', 'æ', 'ß', 'É', ' ', '!', '"', '#', '¤', '%', '&', '\'', '(', ')',
		'*', '+', ',', '-', '.', '/', ':', ';', '<', '=', '>', '?', '¡',
		'Ä', 'Ö', 'Ñ', 'Ü', '§', '¿', 'ä', 'ö', 'ñ', 'ü', 'à':
		return true
	}
	return false
}

func isGSM7Ext(r rune) bool {
	switch r {
	case '\f', '^', '{', '}', '\\', '[', '~', ']', '|', '€':
		return true
	}
	return false
}

// NormalizeLocale validates and canonicalizes a BCP-47 language tag (such as
// "en", "ja", "es", or "pt-BR"). Empty input returns "", nil.
func NormalizeLocale(tag string) (string, error) {
	return locale.Parse(tag)
}
