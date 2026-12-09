// Package feedback is customers' own words: free-text answers to a prompt,
// optionally about a subject in another system, one append-only answer each.
// There are no reason codes or forms; themes are read from the text later.
// The host proves who the customer is; feedback/postgres stores the answers.
package feedback

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
)

const (
	// MaxTextLength bounds an answer's text in characters.
	MaxTextLength = 5000
	// ProducerCustomer records an answer the customer submitted through the
	// host-mounted handler.
	ProducerCustomer = "customer"
)

var (
	ErrInvalid = errors.New("feedback: invalid input")
	// ErrConflict is an answer ID already recorded for another customer or
	// producer.
	ErrConflict = errors.New("feedback: answer ID already used")
)

// Subject is what an answer is about: a reference into another system, such
// as {openrails, subscription, sub_…}. Nothing checks that it exists.
type Subject struct {
	System string `json:"system"`
	Type   string `json:"type"`
	ID     string `json:"id"`
}

// Input is one answer to record.
type Input struct {
	// ID is empty for a new UUIDv7. An import passes a stable UUID (such as
	// a UUIDv5 of its source record), so a rerun records nothing twice.
	ID string
	// CustomerID is the host's stable UUID for the customer, the inbox's
	// recipient identity.
	CustomerID string
	// Prompt is what asked, such as "cancellation".
	Prompt  string
	Subject *Subject
	Text    string
	// Producer is who recorded it: ProducerCustomer, or the host's importer.
	Producer string
	// CreatedAt is when the customer answered; zero is now.
	CreatedAt time.Time
}

// Answer is one recorded answer. Erasure blanks Text and sets ErasedAt.
type Answer struct {
	ID         string     `json:"id"`
	CustomerID string     `json:"user_id"`
	Prompt     string     `json:"prompt"`
	Subject    *Subject   `json:"subject"`
	Text       string     `json:"text"`
	Producer   string     `json:"producer"`
	CreatedAt  time.Time  `json:"created_at"`
	ErasedAt   *time.Time `json:"erased_at"`
}

// ListOptions selects a newest-first page. Every filter is optional; Since
// and Before bound created_at as Since <= created_at < Before.
type ListOptions struct {
	CustomerID string
	Prompt     string
	Subject    *Subject
	Since      time.Time
	Before     time.Time
	// Limit is 1-100; zero is 20.
	Limit  int
	Cursor string
}

// Page is one newest-first page; NextCursor is "" at the end.
// Answers marshals as "items" and HasMore is true iff NextCursor is non-empty.
type Page struct {
	Answers    []Answer `json:"items"`
	NextCursor string   `json:"next_cursor"`
	HasMore    bool     `json:"has_more"`
}

var key = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// ValidKey reports whether v can be a prompt, producer or subject system or
// type: 1-64 of a-z, 0-9, '-' and '_', starting with a letter.
func ValidKey(v string) bool {
	return key.MatchString(v)
}

// Validate checks in and returns it canonical: IDs lowercase, text trimmed,
// the time in UTC at microseconds.
func Validate(in Input) (Input, error) {
	var err error
	if in.ID != "" {
		u, perr := uuid.Parse(in.ID)
		if perr != nil || u == uuid.Nil {
			return in, fmt.Errorf("%w: answer ID must be a nonzero UUID", ErrInvalid)
		}
		in.ID = u.String()
	}
	if in.CustomerID, err = CustomerID(in.CustomerID); err != nil {
		return in, err
	}
	if !ValidKey(in.Prompt) || !ValidKey(in.Producer) {
		return in, fmt.Errorf("%w: prompt and producer must be 1-64 of a-z, 0-9, '-' and '_'", ErrInvalid)
	}
	if err = ValidateSubject(in.Subject); err != nil {
		return in, err
	}
	in.Text = strings.TrimSpace(in.Text)
	if in.Text == "" || !utf8.ValidString(in.Text) || strings.ContainsRune(in.Text, 0) || utf8.RuneCountInString(in.Text) > MaxTextLength {
		return in, fmt.Errorf("%w: text must be 1-%d characters", ErrInvalid, MaxTextLength)
	}
	if !in.CreatedAt.IsZero() {
		in.CreatedAt = in.CreatedAt.UTC().Truncate(time.Microsecond)
	}
	return in, nil
}

// CustomerID returns a customer ID in its canonical lowercase UUID spelling.
func CustomerID(id string) (string, error) {
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: customer ID must be a nonzero UUID", ErrInvalid)
	}
	return u.String(), nil
}

// ValidateSubject accepts nil or a whole reference.
func ValidateSubject(s *Subject) error {
	if s == nil {
		return nil
	}
	if !ValidKey(s.System) || !ValidKey(s.Type) || strings.TrimSpace(s.ID) == "" || len(s.ID) > 512 || strings.ContainsRune(s.ID, 0) || !utf8.ValidString(s.ID) {
		return fmt.Errorf("%w: subject needs a system, type and ID", ErrInvalid)
	}
	return nil
}
