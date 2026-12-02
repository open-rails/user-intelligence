// Package notify defines a site's customer inbox: notices and work items that
// producers publish to the host's users. It is independent of the host's
// authentication system. The host supplies recipient IDs, binds each producer's
// namespace and reports account lifecycle; reading a notice and resolving the
// action it describes are separate operations.
package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
)

// Audience selects an authorization boundary, not a delivery channel.
type Audience string

const (
	AudienceUser     Audience = "user"
	AudienceOperator Audience = "operator"
)

// Recipient names a user or an operator queue within the store's scope. Hosts
// authorize this pair; an email address is never an identity join.
type Recipient struct {
	Audience Audience `json:"audience"`
	ID       string   `json:"id"`
}

// User is the recipient for a user's ID.
func User(id string) Recipient {
	return Recipient{Audience: AudienceUser, ID: id}
}

// Origin preserves a producer's deployment, namespace and stable item ID.
// Scope can identify a merchant, project or account issuer. Each recipient
// receives at most one item for the same System, Scope and ID in one local
// store scope; Subject is optional provenance, not part of that identity.
type Origin struct {
	System string `json:"system"`
	Scope  string `json:"scope"`
	ID     string `json:"id"`
	// Subject is the source recipient, when the destination maps it to a
	// different local identity. It grants no authority by itself.
	Subject string `json:"subject,omitempty"`
}

// OriginScope is one exact producer namespace.
type OriginScope struct {
	System string `json:"system" yaml:"system"`
	Scope  string `json:"scope" yaml:"scope"`
}

// Visibility identifies where an item may be presented; Origin remains
// provenance and replay identity. Every item has one.
type Visibility string

const (
	// VisibilityTenant items appear in every app of the store's scope.
	VisibilityTenant Visibility = "tenant"
	// VisibilityApp items appear only in the app named by AppID.
	VisibilityApp Visibility = "app"
)

// Status is independent of read state. A general notice has no workflow;
// actionable items begin open and are explicitly resolved or dismissed.
type Status string

const (
	StatusNotice    Status = ""
	StatusOpen      Status = "open"
	StatusResolved  Status = "resolved"
	StatusDismissed Status = "dismissed"
)

// Input is trusted application-authored content. Kind is extensible. Data must
// contain only fields the recipient may see. CreatedAt is the source time.
// Publication accepts StatusNotice or StatusOpen; workflow transitions are separate.
type Input struct {
	Recipient  Recipient       `json:"recipient"`
	Origin     Origin          `json:"origin"`
	Kind       string          `json:"kind"`
	Data       json.RawMessage `json:"data"`
	CreatedAt  time.Time       `json:"created_at"`
	Visibility Visibility      `json:"visibility,omitempty"`
	AppID      string          `json:"app_id,omitempty"`
	Status     Status          `json:"status,omitempty"`
	// ActionRequested records the item's category at creation. With empty Status
	// it is historical information, not a claim that the issue is still open.
	ActionRequested bool   `json:"action_requested,omitempty"`
	Severity        string `json:"severity,omitempty"`
}

// Item is an inbox record or a host's projection of a domain record.
// ReadAt and ResolvedAt describe different operations; neither implies the other.
// Revision is positive in the durable store and zero for projections.
type Item struct {
	ID string `json:"id"`
	Input
	ReadAt *time.Time `json:"read_at"`
	// DismissedAt archives this recipient's item without resolving work.
	DismissedAt *time.Time `json:"dismissed_at"`
	ResolvedAt  *time.Time `json:"resolved_at"`
	UpdatedAt   time.Time  `json:"updated_at"`
	Revision    int64      `json:"revision"`
	// ProducerSequence is the producer's sequence of the change applied last,
	// independent of the inbox's own Revision.
	ProducerSequence int64 `json:"producer_sequence,omitempty"`
	// Withdrawn items are retained only to reject delayed producer mutations.
	Withdrawn bool `json:"withdrawn,omitempty"`
}

// A receiving inbox answers a batch's own faults with these error codes
// ({"error":{"code":…}}): 400 CodeInvalidRequest is ErrInvalid and 409
// CodeConflict is ErrConflict. A sender gives up on them alone.
const (
	CodeInvalidRequest = "invalid_request"
	CodeConflict       = "conflict"
)

// Errors are stable outcomes of validation, scoped lookup and concurrent edits.
var (
	ErrInvalid         = errors.New("notify: invalid input")
	ErrNotFound        = errors.New("notify: item not found")
	ErrConflict        = errors.New("notify: item changed")
	ErrRecipientErased = errors.New("notify: recipient erased")
	// ErrMisconfigured is the receiver's own configuration fault, not the
	// batch's: the sender retries it until the host is fixed.
	ErrMisconfigured = errors.New("notify: receiver misconfigured")
)

// CanonicalID returns a recipient ID in its one stored spelling: a nonzero UUID
// in lowercase hyphenated form. Every spelling uuid.Parse accepts names the
// same recipient.
func CanonicalID(id string) (string, error) {
	u, err := uuid.Parse(id)
	if err != nil || u == uuid.Nil {
		return "", fmt.Errorf("%w: recipient ID must be a nonzero UUID", ErrInvalid)
	}
	return u.String(), nil
}

// ValidateRecipient checks the scope-local identity and returns it with its
// canonical ID. It grants no authority.
func ValidateRecipient(r Recipient) (Recipient, error) {
	if r.Audience != AudienceUser && r.Audience != AudienceOperator {
		return r, fmt.Errorf("%w: recipient audience", ErrInvalid)
	}
	id, err := CanonicalID(r.ID)
	r.ID = id
	return r, err
}

func validate(in Input) (Input, error) {
	in, err := validateIdentity(in)
	if err != nil {
		return in, err
	}
	return validateContent(in)
}

func validateContent(in Input) (Input, error) {
	if !validText(in.Kind) || len(in.Severity) > 64 || strings.ContainsRune(in.Severity, 0) || in.CreatedAt.IsZero() {
		return in, fmt.Errorf("%w: kind and created time are required", ErrInvalid)
	}
	if in.Status != StatusNotice && in.Status != StatusOpen {
		return in, fmt.Errorf("%w: publish status must be notice or open", ErrInvalid)
	}
	if in.Status == StatusOpen {
		in.ActionRequested = true
	}
	if len(in.Data) == 0 {
		in.Data = json.RawMessage(`{}`)
	}
	var object map[string]any
	if len(in.Data) > 64<<10 || json.Unmarshal(in.Data, &object) != nil || object == nil {
		return in, fmt.Errorf("%w: data must be a JSON object up to 64 KiB", ErrInvalid)
	}
	// PostgreSQL's jsonb refuses U+0000; refuse it here, not at delivery.
	if hasNUL(object) {
		return in, fmt.Errorf("%w: data must not contain U+0000", ErrInvalid)
	}
	in.CreatedAt = in.CreatedAt.UTC().Truncate(time.Microsecond)
	return in, nil
}

func hasNUL(v any) bool {
	switch v := v.(type) {
	case string:
		return strings.ContainsRune(v, 0)
	case []any:
		for _, e := range v {
			if hasNUL(e) {
				return true
			}
		}
	case map[string]any:
		for k, e := range v {
			if strings.ContainsRune(k, 0) || hasNUL(e) {
				return true
			}
		}
	}
	return false
}

func validateIdentity(in Input) (Input, error) {
	var err error
	if in.Recipient, err = ValidateRecipient(in.Recipient); err != nil {
		return in, err
	}
	if !validText(in.Origin.System) || !validText(in.Origin.Scope) || !validText(in.Origin.ID) {
		return in, fmt.Errorf("%w: origin is required", ErrInvalid)
	}
	if in.Origin.Subject != "" && !validText(in.Origin.Subject) {
		return in, fmt.Errorf("%w: source subject", ErrInvalid)
	}
	switch in.Visibility {
	case VisibilityTenant:
		if in.AppID != "" {
			return in, fmt.Errorf("%w: app ID requires app visibility", ErrInvalid)
		}
	case VisibilityApp:
		if !validText(in.AppID) {
			return in, fmt.Errorf("%w: app visibility requires app ID", ErrInvalid)
		}
	default:
		return in, fmt.Errorf("%w: visibility must be tenant or app", ErrInvalid)
	}
	return in, nil
}

func validText(v string) bool {
	return strings.TrimSpace(v) != "" && len(v) <= 512 && !strings.ContainsRune(v, 0)
}

// Producer is a publisher's namespace and visibility as the receiving host
// authenticated it, never as a batch claims. An origin's visibility never
// changes: a stored item keeps its own, and a mutation with another is a
// conflict the sender gives up on. Give a producer whose visibility changes a new
// origin scope.
type Producer struct {
	Origin     OriginScope
	Visibility Visibility
	AppID      string
}

// Validate checks the host's binding. Hosts call it at startup; Bind calls it
// first and reports a failure as ErrMisconfigured, so the batch is retried.
func (p Producer) Validate() error {
	if !validText(p.Origin.System) || !validText(p.Origin.Scope) {
		return fmt.Errorf("%w: producer origin system and scope are required", ErrMisconfigured)
	}
	if p.Visibility == VisibilityTenant && p.AppID == "" || p.Visibility == VisibilityApp && validText(p.AppID) {
		return nil
	}
	return fmt.Errorf("%w: producer visibility must be tenant, or app with an app ID", ErrMisconfigured)
}

// Bind stamps p on a received batch and validates it. A mutation that names
// another origin, visibility or app, or a recipient other than a user, is
// refused (ErrInvalid): a producer cannot choose its namespace or reach
// operator queues.
func (p Producer) Bind(batch []Mutation) ([]Mutation, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if len(batch) > MaxMutations {
		return nil, fmt.Errorf("%w: at most %d mutations", ErrInvalid, MaxMutations)
	}
	out := make([]Mutation, len(batch))
	for i, m := range batch {
		if m.Recipient.Audience != AudienceUser ||
			m.Origin.System != "" && m.Origin.System != p.Origin.System ||
			m.Origin.Scope != "" && m.Origin.Scope != p.Origin.Scope ||
			m.Visibility != "" && m.Visibility != p.Visibility ||
			m.AppID != "" && m.AppID != p.AppID {
			return nil, fmt.Errorf("%w: mutation outside its producer's binding", ErrInvalid)
		}
		m.Origin.System, m.Origin.Scope = p.Origin.System, p.Origin.Scope
		m.Visibility, m.AppID = p.Visibility, p.AppID
		var err error
		if out[i], err = ValidateMutation(m); err != nil {
			return nil, err
		}
	}
	return out, nil
}

var producerName = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// ValidProducerName reports whether name can name a producer in a receiving
// inbox: 1-64 of a-z, 0-9, '-' and '_', starting with a letter.
func ValidProducerName(name string) bool {
	return producerName.MatchString(name)
}

// RecipientState is a recipient's account state in the host's identity system.
type RecipientState uint8

const (
	// RecipientActive accounts receive publications and withdrawals.
	RecipientActive RecipientState = iota + 1
	// RecipientDeleted accounts can still be restored. They receive only
	// withdrawals, so a restore cannot revive an obsolete notice.
	RecipientDeleted
)

// Directory is the host's identity plug-in. It reports the current state of
// canonical user recipients; one it omits does not exist and receives nothing.
// It is never asked about operator queues: they are the host's own and always
// active. tx is the receiving transaction, so a host whose accounts share the
// inbox database reads them consistently. Erasure, of users and operator queues
// alike, is recorded in the store, not here.
type Directory func(ctx context.Context, tx pgx.Tx, recipients []Recipient) (map[Recipient]RecipientState, error)

// ListOptions selects a bounded, newest-first page. Status nil includes notices
// and work items; a pointer to StatusNotice selects only general notices.
type ListOptions struct {
	Limit      int
	Cursor     string
	UnreadOnly bool
	Status     *Status
	// Dismissed selects archived items instead of the active inbox.
	Dismissed bool
}

// Page is a bounded page; NextCursor is empty at the end of a current scan.
type Page struct {
	Items      []Item `json:"items"`
	NextCursor string `json:"next_cursor,omitempty"`
}

// Reader is a recipient-scoped inbox. Callers supply an authorized recipient.
type Reader interface {
	List(context.Context, Recipient, ListOptions) (Page, error)
}
