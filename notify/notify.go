// Package notify defines a site's customer inbox: notices and work items that
// producers publish to the host's users through the producer contract,
// github.com/open-rails/helpers/notify (hnotify). It is independent of the host's
// authentication system. The host supplies recipient IDs, binds each producer's
// namespace and reports account lifecycle; reading a notice and resolving the
// action it describes are separate operations.
package notify

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	hnotify "github.com/open-rails/helpers/notify"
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

// The inbox's own outcomes. Invalid input and concurrent edits are
// hnotify.ErrInvalid and hnotify.ErrConflict, the producer contract's.
var (
	ErrNotFound        = errors.New("notify: item not found")
	ErrRecipientErased = errors.New("notify: recipient erased")
	// ErrMisconfigured is the receiver's own configuration fault, not the
	// batch's: the sender retries it until the host is fixed.
	ErrMisconfigured = errors.New("notify: receiver misconfigured")
)

// ValidateRecipient checks the scope-local identity and returns it with its
// canonical ID (hnotify.CanonicalID). It grants no authority.
func ValidateRecipient(r Recipient) (Recipient, error) {
	if r.Audience != AudienceUser && r.Audience != AudienceOperator {
		return r, fmt.Errorf("%w: recipient audience", hnotify.ErrInvalid)
	}
	id, err := hnotify.CanonicalID(r.ID)
	r.ID = id
	return r, err
}

// validate checks a publication's identity and status here and its content
// by the producer contract's rules (hnotify.ValidatePublication).
func validate(in Input, sequence int64) (Input, error) {
	in, err := validateIdentity(in)
	if err != nil {
		return in, err
	}
	if in.Status != StatusNotice && in.Status != StatusOpen {
		return in, fmt.Errorf("%w: publish status must be notice or open", hnotify.ErrInvalid)
	}
	if in.Status == StatusOpen {
		in.ActionRequested = true
	}
	p, err := hnotify.ValidatePublication(hnotify.Publication{RecipientID: in.Recipient.ID, ID: in.Origin.ID, Sequence: sequence,
		Kind: in.Kind, Data: in.Data, CreatedAt: in.CreatedAt, ActionRequested: in.ActionRequested, Severity: in.Severity})
	if err != nil {
		return in, err
	}
	in.Data, in.CreatedAt = p.Data, p.CreatedAt
	return in, nil
}

func validateIdentity(in Input) (Input, error) {
	var err error
	if in.Recipient, err = ValidateRecipient(in.Recipient); err != nil {
		return in, err
	}
	if !validText(in.Origin.System) || !validText(in.Origin.Scope) || !validText(in.Origin.ID) {
		return in, fmt.Errorf("%w: origin is required", hnotify.ErrInvalid)
	}
	if in.Origin.Subject != "" && !validText(in.Origin.Subject) {
		return in, fmt.Errorf("%w: source subject", hnotify.ErrInvalid)
	}
	switch in.Visibility {
	case VisibilityTenant:
		if in.AppID != "" {
			return in, fmt.Errorf("%w: app ID requires app visibility", hnotify.ErrInvalid)
		}
	case VisibilityApp:
		if !validText(in.AppID) {
			return in, fmt.Errorf("%w: app visibility requires app ID", hnotify.ErrInvalid)
		}
	default:
		return in, fmt.Errorf("%w: visibility must be tenant or app", hnotify.ErrInvalid)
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
// refused (hnotify.ErrInvalid): a producer cannot choose its namespace or reach
// operator queues.
func (p Producer) Bind(batch []Mutation) ([]Mutation, error) {
	if err := p.Validate(); err != nil {
		return nil, err
	}
	if len(batch) > hnotify.MaxMutations {
		return nil, fmt.Errorf("%w: at most %d mutations", hnotify.ErrInvalid, hnotify.MaxMutations)
	}
	out := make([]Mutation, len(batch))
	for i, m := range batch {
		if m.Recipient.Audience != AudienceUser ||
			m.Origin.System != "" && m.Origin.System != p.Origin.System ||
			m.Origin.Scope != "" && m.Origin.Scope != p.Origin.Scope ||
			m.Visibility != "" && m.Visibility != p.Visibility ||
			m.AppID != "" && m.AppID != p.AppID {
			return nil, fmt.Errorf("%w: mutation outside its producer's binding", hnotify.ErrInvalid)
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

// Consent is a user's marketing opt-in: one flag per person, with when it was
// last set. Transactional notices ignore it.
type Consent struct {
	OptedIn bool
	// SetAt is when the flag last changed; nil if it never was.
	SetAt *time.Time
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
	NextCursor string `json:"next_cursor"`
	HasMore    bool   `json:"has_more"`
}

// Reader is a recipient-scoped inbox. Callers supply an authorized recipient.
type Reader interface {
	List(context.Context, Recipient, ListOptions) (Page, error)
}
