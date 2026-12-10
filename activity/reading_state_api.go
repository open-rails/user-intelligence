package activity

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-rails/user-intelligence/behavior"
)

// Bounds and defaults for reading_state persistence, queries, sync-back, and webhooks.
const (
	MaxVersionIDBytes               = 128
	MaxContentKindBytes             = 64
	MaxContentIDBytes               = 512
	DefaultReadingStateListLimit    = 100
	MaxReadingStateListLimit        = 500
	MaxReadingStateFilterContentIDs = 200
	DefaultReadingStateChangesLimit = 200
	MaxReadingStateChangesLimit     = 1000

	// DefaultReadingStateTombstoneRetain is how long soft-deleted reading_state
	// tombstones are kept so incremental /v1/reading-state/changes consumers
	// observe deletions before physical pruning.
	DefaultReadingStateTombstoneRetain = 30 * 24 * time.Hour

	// Outbound signed webhook event types for reading_state sync-back.
	WebhookEventReadingStateUpdated = "reading_state.updated"
	WebhookEventReadingStateDeleted = "reading_state.deleted"
)

// ErrInvalid indicates invalid reading_state query or mutation input.
var ErrInvalid = errors.New("activity: invalid input")

// ReadingState is one persisted user × content reading/playback bookmark or
// soft-deleted tombstone stored in User Intelligence's compact reading_state
// table.
type ReadingState struct {
	Scope       string     `json:"scope,omitempty"`
	UserID      string     `json:"user_id"`
	ContentID   string     `json:"content_id"`
	ContentKind string     `json:"content_kind,omitempty"`
	VersionID   string     `json:"version_id,omitempty"`
	Day         string     `json:"day,omitempty"`
	LastSeen    *time.Time `json:"last_seen,omitempty"`
	Outcome     int16      `json:"outcome"`
	Furthest    uint32     `json:"furthest"`
	Position    *uint32    `json:"position,omitempty"`
	Hidden      bool       `json:"hidden"`
	DeletedAt   *time.Time `json:"deleted_at,omitempty"`
	UpdatedAt   time.Time  `json:"updated_at"`
	ChangeSeq   int64      `json:"change_seq,omitempty"`
}

// ListReadingStateOptions filters GET /v1/reading-state.
type ListReadingStateOptions struct {
	ContentKind string
	ContentIDs  []string
	Hidden      *bool
	MinOutcome  *int16
	Limit       int
	Cursor      string
}

// ReadingStatePage is one cursor-paginated page returned by GET /v1/reading-state.
type ReadingStatePage struct {
	Items      []ReadingState `json:"items"`
	NextCursor string         `json:"next_cursor,omitempty"`
	HasMore    bool           `json:"has_more"`
}

// ListReadingStateChangesOptions filters GET /v1/reading-state/changes.
type ListReadingStateChangesOptions struct {
	Cursor string
	Since  time.Time
	UserID string
	Limit  int
}

// ReadingStateChangesPage is one incremental sync page returned by
// GET /v1/reading-state/changes. NextCursor is always populated at the
// high-water mark so callers can poll continuously without gaps.
type ReadingStateChangesPage struct {
	Changes    []ReadingState `json:"changes"`
	NextCursor string         `json:"next_cursor"`
	HasMore    bool           `json:"has_more"`
}

// ReadingStateStore is the persistence contract for User Intelligence's compact
// reading_state table (implemented by *behavior/postgres.Store).
type ReadingStateStore interface {
	ReadingStateSink
	ListReadingState(ctx context.Context, scope, userID string, opts ListReadingStateOptions) (ReadingStatePage, error)
	DeleteReadingState(ctx context.Context, scope, userID, contentID string) error
	ClearReadingState(ctx context.Context, scope, userID, contentKind string) (int64, error)
	ListReadingStateChanges(ctx context.Context, scope string, opts ListReadingStateChangesOptions) (ReadingStateChangesPage, error)
}

// ReadingStateListCursor is the opaque keyset cursor for ListReadingState
// ordered by (last_seen DESC NULLS LAST, content_id ASC).
type ReadingStateListCursor struct {
	Scope     string     `json:"s"`
	Filter    string     `json:"f"`
	LastSeen  *time.Time `json:"ls,omitempty"`
	ContentID string     `json:"cid"`
}

// NormalizedListReadingStateOptions is the validated form of ListReadingStateOptions.
type NormalizedListReadingStateOptions struct {
	Scope       string
	UserID      string
	ContentKind string
	ContentIDs  []string
	Hidden      *bool
	MinOutcome  *int16
	Limit       int
	Filter      string
	Cursor      *ReadingStateListCursor
}

// ReadingStateChangeCursor is the opaque sequence cursor for ListReadingStateChanges.
type ReadingStateChangeCursor struct {
	Scope  string `json:"s"`
	UserID string `json:"u,omitempty"`
	Seq    int64  `json:"q"`
}

// NormalizedListReadingStateChangesOptions is the validated form of
// ListReadingStateChangesOptions.
type NormalizedListReadingStateChangesOptions struct {
	Scope  string
	UserID string
	Since  time.Time
	Limit  int
	Cursor *ReadingStateChangeCursor
}

// ValidateContentID validates a non-empty reading_state content_id (1-512 valid UTF-8 bytes, no NUL).
func ValidateContentID(contentID string) (string, error) {
	id := strings.TrimSpace(contentID)
	if id == "" || len(id) > MaxContentIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
		return "", fmt.Errorf("%w: content_id must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxContentIDBytes)
	}
	return id, nil
}

// ValidateOptionalContentKind validates an optional reading_state content_kind (0-64 valid UTF-8 bytes, no NUL).
func ValidateOptionalContentKind(contentKind string) (string, error) {
	k := strings.TrimSpace(contentKind)
	if k == "" {
		return "", nil
	}
	if len(k) > MaxContentKindBytes || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
		return "", fmt.Errorf("%w: content_kind must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxContentKindBytes)
	}
	return k, nil
}

// EncodeReadingStateListCursor encodes a keyset cursor for ListReadingState.
func EncodeReadingStateListCursor(scope, filter string, lastSeen *time.Time, contentID string) string {
	var ls *time.Time
	if lastSeen != nil && !lastSeen.IsZero() {
		t := lastSeen.UTC()
		ls = &t
	}
	b, _ := json.Marshal(ReadingStateListCursor{
		Scope:     scope,
		Filter:    filter,
		LastSeen:  ls,
		ContentID: contentID,
	})
	return base64.RawURLEncoding.EncodeToString(b)
}

// ValidateListReadingStateOptions validates scope, userID, and list options,
// verifying any cursor against the bound scope and active filters.
func ValidateListReadingStateOptions(scope, userID string, opts ListReadingStateOptions) (NormalizedListReadingStateOptions, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	contentKind, err := ValidateOptionalContentKind(opts.ContentKind)
	if err != nil {
		return NormalizedListReadingStateOptions{}, err
	}

	var contentIDs []string
	if len(opts.ContentIDs) > 0 {
		if len(opts.ContentIDs) > MaxReadingStateFilterContentIDs {
			return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: content_id filter exceeds %d items", ErrInvalid, MaxReadingStateFilterContentIDs)
		}
		contentIDs = make([]string, 0, len(opts.ContentIDs))
		for _, raw := range opts.ContentIDs {
			cid, cerr := ValidateContentID(raw)
			if cerr != nil {
				return NormalizedListReadingStateOptions{}, cerr
			}
			contentIDs = append(contentIDs, cid)
		}
		slices.Sort(contentIDs)
		contentIDs = slices.Compact(contentIDs)
	}

	var hidden *bool
	if opts.Hidden != nil {
		h := *opts.Hidden
		hidden = &h
	}
	var minOutcome *int16
	if opts.MinOutcome != nil {
		if *opts.MinOutcome < OutcomeNone || *opts.MinOutcome > OutcomeComplete {
			return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: min_outcome must be %d-%d", ErrInvalid, OutcomeNone, OutcomeComplete)
		}
		mo := *opts.MinOutcome
		minOutcome = &mo
	}

	if opts.Limit < 0 || opts.Limit > MaxReadingStateListLimit {
		return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: limit must be 1-%d", ErrInvalid, MaxReadingStateListLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = DefaultReadingStateListLimit
	}

	fpRaw, _ := json.Marshal([]any{uid, contentKind, contentIDs, hidden, minOutcome})
	filter := fmt.Sprintf("%x", sha256.Sum256(fpRaw))

	var cur *ReadingStateListCursor
	if rawCur := strings.TrimSpace(opts.Cursor); rawCur != "" {
		if len(rawCur) > 1024 {
			return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		decoded, derr := base64.RawURLEncoding.DecodeString(rawCur)
		var c ReadingStateListCursor
		if derr != nil || json.Unmarshal(decoded, &c) != nil ||
			c.Scope != scope || c.Filter != filter || c.ContentID == "" {
			return NormalizedListReadingStateOptions{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		if c.LastSeen != nil {
			t := c.LastSeen.UTC()
			c.LastSeen = &t
		}
		cur = &c
	}

	return NormalizedListReadingStateOptions{
		Scope:       scope,
		UserID:      uid,
		ContentKind: contentKind,
		ContentIDs:  contentIDs,
		Hidden:      hidden,
		MinOutcome:  minOutcome,
		Limit:       limit,
		Filter:      filter,
		Cursor:      cur,
	}, nil
}

// EncodeReadingStateChangeCursor encodes a sequence cursor for
// ListReadingStateChanges bound to scope and optional userID.
func EncodeReadingStateChangeCursor(scope, userID string, seq int64) string {
	if seq < 0 {
		seq = 0
	}
	b, _ := json.Marshal(ReadingStateChangeCursor{
		Scope:  scope,
		UserID: userID,
		Seq:    seq,
	})
	return base64.RawURLEncoding.EncodeToString(b)
}

// ValidateListReadingStateChangesOptions validates scope and options for
// ListReadingStateChanges, verifying any cursor against scope and userID.
func ValidateListReadingStateChangesOptions(scope string, opts ListReadingStateChangesOptions) (NormalizedListReadingStateChangesOptions, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return NormalizedListReadingStateChangesOptions{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	var uid string
	if raw := strings.TrimSpace(opts.UserID); raw != "" {
		uid, err = behavior.ValidateUserID(raw)
		if err != nil {
			return NormalizedListReadingStateChangesOptions{}, fmt.Errorf("%w: %v", ErrInvalid, err)
		}
	}
	if opts.Limit < 0 || opts.Limit > MaxReadingStateChangesLimit {
		return NormalizedListReadingStateChangesOptions{}, fmt.Errorf("%w: limit must be 1-%d", ErrInvalid, MaxReadingStateChangesLimit)
	}
	limit := opts.Limit
	if limit == 0 {
		limit = DefaultReadingStateChangesLimit
	}

	var cur *ReadingStateChangeCursor
	if rawCur := strings.TrimSpace(opts.Cursor); rawCur != "" {
		if len(rawCur) > 1024 {
			return NormalizedListReadingStateChangesOptions{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		decoded, derr := base64.RawURLEncoding.DecodeString(rawCur)
		var c ReadingStateChangeCursor
		if derr != nil || json.Unmarshal(decoded, &c) != nil ||
			c.Scope != scope || c.UserID != uid || c.Seq < 0 {
			return NormalizedListReadingStateChangesOptions{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
		}
		cur = &c
	}

	var since time.Time
	if !opts.Since.IsZero() {
		since = opts.Since.UTC()
	}

	return NormalizedListReadingStateChangesOptions{
		Scope:  scope,
		UserID: uid,
		Since:  since,
		Limit:  limit,
		Cursor: cur,
	}, nil
}
