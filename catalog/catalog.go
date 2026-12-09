// Package catalog defines lightweight content metadata synced by host apps
// into User Intelligence for popularity rankings, personalized recommendations,
// and search. It is pure Go with zero database driver dependencies.
package catalog

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// Bounds enforced on catalog items and queries.
const (
	MaxScopeBytes       = 512
	MaxIDBytes          = 512
	MaxTitleBytes       = 512
	MaxDescriptionBytes = 8192
	MaxTagBytes         = 128
	MaxTags             = 128
	MaxCreatorBytes     = 128
	MaxCreators         = 64
	MaxLanguageBytes    = 32
	MaxMetadataBytes    = 8192
	MaxBatchSize        = 500
	DefaultListLimit    = 100
	MaxListLimit        = 1000
)

var (
	// ErrInvalid indicates malformed catalog item, delete reference, or list filter input.
	ErrInvalid = errors.New("catalog: invalid input")
	// ErrNotFound indicates no catalog item exists for the given (scope, system, kind, id).
	ErrNotFound = errors.New("catalog: item not found")
)

// Item is one lightweight content metadata record indexed for rankings,
// recommendations, and search. Media URLs, paywalls, and site-specific
// authorization remain on the host application server.
type Item struct {
	Scope       string         `json:"scope,omitempty"`
	System      string         `json:"system"`
	Kind        string         `json:"kind"`
	ID          string         `json:"id"`
	Title       string         `json:"title"`
	Description string         `json:"description,omitempty"`
	Tags        []string       `json:"tags,omitempty"`
	Creators    []string       `json:"creators,omitempty"`
	Language    string         `json:"language,omitempty"`
	PublishedAt *time.Time     `json:"published_at,omitempty"`
	Active      bool           `json:"active"`
	Metadata    map[string]any `json:"metadata,omitempty"`
	UpdatedAt   time.Time      `json:"updated_at,omitempty"`
}

// DeleteRef identifies one catalog item to remove by its composite key.
type DeleteRef struct {
	System string `json:"system"`
	Kind   string `json:"kind"`
	ID     string `json:"id"`
}

// ListFilter filters Store.List results within a scope.
// Tags uses AND semantics (an item must carry all requested tags).
// Creators uses OR semantics (an item must match at least one requested creator).
type ListFilter struct {
	System     string   `json:"system,omitempty"`
	Kind       string   `json:"kind,omitempty"`
	Tags       []string `json:"tags,omitempty"`
	Creators   []string `json:"creators,omitempty"`
	Language   string   `json:"language,omitempty"`
	ActiveOnly bool     `json:"active_only,omitempty"`
	Limit      int      `json:"limit,omitempty"`
	Offset     int      `json:"offset,omitempty"`
}

// Store persists and queries lightweight catalog items scoped by tenant/site.
// *catalog/postgres.Store implements Store directly.
type Store interface {
	Upsert(ctx context.Context, scope string, items ...Item) error
	Delete(ctx context.Context, scope string, refs ...DeleteRef) error
	Get(ctx context.Context, scope, system, kind, id string) (Item, error)
	List(ctx context.Context, scope string, filter ListFilter) ([]Item, error)
}

var keyRe = regexp.MustCompile(`^[a-z][a-z0-9_-]{0,63}$`)

// ValidKey reports whether v is a valid system or kind identifier:
// 1-64 of a-z, 0-9, '-' and '_', starting with a letter.
func ValidKey(v string) bool {
	return keyRe.MatchString(v)
}

// ValidateScope validates and trims a tenant/site scope.
func ValidateScope(scope string) (string, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" || len(scope) > MaxScopeBytes || !utf8.ValidString(scope) || strings.ContainsRune(scope, 0) {
		return "", fmt.Errorf("%w: scope must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxScopeBytes)
	}
	return scope, nil
}

func validateText(field, v string, required bool, maxBytes int) (string, error) {
	v = strings.TrimSpace(v)
	if v == "" {
		if required {
			return "", fmt.Errorf("%w: %s is required", ErrInvalid, field)
		}
		return "", nil
	}
	if len(v) > maxBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
		return "", fmt.Errorf("%w: %s must be <= %d valid UTF-8 bytes without NUL", ErrInvalid, field, maxBytes)
	}
	return v, nil
}

func normalizeStringList(field string, values []string, maxCount, maxBytes int) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) > maxCount {
		return nil, fmt.Errorf("%w: %s exceeds %d entries", ErrInvalid, field, maxCount)
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		v := strings.ToLower(strings.TrimSpace(raw))
		if v == "" {
			continue
		}
		if len(v) > maxBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("%w: %s entry must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, field, maxBytes)
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
}

func checkMetadataMap(m map[string]any) error {
	for k, v := range m {
		if k == "" || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return fmt.Errorf("%w: metadata key must be nonempty valid UTF-8 without NUL", ErrInvalid)
		}
		if err := checkMetadataValue(v); err != nil {
			return err
		}
	}
	return nil
}

func checkMetadataValue(v any) error {
	switch x := v.(type) {
	case string:
		if !utf8.ValidString(x) || strings.ContainsRune(x, 0) {
			return fmt.Errorf("%w: metadata string contains invalid UTF-8 or NUL", ErrInvalid)
		}
	case map[string]any:
		return checkMetadataMap(x)
	case []any:
		for _, elem := range x {
			if err := checkMetadataValue(elem); err != nil {
				return err
			}
		}
	}
	return nil
}

func cloneAny(v any) any {
	switch x := v.(type) {
	case map[string]any:
		return cloneMap(x)
	case []any:
		out := make([]any, len(x))
		for i, elem := range x {
			out[i] = cloneAny(elem)
		}
		return out
	default:
		return v
	}
}

func cloneMap(m map[string]any) map[string]any {
	if m == nil {
		return nil
	}
	out := make(map[string]any, len(m))
	for k, v := range m {
		out[k] = cloneAny(v)
	}
	return out
}

// ValidateMetadata validates UTF-8, absence of NUL bytes, JSON-encodability,
// and the MaxMetadataBytes bound, returning a deep copy.
func ValidateMetadata(meta map[string]any) (map[string]any, error) {
	if len(meta) == 0 {
		return nil, nil
	}
	if err := checkMetadataMap(meta); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(meta)
	if err != nil {
		return nil, fmt.Errorf("%w: metadata must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxMetadataBytes {
		return nil, fmt.Errorf("%w: metadata exceeds %d bytes", ErrInvalid, MaxMetadataBytes)
	}
	if strings.ContainsRune(string(raw), 0) {
		return nil, fmt.Errorf("%w: metadata must not contain NUL", ErrInvalid)
	}
	return cloneMap(meta), nil
}

// ValidateItem validates and canonicalizes a catalog Item.
// Tags, Creators, and Language are normalized to trimmed lowercase; duplicate
// tags and creators are removed preserving order.
func ValidateItem(item Item) (Item, error) {
	if item.Scope != "" {
		sc, err := ValidateScope(item.Scope)
		if err != nil {
			return Item{}, err
		}
		item.Scope = sc
	}
	item.System = strings.TrimSpace(item.System)
	if !ValidKey(item.System) {
		return Item{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, item.System)
	}
	item.Kind = strings.TrimSpace(item.Kind)
	if !ValidKey(item.Kind) {
		return Item{}, fmt.Errorf("%w: invalid kind %q", ErrInvalid, item.Kind)
	}
	var err error
	if item.ID, err = validateText("id", item.ID, true, MaxIDBytes); err != nil {
		return Item{}, err
	}
	if item.Title, err = validateText("title", item.Title, true, MaxTitleBytes); err != nil {
		return Item{}, err
	}
	if item.Description, err = validateText("description", item.Description, false, MaxDescriptionBytes); err != nil {
		return Item{}, err
	}
	if item.Tags, err = normalizeStringList("tags", item.Tags, MaxTags, MaxTagBytes); err != nil {
		return Item{}, err
	}
	if item.Creators, err = normalizeStringList("creators", item.Creators, MaxCreators, MaxCreatorBytes); err != nil {
		return Item{}, err
	}
	lang, err := validateText("language", item.Language, false, MaxLanguageBytes)
	if err != nil {
		return Item{}, err
	}
	item.Language = strings.ToLower(lang)
	if item.PublishedAt != nil {
		if item.PublishedAt.IsZero() {
			return Item{}, fmt.Errorf("%w: published_at must be nonzero when set", ErrInvalid)
		}
		ts := item.PublishedAt.UTC().Truncate(time.Microsecond)
		item.PublishedAt = &ts
	}
	if item.Metadata, err = ValidateMetadata(item.Metadata); err != nil {
		return Item{}, err
	}
	if !item.UpdatedAt.IsZero() {
		item.UpdatedAt = item.UpdatedAt.UTC().Truncate(time.Microsecond)
	}
	return item, nil
}

// ValidateDeleteRef validates and trims a DeleteRef.
func ValidateDeleteRef(ref DeleteRef) (DeleteRef, error) {
	ref.System = strings.TrimSpace(ref.System)
	if !ValidKey(ref.System) {
		return DeleteRef{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, ref.System)
	}
	ref.Kind = strings.TrimSpace(ref.Kind)
	if !ValidKey(ref.Kind) {
		return DeleteRef{}, fmt.Errorf("%w: invalid kind %q", ErrInvalid, ref.Kind)
	}
	var err error
	if ref.ID, err = validateText("id", ref.ID, true, MaxIDBytes); err != nil {
		return DeleteRef{}, err
	}
	return ref, nil
}

// ValidateListFilter validates and normalizes a ListFilter.
func ValidateListFilter(f ListFilter) (ListFilter, error) {
	f.System = strings.TrimSpace(f.System)
	if f.System != "" && !ValidKey(f.System) {
		return ListFilter{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, f.System)
	}
	f.Kind = strings.TrimSpace(f.Kind)
	if f.Kind != "" && !ValidKey(f.Kind) {
		return ListFilter{}, fmt.Errorf("%w: invalid kind %q", ErrInvalid, f.Kind)
	}
	var err error
	if f.Tags, err = normalizeStringList("tags", f.Tags, MaxTags, MaxTagBytes); err != nil {
		return ListFilter{}, err
	}
	if f.Creators, err = normalizeStringList("creators", f.Creators, MaxCreators, MaxCreatorBytes); err != nil {
		return ListFilter{}, err
	}
	lang, err := validateText("language", f.Language, false, MaxLanguageBytes)
	if err != nil {
		return ListFilter{}, err
	}
	f.Language = strings.ToLower(lang)
	if f.Limit < 0 || f.Limit > MaxListLimit {
		return ListFilter{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxListLimit)
	}
	if f.Limit == 0 {
		f.Limit = DefaultListLimit
	}
	if f.Offset < 0 {
		return ListFilter{}, fmt.Errorf("%w: offset must be >= 0", ErrInvalid)
	}
	return f, nil
}
