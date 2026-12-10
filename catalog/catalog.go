// Package catalog defines lightweight content metadata synced by host apps
// into User Intelligence for popularity rankings, personalized recommendations,
// and search. It is pure Go with zero database driver dependencies.
package catalog

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// Default system and type applied when callers omit them on Item or DeleteRef.
const (
	DefaultSystem = "catalog"
	DefaultType   = "item"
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
	MaxLanguageBytes    = 16
	MaxAccessTierBytes  = 64
	MaxAccessTiers      = 32
	MaxBlockedCountries = 64
	MaxMetadataBytes    = 8192
	MaxBatchSize        = 500
	DefaultListLimit    = 100
	MaxListLimit        = 1000
)

var (
	// ErrInvalid indicates malformed catalog item, delete reference, or list filter input.
	ErrInvalid = errors.New("catalog: invalid input")
	// ErrNotFound indicates no catalog item exists for the given (scope, system, type, id).
	ErrNotFound = errors.New("catalog: item not found")
)

// Item is one lightweight content metadata record indexed for rankings,
// recommendations, and search. Media URLs, paywalls, and site-specific
// authorization remain on the host application server.
type Item struct {
	Scope       string         `json:"scope,omitempty"`
	System      string         `json:"system"`
	Type        string         `json:"type"`
	ID          string         `json:"id"`
	Title       string         `json:"title"`
	Description string         `json:"description,omitempty"`
	Tags             []string       `json:"tags,omitempty"`
	Creators         []string       `json:"creators,omitempty"`
	Language         string         `json:"language,omitempty"`
	AccessTiers      []string       `json:"access_tiers,omitempty"`
	BlockedCountries []string       `json:"blocked_countries,omitempty"`
	PublishedAt      *time.Time     `json:"published_at,omitempty"`
	Active      bool           `json:"active"`
	Metadata    map[string]any `json:"metadata,omitempty"`
	UpdatedAt   time.Time      `json:"updated_at,omitempty"`
}

// DeleteRef identifies one catalog item to remove by its composite key.
type DeleteRef struct {
	System string `json:"system"`
	Type   string `json:"type"`
	ID     string `json:"id"`
}

// ListFilter filters Store.List results within a scope.
// Tags uses AND semantics (an item must carry all requested tags).
// Creators uses OR semantics (an item must match at least one requested creator).
// AllowedAccessTiers, when non-empty, matches items with no access tiers
// (free/public) OR at least one tier overlapping AllowedAccessTiers.
// Country, when non-empty, excludes items listing Country in BlockedCountries.
type ListFilter struct {
	System             string   `json:"system,omitempty"`
	Type               string   `json:"type,omitempty"`
	Tags               []string `json:"tags,omitempty"`
	Creators           []string `json:"creators,omitempty"`
	Language           string   `json:"language,omitempty"`
	AllowedAccessTiers []string `json:"allowed_access_tiers,omitempty"`
	Country            string   `json:"country,omitempty"`
	ActiveOnly         bool     `json:"active_only,omitempty"`
	Limit              int      `json:"limit,omitempty"`
	Cursor             string   `json:"cursor,omitempty"`
}

// ItemPage is one keyset-paginated page of catalog items.
// Items is always non-nil; HasMore is true iff NextCursor is non-empty.
type ItemPage struct {
	Items      []Item `json:"items"`
	NextCursor string `json:"next_cursor"`
	HasMore    bool   `json:"has_more"`
}

// ListCursor holds the decoded keyset cursor for Store.List ordered by
// (published_at DESC NULLS LAST, updated_at DESC, system ASC, type ASC, id ASC).
type ListCursor struct {
	Scope       string     `json:"s"`
	Filter      string     `json:"f"`
	PublishedAt *time.Time `json:"p,omitempty"`
	UpdatedAt   time.Time  `json:"u"`
	System      string     `json:"sys"`
	Type        string     `json:"t"`
	ID          string     `json:"id"`
}

// Store persists and queries lightweight catalog items scoped by tenant/site.
// *catalog/postgres.Store implements Store directly.
type Store interface {
	Upsert(ctx context.Context, scope string, items ...Item) error
	Delete(ctx context.Context, scope string, refs ...DeleteRef) error
	Get(ctx context.Context, scope, system, itemType, id string) (Item, error)
	List(ctx context.Context, scope string, filter ListFilter) (ItemPage, error)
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

// NormalizeCountry validates an optional ISO-3166-1 alpha-2 country code and
// returns its uppercase canonical form.
func NormalizeCountry(country string) (string, error) {
	country = strings.ToUpper(strings.TrimSpace(country))
	if country == "" {
		return "", nil
	}
	if len(country) != 2 || country[0] < 'A' || country[0] > 'Z' || country[1] < 'A' || country[1] > 'Z' {
		return "", fmt.Errorf("%w: country must be a 2-letter ISO-3166 alpha-2 code", ErrInvalid)
	}
	return country, nil
}

func normalizeCountryList(field string, values []string, maxCount int) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) > maxCount {
		return nil, fmt.Errorf("%w: %s exceeds %d entries", ErrInvalid, field, maxCount)
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		trimmed := strings.TrimSpace(raw)
		if trimmed == "" {
			continue
		}
		cc, err := NormalizeCountry(trimmed)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid %s entry %q", ErrInvalid, field, raw)
		}
		if _, dup := seen[cc]; dup {
			continue
		}
		seen[cc] = struct{}{}
		out = append(out, cc)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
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
	if item.System == "" {
		item.System = DefaultSystem
	}
	if !ValidKey(item.System) {
		return Item{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, item.System)
	}
	item.Type = strings.TrimSpace(item.Type)
	if item.Type == "" {
		item.Type = DefaultType
	}
	if !ValidKey(item.Type) {
		return Item{}, fmt.Errorf("%w: invalid type %q", ErrInvalid, item.Type)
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
	if item.AccessTiers, err = normalizeStringList("access_tiers", item.AccessTiers, MaxAccessTiers, MaxAccessTierBytes); err != nil {
		return Item{}, err
	}
	if item.BlockedCountries, err = normalizeCountryList("blocked_countries", item.BlockedCountries, MaxBlockedCountries); err != nil {
		return Item{}, err
	}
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

// ValidateDeleteRef validates and trims a DeleteRef, defaulting omitted System
// to DefaultSystem ("catalog") and omitted Type to DefaultType ("item").
func ValidateDeleteRef(ref DeleteRef) (DeleteRef, error) {
	ref.System = strings.TrimSpace(ref.System)
	if ref.System == "" {
		ref.System = DefaultSystem
	}
	if !ValidKey(ref.System) {
		return DeleteRef{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, ref.System)
	}
	ref.Type = strings.TrimSpace(ref.Type)
	if ref.Type == "" {
		ref.Type = DefaultType
	}
	if !ValidKey(ref.Type) {
		return DeleteRef{}, fmt.Errorf("%w: invalid type %q", ErrInvalid, ref.Type)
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
	f.Type = strings.TrimSpace(f.Type)
	if f.Type != "" && !ValidKey(f.Type) {
		return ListFilter{}, fmt.Errorf("%w: invalid type %q", ErrInvalid, f.Type)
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
	if f.AllowedAccessTiers, err = normalizeStringList("allowed_access_tiers", f.AllowedAccessTiers, MaxAccessTiers, MaxAccessTierBytes); err != nil {
		return ListFilter{}, err
	}
	if f.Country, err = NormalizeCountry(f.Country); err != nil {
		return ListFilter{}, err
	}
	if f.Limit < 0 || f.Limit > MaxListLimit {
		return ListFilter{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxListLimit)
	}
	if f.Limit == 0 {
		f.Limit = DefaultListLimit
	}
	f.Cursor = strings.TrimSpace(f.Cursor)
	if len(f.Cursor) > 1024 {
		return ListFilter{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
	}
	return f, nil
}

// ListFilterFingerprint computes a deterministic SHA-256 fingerprint for a
// normalized ListFilter so cursors cannot cross filter shapes.
func ListFilterFingerprint(f ListFilter) string {
	b, _ := json.Marshal([]any{f.System, f.Type, f.Tags, f.Creators, f.Language, f.AllowedAccessTiers, f.Country, f.ActiveOnly})
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// EncodeListCursor encodes a catalog keyset cursor from the last item on a page.
func EncodeListCursor(scope, filterFingerprint string, last Item) string {
	var pub *time.Time
	if last.PublishedAt != nil {
		ts := last.PublishedAt.UTC()
		pub = &ts
	}
	b, _ := json.Marshal(ListCursor{
		Scope:       scope,
		Filter:      filterFingerprint,
		PublishedAt: pub,
		UpdatedAt:   last.UpdatedAt.UTC(),
		System:      last.System,
		Type:        last.Type,
		ID:          last.ID,
	})
	return base64.RawURLEncoding.EncodeToString(b)
}

// DecodeListCursor decodes and verifies a catalog keyset cursor against scope
// and filterFingerprint.
func DecodeListCursor(raw, scope, filterFingerprint string) (ListCursor, error) {
	if len(raw) > 1024 {
		return ListCursor{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
	}
	b, err := base64.RawURLEncoding.DecodeString(raw)
	if err != nil {
		return ListCursor{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
	}
	var c ListCursor
	if err := json.Unmarshal(b, &c); err != nil ||
		c.Scope != scope || c.Filter != filterFingerprint ||
		c.UpdatedAt.IsZero() || c.System == "" || c.Type == "" || c.ID == "" {
		return ListCursor{}, fmt.Errorf("%w: invalid cursor", ErrInvalid)
	}
	c.UpdatedAt = c.UpdatedAt.UTC()
	if c.PublishedAt != nil {
		ts := c.PublishedAt.UTC()
		c.PublishedAt = &ts
	}
	return c, nil
}
