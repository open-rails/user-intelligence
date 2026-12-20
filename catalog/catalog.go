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
	"math"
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
	MaxScopeBytes              = 512
	MaxIDBytes                 = 512
	MaxTitleBytes              = 512
	MaxDescriptionBytes        = 8192
	MaxAliasBytes              = 512
	MaxAliases                 = 64
	MaxTagBytes                = 128
	MaxTags                    = 128
	MaxCreatorBytes            = 128
	MaxCreators                = 64
	MaxLanguageBytes           = 16
	MaxAccessTierBytes         = 64
	MaxAccessTiers             = 32
	MaxBlockedCountries        = 64
	MaxFacetKeys               = 64
	MaxFacetValuesPerKey       = 64
	MaxFacetValueBytes         = 128
	MaxFacetsBytes             = 8192
	MaxNumericFacetKeys        = 32
	MaxNumericFacetsBytes      = 2048
	MaxCardBytes               = 8192
	MaxCardDepth               = 6
	MaxMetadataBytes           = 8192
	MaxBatchSize               = 500
	DefaultListLimit           = 100
	MaxListLimit               = 1000
	MaxListByIDs               = 1000
	DefaultListCatalogIDsLimit = 500
	MaxListCatalogIDsLimit     = 2000
	MaxOffset                  = 10_000
	MaxFacetsRequested         = 16
	MaxFacetCountBuckets       = 50
	MaxBrowseExcludeIDs        = 10_500

	// Pre-DB bounds enforced on lexical/fuzzy search queries.
	MaxSearchQueryBytes = 1024
	MaxSearchQueryRunes = 256
	MaxSearchTokens     = 16
	MaxSearchTokenRunes = 128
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
	Scope            string              `json:"scope,omitempty"`
	System           string              `json:"system"`
	Type             string              `json:"type"`
	ID               string              `json:"id"`
	Title            string              `json:"title"`
	Description      string              `json:"description,omitempty"`
	Aliases          []string            `json:"aliases,omitempty"`
	Tags             []string            `json:"tags,omitempty"`
	Creators         []string            `json:"creators,omitempty"`
	Language         string              `json:"language,omitempty"`
	AccessTiers      []string            `json:"access_tiers,omitempty"`
	BlockedCountries []string            `json:"blocked_countries,omitempty"`
	Facets           map[string][]string `json:"facets,omitempty"`
	NumericFacets    map[string]float64  `json:"numeric_facets,omitempty"`
	Card             map[string]any      `json:"card,omitempty"`
	PublishedAt      *time.Time          `json:"published_at,omitempty"`
	Active           bool                `json:"active"`
	Metadata         map[string]any      `json:"metadata,omitempty"`
	UpdatedAt        time.Time           `json:"updated_at,omitempty"`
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
	Filter             *Filter  `json:"filter,omitempty"`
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
// All Store implementations support bounded ID hydration (IDLookupStore) and
// indexed browse/count/facets (DiscoveryStore); *catalog/postgres.Store and
// *catalog.MemoryStore both implement Store directly.
type Store interface {
	Upsert(ctx context.Context, scope string, items ...Item) error
	Delete(ctx context.Context, scope string, refs ...DeleteRef) error
	Get(ctx context.Context, scope, system, itemType, id string) (Item, error)
	List(ctx context.Context, scope string, filter ListFilter) (ItemPage, error)
	IDLookupStore
	DiscoveryStore
}

// LifecycleStore is an optional extension of Store supporting non-destructive
// activation toggles (e.g. unpublishing items without deleting historical rows).
// *catalog/postgres.Store implements LifecycleStore directly.
type LifecycleStore interface {
	SetActive(ctx context.Context, scope string, active bool, refs ...DeleteRef) error
}

// LexicalSearchQuery configures a store-native lexical and fuzzy search over
// active catalog items.
type LexicalSearchQuery struct {
	Query              string   `json:"query"`
	System             string   `json:"system,omitempty"`
	Type               string   `json:"type,omitempty"`
	Tags               []string `json:"tags,omitempty"`
	Creators           []string `json:"creators,omitempty"`
	Language           string   `json:"language,omitempty"`
	PreferredLanguage  string   `json:"preferred_language,omitempty"`
	AllowedAccessTiers []string `json:"allowed_access_tiers,omitempty"`
	Country            string   `json:"country,omitempty"`
	ExcludeIDs         []string `json:"exclude_ids,omitempty"`
	Filter             *Filter  `json:"filter,omitempty"`
	Sort               string   `json:"sort,omitempty"`
	RandomSeed         string   `json:"random_seed,omitempty"`
	Limit              int      `json:"limit,omitempty"`
	Offset             int      `json:"offset,omitempty"`
	FacetsRequested    []string `json:"facets_requested,omitempty"`
	NoCount            bool     `json:"no_count,omitempty"`
}

// LexicalSearchHit is one candidate returned by LexicalSearcher.SearchLexical
// or LexicalPageSearcher.SearchLexicalPage.
type LexicalSearchHit struct {
	Item   Item    `json:"item"`
	Score  float64 `json:"score"`
	Reason string  `json:"reason,omitempty"`
}

// LexicalSearchResult is the paginated response returned by
// LexicalPageSearcher.SearchLexicalPage.
type LexicalSearchResult struct {
	Hits        []LexicalSearchHit      `json:"hits"`
	Total       int                     `json:"total"`
	HasMore     bool                    `json:"has_more"`
	FacetCounts map[string][]FacetCount `json:"facet_counts,omitempty"`
}

// LexicalSearcher is an optional extension of Store implemented by backends
// with native indexed multi-language lexical and fuzzy search (such as
// *catalog/postgres.Store).
type LexicalSearcher interface {
	SearchLexical(ctx context.Context, scope string, q LexicalSearchQuery) ([]LexicalSearchHit, error)
}

// LexicalPageSearcher is an optional extension of LexicalSearcher implemented
// by backends (such as *catalog/postgres.Store) that compute exact total match
// counts, SQL-pushed sorting/offset pagination past MaxListLimit, and SQL facet
// aggregation over the full lexical match set.
type LexicalPageSearcher interface {
	SearchLexicalPage(ctx context.Context, scope string, q LexicalSearchQuery) (LexicalSearchResult, error)
}

// ListCatalogIDsQuery configures keyset-paginated listing of catalog item IDs
// ordered deterministically by id ASC for stale-item reconciliation.
type ListCatalogIDsQuery struct {
	Scope              string `json:"scope,omitempty"`
	System             string `json:"system,omitempty"`
	ItemType           string `json:"item_type,omitempty"`
	AfterID            string `json:"after_id,omitempty"`
	Limit              int    `json:"limit,omitempty"`
	IncludeUnpublished bool   `json:"include_unpublished,omitempty"`
}

// ListCatalogIDsResult is one keyset-paginated page of catalog item IDs.
// IDs is always non-nil; HasMore is true iff NextAfterID is non-empty.
type ListCatalogIDsResult struct {
	IDs         []string `json:"ids"`
	NextAfterID string   `json:"next_after_id"`
	HasMore     bool     `json:"has_more"`
}

// IDListStore is an optional extension of Store supporting bounded keyset
// pagination over catalog item IDs for stale-item reconciliation.
// *catalog/postgres.Store and *catalog.MemoryStore both implement IDListStore.
type IDListStore interface {
	ListCatalogIDs(ctx context.Context, q ListCatalogIDsQuery) (ListCatalogIDsResult, error)
}

// FacetCount is one facet value count bucket returned when facets_requested is
// specified on discovery queries.
type FacetCount struct {
	Value string `json:"value"`
	Count int    `json:"count"`
}

// IDLookupStore is an optional extension of Store supporting bounded batch
// hydration by item ID and distinct kind discovery without full-catalog scans.
// *catalog/postgres.Store implements IDLookupStore directly.
type IDLookupStore interface {
	ListByIDs(ctx context.Context, scope string, ids []string, filter ListFilter) ([]Item, error)
	ListKinds(ctx context.Context, scope, system string) ([]string, error)
}

// BrowseQuery configures a store-native catalog browse with exact total count,
// optional facet value counts, offset pagination, and explicit sort order.
type BrowseQuery struct {
	System             string
	Type               string
	Tags               []string
	Creators           []string
	Language           string
	AllowedAccessTiers []string
	Country            string
	ExcludeIDs         []string
	Filter             *Filter
	Sort               string // "newest" (default), "oldest", "title", "random", "numeric:<key>:desc|asc"
	RandomSeed         string
	Limit              int
	Offset             int
	FacetsRequested    []string
	// NoCount skips the exact filtered COUNT(*) scan when callers only need the
	// requested page and HasMore (fetched via LIMIT+1). When NoCount is true and
	// FacetsRequested is empty, Total is left 0.
	NoCount bool
}

// BrowseResult is the response from DiscoveryStore.Browse.
type BrowseResult struct {
	Items       []Item
	Total       int
	HasMore     bool
	FacetCounts map[string][]FacetCount
}

// DiscoveryStore defines SQL-native browse, exact filtered counts, and
// facet count aggregation without scanning the catalog into Go RAM.
type DiscoveryStore interface {
	Browse(ctx context.Context, scope string, q BrowseQuery) (BrowseResult, error)
	CountAndFacets(ctx context.Context, scope string, q BrowseQuery) (total int, facetCounts map[string][]FacetCount, err error)
}

// CandidateBranch describes one bounded candidate query branch in a
// multi-branch CandidateGatherer.GatherCandidates call.
type CandidateBranch struct {
	IDs         []string // optional: match id = ANY(IDs)
	Creators    []string // optional: match creators && Creators (ANDed with base Creators if set)
	ExtraFilter *Filter  // optional: additional AST predicate ANDed with base Filter
	ExcludeIDs  []string // optional: extra IDs to exclude in this branch
	Limit       int      // optional: max rows from this branch (0 = no LIMIT when IDs is set)
}

// CandidateQuery configures a single-round-trip UNION ALL candidate gather
// across multiple indexed branches (co-engaged/popular IDs, creators, tags,
// selective facets, newest backfill).
type CandidateQuery struct {
	System             string
	Type               string
	Tags               []string
	Creators           []string
	Language           string
	AllowedAccessTiers []string
	Country            string
	ExcludeIDs         []string
	Filter             *Filter
	Branches           []CandidateBranch
}

// CandidateGatherer is an optional extension of Store (implemented by
// *catalog/postgres.Store) that executes multiple bounded candidate branches in
// a single SQL UNION ALL round-trip with server-side deduplication.
type CandidateGatherer interface {
	GatherCandidates(ctx context.Context, scope string, q CandidateQuery) ([]Item, error)
}

// ValidateFacetsRequested validates and deduplicates a facets_requested list
// against MaxFacetsRequested and ValidKey.
func ValidateFacetsRequested(keys []string) ([]string, error) {
	if len(keys) == 0 {
		return nil, nil
	}
	if len(keys) > MaxFacetsRequested {
		return nil, fmt.Errorf("%w: facets_requested exceeds %d entries", ErrInvalid, MaxFacetsRequested)
	}
	out := make([]string, 0, len(keys))
	seen := make(map[string]struct{}, len(keys))
	for _, raw := range keys {
		k := strings.TrimSpace(raw)
		if k == "" {
			continue
		}
		if !ValidKey(k) {
			return nil, fmt.Errorf("%w: invalid facets_requested key %q", ErrInvalid, raw)
		}
		if _, dup := seen[k]; dup {
			continue
		}
		seen[k] = struct{}{}
		out = append(out, k)
	}
	if len(out) == 0 {
		return nil, nil
	}
	return out, nil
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
	case []string:
		return append([]string(nil), x...)
	case []map[string]any:
		out := make([]map[string]any, len(x))
		for i, elem := range x {
			out[i] = cloneMap(elem)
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

func normalizeAliases(values []string) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) > MaxAliases {
		return nil, fmt.Errorf("%w: aliases exceeds %d entries", ErrInvalid, MaxAliases)
	}
	out := make([]string, 0, len(values))
	seen := make(map[string]struct{}, len(values))
	for _, raw := range values {
		v := strings.TrimSpace(raw)
		if v == "" {
			continue
		}
		if len(v) > MaxAliasBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("%w: aliases entry must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, MaxAliasBytes)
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

// ValidateFacets validates and canonicalizes generic flat string-array facets.
func ValidateFacets(facets map[string][]string) (map[string][]string, error) {
	if len(facets) == 0 {
		return nil, nil
	}
	if len(facets) > MaxFacetKeys {
		return nil, fmt.Errorf("%w: facets exceeds %d keys", ErrInvalid, MaxFacetKeys)
	}
	out := make(map[string][]string, len(facets))
	for rawKey, rawVals := range facets {
		k := strings.TrimSpace(rawKey)
		if !ValidKey(k) {
			return nil, fmt.Errorf("%w: invalid facet key %q", ErrInvalid, rawKey)
		}
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("%w: duplicate facet key %q", ErrInvalid, k)
		}
		vals, err := normalizeStringList("facets."+k, rawVals, MaxFacetValuesPerKey, MaxFacetValueBytes)
		if err != nil {
			return nil, err
		}
		if len(vals) == 0 {
			continue
		}
		out[k] = vals
	}
	if len(out) == 0 {
		return nil, nil
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("%w: facets must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxFacetsBytes {
		return nil, fmt.Errorf("%w: facets exceeds %d bytes", ErrInvalid, MaxFacetsBytes)
	}
	return out, nil
}

// ValidateNumericFacets validates and canonicalizes numeric facets, rejecting
// NaN and Inf values.
func ValidateNumericFacets(nf map[string]float64) (map[string]float64, error) {
	if len(nf) == 0 {
		return nil, nil
	}
	if len(nf) > MaxNumericFacetKeys {
		return nil, fmt.Errorf("%w: numeric_facets exceeds %d keys", ErrInvalid, MaxNumericFacetKeys)
	}
	out := make(map[string]float64, len(nf))
	for rawKey, v := range nf {
		k := strings.TrimSpace(rawKey)
		if !ValidKey(k) {
			return nil, fmt.Errorf("%w: invalid numeric_facets key %q", ErrInvalid, rawKey)
		}
		if _, dup := out[k]; dup {
			return nil, fmt.Errorf("%w: duplicate numeric_facets key %q", ErrInvalid, k)
		}
		if math.IsNaN(v) || math.IsInf(v, 0) {
			return nil, fmt.Errorf("%w: numeric_facets.%s must be finite", ErrInvalid, k)
		}
		if v == 0 {
			v = 0
		}
		out[k] = v
	}
	raw, err := json.Marshal(out)
	if err != nil {
		return nil, fmt.Errorf("%w: numeric_facets must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxNumericFacetsBytes {
		return nil, fmt.Errorf("%w: numeric_facets exceeds %d bytes", ErrInvalid, MaxNumericFacetsBytes)
	}
	return out, nil
}

func checkCardMap(m map[string]any, depth int) error {
	if depth > MaxCardDepth {
		return fmt.Errorf("%w: card nesting depth exceeds %d", ErrInvalid, MaxCardDepth)
	}
	for k, v := range m {
		if k == "" || !utf8.ValidString(k) || strings.ContainsRune(k, 0) {
			return fmt.Errorf("%w: card key must be nonempty valid UTF-8 without NUL", ErrInvalid)
		}
		if err := checkCardValue(v, depth+1); err != nil {
			return err
		}
	}
	return nil
}

func checkCardValue(v any, depth int) error {
	switch x := v.(type) {
	case string:
		if !utf8.ValidString(x) || strings.ContainsRune(x, 0) {
			return fmt.Errorf("%w: card string contains invalid UTF-8 or NUL", ErrInvalid)
		}
	case float64:
		if math.IsNaN(x) || math.IsInf(x, 0) {
			return fmt.Errorf("%w: card number must be finite", ErrInvalid)
		}
	case float32:
		if math.IsNaN(float64(x)) || math.IsInf(float64(x), 0) {
			return fmt.Errorf("%w: card number must be finite", ErrInvalid)
		}
	case map[string]any:
		return checkCardMap(x, depth)
	case []any:
		if depth > MaxCardDepth {
			return fmt.Errorf("%w: card nesting depth exceeds %d", ErrInvalid, MaxCardDepth)
		}
		for _, elem := range x {
			if err := checkCardValue(elem, depth+1); err != nil {
				return err
			}
		}
	case []string:
		if depth > MaxCardDepth {
			return fmt.Errorf("%w: card nesting depth exceeds %d", ErrInvalid, MaxCardDepth)
		}
		for _, elem := range x {
			if !utf8.ValidString(elem) || strings.ContainsRune(elem, 0) {
				return fmt.Errorf("%w: card string contains invalid UTF-8 or NUL", ErrInvalid)
			}
		}
	case []map[string]any:
		if depth > MaxCardDepth {
			return fmt.Errorf("%w: card nesting depth exceeds %d", ErrInvalid, MaxCardDepth)
		}
		for _, elem := range x {
			if err := checkCardMap(elem, depth+1); err != nil {
				return err
			}
		}
	}
	return nil
}

// ValidateCard validates UTF-8, absence of NUL bytes, finite numbers,
// MaxCardDepth, JSON-encodability, and MaxCardBytes, returning a deep copy.
func ValidateCard(card map[string]any) (map[string]any, error) {
	if len(card) == 0 {
		return nil, nil
	}
	if err := checkCardMap(card, 1); err != nil {
		return nil, err
	}
	raw, err := json.Marshal(card)
	if err != nil {
		return nil, fmt.Errorf("%w: card must be JSON-encodable: %w", ErrInvalid, err)
	}
	if len(raw) > MaxCardBytes {
		return nil, fmt.Errorf("%w: card exceeds %d bytes", ErrInvalid, MaxCardBytes)
	}
	if strings.ContainsRune(string(raw), 0) {
		return nil, fmt.Errorf("%w: card must not contain NUL", ErrInvalid)
	}
	return CloneMap(card), nil
}

// CloneMap returns a deep copy of a JSON-compatible map[string]any.
func CloneMap(m map[string]any) map[string]any {
	return cloneMap(m)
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
	if item.Aliases, err = normalizeAliases(item.Aliases); err != nil {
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
	if item.Facets, err = ValidateFacets(item.Facets); err != nil {
		return Item{}, err
	}
	if item.NumericFacets, err = ValidateNumericFacets(item.NumericFacets); err != nil {
		return Item{}, err
	}
	if item.Card, err = ValidateCard(item.Card); err != nil {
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
	if f.Filter != nil {
		norm, ferr := f.Filter.Normalize()
		if ferr != nil {
			return ListFilter{}, ferr
		}
		f.Filter = norm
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

// ValidateListCatalogIDsQuery validates and normalizes a ListCatalogIDsQuery,
// applying DefaultListCatalogIDsLimit when Limit == 0 and enforcing
// Limit <= MaxListCatalogIDsLimit.
func ValidateListCatalogIDsQuery(q ListCatalogIDsQuery) (ListCatalogIDsQuery, error) {
	scope, err := ValidateScope(q.Scope)
	if err != nil {
		return ListCatalogIDsQuery{}, err
	}
	q.Scope = scope

	q.System = strings.TrimSpace(q.System)
	if q.System != "" && !ValidKey(q.System) {
		return ListCatalogIDsQuery{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, q.System)
	}
	q.ItemType = strings.TrimSpace(q.ItemType)
	if q.ItemType != "" && !ValidKey(q.ItemType) {
		return ListCatalogIDsQuery{}, fmt.Errorf("%w: invalid item_type %q", ErrInvalid, q.ItemType)
	}
	q.AfterID, err = validateText("after_id", q.AfterID, false, MaxIDBytes)
	if err != nil {
		return ListCatalogIDsQuery{}, err
	}
	if q.Limit < 0 || q.Limit > MaxListCatalogIDsLimit {
		return ListCatalogIDsQuery{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxListCatalogIDsLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultListCatalogIDsLimit
	}
	return q, nil
}

// ListFilterFingerprint computes a deterministic SHA-256 fingerprint for a
// normalized ListFilter so cursors cannot cross filter shapes.
func ListFilterFingerprint(f ListFilter) string {
	b, _ := json.Marshal([]any{f.System, f.Type, f.Tags, f.Creators, f.Language, f.AllowedAccessTiers, f.Country, f.ActiveOnly, f.Filter})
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
