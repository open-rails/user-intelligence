// Package recommend defines User Intelligence's pluggable intelligence read
// contracts — popularity rankings, personalized recommendations, and search —
// plus a deterministic baseline implementation over catalog and behavior
// storage. It is pure Go with zero database driver dependencies.
package recommend

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
)

// Bounds and defaults enforced on intelligence queries.
const (
	DefaultRankingsWindow = 7 * 24 * time.Hour
	MaxRankingsWindow     = 90 * 24 * time.Hour
	DefaultRankingsLimit  = 50
	MaxRankingsLimit      = 500

	DefaultRecommendLimit = 24
	MaxRecommendLimit     = 200
	MaxExcludeIDs         = 500

	DefaultSearchLimit  = 24
	MaxSearchLimit      = 200
	MaxSearchQueryBytes = 512

	DefaultSimilarLimit  = 24
	MaxSimilarLimit      = 200
	MaxOffset            = catalog.MaxOffset
	MaxFacetsRequested   = catalog.MaxFacetsRequested
	MaxFacetCountBuckets = catalog.MaxFacetCountBuckets
	MaxRandomSeedBytes   = 128

	// Sort modes supported by SearchQuery.Sort (in addition to numeric:<key>:asc|desc).
	SortRelevance    = "relevance"
	SortNewest       = "newest"
	SortOldest       = "oldest"
	SortPopular      = "popular"
	SortPopularDay   = "popular_day"
	SortPopularWeek  = "popular_week"
	SortPopularMonth = "popular_month"
	SortPopularAll   = "popular_all"
	SortTitle        = "title"
	SortRandom       = "random"
)

var (
	// ErrInvalid indicates malformed query input or missing required configuration.
	ErrInvalid = errors.New("recommend: invalid input")
	// ErrNotFound indicates a referenced seed item does not exist in the catalog.
	ErrNotFound = errors.New("recommend: item not found")
)

// FacetCount is one facet value bucket returned in FacetCounts.
type FacetCount = catalog.FacetCount

// RankedItem is one scored catalog identifier returned to the host application
// server, which caches, applies paywall/geo/NSFW filters, and hydrates media URLs.
type RankedItem struct {
	System string         `json:"system"`
	Type   string         `json:"type"`
	ID     string         `json:"id"`
	Score  float64        `json:"score"`
	Reason string         `json:"reason,omitempty"`
	Card   map[string]any `json:"card,omitempty"`
}

// RankingsQuery requests popular/trending active catalog items within Window,
// an explicit UTC calendar range [From, To), or AllTime.
type RankingsQuery struct {
	UserID             string          `json:"user_id,omitempty"`
	AnonymousID        string          `json:"anonymous_id,omitempty"`
	System             string          `json:"system,omitempty"`
	Type               string          `json:"type,omitempty"`
	Window             time.Duration   `json:"window,omitempty"`
	AllTime            bool            `json:"all_time,omitempty"`
	From               *time.Time      `json:"from,omitempty"`
	To                 *time.Time      `json:"to,omitempty"`
	Tags               []string        `json:"tags,omitempty"`
	Creators           []string        `json:"creators,omitempty"`
	Language           string          `json:"language,omitempty"`
	AllowedAccessTiers []string        `json:"allowed_access_tiers,omitempty"`
	Country            string          `json:"country,omitempty"`
	ExcludeIDs         []string        `json:"exclude_ids,omitempty"`
	ExcludeSeen        bool            `json:"exclude_seen,omitempty"`
	ExcludeHidden      bool            `json:"exclude_hidden,omitempty"`
	Filter             *catalog.Filter `json:"filter,omitempty"`
	Limit              int             `json:"limit,omitempty"`
	Offset             int             `json:"offset,omitempty"`
	FacetsRequested    []string        `json:"facets_requested,omitempty"`
}

// RecommendQuery requests personalized active catalog items for UserID or
// AnonymousID, falling back cleanly to popularity on cold start.
type RecommendQuery struct {
	UserID             string          `json:"user_id,omitempty"`
	AnonymousID        string          `json:"anonymous_id,omitempty"`
	System             string          `json:"system,omitempty"`
	Type               string          `json:"type,omitempty"`
	ExcludeIDs         []string        `json:"exclude_ids,omitempty"`
	ExcludeSeen        bool            `json:"exclude_seen,omitempty"`
	ExcludeHidden      bool            `json:"exclude_hidden,omitempty"`
	Tags               []string        `json:"tags,omitempty"`
	Creators           []string        `json:"creators,omitempty"`
	Language           string          `json:"language,omitempty"`
	AllowedAccessTiers []string        `json:"allowed_access_tiers,omitempty"`
	Country            string          `json:"country,omitempty"`
	Filter             *catalog.Filter `json:"filter,omitempty"`
	Limit              int             `json:"limit,omitempty"`
	Offset             int             `json:"offset,omitempty"`
	FacetsRequested    []string        `json:"facets_requested,omitempty"`
}

// SearchQuery requests keyword/semantic search or empty-query filtered browse
// over active catalog items, optionally boosted by UserID or AnonymousID
// personal affinity.
type SearchQuery struct {
	Query              string          `json:"query,omitempty"`
	UserID             string          `json:"user_id,omitempty"`
	AnonymousID        string          `json:"anonymous_id,omitempty"`
	System             string          `json:"system,omitempty"`
	Type               string          `json:"type,omitempty"`
	Surface            string          `json:"surface,omitempty"`
	Sort               string          `json:"sort,omitempty"`
	RandomSeed         string          `json:"random_seed,omitempty"`
	Tags               []string        `json:"tags,omitempty"`
	Creators           []string        `json:"creators,omitempty"`
	Language           string          `json:"language,omitempty"`
	AllowedAccessTiers []string        `json:"allowed_access_tiers,omitempty"`
	Country            string          `json:"country,omitempty"`
	ExcludeIDs         []string        `json:"exclude_ids,omitempty"`
	ExcludeSeen        bool            `json:"exclude_seen,omitempty"`
	ExcludeHidden      bool            `json:"exclude_hidden,omitempty"`
	Filter             *catalog.Filter `json:"filter,omitempty"`
	Limit              int             `json:"limit,omitempty"`
	Offset             int             `json:"offset,omitempty"`
	FacetsRequested    []string        `json:"facets_requested,omitempty"`
}

// SimilarQuery requests active catalog items similar to the seed item
// identified by (System, Type, ID).
type SimilarQuery struct {
	System             string          `json:"system,omitempty"`
	Type               string          `json:"type,omitempty"`
	ID                 string          `json:"id"`
	UserID             string          `json:"user_id,omitempty"`
	AnonymousID        string          `json:"anonymous_id,omitempty"`
	Tags               []string        `json:"tags,omitempty"`
	Creators           []string        `json:"creators,omitempty"`
	Language           string          `json:"language,omitempty"`
	AllowedAccessTiers []string        `json:"allowed_access_tiers,omitempty"`
	Country            string          `json:"country,omitempty"`
	ExcludeIDs         []string        `json:"exclude_ids,omitempty"`
	ExcludeSeen        bool            `json:"exclude_seen,omitempty"`
	ExcludeHidden      bool            `json:"exclude_hidden,omitempty"`
	Filter             *catalog.Filter `json:"filter,omitempty"`
	Limit              int             `json:"limit,omitempty"`
	Offset             int             `json:"offset,omitempty"`
	FacetsRequested    []string        `json:"facets_requested,omitempty"`
}

// RankingsResult is the ranked response from Ranker.Rankings.
type RankingsResult struct {
	RequestID   string                  `json:"request_id,omitempty"`
	Items       []RankedItem            `json:"items"`
	Total       int                     `json:"total"`
	HasMore     bool                    `json:"has_more"`
	FacetCounts map[string][]FacetCount `json:"facet_counts,omitempty"`
	Model       string                  `json:"model"`
	GeneratedAt time.Time               `json:"generated_at"`
}

// RecommendResult is the personalized response from Recommender.Recommend.
type RecommendResult struct {
	RequestID   string                  `json:"request_id,omitempty"`
	Items       []RankedItem            `json:"items"`
	Total       int                     `json:"total"`
	HasMore     bool                    `json:"has_more"`
	FacetCounts map[string][]FacetCount `json:"facet_counts,omitempty"`
	Model       string                  `json:"model"`
	GeneratedAt time.Time               `json:"generated_at"`
}

// SearchResult is the search/browse response from Searcher.Search.
type SearchResult struct {
	RequestID   string                  `json:"request_id,omitempty"`
	Items       []RankedItem            `json:"items"`
	Total       int                     `json:"total"`
	HasMore     bool                    `json:"has_more"`
	FacetCounts map[string][]FacetCount `json:"facet_counts,omitempty"`
	Model       string                  `json:"model"`
	GeneratedAt time.Time               `json:"generated_at"`
}

// SimilarResult is the item-to-item similarity response from SimilarFinder.Similar.
type SimilarResult struct {
	RequestID   string                  `json:"request_id,omitempty"`
	Items       []RankedItem            `json:"items"`
	Total       int                     `json:"total"`
	HasMore     bool                    `json:"has_more"`
	FacetCounts map[string][]FacetCount `json:"facet_counts,omitempty"`
	Model       string                  `json:"model"`
	GeneratedAt time.Time               `json:"generated_at"`
}

// Ranker serves popularity rankings for a tenant scope.
type Ranker interface {
	Rankings(ctx context.Context, scope string, q RankingsQuery) (RankingsResult, error)
}

// Recommender serves personalized item recommendations for a tenant scope.
type Recommender interface {
	Recommend(ctx context.Context, scope string, q RecommendQuery) (RecommendResult, error)
}

// Searcher serves catalog search (keyword baseline or semantic/embedding hybrid)
// and empty-query browse for a tenant scope.
type Searcher interface {
	Search(ctx context.Context, scope string, q SearchQuery) (SearchResult, error)
}

// SimilarFinder serves item-to-item similarity recommendations for a tenant scope.
type SimilarFinder interface {
	Similar(ctx context.Context, scope string, q SimilarQuery) (SimilarResult, error)
}

// Engine combines Ranker, Recommender, Searcher, and SimilarFinder behind one
// pluggable contract so hosted GPU/neural/embedding services can swap in
// proprietary models behind the exact same Go and HTTP API.
type Engine interface {
	Ranker
	Recommender
	Searcher
	SimilarFinder
}

type facetFilters struct {
	system             string
	itemType           string
	language           string
	tags               []string
	creators           []string
	allowedAccessTiers []string
	country            string
	excludeIDs         []string
	filter             *catalog.Filter
}

func normalizeLowerList(field string, values []string, maxCount, maxBytes int) ([]string, error) {
	if len(values) == 0 {
		return nil, nil
	}
	if len(values) > maxCount {
		return nil, fmt.Errorf("%w: %s exceeds %d entries", ErrInvalid, field, maxCount)
	}
	seen := make(map[string]struct{}, len(values))
	var out []string
	for _, raw := range values {
		v := strings.ToLower(strings.TrimSpace(raw))
		if v == "" {
			continue
		}
		if len(v) > maxBytes || !utf8.ValidString(v) || strings.ContainsRune(v, 0) {
			return nil, fmt.Errorf("%w: invalid %s entry %q", ErrInvalid, field, raw)
		}
		if _, dup := seen[v]; dup {
			continue
		}
		seen[v] = struct{}{}
		out = append(out, v)
	}
	return out, nil
}

func normalizeExcludeIDs(ids []string) ([]string, error) {
	if len(ids) == 0 {
		return nil, nil
	}
	if len(ids) > MaxExcludeIDs {
		return nil, fmt.Errorf("%w: exclude_ids exceeds %d entries", ErrInvalid, MaxExcludeIDs)
	}
	clean := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if len(id) > catalog.MaxIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
			return nil, fmt.Errorf("%w: invalid exclude_id", ErrInvalid)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		clean = append(clean, id)
	}
	if len(clean) == 0 {
		return nil, nil
	}
	return clean, nil
}

func normalizeFacets(in facetFilters) (facetFilters, error) {
	var out facetFilters
	out.system = strings.TrimSpace(in.system)
	if out.system != "" && !catalog.ValidKey(out.system) {
		return facetFilters{}, fmt.Errorf("%w: invalid system %q", ErrInvalid, out.system)
	}
	out.itemType = strings.TrimSpace(in.itemType)
	if out.itemType != "" && !catalog.ValidKey(out.itemType) {
		return facetFilters{}, fmt.Errorf("%w: invalid type %q", ErrInvalid, out.itemType)
	}
	out.language = strings.ToLower(strings.TrimSpace(in.language))
	if len(out.language) > catalog.MaxLanguageBytes || !utf8.ValidString(out.language) || strings.ContainsRune(out.language, 0) {
		return facetFilters{}, fmt.Errorf("%w: invalid language", ErrInvalid)
	}
	var err error
	if out.tags, err = normalizeLowerList("tags", in.tags, catalog.MaxTags, catalog.MaxTagBytes); err != nil {
		return facetFilters{}, err
	}
	if out.creators, err = normalizeLowerList("creators", in.creators, catalog.MaxCreators, catalog.MaxCreatorBytes); err != nil {
		return facetFilters{}, err
	}
	if out.allowedAccessTiers, err = normalizeLowerList("allowed_access_tiers", in.allowedAccessTiers, catalog.MaxAccessTiers, catalog.MaxAccessTierBytes); err != nil {
		return facetFilters{}, err
	}
	if out.country, err = catalog.NormalizeCountry(in.country); err != nil {
		return facetFilters{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if out.excludeIDs, err = normalizeExcludeIDs(in.excludeIDs); err != nil {
		return facetFilters{}, err
	}
	if in.filter != nil {
		norm, ferr := in.filter.Normalize()
		if ferr != nil {
			return facetFilters{}, fmt.Errorf("%w: %v", ErrInvalid, ferr)
		}
		out.filter = norm
	}
	return out, nil
}

func validateActor(userID, anonymousID string) (string, string, error) {
	if u := strings.TrimSpace(userID); u != "" {
		uid, err := behavior.ValidateUserID(u)
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		userID = uid
	} else {
		userID = ""
	}
	if tok := strings.TrimSpace(anonymousID); tok != "" {
		vt, err := behavior.ValidateVisitorToken(tok)
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		anonymousID = vt
	} else {
		anonymousID = ""
	}
	return userID, anonymousID, nil
}

// ParseNumericSort parses a generic "numeric:<key>:<asc|desc>" sort string.
func ParseNumericSort(sortMode string) (key string, desc bool, ok bool) {
	if !strings.HasPrefix(sortMode, "numeric:") {
		return "", false, false
	}
	parts := strings.Split(sortMode, ":")
	if len(parts) != 3 || !catalog.ValidKey(parts[1]) {
		return "", false, false
	}
	switch parts[2] {
	case "desc":
		return parts[1], true, true
	case "asc":
		return parts[1], false, true
	default:
		return "", false, false
	}
}

func validateOffsetAndFacets(offset int, facets []string) (int, []string, error) {
	if offset < 0 || offset > MaxOffset {
		return 0, nil, fmt.Errorf("%w: offset must be 0-%d", ErrInvalid, MaxOffset)
	}
	normFacets, err := catalog.ValidateFacetsRequested(facets)
	if err != nil {
		return 0, nil, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	return offset, normFacets, nil
}

// ValidateRankingsQuery validates and applies defaults/caps to a RankingsQuery.
func ValidateRankingsQuery(q RankingsQuery) (RankingsQuery, error) {
	f, err := normalizeFacets(facetFilters{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         q.ExcludeIDs,
		filter:             q.Filter,
	})
	if err != nil {
		return RankingsQuery{}, err
	}
	q.System, q.Type, q.Language, q.Tags, q.Creators, q.AllowedAccessTiers, q.Country, q.ExcludeIDs, q.Filter =
		f.system, f.itemType, f.language, f.tags, f.creators, f.allowedAccessTiers, f.country, f.excludeIDs, f.filter
	q.UserID, q.AnonymousID, err = validateActor(q.UserID, q.AnonymousID)
	if err != nil {
		return RankingsQuery{}, err
	}
	if q.Window < 0 {
		return RankingsQuery{}, fmt.Errorf("%w: window must be >= 0", ErrInvalid)
	}
	hasRange := q.From != nil || q.To != nil
	if q.AllTime && q.Window > 0 {
		return RankingsQuery{}, fmt.Errorf("%w: all_time and window are mutually exclusive", ErrInvalid)
	}
	if q.AllTime && hasRange {
		return RankingsQuery{}, fmt.Errorf("%w: all_time and from/to are mutually exclusive", ErrInvalid)
	}
	if q.Window > 0 && hasRange {
		return RankingsQuery{}, fmt.Errorf("%w: window and from/to are mutually exclusive", ErrInvalid)
	}
	if q.To != nil && q.From == nil {
		return RankingsQuery{}, fmt.Errorf("%w: to requires from", ErrInvalid)
	}
	if q.From != nil {
		if q.From.IsZero() {
			return RankingsQuery{}, fmt.Errorf("%w: from must be non-zero when set", ErrInvalid)
		}
		ts := q.From.UTC()
		q.From = &ts
	}
	if q.To != nil {
		if q.To.IsZero() {
			return RankingsQuery{}, fmt.Errorf("%w: to must be non-zero when set", ErrInvalid)
		}
		ts := q.To.UTC()
		q.To = &ts
		if !q.From.Before(*q.To) {
			return RankingsQuery{}, fmt.Errorf("%w: from must be before to", ErrInvalid)
		}
	}
	if !q.AllTime && !hasRange {
		if q.Window == 0 {
			q.Window = DefaultRankingsWindow
		} else if q.Window > MaxRankingsWindow {
			q.Window = MaxRankingsWindow
		}
	}
	if q.Limit < 0 || q.Limit > MaxRankingsLimit {
		return RankingsQuery{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxRankingsLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultRankingsLimit
	}
	if q.Offset, q.FacetsRequested, err = validateOffsetAndFacets(q.Offset, q.FacetsRequested); err != nil {
		return RankingsQuery{}, err
	}
	return q, nil
}

// ValidateRecommendQuery validates and applies defaults to a RecommendQuery.
func ValidateRecommendQuery(q RecommendQuery) (RecommendQuery, error) {
	f, err := normalizeFacets(facetFilters{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         q.ExcludeIDs,
		filter:             q.Filter,
	})
	if err != nil {
		return RecommendQuery{}, err
	}
	q.System, q.Type, q.Language, q.Tags, q.Creators, q.AllowedAccessTiers, q.Country, q.ExcludeIDs, q.Filter =
		f.system, f.itemType, f.language, f.tags, f.creators, f.allowedAccessTiers, f.country, f.excludeIDs, f.filter
	q.UserID, q.AnonymousID, err = validateActor(q.UserID, q.AnonymousID)
	if err != nil {
		return RecommendQuery{}, err
	}
	if q.Limit < 0 || q.Limit > MaxRecommendLimit {
		return RecommendQuery{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxRecommendLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultRecommendLimit
	}
	if q.Offset, q.FacetsRequested, err = validateOffsetAndFacets(q.Offset, q.FacetsRequested); err != nil {
		return RecommendQuery{}, err
	}
	return q, nil
}

// ValidateSearchQuery validates and applies defaults to a SearchQuery.
// An empty Query enters filtered browse mode (defaulting sort to "newest").
func ValidateSearchQuery(q SearchQuery) (SearchQuery, error) {
	q.Query = strings.TrimSpace(q.Query)
	if len(q.Query) > MaxSearchQueryBytes || !utf8.ValidString(q.Query) || strings.ContainsRune(q.Query, 0) {
		return SearchQuery{}, fmt.Errorf("%w: query must be <= %d valid UTF-8 bytes without NUL", ErrInvalid, MaxSearchQueryBytes)
	}
	q.Sort = strings.TrimSpace(q.Sort)
	if q.Sort == "" {
		if q.Query == "" {
			q.Sort = SortNewest
		} else {
			q.Sort = SortRelevance
		}
	} else {
		switch q.Sort {
		case SortRelevance, SortNewest, SortOldest, SortPopular, SortPopularDay, SortPopularWeek, SortPopularMonth, SortPopularAll, SortTitle, SortRandom:
		default:
			if _, _, ok := ParseNumericSort(q.Sort); !ok {
				return SearchQuery{}, fmt.Errorf("%w: unsupported sort %q", ErrInvalid, q.Sort)
			}
		}
		if q.Query == "" && q.Sort == SortRelevance {
			q.Sort = SortNewest
		}
	}
	q.RandomSeed = strings.TrimSpace(q.RandomSeed)
	if len(q.RandomSeed) > MaxRandomSeedBytes || !utf8.ValidString(q.RandomSeed) || strings.ContainsRune(q.RandomSeed, 0) {
		return SearchQuery{}, fmt.Errorf("%w: random_seed must be <= %d valid UTF-8 bytes without NUL", ErrInvalid, MaxRandomSeedBytes)
	}

	f, err := normalizeFacets(facetFilters{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         q.ExcludeIDs,
		filter:             q.Filter,
	})
	if err != nil {
		return SearchQuery{}, err
	}
	q.System, q.Type, q.Language, q.Tags, q.Creators, q.AllowedAccessTiers, q.Country, q.ExcludeIDs, q.Filter =
		f.system, f.itemType, f.language, f.tags, f.creators, f.allowedAccessTiers, f.country, f.excludeIDs, f.filter
	if q.Surface, err = behavior.ValidateSurface(q.Surface); err != nil {
		return SearchQuery{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	q.UserID, q.AnonymousID, err = validateActor(q.UserID, q.AnonymousID)
	if err != nil {
		return SearchQuery{}, err
	}
	if q.Limit < 0 || q.Limit > MaxSearchLimit {
		return SearchQuery{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxSearchLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultSearchLimit
	}
	if q.Offset, q.FacetsRequested, err = validateOffsetAndFacets(q.Offset, q.FacetsRequested); err != nil {
		return SearchQuery{}, err
	}
	return q, nil
}

// ValidateSimilarQuery validates and applies defaults to a SimilarQuery.
func ValidateSimilarQuery(q SimilarQuery) (SimilarQuery, error) {
	q.ID = strings.TrimSpace(q.ID)
	if q.ID == "" || len(q.ID) > catalog.MaxIDBytes || !utf8.ValidString(q.ID) || strings.ContainsRune(q.ID, 0) {
		return SimilarQuery{}, fmt.Errorf("%w: id must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, catalog.MaxIDBytes)
	}
	f, err := normalizeFacets(facetFilters{
		system:             q.System,
		itemType:           q.Type,
		language:           q.Language,
		tags:               q.Tags,
		creators:           q.Creators,
		allowedAccessTiers: q.AllowedAccessTiers,
		country:            q.Country,
		excludeIDs:         q.ExcludeIDs,
		filter:             q.Filter,
	})
	if err != nil {
		return SimilarQuery{}, err
	}
	q.System, q.Type, q.Language, q.Tags, q.Creators, q.AllowedAccessTiers, q.Country, q.ExcludeIDs, q.Filter =
		f.system, f.itemType, f.language, f.tags, f.creators, f.allowedAccessTiers, f.country, f.excludeIDs, f.filter
	q.UserID, q.AnonymousID, err = validateActor(q.UserID, q.AnonymousID)
	if err != nil {
		return SimilarQuery{}, err
	}
	if q.Limit < 0 || q.Limit > MaxSimilarLimit {
		return SimilarQuery{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxSimilarLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultSimilarLimit
	}
	if q.Offset, q.FacetsRequested, err = validateOffsetAndFacets(q.Offset, q.FacetsRequested); err != nil {
		return SimilarQuery{}, err
	}
	return q, nil
}
