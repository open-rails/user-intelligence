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
)

// ErrInvalid indicates malformed query input or missing required configuration.
var ErrInvalid = errors.New("recommend: invalid input")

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

// RankingsQuery requests popular/trending active catalog items within Window.
type RankingsQuery struct {
	UserID             string          `json:"user_id,omitempty"`
	AnonymousID        string          `json:"anonymous_id,omitempty"`
	System             string          `json:"system,omitempty"`
	Type               string          `json:"type,omitempty"`
	Window             time.Duration   `json:"window,omitempty"`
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
}

// SearchQuery requests keyword/semantic search over active catalog items,
// optionally boosted by UserID or AnonymousID personal affinity.
type SearchQuery struct {
	Query              string          `json:"query"`
	UserID             string          `json:"user_id,omitempty"`
	AnonymousID        string          `json:"anonymous_id,omitempty"`
	System             string          `json:"system,omitempty"`
	Type               string          `json:"type,omitempty"`
	Surface            string          `json:"surface,omitempty"`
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
}

// RankingsResult is the ranked response from Ranker.Rankings.
type RankingsResult struct {
	RequestID   string       `json:"request_id,omitempty"`
	Items       []RankedItem `json:"items"`
	Model       string       `json:"model"`
	GeneratedAt time.Time    `json:"generated_at"`
}

// RecommendResult is the personalized response from Recommender.Recommend.
type RecommendResult struct {
	RequestID   string       `json:"request_id,omitempty"`
	Items       []RankedItem `json:"items"`
	Model       string       `json:"model"`
	GeneratedAt time.Time    `json:"generated_at"`
}

// SearchResult is the search response from Searcher.Search.
type SearchResult struct {
	RequestID   string       `json:"request_id,omitempty"`
	Items       []RankedItem `json:"items"`
	Model       string       `json:"model"`
	GeneratedAt time.Time    `json:"generated_at"`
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
// for a tenant scope.
type Searcher interface {
	Search(ctx context.Context, scope string, q SearchQuery) (SearchResult, error)
}

// Engine combines Ranker, Recommender, and Searcher behind one pluggable contract
// so hosted GPU/neural/embedding services can swap in proprietary models behind
// the exact same Go and HTTP API.
type Engine interface {
	Ranker
	Recommender
	Searcher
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
	if q.Window == 0 {
		q.Window = DefaultRankingsWindow
	} else if q.Window > MaxRankingsWindow {
		q.Window = MaxRankingsWindow
	}
	if q.Limit < 0 || q.Limit > MaxRankingsLimit {
		return RankingsQuery{}, fmt.Errorf("%w: limit must be 0-%d", ErrInvalid, MaxRankingsLimit)
	}
	if q.Limit == 0 {
		q.Limit = DefaultRankingsLimit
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
	return q, nil
}

// ValidateSearchQuery validates and applies defaults to a SearchQuery.
func ValidateSearchQuery(q SearchQuery) (SearchQuery, error) {
	q.Query = strings.TrimSpace(q.Query)
	if q.Query == "" || len(q.Query) > MaxSearchQueryBytes || !utf8.ValidString(q.Query) || strings.ContainsRune(q.Query, 0) {
		return SearchQuery{}, fmt.Errorf("%w: query must be 1-%d valid UTF-8 bytes without NUL", ErrInvalid, MaxSearchQueryBytes)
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
	return q, nil
}
