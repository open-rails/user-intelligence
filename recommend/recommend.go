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
	System string  `json:"system"`
	Kind   string  `json:"kind"`
	ID     string  `json:"id"`
	Score  float64 `json:"score"`
	Reason string  `json:"reason,omitempty"`
}

// RankingsQuery requests popular/trending active catalog items within Window.
type RankingsQuery struct {
	System   string        `json:"system,omitempty"`
	Kind     string        `json:"kind,omitempty"`
	Window   time.Duration `json:"window,omitempty"`
	Tags     []string      `json:"tags,omitempty"`
	Language string        `json:"language,omitempty"`
	Limit    int           `json:"limit,omitempty"`
}

// RecommendQuery requests personalized active catalog items for UserID or
// VisitorToken, falling back cleanly to popularity on cold start.
type RecommendQuery struct {
	UserID       string   `json:"user_id,omitempty"`
	VisitorToken string   `json:"visitor_token,omitempty"`
	System       string   `json:"system,omitempty"`
	Kind         string   `json:"kind,omitempty"`
	ExcludeIDs   []string `json:"exclude_ids,omitempty"`
	ExcludeSeen  bool     `json:"exclude_seen,omitempty"`
	Tags         []string `json:"tags,omitempty"`
	Language     string   `json:"language,omitempty"`
	Limit        int      `json:"limit,omitempty"`
}

// SearchQuery requests keyword/semantic search over active catalog items,
// optionally boosted by UserID or VisitorToken personal affinity.
type SearchQuery struct {
	Query        string   `json:"query"`
	UserID       string   `json:"user_id,omitempty"`
	VisitorToken string   `json:"visitor_token,omitempty"`
	System       string   `json:"system,omitempty"`
	Kind         string   `json:"kind,omitempty"`
	Tags         []string `json:"tags,omitempty"`
	Language     string   `json:"language,omitempty"`
	Limit        int      `json:"limit,omitempty"`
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

func normalizeFilterCommon(system, kind, language string, tags []string) (string, string, string, []string, error) {
	system = strings.TrimSpace(system)
	if system != "" && !catalog.ValidKey(system) {
		return "", "", "", nil, fmt.Errorf("%w: invalid system %q", ErrInvalid, system)
	}
	kind = strings.TrimSpace(kind)
	if kind != "" && !catalog.ValidKey(kind) {
		return "", "", "", nil, fmt.Errorf("%w: invalid kind %q", ErrInvalid, kind)
	}
	language = strings.ToLower(strings.TrimSpace(language))
	if len(language) > catalog.MaxLanguageBytes || !utf8.ValidString(language) || strings.ContainsRune(language, 0) {
		return "", "", "", nil, fmt.Errorf("%w: invalid language", ErrInvalid)
	}
	var cleanTags []string
	if len(tags) > 0 {
		if len(tags) > catalog.MaxTags {
			return "", "", "", nil, fmt.Errorf("%w: tags exceed %d entries", ErrInvalid, catalog.MaxTags)
		}
		seen := make(map[string]struct{}, len(tags))
		for _, raw := range tags {
			t := strings.ToLower(strings.TrimSpace(raw))
			if t == "" {
				continue
			}
			if len(t) > catalog.MaxTagBytes || !utf8.ValidString(t) || strings.ContainsRune(t, 0) {
				return "", "", "", nil, fmt.Errorf("%w: invalid tag %q", ErrInvalid, raw)
			}
			if _, dup := seen[t]; dup {
				continue
			}
			seen[t] = struct{}{}
			cleanTags = append(cleanTags, t)
		}
	}
	return system, kind, language, cleanTags, nil
}

func validateActor(userID, visitorToken string) (string, string, error) {
	if u := strings.TrimSpace(userID); u != "" {
		uid, err := behavior.ValidateUserID(u)
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		userID = uid
	} else {
		userID = ""
	}
	if tok := strings.TrimSpace(visitorToken); tok != "" {
		vt, err := behavior.ValidateVisitorToken(tok)
		if err != nil {
			return "", "", fmt.Errorf("%w: %v", ErrInvalid, err)
		}
		visitorToken = vt
	} else {
		visitorToken = ""
	}
	return userID, visitorToken, nil
}

// ValidateRankingsQuery validates and applies defaults/caps to a RankingsQuery.
func ValidateRankingsQuery(q RankingsQuery) (RankingsQuery, error) {
	var err error
	q.System, q.Kind, q.Language, q.Tags, err = normalizeFilterCommon(q.System, q.Kind, q.Language, q.Tags)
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
	var err error
	q.System, q.Kind, q.Language, q.Tags, err = normalizeFilterCommon(q.System, q.Kind, q.Language, q.Tags)
	if err != nil {
		return RecommendQuery{}, err
	}
	q.UserID, q.VisitorToken, err = validateActor(q.UserID, q.VisitorToken)
	if err != nil {
		return RecommendQuery{}, err
	}
	if len(q.ExcludeIDs) > MaxExcludeIDs {
		return RecommendQuery{}, fmt.Errorf("%w: exclude_ids exceeds %d entries", ErrInvalid, MaxExcludeIDs)
	}
	if len(q.ExcludeIDs) > 0 {
		clean := make([]string, 0, len(q.ExcludeIDs))
		seen := make(map[string]struct{}, len(q.ExcludeIDs))
		for _, raw := range q.ExcludeIDs {
			id := strings.TrimSpace(raw)
			if id == "" {
				continue
			}
			if len(id) > catalog.MaxIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
				return RecommendQuery{}, fmt.Errorf("%w: invalid exclude_id", ErrInvalid)
			}
			if _, dup := seen[id]; dup {
				continue
			}
			seen[id] = struct{}{}
			clean = append(clean, id)
		}
		q.ExcludeIDs = clean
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
	var err error
	q.System, q.Kind, q.Language, q.Tags, err = normalizeFilterCommon(q.System, q.Kind, q.Language, q.Tags)
	if err != nil {
		return SearchQuery{}, err
	}
	q.UserID, q.VisitorToken, err = validateActor(q.UserID, q.VisitorToken)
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
