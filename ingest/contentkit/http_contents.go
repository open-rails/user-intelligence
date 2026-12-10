package contentkit

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
)

// MaxContentIDsPerRequest bounds the comma-separated ids parameter accepted by
// ContentKit's GET /v1/contents endpoint.
const MaxContentIDsPerRequest = 100

// ContentPage matches the cursor-paginated envelope returned by ContentKit's
// GET /v1/contents endpoint.
type ContentPage struct {
	Contents   []ContentCard `json:"contents"`
	NextCursor string        `json:"next_cursor,omitempty"`
}

// ListContentsOptions filters ContentLister.ListContents.
type ListContentsOptions struct {
	Kind            string
	IDs             []string
	Language        string
	DisplayLanguage string
	Cursor          string
	Limit           int
}

// ContentLister pages public ContentKit content cards for backfill and hydration.
// *HTTPContentSource implements ContentLister over HTTP.
type ContentLister interface {
	ListContents(ctx context.Context, opts ListContentsOptions) (ContentPage, error)
}

// HTTPContentSourceConfig configures NewHTTPContentSource.
type HTTPContentSourceConfig struct {
	// BaseURL is the root URL of ContentKit's API (e.g. "https://ck.example.com"). Required.
	BaseURL string
	// BearerToken is an optional Authorization bearer token sent on each request.
	BearerToken string
	// HTTPClient overrides the underlying HTTP client. Redirects are always
	// disabled so bearer tokens are never leaked.
	HTTPClient *http.Client
	// Timeout bounds each HTTP request when HTTPClient has no timeout; defaults to 30s.
	Timeout time.Duration
	// MaxResponseBytes bounds each HTTP response payload; <= 0 defaults to 8 MiB.
	MaxResponseBytes int64
	// ProjectOptions configures ProjectCard when FetchCatalogItems hydrates items.
	ProjectOptions []ProjectCardOption
}

// HTTPContentSource reads content cards from ContentKit's GET /v1/contents
// endpoint and implements both ContentLister and ItemHydrator.
type HTTPContentSource struct {
	baseURL          string
	bearerToken      string
	httpClient       *http.Client
	maxResponseBytes int64
	projectOpts      []ProjectCardOption
}

var (
	_ ContentLister = (*HTTPContentSource)(nil)
	_ ItemHydrator  = (*HTTPContentSource)(nil)
)

// NewHTTPContentSource validates cfg and builds an HTTPContentSource with
// redirects disabled.
func NewHTTPContentSource(cfg HTTPContentSourceConfig) (*HTTPContentSource, error) {
	rawBase := strings.TrimSpace(cfg.BaseURL)
	if rawBase == "" {
		return nil, fmt.Errorf("%w: BaseURL is required", ErrInvalidConfig)
	}
	parsed, err := url.Parse(rawBase)
	if err != nil || (parsed.Scheme != "http" && parsed.Scheme != "https") || parsed.Host == "" {
		return nil, fmt.Errorf("%w: BaseURL must be a valid http(s) URL", ErrInvalidConfig)
	}

	var hc http.Client
	if cfg.HTTPClient != nil {
		hc = *cfg.HTTPClient
	}
	if hc.Timeout <= 0 {
		timeout := cfg.Timeout
		if timeout <= 0 {
			timeout = DefaultHTTPTimeout
		}
		hc.Timeout = timeout
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	maxBytes := cfg.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}

	return &HTTPContentSource{
		baseURL:          strings.TrimRight(rawBase, "/"),
		bearerToken:      strings.TrimSpace(cfg.BearerToken),
		httpClient:       &hc,
		maxResponseBytes: maxBytes,
		projectOpts:      append([]ProjectCardOption(nil), cfg.ProjectOptions...),
	}, nil
}

// ListContents calls GET {BaseURL}/v1/contents with optional kind, ids,
// language, display_language, cursor, and limit query parameters.
func (s *HTTPContentSource) ListContents(ctx context.Context, opts ListContentsOptions) (ContentPage, error) {
	q := url.Values{}
	if kind := strings.TrimSpace(opts.Kind); kind != "" {
		q.Set("kind", kind)
	}
	if len(opts.IDs) > 0 {
		ids := make([]string, 0, len(opts.IDs))
		for _, raw := range opts.IDs {
			if id := strings.TrimSpace(raw); id != "" {
				ids = append(ids, id)
			}
		}
		if len(ids) > 0 {
			q.Set("ids", strings.Join(ids, ","))
		}
	}
	if lang := strings.TrimSpace(opts.Language); lang != "" {
		q.Set("language", lang)
	}
	if dlang := strings.TrimSpace(opts.DisplayLanguage); dlang != "" {
		q.Set("display_language", dlang)
	}
	if cur := strings.TrimSpace(opts.Cursor); cur != "" {
		q.Set("cursor", cur)
	}
	if opts.Limit > 0 {
		q.Set("limit", strconv.Itoa(opts.Limit))
	}

	endpoint := s.baseURL + "/v1/contents"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return ContentPage{}, fmt.Errorf("contentkit: build contents request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if s.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.bearerToken)
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return ContentPage{}, fmt.Errorf("contentkit: request contents: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, s.maxResponseBytes+1))
	if err != nil {
		return ContentPage{}, fmt.Errorf("contentkit: read contents response: %w", err)
	}
	if int64(len(body)) > s.maxResponseBytes {
		return ContentPage{}, fmt.Errorf("contentkit: contents response exceeds %d bytes", s.maxResponseBytes)
	}

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return ContentPage{}, &HTTPError{
			StatusCode: resp.StatusCode,
			Code:       "redirect_not_allowed",
			Message:    "unexpected HTTP redirect from ContentKit contents endpoint",
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		code, msg := parseErrorBody(body)
		return ContentPage{}, &HTTPError{
			StatusCode: resp.StatusCode,
			Code:       code,
			Message:    msg,
		}
	}

	var page ContentPage
	if err := json.Unmarshal(body, &page); err != nil {
		return ContentPage{}, fmt.Errorf("contentkit: decode contents page: %w", err)
	}
	if page.Contents == nil {
		page.Contents = []ContentCard{}
	}
	return page, nil
}

// FetchCatalogItems implements ItemHydrator by grouping refs by kind, fetching
// bounded batches of up to 100 IDs via ListContents, and projecting each card
// with ProjectCard.
func (s *HTTPContentSource) FetchCatalogItems(ctx context.Context, refs []ContentRef) ([]catalog.Item, error) {
	if len(refs) == 0 {
		return []catalog.Item{}, nil
	}
	var kindOrder []string
	byKind := make(map[string][]string)
	seen := make(map[ContentRef]struct{}, len(refs))
	for _, ref := range refs {
		k := strings.TrimSpace(ref.Kind)
		id := strings.TrimSpace(ref.ContentID)
		if k == "" || id == "" {
			continue
		}
		norm := ContentRef{Kind: k, ContentID: id}
		if _, dup := seen[norm]; dup {
			continue
		}
		seen[norm] = struct{}{}
		if _, exists := byKind[k]; !exists {
			kindOrder = append(kindOrder, k)
		}
		byKind[k] = append(byKind[k], id)
	}

	out := make([]catalog.Item, 0, len(seen))
	for _, kind := range kindOrder {
		ids := byKind[kind]
		for start := 0; start < len(ids); start += MaxContentIDsPerRequest {
			end := start + MaxContentIDsPerRequest
			if end > len(ids) {
				end = len(ids)
			}
			chunk := ids[start:end]
			page, err := s.ListContents(ctx, ListContentsOptions{
				Kind:  kind,
				IDs:   chunk,
				Limit: len(chunk),
			})
			if err != nil {
				return nil, err
			}
			for _, card := range page.Contents {
				if strings.TrimSpace(card.Kind) == "" {
					card.Kind = kind
				}
				out = append(out, ProjectCard(card, s.projectOpts...))
			}
		}
	}
	return out, nil
}
