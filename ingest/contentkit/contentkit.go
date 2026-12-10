// Package contentkit synchronizes ContentKit catalog lifecycle events into
// User Intelligence and provides an app-side lazy pull-through rankings cache.
//
// It depends only on the Go standard library and User Intelligence's zero-SQL
// domain/client packages (catalog, recommend, client) with zero PostgreSQL,
// server, or ContentKit driver imports.
//
// Primary read/hydration flow is frontend -> app-server -> user-intelligence:
// user-intelligence never pushes rankings into apps. Host apps pull rankings
// lazily through LazyRankingsCache on cache miss/TTL expiry, apply paywall/geo/
// NSFW filters, and hydrate media URLs in a single browser round-trip.
package contentkit

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/client"
)

// ContentKit content and version lifecycle event types emitted by GET /v1/events.
const (
	EventContentCreated              = "content.created"
	EventContentPublished            = "content.published"
	EventContentUpdated              = "content.updated"
	EventContentRestored             = "content.restored"
	EventContentUnpublished          = "content.unpublished"
	EventContentDeleted              = "content.deleted"
	EventContentPurged               = "content.purged"
	EventVersionPublished            = "version.published"
	EventVersionUpdated              = "version.updated"
	EventVersionDeleted              = "version.deleted"
	EventVersionPurged               = "version.purged"
	EventVersionAudienceReleased     = "version.audience_released"
	EventVersionPublicationCompleted = "version.publication_completed"
)

// Defaults and bounds for ContentKit event polling and catalog sync.
const (
	DefaultSystem           = "contentkit"
	DefaultPollInterval     = 15 * time.Second
	DefaultPageLimit        = 100
	MaxPageLimit            = 500
	DefaultMaxPagesPerTick  = 10
	DefaultHTTPTimeout      = 30 * time.Second
	DefaultMaxResponseBytes = 8 << 20 // 8 MiB
)

var (
	// ErrInvalidConfig indicates a missing or malformed syncer or HTTP source config.
	ErrInvalidConfig = errors.New("contentkit: invalid config")
	// ErrCursorExpired indicates ContentKit rejected the saved event cursor
	// (HTTP 410 Gone or error code "event_cursor_expired") because it aged out
	// of the event log retention window and a full resync is required.
	ErrCursorExpired = errors.New("contentkit: event cursor expired")
)

// HTTPError is returned when HTTPEventSource receives a non-2xx HTTP response.
type HTTPError struct {
	StatusCode int
	Code       string
	Message    string
}

func (e *HTTPError) Error() string {
	if e.Code != "" && e.Message != "" {
		return fmt.Sprintf("contentkit events HTTP error (%d %s): %s", e.StatusCode, e.Code, e.Message)
	}
	if e.Message != "" {
		return fmt.Sprintf("contentkit events HTTP error (%d): %s", e.StatusCode, e.Message)
	}
	return fmt.Sprintf("contentkit events HTTP error (%d)", e.StatusCode)
}

// Unwrap allows errors.Is(err, ErrCursorExpired) to match HTTP 410 Gone or
// error code "event_cursor_expired".
func (e *HTTPError) Unwrap() error {
	if e.StatusCode == http.StatusGone || strings.EqualFold(strings.TrimSpace(e.Code), "event_cursor_expired") {
		return ErrCursorExpired
	}
	return nil
}

// EventRecord matches one event item returned by ContentKit's GET /v1/events.
type EventRecord struct {
	ID         string          `json:"id"`
	Version    int             `json:"version,omitempty"`
	Type       string          `json:"type"`
	Kind       string          `json:"kind,omitempty"`
	ContentID  string          `json:"content_id,omitempty"`
	VersionID  string          `json:"version_id,omitempty"`
	EntityID   string          `json:"entity_id,omitempty"`
	MergedInto string          `json:"merged_into,omitempty"`
	OccurredAt time.Time       `json:"occurred_at,omitempty"`
	RecordedAt time.Time       `json:"recorded_at,omitempty"`
	Source     string          `json:"source,omitempty"`
	Scope      string          `json:"scope,omitempty"`
	Data       json.RawMessage `json:"data,omitempty"`
}

// EventPage matches the paginated envelope returned by ContentKit's GET /v1/events.
type EventPage struct {
	Events           []EventRecord `json:"events"`
	NextCursor       string        `json:"next_cursor"`
	HasMore          bool          `json:"has_more"`
	RetentionSeconds int64         `json:"retention_seconds,omitempty"`
}

// ContentRef identifies one ContentKit content item to hydrate into lightweight
// User Intelligence catalog metadata.
type ContentRef struct {
	Kind      string `json:"kind"`
	ContentID string `json:"content_id"`
}

// EventSource reads cursor-paginated event pages from ContentKit.
// *HTTPEventSource implements EventSource over HTTP.
type EventSource interface {
	ListEvents(ctx context.Context, after string, limit int, types []string) (EventPage, error)
}

// ItemHydrator resolves ContentKit content references into lightweight non-PII
// catalog.Item metadata (title, description, tags, creators, language,
// published_at, active). Media URLs and paywall rules stay on the host app.
type ItemHydrator interface {
	FetchCatalogItems(ctx context.Context, refs []ContentRef) ([]catalog.Item, error)
}

// ItemHydratorFunc adapts a function to ItemHydrator.
type ItemHydratorFunc func(ctx context.Context, refs []ContentRef) ([]catalog.Item, error)

// FetchCatalogItems calls f(ctx, refs).
func (f ItemHydratorFunc) FetchCatalogItems(ctx context.Context, refs []ContentRef) ([]catalog.Item, error) {
	return f(ctx, refs)
}

// CatalogSink writes catalog upserts and deletions into User Intelligence.
// *client.Client satisfies CatalogSink directly.
type CatalogSink interface {
	UpsertCatalogItems(ctx context.Context, items ...catalog.Item) (client.BatchResult, error)
	DeleteCatalogItems(ctx context.Context, refs ...catalog.DeleteRef) (client.BatchResult, error)
}

// CatalogUnpublisher is an optional extension of CatalogSink for non-destructive
// unpublish (setting active=false). *client.Client satisfies CatalogUnpublisher
// directly. When a sink does not implement CatalogUnpublisher, unpublish actions
// fall back to DeleteCatalogItems.
type CatalogUnpublisher interface {
	UnpublishCatalogItems(ctx context.Context, refs ...catalog.DeleteRef) (client.BatchResult, error)
}

var (
	_ CatalogSink        = (*client.Client)(nil)
	_ CatalogUnpublisher = (*client.Client)(nil)
)

// HTTPEventSourceConfig configures NewHTTPEventSource.
type HTTPEventSourceConfig struct {
	// BaseURL is the root URL of ContentKit's API (e.g. "https://ck.example.com"). Required.
	BaseURL string
	// BearerToken is an optional Authorization bearer token sent on each request.
	BearerToken string
	// HTTPClient overrides the underlying HTTP client. A shallow copy is made
	// with redirects disabled so bearer tokens are never leaked across redirects.
	HTTPClient *http.Client
	// Timeout bounds each HTTP request when HTTPClient has no timeout; defaults to 30s.
	Timeout time.Duration
	// MaxResponseBytes bounds the response payload; <= 0 defaults to 8 MiB.
	MaxResponseBytes int64
}

// HTTPEventSource fetches event pages from ContentKit's GET /v1/events endpoint.
type HTTPEventSource struct {
	baseURL          string
	bearerToken      string
	httpClient       *http.Client
	maxResponseBytes int64
}

// NewHTTPEventSource validates cfg and builds an HTTPEventSource with redirects disabled.
func NewHTTPEventSource(cfg HTTPEventSourceConfig) (*HTTPEventSource, error) {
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
	// Never follow redirects so Authorization headers cannot be leaked.
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	maxBytes := cfg.MaxResponseBytes
	if maxBytes <= 0 {
		maxBytes = DefaultMaxResponseBytes
	}

	return &HTTPEventSource{
		baseURL:          strings.TrimRight(rawBase, "/"),
		bearerToken:      strings.TrimSpace(cfg.BearerToken),
		httpClient:       &hc,
		maxResponseBytes: maxBytes,
	}, nil
}

// ListEvents calls GET {BaseURL}/v1/events with optional after, limit, and repeated type query params.
func (s *HTTPEventSource) ListEvents(ctx context.Context, after string, limit int, types []string) (EventPage, error) {
	q := url.Values{}
	if cur := strings.TrimSpace(after); cur != "" {
		q.Set("after", cur)
	}
	if limit > 0 {
		q.Set("limit", strconv.Itoa(limit))
	}
	for _, t := range types {
		if trimmed := strings.TrimSpace(t); trimmed != "" {
			q.Add("type", trimmed)
		}
	}

	endpoint := s.baseURL + "/v1/events"
	if encoded := q.Encode(); encoded != "" {
		endpoint += "?" + encoded
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodGet, endpoint, nil)
	if err != nil {
		return EventPage{}, fmt.Errorf("contentkit: build events request: %w", err)
	}
	req.Header.Set("Accept", "application/json")
	if s.bearerToken != "" {
		req.Header.Set("Authorization", "Bearer "+s.bearerToken)
	}

	resp, err := s.httpClient.Do(req)
	if err != nil {
		return EventPage{}, fmt.Errorf("contentkit: request events: %w", err)
	}
	defer resp.Body.Close()

	body, err := io.ReadAll(io.LimitReader(resp.Body, s.maxResponseBytes+1))
	if err != nil {
		return EventPage{}, fmt.Errorf("contentkit: read events response: %w", err)
	}
	if int64(len(body)) > s.maxResponseBytes {
		return EventPage{}, fmt.Errorf("contentkit: events response exceeds %d bytes", s.maxResponseBytes)
	}

	if resp.StatusCode >= 300 && resp.StatusCode < 400 {
		return EventPage{}, &HTTPError{
			StatusCode: resp.StatusCode,
			Code:       "redirect_not_allowed",
			Message:    "unexpected HTTP redirect from ContentKit events endpoint",
		}
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		code, msg := parseErrorBody(body)
		return EventPage{}, &HTTPError{
			StatusCode: resp.StatusCode,
			Code:       code,
			Message:    msg,
		}
	}

	var page EventPage
	if err := json.Unmarshal(body, &page); err != nil {
		return EventPage{}, fmt.Errorf("contentkit: decode events page: %w", err)
	}
	if page.Events == nil {
		page.Events = []EventRecord{}
	}
	return page, nil
}

func parseErrorBody(body []byte) (code, msg string) {
	if len(body) == 0 {
		return "", ""
	}
	var nested struct {
		Error struct {
			Code    string `json:"code"`
			Message string `json:"message"`
		} `json:"error"`
	}
	if err := json.Unmarshal(body, &nested); err == nil && (nested.Error.Code != "" || nested.Error.Message != "") {
		return strings.TrimSpace(nested.Error.Code), strings.TrimSpace(nested.Error.Message)
	}
	var flat struct {
		Code    string `json:"code"`
		Error   string `json:"error"`
		Message string `json:"message"`
	}
	if err := json.Unmarshal(body, &flat); err == nil {
		code = strings.TrimSpace(flat.Code)
		if code == "" {
			code = strings.TrimSpace(flat.Error)
		}
		return code, strings.TrimSpace(flat.Message)
	}
	return "", strings.TrimSpace(string(body))
}

// CatalogSyncerConfig configures NewCatalogSyncer.
type CatalogSyncerConfig struct {
	// Source reads cursor-paginated ContentKit events. Required.
	Source EventSource
	// Hydrator resolves content references into lightweight catalog.Item metadata. Required.
	Hydrator ItemHydrator
	// Sink writes catalog upserts and deletes to User Intelligence (*client.Client). Required.
	Sink CatalogSink
	// System is the catalog.Item.System namespace; defaults to "contentkit".
	System string
	// Types optionally filters event types requested from Source.ListEvents.
	Types []string
	// PageLimit is the per-page limit passed to Source.ListEvents (1..500); <= 0 defaults to 100.
	PageLimit int
	// MaxPagesPerTick bounds how many pages Run drains immediately while HasMore == true;
	// <= 0 defaults to 10.
	MaxPagesPerTick int
	// PollInterval is the cadence used by Run; <= 0 defaults to 15s.
	PollInterval time.Duration
	// LoadCursor loads the persisted continuation cursor before PollOnce; optional.
	LoadCursor func(ctx context.Context) (string, error)
	// SaveCursor persists the updated continuation cursor only after sink writes succeed; optional.
	SaveCursor func(ctx context.Context, cursor string) error
	// OnCursorExpired is invoked when Source.ListEvents returns ErrCursorExpired so the
	// host app can perform a full catalog resync before the expired cursor is cleared. Optional.
	OnCursorExpired func(ctx context.Context) error
	// Logger records poll errors during Run; nil uses slog.Default().
	Logger *slog.Logger
}

// SyncStats summarizes one PollOnce execution of CatalogSyncer.
type SyncStats struct {
	EventsSeen  int
	Upserted    int
	Unpublished int
	Deleted     int
	Ignored     int
	HasMore     bool
	Cursor      string
	CursorReset bool
}

// CatalogSyncer tails ContentKit's cursor-based event log, coalesces lifecycle
// events per (kind, content_id), hydrates active items, and syncs catalog state
// into User Intelligence.
type CatalogSyncer struct {
	source          EventSource
	hydrator        ItemHydrator
	sink            CatalogSink
	system          string
	types           []string
	pageLimit       int
	maxPagesPerTick int
	pollInterval    time.Duration
	loadCursor      func(ctx context.Context) (string, error)
	saveCursor      func(ctx context.Context, cursor string) error
	onCursorExpired func(ctx context.Context) error
	log             *slog.Logger

	mu     sync.Mutex
	cursor string
}

// NewCatalogSyncer validates cfg and constructs a CatalogSyncer.
func NewCatalogSyncer(cfg CatalogSyncerConfig) (*CatalogSyncer, error) {
	if cfg.Source == nil {
		return nil, fmt.Errorf("%w: Source is required", ErrInvalidConfig)
	}
	if cfg.Hydrator == nil {
		return nil, fmt.Errorf("%w: Hydrator is required", ErrInvalidConfig)
	}
	if cfg.Sink == nil {
		return nil, fmt.Errorf("%w: Sink is required", ErrInvalidConfig)
	}

	system := strings.TrimSpace(cfg.System)
	if system == "" {
		system = DefaultSystem
	}
	if !catalog.ValidKey(system) {
		return nil, fmt.Errorf("%w: invalid System %q", ErrInvalidConfig, system)
	}

	pageLimit := cfg.PageLimit
	if pageLimit <= 0 {
		pageLimit = DefaultPageLimit
	}
	if pageLimit > MaxPageLimit {
		pageLimit = MaxPageLimit
	}

	maxPages := cfg.MaxPagesPerTick
	if maxPages <= 0 {
		maxPages = DefaultMaxPagesPerTick
	}

	pollInterval := cfg.PollInterval
	if pollInterval <= 0 {
		pollInterval = DefaultPollInterval
	}

	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}

	var types []string
	if len(cfg.Types) > 0 {
		types = append([]string(nil), cfg.Types...)
	}

	return &CatalogSyncer{
		source:          cfg.Source,
		hydrator:        cfg.Hydrator,
		sink:            cfg.Sink,
		system:          system,
		types:           types,
		pageLimit:       pageLimit,
		maxPagesPerTick: maxPages,
		pollInterval:    pollInterval,
		loadCursor:      cfg.LoadCursor,
		saveCursor:      cfg.SaveCursor,
		onCursorExpired: cfg.OnCursorExpired,
		log:             log,
	}, nil
}

// Cursor returns the latest committed in-memory continuation cursor.
func (s *CatalogSyncer) Cursor() string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cursor
}

type eventAction uint8

const (
	actionNone eventAction = iota
	actionUpsert
	actionUnpublish
	actionDelete
)

func classifyContentEvent(eventType string) eventAction {
	switch strings.ToLower(strings.TrimSpace(eventType)) {
	case EventContentCreated,
		EventContentPublished,
		EventContentUpdated,
		EventContentRestored,
		EventVersionPublished,
		EventVersionUpdated,
		EventVersionDeleted,
		EventVersionPurged,
		EventVersionAudienceReleased,
		EventVersionPublicationCompleted:
		return actionUpsert
	case EventContentUnpublished:
		return actionUnpublish
	case EventContentDeleted,
		EventContentPurged:
		return actionDelete
	default:
		return actionNone
	}
}

// PollOnce fetches one page of ContentKit events starting after the saved
// cursor, coalesces events per (kind, content_id) so the latest state in the
// page wins, hydrates and upserts active items, deletes removed items, and
// advances the cursor only after every sink write succeeds.
//
// When Source.ListEvents returns ErrCursorExpired and OnCursorExpired is set,
// PollOnce invokes OnCursorExpired to trigger a full resync and resets the
// cursor cleanly to "".
func (s *CatalogSyncer) PollOnce(ctx context.Context) (SyncStats, error) {
	s.mu.Lock()
	cursor := s.cursor
	s.mu.Unlock()

	if s.loadCursor != nil {
		loaded, err := s.loadCursor(ctx)
		if err != nil {
			return SyncStats{}, fmt.Errorf("contentkit: load cursor: %w", err)
		}
		cursor = loaded
		s.mu.Lock()
		s.cursor = cursor
		s.mu.Unlock()
	}

	page, err := s.source.ListEvents(ctx, cursor, s.pageLimit, s.types)
	if err != nil {
		if errors.Is(err, ErrCursorExpired) && s.onCursorExpired != nil {
			if rerr := s.onCursorExpired(ctx); rerr != nil {
				return SyncStats{Cursor: cursor}, fmt.Errorf("contentkit: resync after expired cursor: %w", rerr)
			}
			if s.saveCursor != nil {
				if serr := s.saveCursor(ctx, ""); serr != nil {
					return SyncStats{Cursor: cursor}, fmt.Errorf("contentkit: reset cursor after resync: %w", serr)
				}
			}
			s.mu.Lock()
			s.cursor = ""
			s.mu.Unlock()
			return SyncStats{CursorReset: true, Cursor: ""}, nil
		}
		return SyncStats{Cursor: cursor}, fmt.Errorf("contentkit: list events: %w", err)
	}

	stats := SyncStats{
		EventsSeen: len(page.Events),
		HasMore:    page.HasMore,
		Cursor:     cursor,
	}

	// Coalesce events per (kind, content_id) in chronological page order so the
	// latest lifecycle transition in the page determines the final action.
	order := make([]ContentRef, 0, len(page.Events))
	actions := make(map[ContentRef]eventAction, len(page.Events))
	for _, evt := range page.Events {
		act := classifyContentEvent(evt.Type)
		if act == actionNone {
			stats.Ignored++
			continue
		}
		kind := strings.TrimSpace(evt.Kind)
		contentID := strings.TrimSpace(evt.ContentID)
		if kind == "" || contentID == "" {
			stats.Ignored++
			continue
		}
		ref := ContentRef{Kind: kind, ContentID: contentID}
		if _, exists := actions[ref]; !exists {
			order = append(order, ref)
		}
		actions[ref] = act
	}

	unpubSink, supportsUnpublish := s.sink.(CatalogUnpublisher)

	var toUpsert []ContentRef
	var toUnpublish []catalog.DeleteRef
	var toDelete []catalog.DeleteRef
	for _, ref := range order {
		switch actions[ref] {
		case actionUpsert:
			toUpsert = append(toUpsert, ref)
		case actionUnpublish:
			delRef := catalog.DeleteRef{
				System: s.system,
				Type:   ref.Kind,
				ID:     ref.ContentID,
			}
			if supportsUnpublish {
				toUnpublish = append(toUnpublish, delRef)
			} else {
				toDelete = append(toDelete, delRef)
			}
		case actionDelete:
			toDelete = append(toDelete, catalog.DeleteRef{
				System: s.system,
				Type:   ref.Kind,
				ID:     ref.ContentID,
			})
		}
	}

	if len(toUpsert) > 0 {
		items, err := s.hydrator.FetchCatalogItems(ctx, toUpsert)
		if err != nil {
			return stats, fmt.Errorf("contentkit: hydrate catalog items: %w", err)
		}
		foundActive := make(map[ContentRef]struct{}, len(items))
		activeItems := make([]catalog.Item, 0, len(items))
		for i := range items {
			if strings.TrimSpace(items[i].System) == "" {
				items[i].System = s.system
			}
			ref := ContentRef{Kind: strings.TrimSpace(items[i].Type), ContentID: strings.TrimSpace(items[i].ID)}
			if !items[i].Active {
				delRef := catalog.DeleteRef{
					System: items[i].System,
					Type:   ref.Kind,
					ID:     ref.ContentID,
				}
				if supportsUnpublish {
					toUnpublish = append(toUnpublish, delRef)
				} else {
					toDelete = append(toDelete, delRef)
				}
				foundActive[ref] = struct{}{}
				continue
			}
			foundActive[ref] = struct{}{}
			activeItems = append(activeItems, items[i])
		}
		// Any ref requested for hydration that was omitted (deleted or no live
		// published versions remaining) is unpublished/removed from the catalog.
		for _, ref := range toUpsert {
			if _, ok := foundActive[ref]; !ok {
				delRef := catalog.DeleteRef{
					System: s.system,
					Type:   ref.Kind,
					ID:     ref.ContentID,
				}
				if supportsUnpublish {
					toUnpublish = append(toUnpublish, delRef)
				} else {
					toDelete = append(toDelete, delRef)
				}
			}
		}
		for start := 0; start < len(activeItems); start += catalog.MaxBatchSize {
			end := start + catalog.MaxBatchSize
			if end > len(activeItems) {
				end = len(activeItems)
			}
			res, err := s.sink.UpsertCatalogItems(ctx, activeItems[start:end]...)
			if err != nil {
				return stats, fmt.Errorf("contentkit: upsert catalog items: %w", err)
			}
			if len(res.Rejected) > 0 {
				return stats, fmt.Errorf("contentkit: upsert catalog items rejected %d item(s): index %d (%s): %s",
					len(res.Rejected), res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
			}
		}
		stats.Upserted = len(activeItems)
	}

	if len(toUnpublish) > 0 {
		for start := 0; start < len(toUnpublish); start += catalog.MaxBatchSize {
			end := start + catalog.MaxBatchSize
			if end > len(toUnpublish) {
				end = len(toUnpublish)
			}
			res, err := unpubSink.UnpublishCatalogItems(ctx, toUnpublish[start:end]...)
			if err != nil {
				return stats, fmt.Errorf("contentkit: unpublish catalog items: %w", err)
			}
			if len(res.Rejected) > 0 {
				return stats, fmt.Errorf("contentkit: unpublish catalog items rejected %d ref(s): index %d (%s): %s",
					len(res.Rejected), res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
			}
		}
		stats.Unpublished = len(toUnpublish)
	}

	if len(toDelete) > 0 {
		for start := 0; start < len(toDelete); start += catalog.MaxBatchSize {
			end := start + catalog.MaxBatchSize
			if end > len(toDelete) {
				end = len(toDelete)
			}
			res, err := s.sink.DeleteCatalogItems(ctx, toDelete[start:end]...)
			if err != nil {
				return stats, fmt.Errorf("contentkit: delete catalog items: %w", err)
			}
			if len(res.Rejected) > 0 {
				return stats, fmt.Errorf("contentkit: delete catalog items rejected %d ref(s): index %d (%s): %s",
					len(res.Rejected), res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
			}
		}
		stats.Deleted = len(toDelete)
	}

	// Advance cursor ONLY after all hydration and sink writes succeed.
	if page.NextCursor != "" && page.NextCursor != cursor {
		if s.saveCursor != nil {
			if err := s.saveCursor(ctx, page.NextCursor); err != nil {
				return stats, fmt.Errorf("contentkit: save cursor: %w", err)
			}
		}
		cursor = page.NextCursor
		s.mu.Lock()
		s.cursor = cursor
		s.mu.Unlock()
	}
	stats.Cursor = cursor

	return stats, nil
}

// Run polls immediately and then repeats on PollInterval until ctx is canceled.
// Within each tick, while HasMore == true it immediately drains up to
// MaxPagesPerTick pages before sleeping until the next interval.
func (s *CatalogSyncer) Run(ctx context.Context) error {
	ticker := time.NewTicker(s.pollInterval)
	defer ticker.Stop()

	for {
		for pageNum := 0; pageNum < s.maxPagesPerTick; pageNum++ {
			stats, err := s.PollOnce(ctx)
			if err != nil {
				if ctx.Err() == nil {
					s.log.WarnContext(ctx, "contentkit: catalog sync poll failed; cursor retained for retry", "error", err)
				}
				break
			}
			if !stats.HasMore {
				break
			}
			if ctx.Err() != nil {
				return ctx.Err()
			}
		}

		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}
