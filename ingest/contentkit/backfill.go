package contentkit

import (
	"context"
	"fmt"
	"log/slog"
	"strings"

	"github.com/open-rails/user-intelligence/catalog"
)

// DefaultBackfillPageLimit is the default page size passed to ContentLister.
const DefaultBackfillPageLimit = 100

// CatalogBackfillerConfig configures NewCatalogBackfiller.
type CatalogBackfillerConfig struct {
	// Lister pages public content cards from ContentKit. Required.
	Lister ContentLister
	// Sink writes catalog upserts/unpublishes/deletes into User Intelligence (*client.Client). Required.
	Sink CatalogSink
	// System is the catalog.Item.System namespace; defaults to "contentkit".
	System string
	// Kinds optionally limits backfill to specific content kinds (iterated in
	// order). When empty, ListContents is called once with Kind == "".
	Kinds []string
	// Language optionally filters ListContents by language.
	Language string
	// DisplayLanguage optionally sets display_language on ListContents.
	DisplayLanguage string
	// PageLimit bounds items requested per page (1..100); <= 0 defaults to 100.
	PageLimit int
	// Project maps each ContentCard into a catalog.Item; nil defaults to
	// ProjectCard with System.
	Project func(ContentCard) catalog.Item
	// Logger records backfill progress/warnings; nil uses slog.Default().
	Logger *slog.Logger
}

// BackfillStats summarizes one CatalogBackfiller.Backfill execution.
type BackfillStats struct {
	Pages       int
	Upserted    int
	Unpublished int
	Deleted     int
}

// CatalogBackfiller walks ContentKit's cursor-paginated contents API and syncs
// every projected item into User Intelligence. Its OnCursorExpired method can
// be passed directly as CatalogSyncerConfig.OnCursorExpired.
type CatalogBackfiller struct {
	lister          ContentLister
	sink            CatalogSink
	system          string
	kinds           []string
	language        string
	displayLanguage string
	pageLimit       int
	project         func(ContentCard) catalog.Item
	log             *slog.Logger
}

// NewCatalogBackfiller validates cfg and builds a CatalogBackfiller.
func NewCatalogBackfiller(cfg CatalogBackfillerConfig) (*CatalogBackfiller, error) {
	if cfg.Lister == nil {
		return nil, fmt.Errorf("%w: Lister is required", ErrInvalidConfig)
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
		pageLimit = DefaultBackfillPageLimit
	}
	if pageLimit > MaxContentIDsPerRequest {
		pageLimit = MaxContentIDsPerRequest
	}
	project := cfg.Project
	if project == nil {
		project = func(card ContentCard) catalog.Item {
			return ProjectCard(card, WithProjectSystem(system))
		}
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	var kinds []string
	for _, k := range cfg.Kinds {
		if trimmed := strings.TrimSpace(k); trimmed != "" {
			kinds = append(kinds, trimmed)
		}
	}
	return &CatalogBackfiller{
		lister:          cfg.Lister,
		sink:            cfg.Sink,
		system:          system,
		kinds:           kinds,
		language:        strings.TrimSpace(cfg.Language),
		displayLanguage: strings.TrimSpace(cfg.DisplayLanguage),
		pageLimit:       pageLimit,
		project:         project,
		log:             log,
	}, nil
}

// OnCursorExpired runs a full catalog backfill and satisfies
// CatalogSyncerConfig.OnCursorExpired directly.
func (b *CatalogBackfiller) OnCursorExpired(ctx context.Context) error {
	_, err := b.Backfill(ctx)
	return err
}

// Backfill pages through ContentLister and upserts all active items (and
// unpublishes/deletes inactive items) into Sink.
func (b *CatalogBackfiller) Backfill(ctx context.Context) (BackfillStats, error) {
	var stats BackfillStats
	kindPasses := b.kinds
	if len(kindPasses) == 0 {
		kindPasses = []string{""}
	}

	for _, kind := range kindPasses {
		cursor := ""
		for {
			if err := ctx.Err(); err != nil {
				return stats, err
			}
			page, err := b.lister.ListContents(ctx, ListContentsOptions{
				Kind:            kind,
				Language:        b.language,
				DisplayLanguage: b.displayLanguage,
				Cursor:          cursor,
				Limit:           b.pageLimit,
			})
			if err != nil {
				return stats, fmt.Errorf("contentkit: backfill list contents (kind=%q): %w", kind, err)
			}
			stats.Pages++

			var toUpsert []catalog.Item
			var toUnpublish []catalog.DeleteRef
			for _, card := range page.Contents {
				if strings.TrimSpace(card.Kind) == "" && kind != "" {
					card.Kind = kind
				}
				it := b.project(card)
				if strings.TrimSpace(it.System) == "" {
					it.System = b.system
				}
				if it.Active {
					toUpsert = append(toUpsert, it)
				} else {
					toUnpublish = append(toUnpublish, catalog.DeleteRef{
						System: it.System,
						Type:   it.Type,
						ID:     it.ID,
					})
				}
			}

			for start := 0; start < len(toUpsert); start += catalog.MaxBatchSize {
				end := start + catalog.MaxBatchSize
				if end > len(toUpsert) {
					end = len(toUpsert)
				}
				res, err := b.sink.UpsertCatalogItems(ctx, toUpsert[start:end]...)
				if err != nil {
					return stats, fmt.Errorf("contentkit: backfill upsert: %w", err)
				}
				if len(res.Rejected) > 0 {
					return stats, fmt.Errorf("contentkit: backfill upsert rejected %d item(s): index %d (%s): %s",
						len(res.Rejected), res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
				}
				stats.Upserted += end - start
			}

			if len(toUnpublish) > 0 {
				if unpub, ok := b.sink.(CatalogUnpublisher); ok {
					for start := 0; start < len(toUnpublish); start += catalog.MaxBatchSize {
						end := start + catalog.MaxBatchSize
						if end > len(toUnpublish) {
							end = len(toUnpublish)
						}
						res, err := unpub.UnpublishCatalogItems(ctx, toUnpublish[start:end]...)
						if err != nil {
							return stats, fmt.Errorf("contentkit: backfill unpublish: %w", err)
						}
						if len(res.Rejected) > 0 {
							return stats, fmt.Errorf("contentkit: backfill unpublish rejected %d ref(s): index %d (%s): %s",
								len(res.Rejected), res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
						}
						stats.Unpublished += end - start
					}
				} else {
					for start := 0; start < len(toUnpublish); start += catalog.MaxBatchSize {
						end := start + catalog.MaxBatchSize
						if end > len(toUnpublish) {
							end = len(toUnpublish)
						}
						res, err := b.sink.DeleteCatalogItems(ctx, toUnpublish[start:end]...)
						if err != nil {
							return stats, fmt.Errorf("contentkit: backfill delete: %w", err)
						}
						if len(res.Rejected) > 0 {
							return stats, fmt.Errorf("contentkit: backfill delete rejected %d ref(s): index %d (%s): %s",
								len(res.Rejected), res.Rejected[0].Index, res.Rejected[0].Code, res.Rejected[0].Message)
						}
						stats.Deleted += end - start
					}
				}
			}

			next := strings.TrimSpace(page.NextCursor)
			if next == "" || next == cursor {
				break
			}
			cursor = next
		}
	}
	return stats, nil
}
