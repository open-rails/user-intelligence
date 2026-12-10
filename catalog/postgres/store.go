// Package postgres stores lightweight catalog items on a host-owned PostgreSQL
// pool. Hosts migrate explicitly before use; this package never owns the host's
// pool.
package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

// Config binds a catalog store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store persists and queries lightweight catalog items across scopes in one PostgreSQL schema.
type Store struct {
	pool  *pgxpool.Pool
	items string
	now   func() time.Time
}

// Compile-time check that *Store satisfies catalog.Store.
var _ catalog.Store = (*Store)(nil)

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	if pool == nil {
		return nil, fmt.Errorf("%w: PostgreSQL pool is required", catalog.ErrInvalid)
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}
	return &Store{
		pool:  pool,
		items: schema + `.catalog_items`,
		now:   now,
	}, nil
}

const itemColumns = `scope,system,kind,id,title,description,tags,creators,language,access_tiers,blocked_countries,published_at,active,metadata,updated_at`

func scanItem(row pgx.Row) (catalog.Item, error) {
	var it catalog.Item
	var tags, creators, accessTiers, blockedCountries []string
	var metaRaw []byte
	err := row.Scan(
		&it.Scope,
		&it.System,
		&it.Type,
		&it.ID,
		&it.Title,
		&it.Description,
		&tags,
		&creators,
		&it.Language,
		&accessTiers,
		&blockedCountries,
		&it.PublishedAt,
		&it.Active,
		&metaRaw,
		&it.UpdatedAt,
	)
	if err != nil {
		return catalog.Item{}, err
	}
	it.UpdatedAt = it.UpdatedAt.UTC()
	if it.PublishedAt != nil {
		ts := it.PublishedAt.UTC()
		it.PublishedAt = &ts
	}
	if len(tags) > 0 {
		it.Tags = tags
	}
	if len(creators) > 0 {
		it.Creators = creators
	}
	if len(accessTiers) > 0 {
		it.AccessTiers = accessTiers
	}
	if len(blockedCountries) > 0 {
		it.BlockedCountries = blockedCountries
	}
	if len(metaRaw) > 0 {
		var m map[string]any
		if err := json.Unmarshal(metaRaw, &m); err != nil {
			return catalog.Item{}, err
		}
		if len(m) > 0 {
			it.Metadata = m
		}
	}
	return it, nil
}

// Upsert validates every item upfront and upserts up to catalog.MaxBatchSize
// items atomically in one PostgreSQL transaction.
func (s *Store) Upsert(ctx context.Context, scope string, items ...catalog.Item) error {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	if len(items) > catalog.MaxBatchSize {
		return fmt.Errorf("%w: batch exceeds %d items", catalog.ErrInvalid, catalog.MaxBatchSize)
	}
	now := s.now().UTC().Truncate(time.Microsecond)

	type prepared struct {
		item             catalog.Item
		tags             []string
		creators         []string
		accessTiers      []string
		blockedCountries []string
		metaJSON         []byte
	}
	batchItems := make([]prepared, len(items))
	for i, raw := range items {
		valid, err := catalog.ValidateItem(raw)
		if err != nil {
			return fmt.Errorf("item %d: %w", i, err)
		}
		valid.Scope = scope
		tags := valid.Tags
		if tags == nil {
			tags = []string{}
		}
		creators := valid.Creators
		if creators == nil {
			creators = []string{}
		}
		accessTiers := valid.AccessTiers
		if accessTiers == nil {
			accessTiers = []string{}
		}
		blockedCountries := valid.BlockedCountries
		if blockedCountries == nil {
			blockedCountries = []string{}
		}
		metaJSON := []byte("{}")
		if len(valid.Metadata) > 0 {
			metaJSON, err = json.Marshal(valid.Metadata)
			if err != nil {
				return fmt.Errorf("item %d: %w: marshal metadata: %w", i, catalog.ErrInvalid, err)
			}
		}
		batchItems[i] = prepared{
			item:             valid,
			tags:             tags,
			creators:         creators,
			accessTiers:      accessTiers,
			blockedCountries: blockedCountries,
			metaJSON:         metaJSON,
		}
	}

	query := `INSERT INTO ` + s.items + ` (
	scope,system,kind,id,title,description,tags,creators,language,access_tiers,blocked_countries,published_at,active,metadata,updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7::text[],$8::text[],$9,$10::text[],$11::text[],$12,$13,$14::jsonb,$15)
ON CONFLICT (scope, system, kind, id) DO UPDATE SET
	title = EXCLUDED.title,
	description = EXCLUDED.description,
	tags = EXCLUDED.tags,
	creators = EXCLUDED.creators,
	language = EXCLUDED.language,
	access_tiers = EXCLUDED.access_tiers,
	blocked_countries = EXCLUDED.blocked_countries,
	published_at = EXCLUDED.published_at,
	active = EXCLUDED.active,
	metadata = EXCLUDED.metadata,
	updated_at = EXCLUDED.updated_at`

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, p := range batchItems {
			batch.Queue(query,
				scope, p.item.System, p.item.Type, p.item.ID,
				p.item.Title, p.item.Description,
				p.tags, p.creators, p.item.Language,
				p.accessTiers, p.blockedCountries,
				p.item.PublishedAt, p.item.Active, p.metaJSON, now,
			)
		}
		br := tx.SendBatch(ctx, batch)
		defer br.Close()
		for i := range batchItems {
			if _, err := br.Exec(); err != nil {
				return fmt.Errorf("catalog: upsert item %d: %w", i, err)
			}
		}
		return br.Close()
	})
}

// Delete validates every reference upfront and removes up to catalog.MaxBatchSize
// catalog items atomically in one PostgreSQL transaction.
func (s *Store) Delete(ctx context.Context, scope string, refs ...catalog.DeleteRef) error {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	if len(refs) > catalog.MaxBatchSize {
		return fmt.Errorf("%w: batch exceeds %d refs", catalog.ErrInvalid, catalog.MaxBatchSize)
	}
	validRefs := make([]catalog.DeleteRef, len(refs))
	for i, ref := range refs {
		v, err := catalog.ValidateDeleteRef(ref)
		if err != nil {
			return fmt.Errorf("ref %d: %w", i, err)
		}
		validRefs[i] = v
	}

	query := `DELETE FROM ` + s.items + ` WHERE scope=$1 AND system=$2 AND kind=$3 AND id=$4`
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, ref := range validRefs {
			batch.Queue(query, scope, ref.System, ref.Type, ref.ID)
		}
		br := tx.SendBatch(ctx, batch)
		defer br.Close()
		for i := range validRefs {
			if _, err := br.Exec(); err != nil {
				return fmt.Errorf("catalog: delete ref %d: %w", i, err)
			}
		}
		return br.Close()
	})
}

// Get loads one catalog item by (scope, system, type, id).
// Returns catalog.ErrNotFound if no matching row exists.
func (s *Store) Get(ctx context.Context, scope, system, itemType, id string) (catalog.Item, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return catalog.Item{}, err
	}
	ref, err := catalog.ValidateDeleteRef(catalog.DeleteRef{System: system, Type: itemType, ID: id})
	if err != nil {
		return catalog.Item{}, err
	}
	it, err := scanItem(s.pool.QueryRow(ctx,
		`SELECT `+itemColumns+` FROM `+s.items+` WHERE scope=$1 AND system=$2 AND kind=$3 AND id=$4`,
		scope, ref.System, ref.Type, ref.ID,
	))
	if errors.Is(err, pgx.ErrNoRows) {
		return catalog.Item{}, catalog.ErrNotFound
	}
	if err != nil {
		return catalog.Item{}, fmt.Errorf("catalog: get: %w", err)
	}
	return it, nil
}

// List returns a cursor-paginated page of catalog items in scope matching
// filter, ordered published_at DESC NULLS LAST, updated_at DESC, system ASC,
// kind ASC, id ASC.
func (s *Store) List(ctx context.Context, scope string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	page := catalog.ItemPage{Items: []catalog.Item{}}
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return page, err
	}
	f, err := catalog.ValidateListFilter(filter)
	if err != nil {
		return page, err
	}

	fp := catalog.ListFilterFingerprint(f)
	var cur *catalog.ListCursor
	if f.Cursor != "" {
		c, cerr := catalog.DecodeListCursor(f.Cursor, scope, fp)
		if cerr != nil {
			return page, cerr
		}
		cur = &c
	}

	args := []any{scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1`
	if f.System != "" {
		where += ` AND system=` + arg(f.System)
	}
	if f.Type != "" {
		where += ` AND kind=` + arg(f.Type)
	}
	if len(f.Tags) > 0 {
		where += ` AND tags @> ` + arg(f.Tags) + `::text[]`
	}
	if len(f.Creators) > 0 {
		where += ` AND creators && ` + arg(f.Creators) + `::text[]`
	}
	if f.Language != "" {
		where += ` AND language=` + arg(f.Language)
	}
	if len(f.AllowedAccessTiers) > 0 {
		where += ` AND (cardinality(access_tiers) = 0 OR access_tiers && ` + arg(f.AllowedAccessTiers) + `::text[])`
	}
	if f.Country != "" {
		where += ` AND NOT (` + arg(f.Country) + ` = ANY(blocked_countries))`
	}
	if f.ActiveOnly {
		where += ` AND active=true`
	}
	if cur != nil {
		updArg := arg(cur.UpdatedAt)
		sysArg := arg(cur.System)
		typeArg := arg(cur.Type)
		idArg := arg(cur.ID)
		if cur.PublishedAt != nil {
			pubArg := arg(*cur.PublishedAt)
			where += ` AND (published_at IS NULL` +
				` OR published_at < ` + pubArg + `::timestamptz` +
				` OR (published_at = ` + pubArg + `::timestamptz AND updated_at < ` + updArg + `::timestamptz)` +
				` OR (published_at = ` + pubArg + `::timestamptz AND updated_at = ` + updArg + `::timestamptz AND (system, kind, id) > (` + sysArg + `, ` + typeArg + `, ` + idArg + `)))`
		} else {
			where += ` AND published_at IS NULL` +
				` AND (updated_at < ` + updArg + `::timestamptz` +
				` OR (updated_at = ` + updArg + `::timestamptz AND (system, kind, id) > (` + sysArg + `, ` + typeArg + `, ` + idArg + `)))`
		}
	}

	limitArg := arg(f.Limit + 1)
	rows, err := s.pool.Query(ctx,
		`SELECT `+itemColumns+` FROM `+s.items+` WHERE `+where+` ORDER BY published_at DESC NULLS LAST, updated_at DESC, system ASC, kind ASC, id ASC LIMIT `+limitArg,
		args...,
	)
	if err != nil {
		return page, fmt.Errorf("catalog: list: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.Item, error) {
		return scanItem(row)
	})
	if err != nil {
		return page, fmt.Errorf("catalog: list scan: %w", err)
	}
	if len(items) > f.Limit {
		items = items[:f.Limit]
		page.NextCursor = catalog.EncodeListCursor(scope, fp, items[f.Limit-1])
		page.HasMore = true
	}
	if items == nil {
		items = []catalog.Item{}
	}
	page.Items = items
	return page, nil
}
