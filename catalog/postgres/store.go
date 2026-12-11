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
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

// Config binds a catalog store to a migrated PostgreSQL schema.
type Config struct {
	Schema string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
	// Now overrides the clock for tests; nil uses time.Now.
	Now func() time.Time
}

// Store persists and queries lightweight catalog items across scopes in one PostgreSQL schema.
type Store struct {
	pool      *pgxpool.Pool
	readPool  *pgxpool.Pool
	schema    string
	rawSchema string
	items     string
	now       func() time.Time

	capsMu               sync.RWMutex
	capsChecked          bool
	caps                 searchCapabilities
	pgroongaForcePrimary atomic.Bool

	// searchLexicalOnPoolFn overrides searchLexicalOnPool in whitebox tests.
	searchLexicalOnPoolFn func(ctx context.Context, pool *pgxpool.Pool, scope string, q catalog.LexicalSearchQuery, normQ string, caps searchCapabilities) ([]catalog.LexicalSearchHit, error)
}

// Compile-time checks that *Store satisfies catalog.Store,
// catalog.LifecycleStore, catalog.LexicalSearcher, catalog.IDLookupStore, and
// catalog.DiscoveryStore.
var (
	_ catalog.Store           = (*Store)(nil)
	_ catalog.LifecycleStore  = (*Store)(nil)
	_ catalog.LexicalSearcher = (*Store)(nil)
	_ catalog.IDLookupStore   = (*Store)(nil)
	_ catalog.DiscoveryStore  = (*Store)(nil)
)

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
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = pool
	}
	return &Store{
		pool:      pool,
		readPool:  readPool,
		schema:    schema,
		rawSchema: cfg.Schema,
		items:     schema + `.catalog_items`,
		now:       now,
	}, nil
}

const itemColumns = `scope,system,kind,id,title,description,aliases,tags,creators,language,access_tiers,blocked_countries,facets,numeric_facets,card,published_at,active,metadata,updated_at`

func prefixedItemColumns(alias string) string {
	cols := strings.Split(itemColumns, ",")
	for i, c := range cols {
		cols[i] = alias + "." + c
	}
	return strings.Join(cols, ",")
}

func scanItem(row pgx.Row) (catalog.Item, error) {
	return scanItemWithExtra(row)
}

func scanItemWithExtra(row pgx.Row, extra ...any) (catalog.Item, error) {
	var it catalog.Item
	var aliases, tags, creators, accessTiers, blockedCountries []string
	var facetsRaw, numFacetsRaw, cardRaw, metaRaw []byte
	dest := make([]any, 0, 19+len(extra))
	dest = append(dest,
		&it.Scope,
		&it.System,
		&it.Type,
		&it.ID,
		&it.Title,
		&it.Description,
		&aliases,
		&tags,
		&creators,
		&it.Language,
		&accessTiers,
		&blockedCountries,
		&facetsRaw,
		&numFacetsRaw,
		&cardRaw,
		&it.PublishedAt,
		&it.Active,
		&metaRaw,
		&it.UpdatedAt,
	)
	dest = append(dest, extra...)
	if err := row.Scan(dest...); err != nil {
		return catalog.Item{}, err
	}
	it.UpdatedAt = it.UpdatedAt.UTC()
	if it.PublishedAt != nil {
		ts := it.PublishedAt.UTC()
		it.PublishedAt = &ts
	}
	if len(aliases) > 0 {
		it.Aliases = aliases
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
	if len(facetsRaw) > 0 {
		var f map[string][]string
		if err := json.Unmarshal(facetsRaw, &f); err != nil {
			return catalog.Item{}, err
		}
		if len(f) > 0 {
			it.Facets = f
		}
	}
	if len(numFacetsRaw) > 0 {
		var nf map[string]float64
		if err := json.Unmarshal(numFacetsRaw, &nf); err != nil {
			return catalog.Item{}, err
		}
		if len(nf) > 0 {
			it.NumericFacets = nf
		}
	}
	if len(cardRaw) > 0 {
		var c map[string]any
		if err := json.Unmarshal(cardRaw, &c); err != nil {
			return catalog.Item{}, err
		}
		if len(c) > 0 {
			it.Card = c
		}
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
		aliases          []string
		tags             []string
		creators         []string
		accessTiers      []string
		blockedCountries []string
		facetsJSON       []byte
		numFacetsJSON    []byte
		cardJSON         []byte
		metaJSON         []byte
	}
	batchItems := make([]prepared, len(items))
	for i, raw := range items {
		valid, err := catalog.ValidateItem(raw)
		if err != nil {
			return fmt.Errorf("item %d: %w", i, err)
		}
		valid.Scope = scope
		aliases := valid.Aliases
		if aliases == nil {
			aliases = []string{}
		}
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
		facetsJSON := []byte("{}")
		if len(valid.Facets) > 0 {
			facetsJSON, err = json.Marshal(valid.Facets)
			if err != nil {
				return fmt.Errorf("item %d: %w: marshal facets: %w", i, catalog.ErrInvalid, err)
			}
		}
		numFacetsJSON := []byte("{}")
		if len(valid.NumericFacets) > 0 {
			numFacetsJSON, err = json.Marshal(valid.NumericFacets)
			if err != nil {
				return fmt.Errorf("item %d: %w: marshal numeric_facets: %w", i, catalog.ErrInvalid, err)
			}
		}
		cardJSON := []byte("{}")
		if len(valid.Card) > 0 {
			cardJSON, err = json.Marshal(valid.Card)
			if err != nil {
				return fmt.Errorf("item %d: %w: marshal card: %w", i, catalog.ErrInvalid, err)
			}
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
			aliases:          aliases,
			tags:             tags,
			creators:         creators,
			accessTiers:      accessTiers,
			blockedCountries: blockedCountries,
			facetsJSON:       facetsJSON,
			numFacetsJSON:    numFacetsJSON,
			cardJSON:         cardJSON,
			metaJSON:         metaJSON,
		}
	}

	query := `INSERT INTO ` + s.items + ` AS t (
	scope,system,kind,id,title,description,aliases,tags,creators,language,access_tiers,blocked_countries,facets,numeric_facets,card,published_at,active,metadata,updated_at
) VALUES ($1,$2,$3,$4,$5,$6,$7::text[],$8::text[],$9::text[],$10,$11::text[],$12::text[],$13::jsonb,$14::jsonb,$15::jsonb,$16,$17,$18::jsonb,$19)
ON CONFLICT (scope, system, kind, id) DO UPDATE SET
	title = EXCLUDED.title,
	description = EXCLUDED.description,
	aliases = EXCLUDED.aliases,
	tags = EXCLUDED.tags,
	creators = EXCLUDED.creators,
	language = EXCLUDED.language,
	access_tiers = EXCLUDED.access_tiers,
	blocked_countries = EXCLUDED.blocked_countries,
	facets = EXCLUDED.facets,
	numeric_facets = EXCLUDED.numeric_facets,
	card = EXCLUDED.card,
	published_at = EXCLUDED.published_at,
	active = EXCLUDED.active,
	metadata = EXCLUDED.metadata,
	updated_at = EXCLUDED.updated_at
WHERE (
	t.title,
	t.description,
	t.aliases,
	t.tags,
	t.creators,
	t.language,
	t.access_tiers,
	t.blocked_countries,
	t.facets,
	t.numeric_facets,
	t.card,
	t.published_at,
	t.active,
	t.metadata
) IS DISTINCT FROM (
	EXCLUDED.title,
	EXCLUDED.description,
	EXCLUDED.aliases,
	EXCLUDED.tags,
	EXCLUDED.creators,
	EXCLUDED.language,
	EXCLUDED.access_tiers,
	EXCLUDED.blocked_countries,
	EXCLUDED.facets,
	EXCLUDED.numeric_facets,
	EXCLUDED.card,
	EXCLUDED.published_at,
	EXCLUDED.active,
	EXCLUDED.metadata
)`

	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, p := range batchItems {
			batch.Queue(query,
				scope, p.item.System, p.item.Type, p.item.ID,
				p.item.Title, p.item.Description,
				p.aliases, p.tags, p.creators, p.item.Language,
				p.accessTiers, p.blockedCountries,
				p.facetsJSON, p.numFacetsJSON, p.cardJSON,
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

// SetActive validates every reference upfront and updates the active flag for
// up to catalog.MaxBatchSize catalog items atomically in one transaction.
// Missing items are silently ignored (idempotent).
func (s *Store) SetActive(ctx context.Context, scope string, active bool, refs ...catalog.DeleteRef) error {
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
	now := s.now().UTC().Truncate(time.Microsecond)

	query := `UPDATE ` + s.items + ` SET active=$5, updated_at=$6 WHERE scope=$1 AND system=$2 AND kind=$3 AND id=$4 AND active IS DISTINCT FROM $5`
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		batch := &pgx.Batch{}
		for _, ref := range validRefs {
			batch.Queue(query, scope, ref.System, ref.Type, ref.ID, active, now)
		}
		br := tx.SendBatch(ctx, batch)
		defer br.Close()
		for i := range validRefs {
			if _, err := br.Exec(); err != nil {
				return fmt.Errorf("catalog: set active ref %d: %w", i, err)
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
	it, err := scanItem(s.readPool.QueryRow(ctx,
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
	if f.Filter != nil {
		filterSQL, ferr := compileFilterSQL(f.Filter, arg)
		if ferr != nil {
			return page, ferr
		}
		where += ` AND ` + filterSQL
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
	rows, err := s.readPool.Query(ctx,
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

// ListByIDs hydrates up to catalog.MaxListByIDs items in scope matching ids
// AND all constraints in filter (compiled in SQL), preserving exact case on IDs.
func (s *Store) ListByIDs(ctx context.Context, scope string, ids []string, filter catalog.ListFilter) ([]catalog.Item, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return []catalog.Item{}, nil
	}
	if len(ids) > catalog.MaxListByIDs {
		return nil, fmt.Errorf("%w: ids exceeds %d entries", catalog.ErrInvalid, catalog.MaxListByIDs)
	}
	cleanIDs := make([]string, 0, len(ids))
	seen := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		id := strings.TrimSpace(raw)
		if id == "" {
			continue
		}
		if len(id) > catalog.MaxIDBytes || !utf8.ValidString(id) || strings.ContainsRune(id, 0) {
			return nil, fmt.Errorf("%w: invalid id", catalog.ErrInvalid)
		}
		if _, dup := seen[id]; dup {
			continue
		}
		seen[id] = struct{}{}
		cleanIDs = append(cleanIDs, id)
	}
	if len(cleanIDs) == 0 {
		return []catalog.Item{}, nil
	}

	f, err := catalog.ValidateListFilter(filter)
	if err != nil {
		return nil, err
	}

	args := []any{scope, cleanIDs}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := `scope=$1 AND id = ANY($2::text[])`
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
	if f.Filter != nil {
		filterSQL, ferr := compileFilterSQL(f.Filter, arg)
		if ferr != nil {
			return nil, ferr
		}
		where += ` AND ` + filterSQL
	}
	if f.ActiveOnly {
		where += ` AND active=true`
	}

	rows, err := s.readPool.Query(ctx, `SELECT `+itemColumns+` FROM `+s.items+` WHERE `+where, args...)
	if err != nil {
		return nil, fmt.Errorf("catalog: list by ids: %w", err)
	}
	items, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (catalog.Item, error) {
		return scanItem(row)
	})
	if err != nil {
		return nil, fmt.Errorf("catalog: list by ids scan: %w", err)
	}
	if items == nil {
		items = []catalog.Item{}
	}
	return items, nil
}

// ListKinds returns sorted distinct active item kinds in scope (optionally
// filtered to system) using an index-only scan on catalog_items.
func (s *Store) ListKinds(ctx context.Context, scope, system string) ([]string, error) {
	scope, err := catalog.ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	system = strings.TrimSpace(system)
	if system != "" && !catalog.ValidKey(system) {
		return nil, fmt.Errorf("%w: invalid system %q", catalog.ErrInvalid, system)
	}

	var (
		rows pgx.Rows
		qerr error
	)
	if system != "" {
		rows, qerr = s.readPool.Query(ctx,
			`SELECT DISTINCT kind FROM `+s.items+` WHERE scope=$1 AND active=true AND system=$2 ORDER BY kind ASC`,
			scope, system,
		)
	} else {
		rows, qerr = s.readPool.Query(ctx,
			`SELECT DISTINCT kind FROM `+s.items+` WHERE scope=$1 AND active=true ORDER BY kind ASC`,
			scope,
		)
	}
	if qerr != nil {
		return nil, fmt.Errorf("catalog: list kinds: %w", qerr)
	}
	kinds, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, fmt.Errorf("catalog: list kinds scan: %w", err)
	}
	if kinds == nil {
		kinds = []string{}
	}
	return kinds, nil
}
