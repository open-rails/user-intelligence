package catalog

import (
	"context"
	"crypto/md5"
	"encoding/hex"
	"fmt"
	"math"
	"math/rand/v2"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

type memItemKey struct {
	scope  string
	system string
	kind   string
	id     string
}

// MemoryStore is a thread-safe in-memory implementation of Store and
// LifecycleStore intended for unit tests and local harnesses.
type MemoryStore struct {
	mu    sync.RWMutex
	items map[memItemKey]Item
	now   func() time.Time
}

var (
	_ Store          = (*MemoryStore)(nil)
	_ LifecycleStore = (*MemoryStore)(nil)
	_ IDListStore    = (*MemoryStore)(nil)
)

// NewMemoryStore constructs an empty in-memory catalog.Store.
func NewMemoryStore() *MemoryStore {
	return &MemoryStore{
		items: make(map[memItemKey]Item),
		now:   time.Now,
	}
}

// WithNow overrides the timestamp clock used for UpdatedAt on Upsert/SetActive.
func (m *MemoryStore) WithNow(now func() time.Time) *MemoryStore {
	if now != nil {
		m.mu.Lock()
		m.now = now
		m.mu.Unlock()
	}
	return m
}

func (m *MemoryStore) nowLocked() time.Time {
	if m.now != nil {
		return m.now().UTC().Truncate(time.Microsecond)
	}
	return time.Now().UTC().Truncate(time.Microsecond)
}

func cloneItem(it Item) Item {
	it.Aliases = slices.Clone(it.Aliases)
	it.Tags = slices.Clone(it.Tags)
	it.Creators = slices.Clone(it.Creators)
	it.AccessTiers = slices.Clone(it.AccessTiers)
	it.BlockedCountries = slices.Clone(it.BlockedCountries)
	if it.Facets != nil {
		f := make(map[string][]string, len(it.Facets))
		for k, v := range it.Facets {
			f[k] = slices.Clone(v)
		}
		it.Facets = f
	}
	if it.NumericFacets != nil {
		nf := make(map[string]float64, len(it.NumericFacets))
		for k, v := range it.NumericFacets {
			nf[k] = v
		}
		it.NumericFacets = nf
	}
	if it.Card != nil {
		it.Card = CloneMap(it.Card)
	}
	if it.Metadata != nil {
		it.Metadata = CloneMap(it.Metadata)
	}
	if it.PublishedAt != nil {
		ts := *it.PublishedAt
		it.PublishedAt = &ts
	}
	return it
}

func (m *MemoryStore) Upsert(_ context.Context, scope string, items ...Item) error {
	scope, err := ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(items) == 0 {
		return nil
	}
	if len(items) > MaxBatchSize {
		return fmt.Errorf("%w: batch exceeds %d items", ErrInvalid, MaxBatchSize)
	}
	valid := make([]Item, len(items))
	for i, raw := range items {
		it, err := ValidateItem(raw)
		if err != nil {
			return fmt.Errorf("item %d: %w", i, err)
		}
		it.Scope = scope
		valid[i] = it
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.items == nil {
		m.items = make(map[memItemKey]Item, len(valid))
	}
	now := m.nowLocked()
	for _, it := range valid {
		if it.UpdatedAt.IsZero() {
			it.UpdatedAt = now
		}
		k := memItemKey{scope: scope, system: it.System, kind: it.Type, id: it.ID}
		m.items[k] = cloneItem(it)
	}
	return nil
}

func (m *MemoryStore) Delete(_ context.Context, scope string, refs ...DeleteRef) error {
	scope, err := ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	if len(refs) > MaxBatchSize {
		return fmt.Errorf("%w: batch exceeds %d refs", ErrInvalid, MaxBatchSize)
	}
	valid := make([]DeleteRef, len(refs))
	for i, ref := range refs {
		v, err := ValidateDeleteRef(ref)
		if err != nil {
			return fmt.Errorf("ref %d: %w", i, err)
		}
		valid[i] = v
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ref := range valid {
		delete(m.items, memItemKey{scope: scope, system: ref.System, kind: ref.Type, id: ref.ID})
	}
	return nil
}

func (m *MemoryStore) SetActive(_ context.Context, scope string, active bool, refs ...DeleteRef) error {
	scope, err := ValidateScope(scope)
	if err != nil {
		return err
	}
	if len(refs) == 0 {
		return nil
	}
	if len(refs) > MaxBatchSize {
		return fmt.Errorf("%w: batch exceeds %d refs", ErrInvalid, MaxBatchSize)
	}
	valid := make([]DeleteRef, len(refs))
	for i, ref := range refs {
		v, err := ValidateDeleteRef(ref)
		if err != nil {
			return fmt.Errorf("ref %d: %w", i, err)
		}
		valid[i] = v
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	now := m.nowLocked()
	for _, ref := range valid {
		k := memItemKey{scope: scope, system: ref.System, kind: ref.Type, id: ref.ID}
		if it, ok := m.items[k]; ok {
			it.Active = active
			it.UpdatedAt = now
			m.items[k] = it
		}
	}
	return nil
}

func (m *MemoryStore) Get(_ context.Context, scope, system, itemType, id string) (Item, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return Item{}, err
	}
	ref, err := ValidateDeleteRef(DeleteRef{System: system, Type: itemType, ID: id})
	if err != nil {
		return Item{}, err
	}
	m.mu.RLock()
	it, ok := m.items[memItemKey{scope: scope, system: ref.System, kind: ref.Type, id: ref.ID}]
	m.mu.RUnlock()
	if !ok {
		return Item{}, ErrNotFound
	}
	return cloneItem(it), nil
}

func matchesListFilter(it Item, f ListFilter, excludeSet map[string]struct{}) bool {
	if f.ActiveOnly && !it.Active {
		return false
	}
	if f.System != "" && it.System != f.System {
		return false
	}
	if f.Type != "" && it.Type != f.Type {
		return false
	}
	if _, ex := excludeSet[it.ID]; ex {
		return false
	}
	if f.Language != "" && !strings.EqualFold(it.Language, f.Language) {
		return false
	}
	for _, wantTag := range f.Tags {
		if !slices.Contains(it.Tags, wantTag) {
			return false
		}
	}
	if len(f.Creators) > 0 {
		matched := false
		for _, c := range it.Creators {
			if slices.Contains(f.Creators, c) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	if len(f.AllowedAccessTiers) > 0 && len(it.AccessTiers) > 0 {
		overlap := false
		for _, tier := range it.AccessTiers {
			if slices.Contains(f.AllowedAccessTiers, tier) {
				overlap = true
				break
			}
		}
		if !overlap {
			return false
		}
	}
	if f.Country != "" && slices.Contains(it.BlockedCountries, f.Country) {
		return false
	}
	if f.Filter != nil && !f.Filter.Matches(it) {
		return false
	}
	return true
}

func compareNewest(a, b Item) bool {
	var pa, pb time.Time
	if a.PublishedAt != nil {
		pa = *a.PublishedAt
	}
	if b.PublishedAt != nil {
		pb = *b.PublishedAt
	}
	if !pa.Equal(pb) {
		return pa.After(pb)
	}
	if !a.UpdatedAt.Equal(b.UpdatedAt) {
		return a.UpdatedAt.After(b.UpdatedAt)
	}
	if a.System != b.System {
		return a.System < b.System
	}
	if a.Type != b.Type {
		return a.Type < b.Type
	}
	return a.ID < b.ID
}

func sortBrowseItems(items []Item, sortMode, randomSeed string) error {
	switch sortMode {
	case "", "newest":
		sort.Slice(items, func(i, j int) bool { return compareNewest(items[i], items[j]) })
	case "oldest":
		sort.Slice(items, func(i, j int) bool {
			a, b := items[i], items[j]
			if (a.PublishedAt != nil) != (b.PublishedAt != nil) {
				return a.PublishedAt != nil
			}
			if a.PublishedAt != nil && b.PublishedAt != nil && !a.PublishedAt.Equal(*b.PublishedAt) {
				return a.PublishedAt.Before(*b.PublishedAt)
			}
			if !a.UpdatedAt.Equal(b.UpdatedAt) {
				return a.UpdatedAt.Before(b.UpdatedAt)
			}
			if a.System != b.System {
				return a.System < b.System
			}
			if a.Type != b.Type {
				return a.Type < b.Type
			}
			return a.ID < b.ID
		})
	case "title":
		sort.Slice(items, func(i, j int) bool {
			ti := strings.ToLower(strings.TrimSpace(items[i].Title))
			tj := strings.ToLower(strings.TrimSpace(items[j].Title))
			if ti != tj {
				return ti < tj
			}
			if items[i].System != items[j].System {
				return items[i].System < items[j].System
			}
			if items[i].Type != items[j].Type {
				return items[i].Type < items[j].Type
			}
			return items[i].ID < items[j].ID
		})
	case "random":
		if randomSeed != "" {
			hashes := make([]string, len(items))
			for i, it := range items {
				sum := md5.Sum([]byte(randomSeed + ":" + it.System + ":" + it.Type + ":" + it.ID))
				hashes[i] = hex.EncodeToString(sum[:])
			}
			order := make([]int, len(items))
			for i := range order {
				order[i] = i
			}
			sort.Slice(order, func(i, j int) bool { return hashes[order[i]] < hashes[order[j]] })
			reordered := make([]Item, len(items))
			for i, idx := range order {
				reordered[i] = items[idx]
			}
			copy(items, reordered)
		} else {
			rand.Shuffle(len(items), func(i, j int) { items[i], items[j] = items[j], items[i] })
		}
	default:
		if strings.HasPrefix(sortMode, "numeric:") {
			parts := strings.Split(sortMode, ":")
			if len(parts) == 3 && ValidKey(parts[1]) && (parts[2] == "asc" || parts[2] == "desc") {
				key, desc := parts[1], parts[2] == "desc"
				sort.Slice(items, func(i, j int) bool {
					vi, oki := memNumericFacet(items[i], key)
					vj, okj := memNumericFacet(items[j], key)
					if oki != okj {
						return oki
					}
					if oki && vi != vj {
						if desc {
							return vi > vj
						}
						return vi < vj
					}
					return compareNewest(items[i], items[j])
				})
				return nil
			}
		}
		return fmt.Errorf("%w: unsupported browse sort %q", ErrInvalid, sortMode)
	}
	return nil
}

func memNumericFacet(it Item, key string) (float64, bool) {
	if it.NumericFacets == nil {
		return 0, false
	}
	v, ok := it.NumericFacets[key]
	if !ok || math.IsNaN(v) || math.IsInf(v, 0) {
		return 0, false
	}
	return v, true
}

func (m *MemoryStore) List(_ context.Context, scope string, filter ListFilter) (ItemPage, error) {
	page := ItemPage{Items: []Item{}}
	scope, err := ValidateScope(scope)
	if err != nil {
		return page, err
	}
	f, err := ValidateListFilter(filter)
	if err != nil {
		return page, err
	}
	fp := ListFilterFingerprint(f)
	var cur *ListCursor
	if f.Cursor != "" {
		c, cerr := DecodeListCursor(f.Cursor, scope, fp)
		if cerr != nil {
			return page, cerr
		}
		cur = &c
	}

	m.mu.RLock()
	matched := make([]Item, 0, len(m.items))
	for k, it := range m.items {
		if k.scope != scope {
			continue
		}
		if !matchesListFilter(it, f, nil) {
			continue
		}
		matched = append(matched, cloneItem(it))
	}
	m.mu.RUnlock()

	sort.Slice(matched, func(i, j int) bool { return compareNewest(matched[i], matched[j]) })
	if cur != nil {
		curItem := Item{PublishedAt: cur.PublishedAt, UpdatedAt: cur.UpdatedAt, System: cur.System, Type: cur.Type, ID: cur.ID}
		idx := 0
		for idx < len(matched) && !compareNewest(curItem, matched[idx]) {
			idx++
		}
		matched = matched[idx:]
	}
	if len(matched) > f.Limit {
		matched = matched[:f.Limit]
		page.NextCursor = EncodeListCursor(scope, fp, matched[f.Limit-1])
		page.HasMore = true
	}
	page.Items = matched
	return page, nil
}

func (m *MemoryStore) ListByIDs(_ context.Context, scope string, ids []string, filter ListFilter) ([]Item, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	if len(ids) == 0 {
		return []Item{}, nil
	}
	if len(ids) > MaxListByIDs {
		return nil, fmt.Errorf("%w: ids exceeds %d entries", ErrInvalid, MaxListByIDs)
	}
	idSet := make(map[string]struct{}, len(ids))
	for _, raw := range ids {
		if id := strings.TrimSpace(raw); id != "" {
			idSet[id] = struct{}{}
		}
	}
	f, err := ValidateListFilter(filter)
	if err != nil {
		return nil, err
	}
	m.mu.RLock()
	out := make([]Item, 0, len(idSet))
	for k, it := range m.items {
		if k.scope != scope {
			continue
		}
		if _, wanted := idSet[it.ID]; !wanted {
			continue
		}
		if !matchesListFilter(it, f, nil) {
			continue
		}
		out = append(out, cloneItem(it))
	}
	m.mu.RUnlock()
	return out, nil
}

func (m *MemoryStore) ListKinds(_ context.Context, scope, system string) ([]string, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return nil, err
	}
	system = strings.TrimSpace(system)
	if system != "" && !ValidKey(system) {
		return nil, fmt.Errorf("%w: invalid system %q", ErrInvalid, system)
	}
	m.mu.RLock()
	seen := make(map[string]struct{})
	for k, it := range m.items {
		if k.scope != scope || !it.Active {
			continue
		}
		if system != "" && it.System != system {
			continue
		}
		seen[it.Type] = struct{}{}
	}
	m.mu.RUnlock()
	kinds := make([]string, 0, len(seen))
	for k := range seen {
		kinds = append(kinds, k)
	}
	slices.Sort(kinds)
	return kinds, nil
}

// ListCatalogIDs returns a keyset-paginated page of catalog item IDs ordered by
// id ASC for stale-item reconciliation.
func (m *MemoryStore) ListCatalogIDs(_ context.Context, q ListCatalogIDsQuery) (ListCatalogIDsResult, error) {
	res := ListCatalogIDsResult{IDs: []string{}}
	q, err := ValidateListCatalogIDsQuery(q)
	if err != nil {
		return res, err
	}

	m.mu.RLock()
	seen := make(map[string]struct{})
	for k, it := range m.items {
		if k.scope != q.Scope {
			continue
		}
		if !q.IncludeUnpublished && !it.Active {
			continue
		}
		if q.System != "" && it.System != q.System {
			continue
		}
		if q.ItemType != "" && it.Type != q.ItemType {
			continue
		}
		if q.AfterID != "" && it.ID <= q.AfterID {
			continue
		}
		seen[it.ID] = struct{}{}
	}
	m.mu.RUnlock()

	ids := make([]string, 0, len(seen))
	for id := range seen {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	if len(ids) > q.Limit {
		ids = ids[:q.Limit]
		res.HasMore = true
		res.NextAfterID = ids[q.Limit-1]
	}
	res.IDs = ids
	return res, nil
}

func (m *MemoryStore) filterForBrowse(scope string, q BrowseQuery, allowZeroLimit bool) ([]Item, BrowseQuery, error) {
	scope, err := ValidateScope(scope)
	if err != nil {
		return nil, q, err
	}
	limitForFilter := q.Limit
	if allowZeroLimit && limitForFilter == 0 {
		limitForFilter = DefaultListLimit
	}
	lf, err := ValidateListFilter(ListFilter{
		System:             q.System,
		Type:               q.Type,
		Tags:               q.Tags,
		Creators:           q.Creators,
		Language:           q.Language,
		AllowedAccessTiers: q.AllowedAccessTiers,
		Country:            q.Country,
		Filter:             q.Filter,
		ActiveOnly:         true,
		Limit:              limitForFilter,
	})
	if err != nil {
		return nil, q, err
	}
	if q.Offset < 0 || q.Offset > MaxOffset {
		return nil, q, fmt.Errorf("%w: offset must be 0-%d", ErrInvalid, MaxOffset)
	}
	if len(q.ExcludeIDs) > MaxBrowseExcludeIDs {
		return nil, q, fmt.Errorf("%w: exclude_ids exceeds %d entries", ErrInvalid, MaxBrowseExcludeIDs)
	}
	facets, err := ValidateFacetsRequested(q.FacetsRequested)
	if err != nil {
		return nil, q, err
	}
	q.FacetsRequested = facets
	if !allowZeroLimit || q.Limit != 0 {
		q.Limit = lf.Limit
	}
	excl := make(map[string]struct{}, len(q.ExcludeIDs))
	for _, id := range q.ExcludeIDs {
		if id = strings.TrimSpace(id); id != "" {
			excl[id] = struct{}{}
		}
	}

	m.mu.RLock()
	matched := make([]Item, 0, len(m.items))
	for k, it := range m.items {
		if k.scope != scope {
			continue
		}
		if !matchesListFilter(it, lf, excl) {
			continue
		}
		matched = append(matched, cloneItem(it))
	}
	m.mu.RUnlock()
	return matched, q, nil
}

func (m *MemoryStore) Browse(_ context.Context, scope string, q BrowseQuery) (BrowseResult, error) {
	matched, q, err := m.filterForBrowse(scope, q, false)
	if err != nil {
		return BrowseResult{Items: []Item{}}, err
	}
	if err := sortBrowseItems(matched, q.Sort, q.RandomSeed); err != nil {
		return BrowseResult{Items: []Item{}}, err
	}
	total := len(matched)
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = ComputeFacetCounts(matched, q.FacetsRequested)
	}
	var pageItems []Item
	if q.Offset < len(matched) {
		end := q.Offset + q.Limit
		if end > len(matched) {
			end = len(matched)
		}
		pageItems = matched[q.Offset:end]
	} else {
		pageItems = []Item{}
	}
	hasMore := q.Offset+len(pageItems) < total
	if q.NoCount && len(q.FacetsRequested) == 0 {
		total = 0
	}
	return BrowseResult{
		Items:       pageItems,
		Total:       total,
		HasMore:     hasMore,
		FacetCounts: facetCounts,
	}, nil
}

func (m *MemoryStore) CountAndFacets(_ context.Context, scope string, q BrowseQuery) (int, map[string][]FacetCount, error) {
	matched, q, err := m.filterForBrowse(scope, q, true)
	if err != nil {
		return 0, nil, err
	}
	var facetCounts map[string][]FacetCount
	if len(q.FacetsRequested) > 0 {
		facetCounts = ComputeFacetCounts(matched, q.FacetsRequested)
	}
	return len(matched), facetCounts, nil
}
