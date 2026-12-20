package contentkit

import (
	"encoding/json"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
)

// ContentCard mirrors the public content card payload returned by ContentKit's
// GET /v1/contents endpoint without importing ContentKit's Go module.
type ContentCard struct {
	ID               string                  `json:"id"`
	Kind             string                  `json:"kind"`
	Code             string                  `json:"code,omitempty"`
	Path             string                  `json:"path,omitempty"`
	Title            string                  `json:"title"`
	Aliases          []string                `json:"aliases,omitempty"`
	Description      string                  `json:"description,omitempty"`
	Excerpt          string                  `json:"excerpt,omitempty"`
	Language         string                  `json:"language,omitempty"`
	Cover            []map[string]any        `json:"cover,omitempty"`
	Version          ContentCardVersion      `json:"version,omitempty"`
	Entities         map[string][]EntityChip `json:"entities,omitempty"`
	Channel          *ChannelCard            `json:"channel,omitempty"`
	Counts           ContentCardCounts       `json:"counts,omitempty"`
	Access           ContentCardAccess       `json:"access,omitempty"`
	PublishedAt      *time.Time              `json:"published_at,omitempty"`
	UpdatedAt        *time.Time              `json:"updated_at,omitempty"`
	Attributes       map[string]any          `json:"attributes,omitempty"`
	BlockedCountries []string                `json:"blocked_countries,omitempty"`
	Deleted          bool                    `json:"deleted,omitempty"`
	Active           *bool                   `json:"active,omitempty"`
}

// ContentCardVersion holds public version metadata on a ContentCard.
type ContentCardVersion struct {
	ID         string   `json:"id,omitempty"`
	Code       string   `json:"code,omitempty"`
	Languages  []string `json:"languages,omitempty"`
	Traits     []string `json:"traits,omitempty"`
	Label      string   `json:"label,omitempty"`
	Pages      *int     `json:"pages,omitempty"`
	DurationMS *int64   `json:"duration_ms,omitempty"`
	HasAudio   bool     `json:"has_audio,omitempty"`
}

// EntityChip names one public entity chip attached to a ContentCard.
type EntityChip struct {
	ID       string `json:"id,omitempty"`
	Slug     string `json:"slug,omitempty"`
	Name     string `json:"name,omitempty"`
	Path     string `json:"path,omitempty"`
	Position *int   `json:"position,omitempty"`
}

// ChannelCard identifies the authoring channel on a ContentCard.
type ChannelCard struct {
	ID   string `json:"id,omitempty"`
	Slug string `json:"slug,omitempty"`
	Name string `json:"name,omitempty"`
	Path string `json:"path,omitempty"`
}

// ContentCardCounts holds aggregate public engagement counters.
type ContentCardCounts struct {
	Likes     *int `json:"likes,omitempty"`
	Dislikes  *int `json:"dislikes,omitempty"`
	Favorites *int `json:"favorites,omitempty"`
}

// ContentCardAccess holds public access metadata (level and tiers).
// Per-reader entitlement decisions are never projected into the shared catalog.
type ContentCardAccess struct {
	Level string   `json:"level,omitempty"`
	Tiers []string `json:"tiers,omitempty"`
}

// ProjectCardConfig customizes ProjectCard.
type ProjectCardConfig struct {
	System             string
	TagEntityKinds     []string
	CreatorEntityKinds []string
	ExtraFacets        func(ContentCard) map[string][]string
	ExtraNumericFacets func(ContentCard) map[string]float64
	ExtraCard          func(ContentCard, map[string]any)
}

// ProjectCardOption configures ProjectCard.
type ProjectCardOption func(*ProjectCardConfig)

// WithProjectSystem overrides the catalog.Item.System (defaults to "contentkit").
func WithProjectSystem(system string) ProjectCardOption {
	return func(c *ProjectCardConfig) {
		if s := strings.TrimSpace(system); s != "" {
			c.System = s
		}
	}
}

// WithProjectTagEntityKinds overrides entity kinds mapped to catalog.Item.Tags.
func WithProjectTagEntityKinds(kinds ...string) ProjectCardOption {
	return func(c *ProjectCardConfig) {
		c.TagEntityKinds = append([]string(nil), kinds...)
	}
}

// WithProjectCreatorEntityKinds overrides entity kinds mapped to catalog.Item.Creators.
func WithProjectCreatorEntityKinds(kinds ...string) ProjectCardOption {
	return func(c *ProjectCardConfig) {
		c.CreatorEntityKinds = append([]string(nil), kinds...)
	}
}

// WithExtraFacets merges host-defined flat facets into the projected Item.
func WithExtraFacets(fn func(ContentCard) map[string][]string) ProjectCardOption {
	return func(c *ProjectCardConfig) {
		c.ExtraFacets = fn
	}
}

// WithExtraNumericFacets merges host-defined numeric facets into the projected Item.
func WithExtraNumericFacets(fn func(ContentCard) map[string]float64) ProjectCardOption {
	return func(c *ProjectCardConfig) {
		c.ExtraNumericFacets = fn
	}
}

// WithExtraCard mutates or enriches the projected public Card map.
func WithExtraCard(fn func(ContentCard, map[string]any)) ProjectCardOption {
	return func(c *ProjectCardConfig) {
		c.ExtraCard = fn
	}
}

// ProjectCard projects a public ContentKit ContentCard into a lightweight
// catalog.Item carrying Aliases, Facets, NumericFacets, and a public Card
// rendering payload (excluding any per-reader or PII fields).
func ProjectCard(card ContentCard, opts ...ProjectCardOption) catalog.Item {
	cfg := ProjectCardConfig{
		System:             DefaultSystem,
		TagEntityKinds:     []string{"tag", "tags"},
		CreatorEntityKinds: []string{"artist", "artists", "creator", "creators", "author", "authors", "circle", "circles"},
	}
	for _, opt := range opts {
		if opt != nil {
			opt(&cfg)
		}
	}

	description := strings.TrimSpace(card.Description)
	if description == "" {
		description = strings.TrimSpace(card.Excerpt)
	}
	lang := strings.ToLower(strings.TrimSpace(card.Language))
	if lang == "" && len(card.Version.Languages) > 0 {
		lang = strings.ToLower(strings.TrimSpace(card.Version.Languages[0]))
	}
	active := !card.Deleted
	if card.Active != nil {
		active = *card.Active && !card.Deleted
	}

	b := newFacetBuilder()
	if kind := strings.TrimSpace(card.Kind); catalog.ValidKey(kind) {
		b.add("kind", kind)
	}
	b.add("language", lang)
	b.add("language", card.Version.Languages...)
	b.add("trait", card.Version.Traits...)
	b.add("access_level", card.Access.Level)
	b.add("access_tier", card.Access.Tiers...)

	tags, creators, publicEntities := extractEntities(card, toLowerSet(cfg.TagEntityKinds), toLowerSet(cfg.CreatorEntityKinds), b)
	extractAttributes(card, b)

	if cfg.ExtraFacets != nil {
		for k, vals := range cfg.ExtraFacets(card) {
			b.add(k, vals...)
		}
	}
	if cfg.ExtraNumericFacets != nil {
		for k, val := range cfg.ExtraNumericFacets(card) {
			b.setNum(k, val)
		}
	}

	publicCard := buildPublicCard(card, lang, publicEntities)
	if cfg.ExtraCard != nil {
		cfg.ExtraCard(card, publicCard)
	}

	var aliases []string
	if len(card.Aliases) > 0 {
		aliases = append([]string(nil), card.Aliases...)
	}
	var pub *time.Time
	if card.PublishedAt != nil && !card.PublishedAt.IsZero() {
		ts := card.PublishedAt.UTC()
		pub = &ts
	}
	facets, numFacets := b.finish()

	return catalog.Item{
		System:           cfg.System,
		Type:             strings.TrimSpace(card.Kind),
		ID:               strings.TrimSpace(card.ID),
		Title:            strings.TrimSpace(card.Title),
		Description:      description,
		Aliases:          aliases,
		Tags:             tags,
		Creators:         creators,
		Language:         lang,
		AccessTiers:      append([]string(nil), card.Access.Tiers...),
		BlockedCountries: append([]string(nil), card.BlockedCountries...),
		Facets:           facets,
		NumericFacets:    numFacets,
		Card:             publicCard,
		PublishedAt:      pub,
		Active:           active,
	}
}

type facetBuilder struct {
	facets    map[string][]string
	numFacets map[string]float64
}

func newFacetBuilder() *facetBuilder {
	return &facetBuilder{
		facets:    make(map[string][]string),
		numFacets: make(map[string]float64),
	}
}

func (b *facetBuilder) add(key string, vals ...string) {
	k := strings.ToLower(strings.TrimSpace(key))
	if !catalog.ValidKey(k) {
		return
	}
	for _, raw := range vals {
		v := strings.ToLower(strings.TrimSpace(raw))
		if v == "" || slices.Contains(b.facets[k], v) {
			continue
		}
		b.facets[k] = append(b.facets[k], v)
	}
}

func (b *facetBuilder) setNum(key string, val float64) {
	k := strings.ToLower(strings.TrimSpace(key))
	if !catalog.ValidKey(k) || math.IsNaN(val) || math.IsInf(val, 0) {
		return
	}
	b.numFacets[k] = val
}

func (b *facetBuilder) finish() (map[string][]string, map[string]float64) {
	facets, numFacets := b.facets, b.numFacets
	if len(facets) == 0 {
		facets = nil
	}
	if len(numFacets) == 0 {
		numFacets = nil
	}
	return facets, numFacets
}

func extractEntities(card ContentCard, tagKinds, creatorKinds map[string]struct{}, b *facetBuilder) (tags, creators []string, publicEntities map[string][]map[string]any) {
	publicEntities = make(map[string][]map[string]any, len(card.Entities))
	entityKeys := make([]string, 0, len(card.Entities))
	for ek := range card.Entities {
		entityKeys = append(entityKeys, ek)
	}
	slices.Sort(entityKeys)

	for _, ek := range entityKeys {
		chips := card.Entities[ek]
		if len(chips) == 0 {
			continue
		}
		lowerEK := strings.ToLower(strings.TrimSpace(ek))
		chipCards := make([]map[string]any, 0, len(chips))
		for _, ch := range chips {
			ident := firstNonEmptyString(ch.Slug, ch.Name, ch.ID)
			if ident != "" {
				b.add(lowerEK, ident)
				if _, isTag := tagKinds[lowerEK]; isTag {
					tags = append(tags, ident)
				}
				if _, isCreator := creatorKinds[lowerEK]; isCreator {
					creators = append(creators, ident)
				}
			}
			if ch.ID != "" && ch.ID != ident {
				b.add(lowerEK+"_id", ch.ID)
			}
			if m := chipToMap(ch); len(m) > 0 {
				chipCards = append(chipCards, m)
			}
		}
		if len(chipCards) > 0 {
			publicEntities[ek] = chipCards
		}
	}

	if card.Channel != nil {
		b.add("channel", card.Channel.ID)
		b.add("channel_slug", card.Channel.Slug)
		if creator := firstNonEmptyString(card.Channel.Slug, card.Channel.Name); creator != "" {
			creators = append(creators, creator)
		}
	}
	return tags, creators, publicEntities
}

func extractAttributes(card ContentCard, b *facetBuilder) {
	if card.Version.Pages != nil {
		b.setNum("pages", float64(*card.Version.Pages))
	}
	if card.Version.DurationMS != nil {
		b.setNum("duration_ms", float64(*card.Version.DurationMS))
	}
	if card.Counts.Likes != nil {
		b.setNum("likes", float64(*card.Counts.Likes))
	}
	if card.Counts.Dislikes != nil {
		b.setNum("dislikes", float64(*card.Counts.Dislikes))
	}
	if card.Counts.Favorites != nil {
		b.setNum("favorites", float64(*card.Counts.Favorites))
	}
	if card.PublishedAt != nil && !card.PublishedAt.IsZero() {
		b.setNum("published_at_unix", float64(card.PublishedAt.UTC().Unix()))
	}

	for attrKey, attrVal := range card.Attributes {
		switch v := attrVal.(type) {
		case string:
			b.add(attrKey, v)
		case []string:
			b.add(attrKey, v...)
		case []any:
			for _, elem := range v {
				if s, ok := elem.(string); ok {
					b.add(attrKey, s)
				}
			}
		case bool:
			if v {
				b.add(attrKey, "true")
			} else {
				b.add(attrKey, "false")
			}
		case float64:
			b.setNum(attrKey, v)
		case float32:
			b.setNum(attrKey, float64(v))
		case int:
			b.setNum(attrKey, float64(v))
		case int64:
			b.setNum(attrKey, float64(v))
		case json.Number:
			if f, err := v.Float64(); err == nil {
				b.setNum(attrKey, f)
			}
		}
	}
}

type publicCardPayload struct {
	ID          string
	Kind        string
	Title       string
	Code        string
	Path        string
	Language    string
	Excerpt     string
	Cover       []map[string]any
	PublishedAt string
	AccessLevel string
	AccessTiers []string
	Pages       *int
	DurationMS  *int64
	HasAudio    bool
	Traits      []string
	Languages   []string
	Entities    map[string][]map[string]any
	Channel     map[string]any
	Counts      map[string]any
}

func (p publicCardPayload) toMap() map[string]any {
	m := map[string]any{
		"id":    p.ID,
		"kind":  p.Kind,
		"title": p.Title,
	}
	setCardString(m, "code", p.Code)
	setCardString(m, "path", p.Path)
	setCardString(m, "language", p.Language)
	setCardString(m, "excerpt", p.Excerpt)
	setCardString(m, "published_at", p.PublishedAt)
	setCardString(m, "access_level", p.AccessLevel)
	setCardStrings(m, "access_tiers", p.AccessTiers)
	setCardStrings(m, "traits", p.Traits)
	setCardStrings(m, "languages", p.Languages)
	if len(p.Cover) > 0 {
		m["cover"] = p.Cover
	}
	if p.Pages != nil {
		m["pages"] = *p.Pages
	}
	if p.DurationMS != nil {
		m["duration_ms"] = *p.DurationMS
	}
	if p.HasAudio {
		m["has_audio"] = true
	}
	if len(p.Entities) > 0 {
		m["entities"] = p.Entities
	}
	if len(p.Channel) > 0 {
		m["channel"] = p.Channel
	}
	if len(p.Counts) > 0 {
		m["counts"] = p.Counts
	}
	return m
}

func buildPublicCard(card ContentCard, lang string, publicEntities map[string][]map[string]any) map[string]any {
	p := publicCardPayload{
		ID:          strings.TrimSpace(card.ID),
		Kind:        strings.TrimSpace(card.Kind),
		Title:       strings.TrimSpace(card.Title),
		Code:        card.Code,
		Path:        card.Path,
		Language:    lang,
		Excerpt:     strings.TrimSpace(card.Excerpt),
		AccessLevel: card.Access.Level,
		AccessTiers: card.Access.Tiers,
		Pages:       card.Version.Pages,
		DurationMS:  card.Version.DurationMS,
		HasAudio:    card.Version.HasAudio,
		Traits:      card.Version.Traits,
		Languages:   card.Version.Languages,
		Entities:    publicEntities,
		Channel:     channelToMap(card.Channel),
		Counts:      countsToMap(card.Counts),
	}
	if len(card.Cover) > 0 {
		p.Cover = make([]map[string]any, len(card.Cover))
		for i, c := range card.Cover {
			p.Cover[i] = catalog.CloneMap(c)
		}
	}
	if card.PublishedAt != nil && !card.PublishedAt.IsZero() {
		p.PublishedAt = card.PublishedAt.UTC().Format(time.RFC3339)
	}
	return p.toMap()
}

func chipToMap(ch EntityChip) map[string]any {
	m := map[string]any{}
	setCardString(m, "id", ch.ID)
	setCardString(m, "slug", ch.Slug)
	setCardString(m, "name", ch.Name)
	setCardString(m, "path", ch.Path)
	return m
}

func channelToMap(ch *ChannelCard) map[string]any {
	if ch == nil {
		return nil
	}
	m := map[string]any{}
	setCardString(m, "id", ch.ID)
	setCardString(m, "slug", ch.Slug)
	setCardString(m, "name", ch.Name)
	setCardString(m, "path", ch.Path)
	return m
}

func countsToMap(c ContentCardCounts) map[string]any {
	m := map[string]any{}
	if c.Likes != nil {
		m["likes"] = *c.Likes
	}
	if c.Dislikes != nil {
		m["dislikes"] = *c.Dislikes
	}
	if c.Favorites != nil {
		m["favorites"] = *c.Favorites
	}
	return m
}

func setCardString(m map[string]any, k, v string) {
	if v != "" {
		m[k] = v
	}
}

func setCardStrings(m map[string]any, k string, vals []string) {
	if len(vals) > 0 {
		m[k] = append([]string(nil), vals...)
	}
}

func firstNonEmptyString(vals ...string) string {
	for _, v := range vals {
		if s := strings.TrimSpace(v); s != "" {
			return s
		}
	}
	return ""
}

func toLowerSet(items []string) map[string]struct{} {
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		if v := strings.ToLower(strings.TrimSpace(item)); v != "" {
			out[v] = struct{}{}
		}
	}
	return out
}
