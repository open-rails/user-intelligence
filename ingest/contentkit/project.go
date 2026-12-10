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

	tagKinds := toLowerSet(cfg.TagEntityKinds)
	creatorKinds := toLowerSet(cfg.CreatorEntityKinds)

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

	facets := make(map[string][]string)
	addFacet := func(key string, vals ...string) {
		k := strings.ToLower(strings.TrimSpace(key))
		if !catalog.ValidKey(k) {
			return
		}
		for _, raw := range vals {
			v := strings.ToLower(strings.TrimSpace(raw))
			if v == "" {
				continue
			}
			if !slices.Contains(facets[k], v) {
				facets[k] = append(facets[k], v)
			}
		}
	}

	numFacets := make(map[string]float64)
	setNumFacet := func(key string, val float64) {
		k := strings.ToLower(strings.TrimSpace(key))
		if !catalog.ValidKey(k) || math.IsNaN(val) || math.IsInf(val, 0) {
			return
		}
		numFacets[k] = val
	}

	if kind := strings.TrimSpace(card.Kind); catalog.ValidKey(kind) {
		addFacet("kind", kind)
	}
	if lang != "" {
		addFacet("language", lang)
	}
	addFacet("language", card.Version.Languages...)
	addFacet("trait", card.Version.Traits...)
	if level := strings.TrimSpace(card.Access.Level); level != "" {
		addFacet("access_level", level)
	}
	addFacet("access_tier", card.Access.Tiers...)

	var tags []string
	var creators []string
	publicEntities := make(map[string][]map[string]any, len(card.Entities))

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
			ident := strings.TrimSpace(ch.Slug)
			if ident == "" {
				ident = strings.TrimSpace(ch.Name)
			}
			if ident == "" {
				ident = strings.TrimSpace(ch.ID)
			}
			if ident != "" {
				addFacet(lowerEK, ident)
				if _, isTag := tagKinds[lowerEK]; isTag {
					tags = append(tags, ident)
				}
				if _, isCreator := creatorKinds[lowerEK]; isCreator {
					creators = append(creators, ident)
				}
			}
			if ch.ID != "" && ch.ID != ident {
				addFacet(lowerEK+"_id", ch.ID)
			}
			m := map[string]any{}
			if ch.ID != "" {
				m["id"] = ch.ID
			}
			if ch.Slug != "" {
				m["slug"] = ch.Slug
			}
			if ch.Name != "" {
				m["name"] = ch.Name
			}
			if ch.Path != "" {
				m["path"] = ch.Path
			}
			if len(m) > 0 {
				chipCards = append(chipCards, m)
			}
		}
		if len(chipCards) > 0 {
			publicEntities[ek] = chipCards
		}
	}

	if card.Channel != nil {
		if card.Channel.ID != "" {
			addFacet("channel", card.Channel.ID)
		}
		if card.Channel.Slug != "" {
			addFacet("channel_slug", card.Channel.Slug)
			creators = append(creators, card.Channel.Slug)
		} else if card.Channel.Name != "" {
			creators = append(creators, card.Channel.Name)
		}
	}

	if card.Version.Pages != nil {
		setNumFacet("pages", float64(*card.Version.Pages))
	}
	if card.Version.DurationMS != nil {
		setNumFacet("duration_ms", float64(*card.Version.DurationMS))
	}
	if card.Counts.Likes != nil {
		setNumFacet("likes", float64(*card.Counts.Likes))
	}
	if card.Counts.Dislikes != nil {
		setNumFacet("dislikes", float64(*card.Counts.Dislikes))
	}
	if card.Counts.Favorites != nil {
		setNumFacet("favorites", float64(*card.Counts.Favorites))
	}
	if card.PublishedAt != nil && !card.PublishedAt.IsZero() {
		setNumFacet("published_at_unix", float64(card.PublishedAt.UTC().Unix()))
	}

	for attrKey, attrVal := range card.Attributes {
		switch v := attrVal.(type) {
		case string:
			addFacet(attrKey, v)
		case []string:
			addFacet(attrKey, v...)
		case []any:
			for _, elem := range v {
				if s, ok := elem.(string); ok {
					addFacet(attrKey, s)
				}
			}
		case bool:
			if v {
				addFacet(attrKey, "true")
			} else {
				addFacet(attrKey, "false")
			}
		case float64:
			setNumFacet(attrKey, v)
		case float32:
			setNumFacet(attrKey, float64(v))
		case int:
			setNumFacet(attrKey, float64(v))
		case int64:
			setNumFacet(attrKey, float64(v))
		case json.Number:
			if f, err := v.Float64(); err == nil {
				setNumFacet(attrKey, f)
			}
		}
	}

	if cfg.ExtraFacets != nil {
		for k, vals := range cfg.ExtraFacets(card) {
			addFacet(k, vals...)
		}
	}
	if cfg.ExtraNumericFacets != nil {
		for k, val := range cfg.ExtraNumericFacets(card) {
			setNumFacet(k, val)
		}
	}

	// Build public non-PII rendering payload.
	publicCard := map[string]any{
		"id":    strings.TrimSpace(card.ID),
		"kind":  strings.TrimSpace(card.Kind),
		"title": strings.TrimSpace(card.Title),
	}
	if card.Code != "" {
		publicCard["code"] = card.Code
	}
	if card.Path != "" {
		publicCard["path"] = card.Path
	}
	if lang != "" {
		publicCard["language"] = lang
	}
	if excerpt := strings.TrimSpace(card.Excerpt); excerpt != "" {
		publicCard["excerpt"] = excerpt
	}
	if len(card.Cover) > 0 {
		coverCopy := make([]map[string]any, len(card.Cover))
		for i, c := range card.Cover {
			coverCopy[i] = catalog.CloneMap(c)
		}
		publicCard["cover"] = coverCopy
	}
	if card.PublishedAt != nil && !card.PublishedAt.IsZero() {
		publicCard["published_at"] = card.PublishedAt.UTC().Format(time.RFC3339)
	}
	if card.Access.Level != "" {
		publicCard["access_level"] = card.Access.Level
	}
	if len(card.Access.Tiers) > 0 {
		publicCard["access_tiers"] = append([]string(nil), card.Access.Tiers...)
	}
	if card.Version.Pages != nil {
		publicCard["pages"] = *card.Version.Pages
	}
	if card.Version.DurationMS != nil {
		publicCard["duration_ms"] = *card.Version.DurationMS
	}
	if card.Version.HasAudio {
		publicCard["has_audio"] = true
	}
	if len(card.Version.Traits) > 0 {
		publicCard["traits"] = append([]string(nil), card.Version.Traits...)
	}
	if len(card.Version.Languages) > 0 {
		publicCard["languages"] = append([]string(nil), card.Version.Languages...)
	}
	if len(publicEntities) > 0 {
		publicCard["entities"] = publicEntities
	}
	if card.Channel != nil {
		ch := map[string]any{}
		if card.Channel.ID != "" {
			ch["id"] = card.Channel.ID
		}
		if card.Channel.Slug != "" {
			ch["slug"] = card.Channel.Slug
		}
		if card.Channel.Name != "" {
			ch["name"] = card.Channel.Name
		}
		if card.Channel.Path != "" {
			ch["path"] = card.Channel.Path
		}
		if len(ch) > 0 {
			publicCard["channel"] = ch
		}
	}
	countsMap := map[string]any{}
	if card.Counts.Likes != nil {
		countsMap["likes"] = *card.Counts.Likes
	}
	if card.Counts.Dislikes != nil {
		countsMap["dislikes"] = *card.Counts.Dislikes
	}
	if card.Counts.Favorites != nil {
		countsMap["favorites"] = *card.Counts.Favorites
	}
	if len(countsMap) > 0 {
		publicCard["counts"] = countsMap
	}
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
	if len(facets) == 0 {
		facets = nil
	}
	if len(numFacets) == 0 {
		numFacets = nil
	}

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

func toLowerSet(items []string) map[string]struct{} {
	out := make(map[string]struct{}, len(items))
	for _, item := range items {
		if v := strings.ToLower(strings.TrimSpace(item)); v != "" {
			out[v] = struct{}{}
		}
	}
	return out
}
