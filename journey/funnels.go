package journey

import (
	"errors"
	"fmt"
	"regexp"
	"strings"
	"time"
	"unicode/utf8"
)

// Bounds enforced on named funnel definitions and step matchers.
const (
	MinFunnelSteps            = 2
	MaxFunnelSteps            = 10
	MaxFunnelSlugBytes        = 128
	MaxFunnelNameBytes        = 128
	MaxFunnelDescriptionBytes = 1024
	MaxFunnelStepNameBytes    = 128
	MaxFunnelCTABytes         = 128
	// MaxFunnelWindowSeconds bounds conversion windows to the 180-day linked retention ceiling.
	MaxFunnelWindowSeconds = 180 * 24 * 3600
	// MaxFunnelRange bounds overall / daily funnel query windows.
	MaxFunnelRange = 366 * 24 * time.Hour
	// MaxHourlyFunnelRange bounds hourly time-bucketed funnel queries.
	MaxHourlyFunnelRange = 31 * 24 * time.Hour
)

// ErrNotFound indicates that a requested named funnel does not exist in scope.
var ErrNotFound = errors.New("journey: not found")

var (
	funnelSlugRE = regexp.MustCompile(`^[a-z0-9]([a-z0-9_-]{0,126}[a-z0-9])?$`)
	stepEventRE  = regexp.MustCompile(`^[a-z][a-z0-9_.]{1,63}$`)
)

// FunnelStepDef defines one ordered step in a named click-funnel.
// Event is required; all non-empty matchers are AND-ed together.
type FunnelStepDef struct {
	Name       string    `json:"name"`
	Event      EventKind `json:"event"`
	Path       string    `json:"path,omitempty"`
	CTA        string    `json:"cta,omitempty"`
	ProductKey string    `json:"product_key,omitempty"`
	SignedIn   *bool     `json:"signed_in,omitempty"`
}

// FunnelDefinition is an operator-configured named click-funnel stored per scope.
type FunnelDefinition struct {
	ID            string          `json:"id"`
	Scope         string          `json:"scope"`
	Slug          string          `json:"slug"`
	Name          string          `json:"name"`
	Description   string          `json:"description,omitempty"`
	WindowSeconds int             `json:"window_seconds"`
	Steps         []FunnelStepDef `json:"steps"`
	CreatedAt     time.Time       `json:"created_at"`
	UpdatedAt     time.Time       `json:"updated_at"`
}

// EvaluateFunnelParams selects either a saved funnel by Slug or an ad-hoc
// inline Steps definition to evaluate over journey events with strict ordered
// step progression.
type EvaluateFunnelParams struct {
	Scope         string          `json:"scope"`
	Slug          string          `json:"slug,omitempty"`
	Steps         []FunnelStepDef `json:"steps,omitempty"`
	WindowSeconds int             `json:"window_seconds,omitempty"`
	From          time.Time       `json:"from,omitempty"`
	To            time.Time       `json:"to,omitempty"`
	Grain         string          `json:"grain,omitempty"` // "", "hour", or "day"
	Country       string          `json:"country,omitempty"`
	Source        string          `json:"source,omitempty"`
	Campaign      string          `json:"campaign,omitempty"`
	ProductKey    string          `json:"product_key,omitempty"`
	SignedIn      *bool           `json:"signed_in,omitempty"`
}

// EvaluatedStep reports unique actors reaching one ordered step and the
// corresponding conversion and drop-off metrics.
type EvaluatedStep struct {
	Index        int       `json:"index"`
	Name         string    `json:"name"`
	Event        EventKind `json:"event"`
	Actors       int64     `json:"actors"`
	FromPrevRate float64   `json:"from_prev_rate"`
	OverallRate  float64   `json:"overall_rate"`
	DropoffCount int64     `json:"dropoff_count"`
	DropoffRate  float64   `json:"dropoff_rate"`
}

// EvaluatedBucket is one time-bucketed slice of an EvaluatedFunnel when
// EvaluateFunnelParams.Grain is "hour" or "day".
type EvaluatedBucket struct {
	Bucket time.Time       `json:"bucket"`
	Steps  []EvaluatedStep `json:"steps"`
}

// EvaluatedFunnel is the ordered conversion result for a saved or ad-hoc funnel.
type EvaluatedFunnel struct {
	Slug          string            `json:"slug,omitempty"`
	Name          string            `json:"name,omitempty"`
	WindowSeconds int               `json:"window_seconds"`
	From          time.Time         `json:"from,omitempty"`
	To            time.Time         `json:"to,omitempty"`
	Grain         string            `json:"grain,omitempty"`
	Steps         []EvaluatedStep   `json:"steps"`
	Buckets       []EvaluatedBucket `json:"buckets,omitempty"`
}

// ValidateFunnelSlug checks that slug is a URL-safe lowercase identifier
// (1-128 chars of a-z, 0-9, '-', '_', starting and ending with alphanumeric).
func ValidateFunnelSlug(slug string) (string, error) {
	if !funnelSlugRE.MatchString(slug) {
		return "", fmt.Errorf("%w: funnel slug must be 1-%d lowercase URL-safe characters (a-z, 0-9, '-', '_')", ErrInvalid, MaxFunnelSlugBytes)
	}
	return slug, nil
}

// ValidateFunnelStep checks and normalizes a single FunnelStepDef.
func ValidateFunnelStep(step FunnelStepDef) (FunnelStepDef, error) {
	name := strings.TrimSpace(step.Name)
	if name == "" || len(name) > MaxFunnelStepNameBytes || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
		return FunnelStepDef{}, fmt.Errorf("%w: step name must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxFunnelStepNameBytes)
	}
	ev := EventKind(strings.TrimSpace(string(step.Event)))
	if !stepEventRE.MatchString(string(ev)) {
		return FunnelStepDef{}, fmt.Errorf("%w: invalid step event %q", ErrInvalid, step.Event)
	}
	path, err := validateBoundedOptional("step path", step.Path, MaxPathBytes)
	if err != nil {
		return FunnelStepDef{}, err
	}
	if path != "" && strings.Contains(path, "*") {
		if !strings.HasSuffix(path, "*") || len(path) == 1 || strings.Contains(path[:len(path)-1], "*") {
			return FunnelStepDef{}, fmt.Errorf("%w: step path wildcard '*' is only allowed as a trailing prefix suffix (e.g. \"/pricing*\")", ErrInvalid)
		}
	}
	cta, err := validateBoundedOptional("step cta", step.CTA, MaxFunnelCTABytes)
	if err != nil {
		return FunnelStepDef{}, err
	}
	productKey, err := validateBoundedOptional("step product_key", step.ProductKey, MaxProductKeyBytes)
	if err != nil {
		return FunnelStepDef{}, err
	}
	var signedIn *bool
	if step.SignedIn != nil {
		v := *step.SignedIn
		signedIn = &v
	}
	return FunnelStepDef{
		Name:       name,
		Event:      ev,
		Path:       path,
		CTA:        cta,
		ProductKey: productKey,
		SignedIn:   signedIn,
	}, nil
}

// ValidateFunnelSteps checks that steps contains between 2 and 10 valid steps.
func ValidateFunnelSteps(steps []FunnelStepDef) ([]FunnelStepDef, error) {
	if len(steps) < MinFunnelSteps || len(steps) > MaxFunnelSteps {
		return nil, fmt.Errorf("%w: funnel must define between %d and %d steps, got %d", ErrInvalid, MinFunnelSteps, MaxFunnelSteps, len(steps))
	}
	out := make([]FunnelStepDef, len(steps))
	for i, st := range steps {
		norm, err := ValidateFunnelStep(st)
		if err != nil {
			return nil, fmt.Errorf("step %d: %w", i, err)
		}
		out[i] = norm
	}
	return out, nil
}

// ValidateFunnelDefinition checks and normalizes a FunnelDefinition before persistence.
func ValidateFunnelDefinition(def FunnelDefinition) (FunnelDefinition, error) {
	scope, err := ValidateScope(def.Scope)
	if err != nil {
		return FunnelDefinition{}, err
	}
	slug, err := ValidateFunnelSlug(def.Slug)
	if err != nil {
		return FunnelDefinition{}, err
	}
	name := strings.TrimSpace(def.Name)
	if name == "" || len(name) > MaxFunnelNameBytes || !utf8.ValidString(name) || strings.ContainsRune(name, 0) {
		return FunnelDefinition{}, fmt.Errorf("%w: funnel name must be 1-%d valid UTF-8 bytes", ErrInvalid, MaxFunnelNameBytes)
	}
	desc, err := validateBoundedOptional("description", def.Description, MaxFunnelDescriptionBytes)
	if err != nil {
		return FunnelDefinition{}, err
	}
	if def.WindowSeconds < 0 || def.WindowSeconds > MaxFunnelWindowSeconds {
		return FunnelDefinition{}, fmt.Errorf("%w: window_seconds must be 0-%d", ErrInvalid, MaxFunnelWindowSeconds)
	}
	steps, err := ValidateFunnelSteps(def.Steps)
	if err != nil {
		return FunnelDefinition{}, err
	}
	return FunnelDefinition{
		ID:            def.ID,
		Scope:         scope,
		Slug:          slug,
		Name:          name,
		Description:   desc,
		WindowSeconds: def.WindowSeconds,
		Steps:         steps,
		CreatedAt:     def.CreatedAt,
		UpdatedAt:     def.UpdatedAt,
	}, nil
}

// ValidateEvaluateFunnelParams checks and normalizes an EvaluateFunnelParams request.
func ValidateEvaluateFunnelParams(p EvaluateFunnelParams) (EvaluateFunnelParams, error) {
	scope, err := ValidateScope(p.Scope)
	if err != nil {
		return EvaluateFunnelParams{}, err
	}
	hasSlug := p.Slug != ""
	hasSteps := len(p.Steps) > 0
	if !hasSlug && !hasSteps {
		return EvaluateFunnelParams{}, fmt.Errorf("%w: evaluate funnel requires either slug or inline steps", ErrInvalid)
	}
	if hasSlug && hasSteps {
		return EvaluateFunnelParams{}, fmt.Errorf("%w: specify either slug or inline steps, not both", ErrInvalid)
	}
	var slug string
	var steps []FunnelStepDef
	if hasSlug {
		slug, err = ValidateFunnelSlug(p.Slug)
		if err != nil {
			return EvaluateFunnelParams{}, err
		}
	} else {
		steps, err = ValidateFunnelSteps(p.Steps)
		if err != nil {
			return EvaluateFunnelParams{}, err
		}
	}
	if p.WindowSeconds < 0 || p.WindowSeconds > MaxFunnelWindowSeconds {
		return EvaluateFunnelParams{}, fmt.Errorf("%w: window_seconds must be 0-%d", ErrInvalid, MaxFunnelWindowSeconds)
	}
	grain := strings.ToLower(strings.TrimSpace(p.Grain))
	if grain != "" && grain != "hour" && grain != "day" {
		return EvaluateFunnelParams{}, fmt.Errorf("%w: grain must be hour, day, or empty", ErrInvalid)
	}
	if !p.From.IsZero() && !p.To.IsZero() {
		if !p.From.Before(p.To) {
			return EvaluateFunnelParams{}, fmt.Errorf("%w: from must precede to", ErrInvalid)
		}
		span := p.To.Sub(p.From)
		if grain == "hour" && span > MaxHourlyFunnelRange {
			return EvaluateFunnelParams{}, fmt.Errorf("%w: hourly funnel range must not exceed 31 days", ErrInvalid)
		}
		if span > MaxFunnelRange {
			return EvaluateFunnelParams{}, fmt.Errorf("%w: funnel range must not exceed 366 days", ErrInvalid)
		}
	}
	country, err := NormalizeCountry(p.Country)
	if err != nil {
		return EvaluateFunnelParams{}, err
	}
	source, err := validateBoundedOptional("source", p.Source, MaxAttributionBytes)
	if err != nil {
		return EvaluateFunnelParams{}, err
	}
	campaign, err := validateBoundedOptional("campaign", p.Campaign, MaxAttributionBytes)
	if err != nil {
		return EvaluateFunnelParams{}, err
	}
	productKey, err := validateBoundedOptional("product_key", p.ProductKey, MaxProductKeyBytes)
	if err != nil {
		return EvaluateFunnelParams{}, err
	}
	var from, to time.Time
	if !p.From.IsZero() {
		from = p.From.UTC()
	}
	if !p.To.IsZero() {
		to = p.To.UTC()
	}
	var signedIn *bool
	if p.SignedIn != nil {
		v := *p.SignedIn
		signedIn = &v
	}
	return EvaluateFunnelParams{
		Scope:         scope,
		Slug:          slug,
		Steps:         steps,
		WindowSeconds: p.WindowSeconds,
		From:          from,
		To:            to,
		Grain:         grain,
		Country:       country,
		Source:        source,
		Campaign:      campaign,
		ProductKey:    productKey,
		SignedIn:      signedIn,
	}, nil
}

// ComputeEvaluatedSteps turns ordered per-step unique actor counts into
// EvaluatedStep rows with conversion and drop-off metrics.
func ComputeEvaluatedSteps(defs []FunnelStepDef, counts []int64) []EvaluatedStep {
	steps := make([]EvaluatedStep, len(defs))
	var first int64
	if len(counts) > 0 {
		first = counts[0]
	}
	for i, def := range defs {
		var actors int64
		if i < len(counts) {
			actors = counts[i]
		}
		var fromPrev, overall, dropRate float64
		var dropCount int64
		if i == 0 {
			if actors > 0 {
				fromPrev = 1
				overall = 1
			}
		} else {
			prev := steps[i-1].Actors
			if prev > actors {
				dropCount = prev - actors
			}
			if prev > 0 {
				fromPrev = float64(actors) / float64(prev)
				dropRate = float64(dropCount) / float64(prev)
			}
			if first > 0 {
				overall = float64(actors) / float64(first)
			}
		}
		steps[i] = EvaluatedStep{
			Index:        i,
			Name:         def.Name,
			Event:        def.Event,
			Actors:       actors,
			FromPrevRate: fromPrev,
			OverallRate:  overall,
			DropoffCount: dropCount,
			DropoffRate:  dropRate,
		}
	}
	return steps
}
