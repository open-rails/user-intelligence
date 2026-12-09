package journey

import (
	"errors"
	"math"
	"strings"
	"testing"
	"time"
)

func boolPtr(v bool) *bool { return &v }

func TestValidateFunnelSlug(t *testing.T) {
	valid := []string{
		"a",
		"a1",
		"subscribe-flow",
		"signup_flow",
		"paywall-cta-v2",
		strings.Repeat("a", MaxFunnelSlugBytes),
	}
	for _, s := range valid {
		got, err := ValidateFunnelSlug(s)
		if err != nil {
			t.Errorf("ValidateFunnelSlug(%q) unexpected error: %v", s, err)
		}
		if got != s {
			t.Errorf("ValidateFunnelSlug(%q) = %q", s, got)
		}
	}

	invalid := []string{
		"",
		" ",
		" subscribe-flow",
		"subscribe-flow ",
		"Subscribe-Flow",
		"subscribe flow",
		"subscribe/flow",
		"-leading",
		"trailing-",
		"_leading",
		"trailing_",
		"bad.dot",
		strings.Repeat("a", MaxFunnelSlugBytes+1),
	}
	for _, s := range invalid {
		if _, err := ValidateFunnelSlug(s); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateFunnelSlug(%q): got %v, want ErrInvalid", s, err)
		}
	}
}

func TestValidateFunnelDefinition(t *testing.T) {
	baseDef := func() FunnelDefinition {
		return FunnelDefinition{
			Scope:         " site-a ",
			Slug:          "subscribe-flow",
			Name:          " Subscribe Funnel ",
			Description:   " Tracks landing to paid checkout ",
			WindowSeconds: 86400,
			Steps: []FunnelStepDef{
				{Name: " Visited /subscribe ", Event: KindPageViewed, Path: " /subscribe* "},
				{Name: "Clicked Annual Buy", Event: KindCTAClicked, CTA: " buy_clicked ", ProductKey: " pro-annual ", SignedIn: boolPtr(false)},
				{Name: "Completed Checkout", Event: KindCheckoutPaid},
			},
		}
	}

	def := baseDef()
	got, err := ValidateFunnelDefinition(def)
	if err != nil {
		t.Fatalf("ValidateFunnelDefinition failed: %v", err)
	}
	if got.Scope != "site-a" || got.Name != "Subscribe Funnel" || got.Description != "Tracks landing to paid checkout" {
		t.Fatalf("unexpected normalized definition: %+v", got)
	}
	if got.Steps[0].Name != "Visited /subscribe" || got.Steps[0].Path != "/subscribe*" {
		t.Fatalf("unexpected normalized step 0: %+v", got.Steps[0])
	}
	if got.Steps[1].CTA != "buy_clicked" || got.Steps[1].ProductKey != "pro-annual" || got.Steps[1].SignedIn == nil || *got.Steps[1].SignedIn {
		t.Fatalf("unexpected normalized step 1: %+v", got.Steps[1])
	}
	// Mutating original SignedIn pointer must not mutate normalized copy.
	*def.Steps[1].SignedIn = true
	if *got.Steps[1].SignedIn {
		t.Fatal("normalized step SignedIn aliased caller pointer")
	}

	// Exactly 2 steps and exactly 10 steps must succeed.
	twoSteps := baseDef()
	twoSteps.Steps = twoSteps.Steps[:2]
	if _, err := ValidateFunnelDefinition(twoSteps); err != nil {
		t.Fatalf("2-step funnel should be valid: %v", err)
	}
	tenSteps := baseDef()
	tenSteps.Steps = make([]FunnelStepDef, MaxFunnelSteps)
	for i := range tenSteps.Steps {
		tenSteps.Steps[i] = FunnelStepDef{Name: "Step", Event: KindPageViewed}
	}
	if _, err := ValidateFunnelDefinition(tenSteps); err != nil {
		t.Fatalf("10-step funnel should be valid: %v", err)
	}
	// Unified behavioral event names (snake_case and dotted) are accepted on steps.
	unifiedDef := baseDef()
	unifiedDef.Steps = []FunnelStepDef{
		{Name: "Searched", Event: EventKind("search_performed")},
		{Name: "Purchased", Event: EventKind("commerce.purchase")},
	}
	if _, err := ValidateFunnelDefinition(unifiedDef); err != nil {
		t.Fatalf("unified event funnel should be valid: %v", err)
	}

	cases := map[string]func(*FunnelDefinition){
		"empty scope":           func(d *FunnelDefinition) { d.Scope = "  " },
		"bad slug":              func(d *FunnelDefinition) { d.Slug = "Bad Slug" },
		"empty name":            func(d *FunnelDefinition) { d.Name = "   " },
		"long name":             func(d *FunnelDefinition) { d.Name = strings.Repeat("a", MaxFunnelNameBytes+1) },
		"long description":      func(d *FunnelDefinition) { d.Description = strings.Repeat("d", MaxFunnelDescriptionBytes+1) },
		"negative window":       func(d *FunnelDefinition) { d.WindowSeconds = -1 },
		"excessive window":      func(d *FunnelDefinition) { d.WindowSeconds = MaxFunnelWindowSeconds + 1 },
		"0 steps":               func(d *FunnelDefinition) { d.Steps = nil },
		"1 step":                func(d *FunnelDefinition) { d.Steps = d.Steps[:1] },
		"11 steps":              func(d *FunnelDefinition) { d.Steps = make([]FunnelStepDef, MaxFunnelSteps+1) },
		"empty step name":       func(d *FunnelDefinition) { d.Steps[0].Name = "" },
		"invalid step event":    func(d *FunnelDefinition) { d.Steps[0].Event = EventKind("Bad Event!") },
		"short step event":      func(d *FunnelDefinition) { d.Steps[0].Event = EventKind("a") },
		"bare wildcard path":    func(d *FunnelDefinition) { d.Steps[0].Path = "*" },
		"mid wildcard path":     func(d *FunnelDefinition) { d.Steps[0].Path = "/a/*/b" },
		"double wildcard path":  func(d *FunnelDefinition) { d.Steps[0].Path = "/pricing**" },
		"nul byte in path":      func(d *FunnelDefinition) { d.Steps[0].Path = "/sub\x00" },
		"long cta":              func(d *FunnelDefinition) { d.Steps[1].CTA = strings.Repeat("c", MaxFunnelCTABytes+1) },
		"nul byte in cta":       func(d *FunnelDefinition) { d.Steps[1].CTA = "buy\x00now" },
		"long step product_key": func(d *FunnelDefinition) { d.Steps[1].ProductKey = strings.Repeat("p", MaxProductKeyBytes+1) },
	}
	for name, mutate := range cases {
		d := baseDef()
		mutate(&d)
		if _, err := ValidateFunnelDefinition(d); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestValidateEvaluateFunnelParams(t *testing.T) {
	t0 := time.Date(2026, 12, 6, 10, 0, 0, 0, time.UTC)
	validSteps := []FunnelStepDef{
		{Name: "Landing", Event: KindPageViewed, Path: "/subscribe"},
		{Name: "Paid", Event: KindCheckoutPaid},
	}

	// Saved slug mode.
	p, err := ValidateEvaluateFunnelParams(EvaluateFunnelParams{
		Scope:   "site-a",
		Slug:    "subscribe-flow",
		From:    t0,
		To:      t0.Add(time.Hour),
		Grain:   "HOUR",
		Country: "us",
	})
	if err != nil {
		t.Fatalf("saved slug params failed: %v", err)
	}
	if p.Grain != "hour" || p.Country != "US" {
		t.Fatalf("unexpected normalized params: %+v", p)
	}

	// Inline steps mode.
	p, err = ValidateEvaluateFunnelParams(EvaluateFunnelParams{
		Scope:         "site-a",
		Steps:         validSteps,
		WindowSeconds: 3600,
		Grain:         "day",
	})
	if err != nil {
		t.Fatalf("inline steps params failed: %v", err)
	}
	if len(p.Steps) != 2 || p.WindowSeconds != 3600 {
		t.Fatalf("unexpected normalized inline params: %+v", p)
	}

	badCases := map[string]EvaluateFunnelParams{
		"neither slug nor steps": {Scope: "site-a"},
		"both slug and steps":    {Scope: "site-a", Slug: "subscribe-flow", Steps: validSteps},
		"invalid slug":           {Scope: "site-a", Slug: "Bad Slug"},
		"invalid inline steps":   {Scope: "site-a", Steps: validSteps[:1]},
		"negative window":        {Scope: "site-a", Slug: "subscribe-flow", WindowSeconds: -10},
		"excessive window":       {Scope: "site-a", Slug: "subscribe-flow", WindowSeconds: MaxFunnelWindowSeconds + 1},
		"from equals to":         {Scope: "site-a", Slug: "subscribe-flow", From: t0, To: t0},
		"from after to":          {Scope: "site-a", Slug: "subscribe-flow", From: t0.Add(time.Minute), To: t0},
		"hourly range > 31d":     {Scope: "site-a", Slug: "subscribe-flow", Grain: "hour", From: t0, To: t0.Add(MaxHourlyFunnelRange + time.Hour)},
		"daily range > 366d":     {Scope: "site-a", Slug: "subscribe-flow", Grain: "day", From: t0, To: t0.Add(MaxFunnelRange + 24*time.Hour)},
		"bad grain":              {Scope: "site-a", Slug: "subscribe-flow", Grain: "week"},
		"bad country":            {Scope: "site-a", Slug: "subscribe-flow", Country: "USA"},
	}
	for name, tc := range badCases {
		if _, err := ValidateEvaluateFunnelParams(tc); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestComputeEvaluatedSteps(t *testing.T) {
	defs := []FunnelStepDef{
		{Name: "Visit", Event: KindPageViewed},
		{Name: "Click", Event: KindCTAClicked},
		{Name: "Pay", Event: KindCheckoutPaid},
	}

	got := ComputeEvaluatedSteps(defs, []int64{100, 40, 10})
	if len(got) != 3 {
		t.Fatalf("len = %d, want 3", len(got))
	}
	checkStep := func(idx int, actors, dropCount int64, fromPrev, overall, dropRate float64) {
		t.Helper()
		s := got[idx]
		if s.Index != idx || s.Name != defs[idx].Name || s.Event != defs[idx].Event {
			t.Errorf("step %d metadata mismatch: %+v", idx, s)
		}
		if s.Actors != actors || s.DropoffCount != dropCount {
			t.Errorf("step %d counts = (actors=%d, drop=%d), want (%d, %d)", idx, s.Actors, s.DropoffCount, actors, dropCount)
		}
		if math.Abs(s.FromPrevRate-fromPrev) > 1e-9 || math.Abs(s.OverallRate-overall) > 1e-9 || math.Abs(s.DropoffRate-dropRate) > 1e-9 {
			t.Errorf("step %d rates = (fromPrev=%v, overall=%v, drop=%v), want (%v, %v, %v)",
				idx, s.FromPrevRate, s.OverallRate, s.DropoffRate, fromPrev, overall, dropRate)
		}
	}
	checkStep(0, 100, 0, 1.0, 1.0, 0.0)
	checkStep(1, 40, 60, 0.4, 0.4, 0.6)
	checkStep(2, 10, 30, 0.25, 0.1, 0.75)

	// Zero actors everywhere should produce 0 rates without NaN.
	zero := ComputeEvaluatedSteps(defs, []int64{0, 0, 0})
	for i, s := range zero {
		if s.Actors != 0 || s.FromPrevRate != 0 || s.OverallRate != 0 || s.DropoffCount != 0 || s.DropoffRate != 0 {
			t.Errorf("zero step %d unexpected: %+v", i, s)
		}
	}
}
