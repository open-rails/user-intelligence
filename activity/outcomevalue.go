package activity

import "maps"

// Outcome value model ported verbatim from contentkit v0.158.0
// (internal/outcomevalue/outcomevalue.go): what each outcome of a read is
// worth — P(sequel), the probability that the person would read a sequel,
// remake or enhanced version, per segment and outcome, and q, its place from
// -1 to +1 around the segment's base rate.

// Segments, by a content kind's presentation.
const (
	Gallery = "gallery"
	Video   = "video"
	Post    = "post"
)

// Segments are every segment, in seed order.
var Segments = []string{Gallery, Video, Post}

// SegmentOf is the segment of a content kind with this presentation.
func SegmentOf(presentation string) string {
	switch presentation {
	case "player", "video":
		return Video
	case "post":
		return Post
	}
	return Gallery
}

// Outcome value keys. A person-day's outcome is the day's last reaction, keyed
// with its reason when one was given ("dislike:not_into"), else its read class.
const (
	// OutcomeBase is the segment's rate with no information; its q is 0.
	OutcomeBase = "base"
)

// Dislike reasons. NotInto names a tag and puts the reader outside the
// gallery's audience for it; the others count for everyone.
const (
	BadArt     = "bad_art"
	BadStory   = "bad_story"
	NotInto    = "not_into"
	Misleading = "misleading"
	Other      = "other"
)

// Keyed is a reaction's outcome key with its reason.
func Keyed(reaction, reason string) string {
	if reason == "" {
		return reaction
	}
	return reaction + ":" + reason
}

// BaseRate is the starting guess of a segment's P(sequel).
const BaseRate = 0.25

// guesses are the starting P(sequel) of every outcome.
var guesses = map[string]float64{
	OutcomeBase:                 BaseRate,
	ClassBounce:                 0.05,
	ClassNeutral:                0.15,
	ClassGood:                   0.40,
	ClassComplete:               0.60,
	ReactionLike:                0.70,
	ReactionFavorite:            0.90,
	ReactionHidden:              0,
	ReactionDislike:             0.05,
	Keyed(ReactionDislike, BadArt):     0.05,
	Keyed(ReactionDislike, BadStory):   0.05,
	Keyed(ReactionDislike, Misleading): 0.05,
	Keyed(ReactionDislike, NotInto):    0,
	Keyed(ReactionDislike, Other):      0.05,
}

// Q places p around the base rate b: (p-b)/(1-b) at or above it, (p-b)/b
// below. A loved read is +1, an ordinary one 0, a rejected one -1.
func Q(p, b float64) float64 {
	if b <= 0 || b >= 1 {
		return 0
	}
	if p >= b {
		return (p - b) / (1 - b)
	}
	return (p - b) / b
}

// OutcomeValueRow is one outcome_values row.
type OutcomeValueRow struct {
	Segment, Outcome string
	PSequel, Q       float64
}

// Seed is every segment's starting rows, to insert with fitted_at NULL.
func Seed() []OutcomeValueRow {
	var out []OutcomeValueRow
	for _, segment := range Segments {
		for _, outcome := range outcomeKeys() {
			p := guesses[outcome]
			out = append(out, OutcomeValueRow{Segment: segment, Outcome: outcome, PSequel: p, Q: Q(p, BaseRate)})
		}
	}
	return out
}

func outcomeKeys() []string {
	out := []string{
		OutcomeBase,
		ClassBounce,
		ClassNeutral,
		ClassGood,
		ClassComplete,
		ReactionLike,
		ReactionFavorite,
		ReactionHidden,
		ReactionDislike,
	}
	for _, reason := range []string{BadArt, BadStory, NotInto, Misleading, Other} {
		out = append(out, Keyed(ReactionDislike, reason))
	}
	return out
}

// Table is q by segment and outcome.
type Table map[string]map[string]float64

// Defaults is the table of the starting guesses.
func Defaults() Table {
	t := Table{}
	for _, r := range Seed() {
		if t[r.Segment] == nil {
			t[r.Segment] = map[string]float64{}
		}
		t[r.Segment][r.Outcome] = r.Q
	}
	return t
}

// WithOverrides returns a copy of t with fitted rows overlaid so any unseeded
// segment or outcome still falls back to its starting guess.
func (t Table) WithOverrides(rows ...OutcomeValueRow) Table {
	out := make(Table, len(t))
	for seg, m := range t {
		out[seg] = maps.Clone(m)
	}
	if out[Gallery] == nil {
		out = Defaults()
	}
	for _, r := range rows {
		if out[r.Segment] == nil {
			out[r.Segment] = maps.Clone(out[Gallery])
		}
		out[r.Segment][r.Outcome] = r.Q
	}
	return out
}

// Segment is one segment's q by outcome; an unknown segment has the
// gallery's.
func (t Table) Segment(segment string) map[string]float64 {
	if s, ok := t[segment]; ok {
		return s
	}
	return t[Gallery]
}

// Of is a person-day's q: its reaction's, with the reason when that outcome
// is known, else its class's; 0 with neither.
func (t Table) Of(segment, class, reaction, reason string) float64 {
	s := t.Segment(segment)
	if reaction != "" {
		if v, ok := s[Keyed(reaction, reason)]; ok {
			return v
		}
		if v, ok := s[reaction]; ok {
			return v
		}
	}
	return s[class]
}
