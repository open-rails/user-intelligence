// Package activity defines User Intelligence's pure-Go content activity log
// domain, outcome value model, ClickHouse storage contracts, behavioral bridge,
// and compact reading_state ETL signal extractor. It has zero database driver
// dependencies.
package activity

import (
	"fmt"
	"strings"
	"time"

	"github.com/google/uuid"
)

// Actions an activity row records.
const (
	ActionOpen       = "open"
	ActionProgress   = "progress"
	ActionReaction   = "reaction"
	ActionFavorite   = "favorite"
	ActionHide       = "hide"
	ActionSearch     = "search"
	ActionConversion = "conversion"
	ActionStep       = "step"
)

// Units of a progress row's points.
const (
	UnitPage   = "page"
	UnitSecond = "second"
)

// Access values of a row besides an account's claimed tiers.
const (
	AccessAnonymous = "anonymous"
	AccessAccount   = "account"
)

// Read classes, worst to best.
const (
	ClassNone     = ""
	ClassBounce   = "bounce"
	ClassNeutral  = "neutral"
	ClassGood     = "good"
	ClassComplete = "complete"
)

// Reactions an outcome carries: the day's last one.
const (
	ReactionNone     = ""
	ReactionLike     = "like"
	ReactionDislike  = "dislike"
	ReactionFavorite = "favorite"
	ReactionHidden   = "hidden"
)

// Row is one activity row matching the ClickHouse activity log schema.
type Row struct {
	Subject     uuid.UUID
	At          time.Time
	Action      string
	ContentKind string
	ContentID   uuid.UUID
	VersionID   string
	Domain      string
	Language    string
	Access      string
	UTCOffset   int16
	RequestID   uuid.UUID
	Surface     string
	Position    uint16
	ActiveMS    uint32
	Furthest    uint32
	Current     uint32
	Length      uint32
	Unit        string
	Value       int8
	Reason      string
	Query       string
	Results     []uuid.UUID
	EventID     string
	Event       string
	Signal      string
	Currency    string
	Amount      float64
	Properties  string
}

// Thresholds classify a person × content × day by the fraction read, so a
// 5-page and a 200-page gallery are judged alike. They are the outcome
// query's parameters and can be retuned.
type Thresholds struct {
	// BounceActive: a bounce is nothing past the first page (any point of a
	// video), less active time than this and no reaction.
	BounceActive time.Duration
	// GoodFraction of the pages or of the video, at the minimum pace.
	GoodFraction float64
	// CompleteFraction of a video; a gallery is complete at its last page.
	CompleteFraction float64
	// PageTime and SecondTime are the minimum active time per page and per
	// second of video reached, so flipping or seeking ahead doesn't count.
	PageTime, SecondTime time.Duration
}

// DefaultThresholds are the starting classification thresholds. SecondTime is
// 400ms so legitimate 2x video playback (with heartbeat rounding) still passes
// the pace guard while instant seek-cheating remains blocked.
var DefaultThresholds = Thresholds{
	BounceActive:     10 * time.Second,
	GoodFraction:     0.3,
	CompleteFraction: 0.9,
	PageTime:         1500 * time.Millisecond,
	SecondTime:       400 * time.Millisecond,
}

// WithDefaults fills any unset (<= 0) threshold fields from DefaultThresholds.
func (t Thresholds) WithDefaults() Thresholds {
	if t.BounceActive <= 0 {
		t.BounceActive = DefaultThresholds.BounceActive
	}
	if t.GoodFraction <= 0 {
		t.GoodFraction = DefaultThresholds.GoodFraction
	}
	if t.CompleteFraction <= 0 {
		t.CompleteFraction = DefaultThresholds.CompleteFraction
	}
	if t.PageTime <= 0 {
		t.PageTime = DefaultThresholds.PageTime
	}
	if t.SecondTime <= 0 {
		t.SecondTime = DefaultThresholds.SecondTime
	}
	return t
}

// OutcomesQuery configures ClickHouse OutcomesWithQuery with optional per-kind
// Thresholds overrides (falling back to Thresholds, then DefaultThresholds).
type OutcomesQuery struct {
	Scope          string
	Thresholds     Thresholds
	KindThresholds map[string]Thresholds
	Subjects       []uuid.UUID
	Links          []Link
	From, To       time.Time
}

// Link maps an anonymous subject to the account it signed in as: its rows
// count as the account's.
type Link struct {
	Anonymous uuid.UUID
	Account   uuid.UUID
}

// Outcome is one person × content × day.
type Outcome struct {
	Person      uuid.UUID
	Day         time.Time
	ContentKind string
	ContentID   uuid.UUID
	// FirstAt and LastAt span its open and progress rows; zero for a day
	// with only a reaction.
	FirstAt, LastAt time.Time
	ActiveMS        uint64
	Furthest        uint32
	// Position is the current point of the day's last progress report that had
	// one. It is zero when none did.
	Position    uint32
	HasProgress bool
	Length      uint32
	Unit        string
	Class       string
	Reaction    string
	Reason      string
}

// Event is one raw row of a person's timeline.
type Event struct {
	Person    uuid.UUID
	At        time.Time
	Action    string
	ContentID uuid.UUID
	Query     string
	UTCOffset int16
	// Surface is an open's: the list it came from.
	Surface string
}

// SubjectDay is a subject with rows on a UTC day.
type SubjectDay struct {
	Subject uuid.UUID
	Day     time.Time
	// Last is the subject's latest activity that day.
	Last time.Time
}

// DailyRow is one aggregated content_daily rollup row.
type DailyRow struct {
	Domain      string
	Language    string
	Day         time.Time
	ContentKind string
	ContentID   uuid.UUID
	Audience    bool
	Class       string
	Reaction    string
	Reason      string
	People      uint32
	Generation  time.Time
}

// AudienceRow is one aggregated audience_daily rollup row.
type AudienceRow struct {
	Domain     string
	Language   string
	Day        time.Time
	Access     string
	People     uint32
	Generation time.Time
}

// Audience says who is in the audience of the day's contents that carry
// polarizing tags; every reader of any other content is. A reader who
// disliked a content as not into its tag is outside it either way.
type Audience struct {
	// Polarizing are the day's contents carrying polarizing tags.
	Polarizing []uuid.UUID
	// In are their readers in their audience.
	In []PersonContent
}

// PersonContent is a person and a content item.
type PersonContent struct {
	Person    uuid.UUID
	ContentID uuid.UUID
}

// PopularityQuery sums content_daily for one site over windows that end
// together.
type PopularityQuery struct {
	// Domain and Language are the site; an empty Language spans the domain.
	Domain, Language string
	// Windows are the first UTC days of the windows summed; each runs to
	// Until (exclusive). Ignored when AllTime is true.
	Windows []time.Time
	Until   time.Time
	// AllTime, when true, sums across every available content_daily partition
	// (no day lower bound, using each day's latest generation) and returns a
	// single score slot per content item.
	AllTime bool
	// Quality is q by content kind and outcome (outcomevalue keys); only
	// these kinds are summed.
	Quality map[string]map[string]float64
	// Strong is the |q| from which a person-day is a strong positive or
	// negative.
	Strong float64
	// Gated are the days contents were open only to tiers.
	Gated []GatedDays
}

// GatedDays are UTC days [From, Until) a content was open only to Tiers.
// Each day's sum scales by the site's active people over the active people
// holding one of them.
type GatedDays struct {
	ContentID   string
	From, Until time.Time
	Tiers       []string
}

// ContentPopularity is one content's sums, one per window in the query's
// order.
type ContentPopularity struct {
	ContentKind, ContentID string
	// Score is Σ q over its person-days, gated days scaled; Audience the
	// same over readers in its audience.
	Score, Audience []float64
	// Opens are its person-days with a read class.
	Opens []uint64
	// Positive and Negative are its person-days with q at least Strong or
	// at most -Strong.
	Positive, Negative []uint64
}

// ErasureReport describes one erasure replay.
type ErasureReport struct {
	// Remaining counts what is still to erase per store after the pass; every
	// value is zero when erasure is complete.
	Remaining map[string]uint64
}

// Complete reports whether nothing remains to erase.
func (r ErasureReport) Complete() bool {
	for _, n := range r.Remaining {
		if n > 0 {
			return false
		}
	}
	return true
}

// SchemaMismatchError lists every difference between the live ClickHouse
// database and the schema this library version requires.
type SchemaMismatchError struct {
	Database string
	Problems []string
}

func (e *SchemaMismatchError) Error() string {
	return fmt.Sprintf("activity: database %q is incompatible with this user-intelligence version: %s",
		e.Database, strings.Join(e.Problems, "; "))
}

func utcDay(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}
