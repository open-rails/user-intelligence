package activity_test

import (
	"context"
	"errors"
	"math"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
)

func almostEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-9
}

func TestOutcomeValueModel(t *testing.T) {
	if got := activity.Q(activity.BaseRate, activity.BaseRate); !almostEqual(got, 0) {
		t.Fatalf("Q(base, base) = %v, want 0", got)
	}
	if got := activity.Q(1.0, activity.BaseRate); !almostEqual(got, 1) {
		t.Fatalf("Q(1, base) = %v, want 1", got)
	}
	if got := activity.Q(0.0, activity.BaseRate); !almostEqual(got, -1) {
		t.Fatalf("Q(0, base) = %v, want -1", got)
	}
	if got := activity.Q(0.40, 0.25); !almostEqual(got, 0.2) {
		t.Fatalf("Q(0.40, 0.25) = %v, want 0.2", got)
	}
	if got := activity.Q(0.05, 0.25); !almostEqual(got, -0.8) {
		t.Fatalf("Q(0.05, 0.25) = %v, want -0.8", got)
	}
	if got := activity.Q(0.5, 0); got != 0 {
		t.Fatalf("Q(0.5, 0) = %v, want 0", got)
	}
	if got := activity.Q(0.5, 1); got != 0 {
		t.Fatalf("Q(0.5, 1) = %v, want 0", got)
	}

	if activity.SegmentOf("player") != activity.Video {
		t.Fatalf("SegmentOf(player) = %q, want video", activity.SegmentOf("player"))
	}
	if activity.SegmentOf("post") != activity.Post {
		t.Fatalf("SegmentOf(post) = %q, want post", activity.SegmentOf("post"))
	}
	if activity.SegmentOf("reader") != activity.Gallery {
		t.Fatalf("SegmentOf(reader) = %q, want gallery", activity.SegmentOf("reader"))
	}

	if got := activity.Keyed(activity.ReactionDislike, activity.NotInto); got != "dislike:not_into" {
		t.Fatalf("Keyed = %q, want dislike:not_into", got)
	}
	if got := activity.Keyed(activity.ReactionLike, ""); got != "like" {
		t.Fatalf("Keyed(no reason) = %q, want like", got)
	}

	seed := activity.Seed()
	// 3 segments * (9 base/class/reaction + 5 dislike reasons = 14) = 42 rows.
	if len(seed) != 42 {
		t.Fatalf("len(Seed()) = %d, want 42", len(seed))
	}

	tbl := activity.Defaults()
	if got := tbl.Of(activity.Gallery, activity.ClassComplete, "", ""); !almostEqual(got, activity.Q(0.60, activity.BaseRate)) {
		t.Fatalf("Of(complete) = %v, want %v", got, activity.Q(0.60, activity.BaseRate))
	}
	if got := tbl.Of(activity.Video, activity.ClassBounce, activity.ReactionFavorite, ""); !almostEqual(got, activity.Q(0.90, activity.BaseRate)) {
		t.Fatalf("Of(favorite overrides bounce) = %v, want %v", got, activity.Q(0.90, activity.BaseRate))
	}
	if got := tbl.Of(activity.Gallery, activity.ClassGood, activity.ReactionDislike, activity.NotInto); !almostEqual(got, -1.0) {
		t.Fatalf("Of(dislike:not_into) = %v, want -1", got)
	}
	if got := tbl.Of(activity.Gallery, activity.ClassGood, activity.ReactionDislike, "unknown_reason"); !almostEqual(got, -0.8) {
		t.Fatalf("Of(dislike fallback) = %v, want -0.8", got)
	}
	// Unknown segment falls back to gallery.
	if got := tbl.Of("custom", activity.ClassGood, "", ""); !almostEqual(got, 0.2) {
		t.Fatalf("Of(unknown segment) = %v, want 0.2", got)
	}

	over := tbl.WithOverrides(activity.OutcomeValueRow{Segment: activity.Video, Outcome: activity.ClassComplete, Q: 0.77})
	if !almostEqual(over.Of(activity.Video, activity.ClassComplete, "", ""), 0.77) {
		t.Fatalf("WithOverrides failed on video complete")
	}
	if !almostEqual(tbl.Of(activity.Video, activity.ClassComplete, "", ""), activity.Q(0.60, activity.BaseRate)) {
		t.Fatalf("WithOverrides mutated original table")
	}
}

func TestSubjectUUIDDeterminism(t *testing.T) {
	u := uuid.MustParse("4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")
	if got := activity.SubjectUUID("site-a", strings.ToUpper(u.String()), nil); got != u {
		t.Fatalf("UUID userID not preserved verbatim: got %s, want %s", got, u)
	}

	hash := behavior.HashVisitor("site-a", "vis_0123456789abcdef0123456789abcdef")
	a1 := activity.SubjectUUID("site-a", "", hash)
	a2 := activity.SubjectUUID("site-a", "", hash)
	b1 := activity.SubjectUUID("site-b", "", hash)
	if a1 == uuid.Nil || a1 != a2 {
		t.Fatalf("visitor SubjectUUID not deterministic: %s vs %s", a1, a2)
	}
	if a1 == b1 {
		t.Fatalf("visitor SubjectUUID must differ across scopes")
	}
	if got := activity.SubjectUUID("site-a", "", nil); got != uuid.Nil {
		t.Fatalf("empty identity should return uuid.Nil, got %s", got)
	}
}

func TestIsContentActivityAndFromBehaviorEvent(t *testing.T) {
	for _, k := range []behavior.Kind{
		behavior.KindContentViewed, "open",
		behavior.KindContentProgress, "progress",
		behavior.KindContentCompleted,
		behavior.KindContentReacted, "reaction",
		behavior.KindContentFavorited, "favorite",
		behavior.KindContentHidden, "hide",
		behavior.KindSearchPerformed, "search",
	} {
		if !activity.IsContentActivity(k) {
			t.Errorf("IsContentActivity(%q) = false, want true", k)
		}
	}
	for _, k := range []behavior.Kind{
		behavior.KindPageViewed,
		behavior.KindCTAClicked,
		behavior.KindAuthStarted,
		behavior.KindCheckoutPaid,
		behavior.KindContentReported,
	} {
		if activity.IsContentActivity(k) {
			t.Errorf("IsContentActivity(%q) = true, want false", k)
		}
	}

	userUUID := uuid.MustParse("4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")
	contentUUID := uuid.MustParse("11111111-2222-4333-8444-555555555555")
	reqUUID := uuid.MustParse("99999999-8888-4777-8666-555555555555")
	res1 := uuid.MustParse("aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee")
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	pos := 3
	row, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:     "site-a",
		Event:     behavior.KindContentProgress,
		UserID:    userUUID.String(),
		Subject:   &behavior.Subject{System: "contentkit", Type: "gallery", ID: contentUUID.String()},
		Surface:   "reader",
		RequestID: reqUUID.String(),
		Position:  &pos,
		Properties: map[string]any{
			"domain":     "example.test",
			"language":   "EN",
			"access":     "supporter",
			"utc_offset": -480,
			"active_ms":  25000,
			"furthest":   18,
			"current":    12,
			"length":     20,
			"unit":       "page",
		},
	}, now)
	if !ok {
		t.Fatal("FromBehaviorEvent(progress) = false")
	}
	if row.Subject != userUUID || row.ContentID != contentUUID || row.RequestID != reqUUID {
		t.Fatalf("UUID mismatch: %+v", row)
	}
	if row.Action != activity.ActionProgress || row.ContentKind != "gallery" || row.Domain != "example.test" ||
		row.Language != "en" || row.Access != "supporter" || row.UTCOffset != -480 || row.Surface != "reader" ||
		row.Position != 3 || row.ActiveMS != 25000 || row.Furthest != 18 || row.Current != 12 ||
		row.Length != 20 || row.Unit != activity.UnitPage || !row.At.Equal(now) {
		t.Fatalf("unexpected row fields: %+v", row)
	}

	// Search event mapping.
	srow, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:       "site-a",
		Event:       behavior.KindSearchPerformed,
		AnonymousID: "vis_0123456789abcdef0123456789abcdef",
		Surface:     "search_bar",
		Properties: map[string]any{
			"query":   "starlight",
			"results": []any{res1.String()},
		},
	}, now)
	if !ok {
		t.Fatal("FromBehaviorEvent(search) = false")
	}
	if srow.Action != activity.ActionSearch || srow.Access != activity.AccessAnonymous || srow.Query != "starlight" ||
		len(srow.Results) != 1 || srow.Results[0] != res1 {
		t.Fatalf("unexpected search row: %+v", srow)
	}

	// Hide defaults Value to 1 when omitted, and respects explicit 0 (unhide).
	hrow, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:  "site-a",
		Event:  behavior.KindContentHidden,
		UserID: userUUID.String(),
		ItemID: contentUUID.String(),
	}, now)
	if !ok || hrow.Action != activity.ActionHide || hrow.Value != 1 {
		t.Fatalf("hide default value = %+v (ok=%v), want Value=1", hrow, ok)
	}
	unhrow, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:      "site-a",
		Event:      behavior.KindContentHidden,
		UserID:     userUUID.String(),
		ItemID:     contentUUID.String(),
		Properties: map[string]any{"value": 0},
	}, now)
	if !ok || unhrow.Value != 0 {
		t.Fatalf("unhide explicit 0 = %+v (ok=%v), want Value=0", unhrow, ok)
	}

	// Non-content event rejected.
	if _, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:  "site-a",
		Event:  behavior.KindCheckoutPaid,
		UserID: userUUID.String(),
	}, now); ok {
		t.Fatal("expected non-content event to return false")
	}
}

func TestBookmarkOutcome(t *testing.T) {
	cases := []struct {
		unit            string
		furthest, total uint32
		want            int16
	}{
		{activity.UnitPage, 10, 10, activity.OutcomeComplete},
		{activity.UnitPage, 12, 10, activity.OutcomeComplete},
		{activity.UnitPage, 9, 10, activity.OutcomeGood},
		{activity.UnitPage, 5, 10, activity.OutcomeGood},
		{activity.UnitPage, 4, 10, activity.OutcomeNeutral},
		{activity.UnitPage, 0, 0, activity.OutcomeNeutral},
		{activity.UnitSecond, 90, 100, activity.OutcomeComplete},
		{activity.UnitSecond, 89, 100, activity.OutcomeGood},
		{activity.UnitSecond, 50, 100, activity.OutcomeGood},
		{activity.UnitSecond, 49, 100, activity.OutcomeNeutral},
	}
	for _, tc := range cases {
		if got := activity.BookmarkOutcome(tc.unit, tc.furthest, tc.total); got != tc.want {
			t.Errorf("BookmarkOutcome(%q, %d, %d) = %d, want %d", tc.unit, tc.furthest, tc.total, got, tc.want)
		}
	}
}

type fakeReadingStateSink struct {
	mu      sync.Mutex
	calls   int
	failErr error
	byScope map[string][]activity.ReadingStateDelta
	ch      chan activity.ReadingStateDelta
}

func newFakeReadingStateSink() *fakeReadingStateSink {
	return &fakeReadingStateSink{
		byScope: make(map[string][]activity.ReadingStateDelta),
		ch:      make(chan activity.ReadingStateDelta, 32),
	}
}

func (s *fakeReadingStateSink) ApplyReadingStates(_ context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.calls++
	if s.failErr != nil {
		return s.failErr
	}
	s.byScope[scope] = append(s.byScope[scope], deltas...)
	for _, d := range deltas {
		select {
		case s.ch <- d:
		default:
		}
	}
	return nil
}

func TestReadingStateExtractorCollapseWakeRetryAndDrain(t *testing.T) {
	userID := uuid.MustParse("4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")
	contentID := uuid.MustParse("11111111-2222-4333-8444-555555555555")
	day1 := time.Date(2026, 12, 8, 10, 0, 0, 0, time.UTC)
	day2 := time.Date(2026, 12, 9, 15, 0, 0, 0, time.UTC)

	sink := newFakeReadingStateSink()
	ex := activity.NewReadingStateExtractor(sink, activity.WithReadingStateFlushInterval(time.Hour))

	// Anonymous rows ignored by RecordRow.
	ex.RecordRow("site-a", activity.Row{
		Subject:   uuid.New(),
		At:        day1,
		Action:    activity.ActionOpen,
		ContentID: contentID,
		Access:    activity.AccessAnonymous,
	})
	if err := ex.Flush(t.Context()); err != nil {
		t.Fatalf("Flush empty: %v", err)
	}
	if sink.calls != 0 {
		t.Fatalf("anonymous row should not flush, calls=%d", sink.calls)
	}

	// Multiple ticks collapse into one delta: earliest Day, latest LastSeen,
	// max Outcome, max Furthest, latest Position by timestamp, latest Hidden.
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          day2,
		Action:      activity.ActionProgress,
		ContentKind: "gallery",
		ContentID:   contentID,
		Access:      activity.AccessAccount,
		Furthest:    6,
		Current:     6,
		Length:      10,
		Unit:        activity.UnitPage,
	})
	// Out-of-order earlier tick with higher Furthest (10 -> Complete) and older Current (10):
	// Earliest Day (day1) and max Furthest/Outcome win, while Position stays 6 (newer timestamp day2)!
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          day1,
		Action:      activity.ActionProgress,
		ContentKind: "gallery",
		ContentID:   contentID,
		Access:      activity.AccessAccount,
		Furthest:    10,
		Current:     10,
		Length:      10,
		Unit:        activity.UnitPage,
	})
	// Retry on sink error retains buffered delta and merges with concurrent newer update.
	sink.failErr = errors.New("postgres temporarily unavailable")
	if err := ex.Flush(t.Context()); err == nil {
		t.Fatal("expected error from failing sink")
	}
	// Newer hide arrives before retry.
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:   userID,
		At:        day2.Add(time.Minute),
		Action:    activity.ActionHide,
		ContentID: contentID,
		Value:     1,
	})
	sink.failErr = nil
	if err := ex.Flush(t.Context()); err != nil {
		t.Fatalf("Flush retry: %v", err)
	}

	deltas := sink.byScope["site-a"]
	if len(deltas) != 1 {
		t.Fatalf("got %d deltas, want 1 collapsed delta: %+v", len(deltas), deltas)
	}
	d := deltas[0]
	wantDay := time.Date(2026, 12, 8, 0, 0, 0, 0, time.UTC)
	if !d.Day.Equal(wantDay) || !d.LastSeen.Equal(day2) || d.Outcome != activity.OutcomeComplete ||
		d.Furthest != 10 || d.Position == nil || *d.Position != 6 || d.Hidden == nil || !*d.Hidden {
		t.Fatalf("unexpected collapsed delta: %+v", d)
	}
	<-sink.ch // drain delta from manual Flush above

	// Start with a very long periodic interval and prove ActionOpen wakes immediately!
	ex.Start()
	content2 := uuid.MustParse("22222222-2222-4333-8444-555555555555")
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          day2.Add(2 * time.Minute),
		Action:      activity.ActionOpen,
		ContentKind: "gallery",
		ContentID:   content2,
		Access:      activity.AccessAccount,
	})
	select {
	case got := <-sink.ch:
		if got.ContentID != content2 {
			t.Fatalf("immediate wake got content %s, want %s", got.ContentID, content2)
		}
	case <-time.After(2 * time.Second):
		t.Fatal("ActionOpen did not trigger immediate async wake")
	}

	// ActionProgress buffers without immediate wake and drains cleanly on Close.
	content3 := uuid.MustParse("33333333-2222-4333-8444-555555555555")
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          day2.Add(3 * time.Minute),
		Action:      activity.ActionProgress,
		ContentKind: "video",
		ContentID:   content3,
		Access:      activity.AccessAccount,
		Furthest:    95,
		Current:     95,
		Length:      100,
		Unit:        activity.UnitSecond,
	})
	if err := ex.Close(t.Context()); err != nil {
		t.Fatalf("Close: %v", err)
	}
	sink.mu.Lock()
	var found3 *activity.ReadingStateDelta
	for i := range sink.byScope["site-a"] {
		if sink.byScope["site-a"][i].ContentID == content3 {
			found3 = &sink.byScope["site-a"][i]
		}
	}
	sink.mu.Unlock()
	if found3 == nil || found3.Outcome != activity.OutcomeComplete {
		t.Fatalf("Close did not drain content3 progress delta: %+v", found3)
	}
}

type fakeActivityWriter struct {
	mu    sync.Mutex
	rows  map[string][]activity.Row
	start int
	close int
}

func (w *fakeActivityWriter) Add(scope string, rows ...activity.Row) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.rows == nil {
		w.rows = make(map[string][]activity.Row)
	}
	w.rows[scope] = append(w.rows[scope], rows...)
}
func (w *fakeActivityWriter) Flush(context.Context) error { return nil }
func (w *fakeActivityWriter) Start()                      { w.start++ }
func (w *fakeActivityWriter) Close(context.Context) error { w.close++; return nil }

type fakeBehaviorRecorder struct {
	recorded []behavior.EventInput
}

func (f *fakeBehaviorRecorder) Record(_ context.Context, in behavior.EventInput) (behavior.Event, error) {
	f.recorded = append(f.recorded, in)
	ev, err := behavior.Validate(in)
	if err != nil {
		return behavior.Event{}, err
	}
	ev.ID = uuid.NewString()
	ev.OccurredAt = time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	return ev, nil
}
func (f *fakeBehaviorRecorder) Identify(context.Context, string, string, string) (int64, error) {
	return 0, nil
}

func TestBehaviorHandlerActivityRouting(t *testing.T) {
	userID := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	contentID := "11111111-2222-4333-8444-555555555555"

	rec := &fakeBehaviorRecorder{}
	aw := &fakeActivityWriter{}
	sink := newFakeReadingStateSink()
	rs := activity.NewReadingStateExtractor(sink)

	h := behavior.Handler(
		rec,
		func(_ *http.Request) (behavior.Viewer, error) {
			return behavior.Viewer{Scope: "site-a", UserID: userID}, nil
		},
		activity.WithActivityWriter(aw),
		activity.WithReadingStateExtractor(rs),
	)

	post := func(body string) *httptest.ResponseRecorder {
		req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		w := httptest.NewRecorder()
		h.ServeHTTP(w, req)
		return w
	}

	// High-volume content_progress routes to ActivityWriter + ReadingStateExtractor with ZERO Postgres write.
	w := post(`{"event":"content_progress","subject":{"system":"contentkit","type":"gallery","id":"` + contentID + `"},"properties":{"furthest":5,"current":5,"length":10,"unit":"page"}}`)
	if w.Code != http.StatusAccepted {
		t.Fatalf("content_progress = %d (%s), want 202", w.Code, w.Body.String())
	}
	if len(rec.recorded) != 0 {
		t.Fatalf("content_progress wrote %d rows to Postgres, want 0", len(rec.recorded))
	}
	if len(aw.rows["site-a"]) != 1 || aw.rows["site-a"][0].Action != activity.ActionProgress {
		t.Fatalf("ActivityWriter rows = %+v", aw.rows["site-a"])
	}
	if err := rs.Flush(t.Context()); err != nil {
		t.Fatalf("rs.Flush: %v", err)
	}
	if len(sink.byScope["site-a"]) != 1 || sink.byScope["site-a"][0].Outcome != activity.OutcomeGood {
		t.Fatalf("ReadingState deltas = %+v", sink.byScope["site-a"])
	}

	// CRM/funnel cta_clicked still writes to Postgres!
	w = post(`{"event":"cta_clicked","surface":"upgrade_banner"}`)
	if w.Code != http.StatusAccepted {
		t.Fatalf("cta_clicked = %d (%s), want 202", w.Code, w.Body.String())
	}
	if len(rec.recorded) != 1 || rec.recorded[0].Event != behavior.KindCTAClicked {
		t.Fatalf("cta_clicked should write to Postgres, recorded=%+v", rec.recorded)
	}
	if len(aw.rows["site-a"]) != 1 {
		t.Fatalf("cta_clicked should not write to ActivityWriter, got %d rows", len(aw.rows["site-a"]))
	}
}
