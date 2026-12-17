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
	if activity.SegmentOf("video") != activity.Video {
		t.Fatalf("SegmentOf(video) = %q, want video", activity.SegmentOf("video"))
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

	// Unified ClickHouse mapping (#42): non-content events (e.g. checkout_paid)
	// also map cleanly to ClickHouse activity rows with signal/action/currency/amount.
	paidVal := 19.99
	paidRow, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:         "site-a",
		Event:         behavior.KindCheckoutPaid,
		UserID:        userUUID.String(),
		Value:         &paidVal,
		ValueCurrency: "USD",
	}, now)
	if !ok {
		t.Fatal("expected checkout_paid to map to unified ClickHouse activity row")
	}
	if paidRow.Action != activity.ActionConversion || paidRow.Event != string(behavior.KindCheckoutPaid) ||
		paidRow.Signal != string(behavior.SignalConversion) || paidRow.Currency != "USD" ||
		!almostEqual(paidRow.Amount, 19.99) || paidRow.EventID == "" {
		t.Fatalf("unexpected checkout_paid row: %+v", paidRow)
	}
	// When no user properties and no _meta fields are present, Properties is empty string "".
	if paidRow.Properties != "" {
		t.Fatalf("expected empty Properties for metadata-free checkout_paid, got %q", paidRow.Properties)
	}
}

func TestFromBehaviorEventWithSchemaPropertyMapSignFromValueAndMeta(t *testing.T) {
	userUUID := uuid.MustParse("4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")
	contentUUID := uuid.MustParse("11111111-2222-4333-8444-555555555555")
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	sc, err := behavior.NewSchema(behavior.SchemaSpec{
		Rules: []behavior.EventRule{
			{
				Event:               "lesson_finished",
				Signal:              behavior.SignalProgress,
				Completed:           true,
				ExtractReadingState: true,
				PropertyMap: &behavior.PropertyMap{
					Current:  "sec_pos",
					Furthest: "sec_max",
					Length:   "sec_total",
					ActiveMS: "watch_ms",
					Unit:     "metric",
					Domain:   "site_host",
					Language: "lang_code",
				},
			},
			{
				Event:         "story_rated",
				Signal:        behavior.SignalPositive,
				Action:        activity.ActionReaction,
				Weight:        3.0,
				SignFromValue: true,
				PropertyMap:   &behavior.PropertyMap{Value: "dir", Reason: "why"},
			},
		},
	})
	if err != nil {
		t.Fatalf("NewSchema: %v", err)
	}

	// Custom PropertyMap + Completed auto-fills Furthest = Length when Furthest == 0.
	row, rule, ok := activity.FromBehaviorEventWithSchema(sc, behavior.EventInput{
		Scope:             "site-a",
		Event:             "lesson_finished",
		UserID:            userUUID.String(),
		Subject:           &behavior.Subject{System: "lms", Type: "video", ID: contentUUID.String()},
		IdempotencyKey:    "idem_lesson_1",
		RequestID:         "req_custom_42",
		SignedIn:          true,
		Country:           "US",
		DeviceClass:       behavior.DeviceDesktop,
		Path:              "/courses/go",
		ProductKey:        "pro_plan",
		UTMSource:         "newsletter",
		UTMCampaign:       "launch",
		Properties: map[string]any{
			"sec_pos":   90,
			"sec_total": 120,
			"watch_ms":  45000,
			"metric":    "second",
			"site_host": "learn.example",
			"lang_code": "EN",
			"cta":       "next_lesson",
			"_meta":     map[string]any{"si": false, "cc": "SPOOF"}, // must be stripped
		},
	}, now)
	if !ok || !rule.ExtractReadingState {
		t.Fatalf("FromBehaviorEventWithSchema(lesson_finished) ok=%v rule=%+v", ok, rule)
	}
	if row.Action != activity.ActionProgress || row.Event != "lesson_finished" || row.Signal != "progress" ||
		row.Current != 90 || row.Length != 120 || row.Furthest != 120 || row.ActiveMS != 45000 ||
		row.Unit != "second" || row.Domain != "learn.example" || row.Language != "en" {
		t.Fatalf("PropertyMap / Completed mismatch: %+v", row)
	}

	// _meta round-trip preserves dimensions and strips caller-spoofed _meta.
	userProps, meta := activity.DecodeEventProperties(row.Properties)
	if userProps["cta"] != "next_lesson" {
		t.Fatalf("userProps = %+v, want cta=next_lesson", userProps)
	}
	if _, leaked := userProps["_meta"]; leaked {
		t.Fatal("_meta must never leak into decoded userProps")
	}
	if !meta.SignedIn || meta.Country != "US" || meta.DeviceClass != behavior.DeviceDesktop ||
		meta.Path != "/courses/go" || meta.ProductKey != "pro_plan" ||
		meta.UTMSource != "newsletter" || meta.UTMCampaign != "launch" ||
		meta.IdempotencyKey != "idem_lesson_1" || meta.RequestID != "req_custom_42" ||
		meta.SubjectSystem != "lms" {
		t.Fatalf("decoded meta mismatch: %+v", meta)
	}

	// SignFromValue negative (-1), positive (+1), and clear (0).
	for _, tc := range []struct {
		dir  int
		want int8
	}{
		{1, 1},
		{-1, -1},
		{0, 0},
	} {
		r, _, ok := activity.FromBehaviorEventWithSchema(sc, behavior.EventInput{
			Scope:      "site-a",
			Event:      "story_rated",
			UserID:     userUUID.String(),
			Properties: map[string]any{"dir": tc.dir, "why": "not_into"},
		}, now)
		if !ok || r.Value != tc.want || r.Reason != "not_into" {
			t.Fatalf("SignFromValue(dir=%d) = val=%d reason=%q ok=%v, want val=%d", tc.dir, r.Value, r.Reason, ok, tc.want)
		}
	}

	// search_result_clicked maps to ActionOpen with ExtractReadingState=false and preserves RequestID/Position/Surface.
	pos := 2
	clickRow, clickRule, ok := activity.FromBehaviorEventWithSchema(nil, behavior.EventInput{
		Scope:     "site-a",
		Event:     behavior.KindSearchResultClicked,
		UserID:    userUUID.String(),
		ItemID:    contentUUID.String(),
		RequestID: "req_search_1",
		Position:  &pos,
		Surface:   "search_results",
	}, now)
	if !ok || clickRule.ExtractReadingState || clickRow.Action != activity.ActionOpen ||
		clickRow.Position != 2 || clickRow.Surface != "search_results" || clickRow.RequestID != activity.RequestUUID("req_search_1") {
		t.Fatalf("search_result_clicked row=%+v rule=%+v ok=%v", clickRow, clickRule, ok)
	}
}

func TestBookmarkOutcome(t *testing.T) {
	if activity.DefaultThresholds.SecondTime != 400*time.Millisecond {
		t.Fatalf("DefaultThresholds.SecondTime = %v, want 400ms", activity.DefaultThresholds.SecondTime)
	}
	cases := []struct {
		unit            string
		furthest, total uint32
		want            int16
	}{
		{activity.UnitPage, 10, 10, activity.OutcomeComplete},
		{activity.UnitPage, 12, 10, activity.OutcomeComplete},
		{activity.UnitPage, 9, 10, activity.OutcomeGood},
		{activity.UnitPage, 3, 10, activity.OutcomeGood},
		{activity.UnitPage, 2, 10, activity.OutcomeNeutral},
		{activity.UnitPage, 0, 0, activity.OutcomeNeutral},
		{activity.UnitSecond, 90, 100, activity.OutcomeComplete},
		{activity.UnitSecond, 89, 100, activity.OutcomeGood},
		{activity.UnitSecond, 30, 100, activity.OutcomeGood},
		{activity.UnitSecond, 29, 100, activity.OutcomeNeutral},
	}
	for _, tc := range cases {
		if got := activity.BookmarkOutcome(tc.unit, tc.furthest, tc.total); got != tc.want {
			t.Errorf("BookmarkOutcome(%q, %d, %d) = %d, want %d", tc.unit, tc.furthest, tc.total, got, tc.want)
		}
	}
}

func TestVersionIDExtractionMergeAndDrop(t *testing.T) {
	userID := uuid.MustParse("4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f")
	contentA := uuid.MustParse("11111111-2222-4333-8444-555555555555")
	contentB := uuid.MustParse("22222222-2222-4333-8444-555555555555")
	t1 := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	t2 := t1.Add(time.Minute)

	// 1. FromBehaviorEvent extracts version_id and bounds it to 128 bytes.
	longVer := strings.Repeat("v", 200)
	row, ok := activity.FromBehaviorEvent(behavior.EventInput{
		Scope:  "site-a",
		Event:  behavior.KindContentProgress,
		UserID: userID.String(),
		Subject: &behavior.Subject{
			System: "contentkit",
			Type:   "gallery",
			ID:     contentA.String(),
		},
		Properties: map[string]any{
			"version_id": "  " + longVer + "  ",
			"furthest":   4,
			"current":    4,
			"length":     10,
			"unit":       "page",
		},
	}, t1)
	if !ok {
		t.Fatal("FromBehaviorEvent = false")
	}
	if len(row.VersionID) != activity.MaxVersionIDBytes {
		t.Fatalf("len(row.VersionID) = %d, want %d", len(row.VersionID), activity.MaxVersionIDBytes)
	}

	// 2. ReadingStateExtractor keeps latest non-empty VersionID by timestamp,
	//    and Drop() prevents buffered ticks from resurrecting on Flush.
	sink := newFakeReadingStateSink()
	ex := activity.NewReadingStateExtractor(sink, activity.WithReadingStateFlushInterval(time.Hour))

	// Newer tick with v2 arrives first, then out-of-order earlier tick with v1 -> v2 must win!
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          t2,
		Action:      activity.ActionProgress,
		ContentKind: "gallery",
		ContentID:   contentA,
		VersionID:   "ver-2",
		Furthest:    5,
		Current:     5,
		Length:      10,
		Unit:        activity.UnitPage,
	})
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          t1,
		Action:      activity.ActionOpen,
		ContentKind: "gallery",
		ContentID:   contentA,
		VersionID:   "ver-1",
	})
	// Also buffer contentB, then Drop(contentB) before Flush -> only contentA flushes!
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject:     userID,
		At:          t2,
		Action:      activity.ActionProgress,
		ContentKind: "gallery",
		ContentID:   contentB,
		VersionID:   "ver-b",
		Furthest:    3,
		Current:     3,
		Length:      10,
		Unit:        activity.UnitPage,
	})
	ex.Drop("site-a", userID, contentB)
	if err := ex.Flush(t.Context()); err != nil {
		t.Fatalf("Flush: %v", err)
	}
	deltas := sink.byScope["site-a"]
	if len(deltas) != 1 || deltas[0].ContentID != contentA || deltas[0].VersionID != "ver-2" {
		t.Fatalf("deltas = %+v, want single delta for contentA with VersionID=ver-2", deltas)
	}

	// Empty contentIDs Drop() clears ALL buffered entries for (scope, userID) without affecting other users.
	otherUser := uuid.MustParse("99999999-2222-4333-8444-555555555555")
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject: userID, At: t2, Action: activity.ActionOpen, ContentID: contentA, VersionID: "ver-a2",
	})
	ex.RecordSignedInRow("site-a", userID, activity.Row{
		Subject: userID, At: t2, Action: activity.ActionOpen, ContentID: contentB, VersionID: "ver-b2",
	})
	ex.RecordSignedInRow("site-a", otherUser, activity.Row{
		Subject: otherUser, At: t2, Action: activity.ActionOpen, ContentID: contentA, VersionID: "ver-other",
	})
	ex.Drop("site-a", userID)
	if err := ex.Flush(t.Context()); err != nil {
		t.Fatalf("Flush after clear Drop: %v", err)
	}
	deltas = sink.byScope["site-a"]
	if len(deltas) != 2 || deltas[1].UserID != otherUser {
		t.Fatalf("after Drop(all for userID), deltas = %+v, want only otherUser added", deltas)
	}
}

func TestReadingStateCursorValidation(t *testing.T) {
	uid := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	norm, err := activity.ValidateListReadingStateOptions("site-a", uid, activity.ListReadingStateOptions{
		ContentKind: "gallery",
		Limit:       25,
	})
	if err != nil {
		t.Fatalf("ValidateListReadingStateOptions: %v", err)
	}
	cur := activity.EncodeReadingStateListCursor("site-a", norm.Filter, &now, "cid-1")
	if _, err := activity.ValidateListReadingStateOptions("site-a", uid, activity.ListReadingStateOptions{
		ContentKind: "gallery",
		Limit:       25,
		Cursor:      cur,
	}); err != nil {
		t.Fatalf("valid cursor rejected: %v", err)
	}
	// Cross-scope replay must fail.
	if _, err := activity.ValidateListReadingStateOptions("site-b", uid, activity.ListReadingStateOptions{
		ContentKind: "gallery",
		Cursor:      cur,
	}); !errors.Is(err, activity.ErrInvalid) {
		t.Fatalf("cross-scope cursor err = %v, want ErrInvalid", err)
	}
	// Filter mismatch must fail.
	if _, err := activity.ValidateListReadingStateOptions("site-a", uid, activity.ListReadingStateOptions{
		ContentKind: "video",
		Cursor:      cur,
	}); !errors.Is(err, activity.ErrInvalid) {
		t.Fatalf("filter-mismatch cursor err = %v, want ErrInvalid", err)
	}

	chgCur := activity.EncodeReadingStateChangeCursor("site-a", uid, 42)
	chgNorm, err := activity.ValidateListReadingStateChangesOptions("site-a", activity.ListReadingStateChangesOptions{
		UserID: uid,
		Cursor: chgCur,
	})
	if err != nil || chgNorm.Cursor == nil || chgNorm.Cursor.Seq != 42 {
		t.Fatalf("ValidateListReadingStateChangesOptions = (%+v, %v), want seq=42", chgNorm, err)
	}
	if _, err := activity.ValidateListReadingStateChangesOptions("site-a", activity.ListReadingStateChangesOptions{
		Cursor: chgCur, // missing user_id filter bound into cursor
	}); !errors.Is(err, activity.ErrInvalid) {
		t.Fatalf("user-mismatch change cursor err = %v, want ErrInvalid", err)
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

	// Unified ClickHouse routing (#42): ALL valid browser events (including cta_clicked
	// and search_result_clicked) route to ActivityWriter with ZERO Postgres writes,
	// while ReadingStateExtractor only extracts events with ExtractReadingState=true!
	w = post(`{"event":"cta_clicked","surface":"upgrade_banner"}`)
	if w.Code != http.StatusAccepted {
		t.Fatalf("cta_clicked = %d (%s), want 202", w.Code, w.Body.String())
	}
	w = post(`{"event":"search_result_clicked","item_id":"` + contentID + `","request_id":"req_s1","position":1,"surface":"search"}`)
	if w.Code != http.StatusAccepted {
		t.Fatalf("search_result_clicked = %d (%s), want 202", w.Code, w.Body.String())
	}
	if len(rec.recorded) != 0 {
		t.Fatalf("expected 0 Postgres behavior_events writes when ActivityWriter attached, got %+v", rec.recorded)
	}
	if len(aw.rows["site-a"]) != 3 {
		t.Fatalf("ActivityWriter rows = %d, want 3 (content_progress + cta_clicked + search_result_clicked)", len(aw.rows["site-a"]))
	}
	if aw.rows["site-a"][1].Action != activity.ActionStep || aw.rows["site-a"][1].Event != "cta_clicked" {
		t.Fatalf("unexpected cta_clicked row: %+v", aw.rows["site-a"][1])
	}
	if aw.rows["site-a"][2].Action != activity.ActionOpen || aw.rows["site-a"][2].Position != 1 {
		t.Fatalf("unexpected search_result_clicked row: %+v", aw.rows["site-a"][2])
	}
	// Flush ReadingStateExtractor again: search_result_clicked has ExtractReadingState=false so no new delta!
	if err := rs.Flush(t.Context()); err != nil {
		t.Fatalf("rs.Flush 2: %v", err)
	}
	if len(sink.byScope["site-a"]) != 1 {
		t.Fatalf("search_result_clicked should not trigger ReadingStateExtractor, deltas=%+v", sink.byScope["site-a"])
	}
}

func TestWithActivityAndReadingStateCombinedSinglePass(t *testing.T) {
	userID := uuid.NewString()
	contentID := uuid.NewString()
	rec := &fakeBehaviorRecorder{}
	aw := &fakeActivityWriter{}
	sink := newFakeReadingStateSink()
	rs := activity.NewReadingStateExtractor(sink)
	reg := behavior.NewSchemaRegistry(nil, nil)

	h := behavior.Handler(
		rec,
		func(_ *http.Request) (behavior.Viewer, error) {
			return behavior.Viewer{Scope: "site-a", UserID: userID}, nil
		},
		behavior.WithEventSchemaRegistry(reg),
		activity.WithActivityAndReadingStateRegistry(aw, rs, reg),
	)

	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(
		`{"event":"content_progress","subject":{"system":"contentkit","type":"gallery","id":"`+contentID+`"},"properties":{"furthest":6,"current":6,"length":10,"unit":"page"}}`,
	))
	req.Header.Set("Content-Type", "application/json")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("combined router status = %d (%s), want 202", w.Code, w.Body.String())
	}
	if len(rec.recorded) != 0 {
		t.Fatalf("expected 0 Postgres writes, got %d", len(rec.recorded))
	}
	if len(aw.rows["site-a"]) != 1 || aw.rows["site-a"][0].Action != activity.ActionProgress {
		t.Fatalf("unexpected ActivityWriter rows: %+v", aw.rows["site-a"])
	}
	if err := rs.Flush(t.Context()); err != nil {
		t.Fatalf("rs.Flush: %v", err)
	}
	if len(sink.byScope["site-a"]) != 1 || sink.byScope["site-a"][0].Outcome != activity.OutcomeGood {
		t.Fatalf("unexpected ReadingState deltas: %+v", sink.byScope["site-a"])
	}
}
