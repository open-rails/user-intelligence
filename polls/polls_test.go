package polls

import (
	"bytes"
	"encoding/json"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"
)

const (
	testUserA = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	testQID   = "0193a6f2-0000-7000-8000-000000000010"
	testOpt1  = "0193a6f2-0000-7000-8000-000000000011"
	testOpt2  = "0193a6f2-0000-7000-8000-000000000012"
	testOpt3  = "0193a6f2-0000-7000-8000-000000000013"
)

func TestValidateCreateQuestionDefaultsAndBounds(t *testing.T) {
	in := CreateQuestionInput{
		Scope:    " site-main ",
		Question: "  Which formats do you prefer? ",
		Subject:  &Subject{System: "contentkit", Type: "post", ID: " post_42 "},
		Options: []OptionInput{
			{Label: "  Video "},
			{Label: "Audio", ImageKey: " img/audio.png "},
			{Label: "Text"},
		},
	}
	got, err := ValidateCreateQuestion(in)
	if err != nil {
		t.Fatalf("ValidateCreateQuestion failed: %v", err)
	}
	if got.Scope != "site-main" || got.Question != "Which formats do you prefer?" {
		t.Fatalf("unexpected trimmed fields: %+v", got)
	}
	if got.Language != "en" || got.MaxChoices != 1 || got.IsActive == nil || !*got.IsActive {
		t.Fatalf("unexpected defaults: %+v", got)
	}
	if got.Subject == nil || got.Subject.ID != "post_42" {
		t.Fatalf("unexpected subject: %+v", got.Subject)
	}
	if got.Options[0].Label != "Video" || got.Options[1].ImageKey != "img/audio.png" {
		t.Fatalf("unexpected options: %+v", got.Options)
	}

	// Multi-select up to len(Options) is valid.
	in.MaxChoices = 3
	if got, err = ValidateCreateQuestion(in); err != nil || got.MaxChoices != 3 {
		t.Fatalf("multi-select max_choices=3: got=%+v err=%v", got, err)
	}

	// Invalid cases.
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	past := now.Add(-time.Hour)
	tooManyOpts := make([]OptionInput, MaxOptions+1)
	for i := range tooManyOpts {
		tooManyOpts[i] = OptionInput{Label: "Choice"}
	}
	cases := map[string]func(*CreateQuestionInput){
		"empty scope":       func(c *CreateQuestionInput) { c.Scope = "  " },
		"empty question":    func(c *CreateQuestionInput) { c.Question = "\n\t" },
		"long question":     func(c *CreateQuestionInput) { c.Question = strings.Repeat("é", MaxQuestionLength+1) },
		"bad language":      func(c *CreateQuestionInput) { c.Language = "en US!" },
		"too few options":   func(c *CreateQuestionInput) { c.Options = []OptionInput{{Label: "Only one"}} },
		"too many options":  func(c *CreateQuestionInput) { c.Options = tooManyOpts },
		"negative choices":  func(c *CreateQuestionInput) { c.MaxChoices = -1 },
		"choices > options": func(c *CreateQuestionInput) { c.MaxChoices = 4 },
		"blank option":      func(c *CreateQuestionInput) { c.Options[1].Label = "  " },
		"dup option id": func(c *CreateQuestionInput) {
			c.Options[0].ID = testOpt1
			c.Options[1].ID = strings.ToUpper(testOpt1)
		},
		"closes <= live": func(c *CreateQuestionInput) {
			c.LiveAt = now
			c.ClosesAt = &past
		},
		"partial subject": func(c *CreateQuestionInput) {
			c.Subject = &Subject{System: "contentkit", Type: "", ID: "post_1"}
		},
		"bad subject system": func(c *CreateQuestionInput) {
			c.Subject = &Subject{System: "ContentKit", Type: "post", ID: "post_1"}
		},
	}
	for name, mutate := range cases {
		c := CreateQuestionInput{
			Scope:    "site-main",
			Question: "Pick one",
			Options:  []OptionInput{{Label: "A"}, {Label: "B"}, {Label: "C"}},
		}
		mutate(&c)
		if _, err := ValidateCreateQuestion(c); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestValidateVoteDeduplicatesAndHashesVisitor(t *testing.T) {
	got, err := ValidateVote(VoteInput{
		Scope:      "site-main",
		QuestionID: strings.ToUpper(testQID),
		OptionIDs:  []string{strings.ToUpper(testOpt2), testOpt1, testOpt2},
		UserID:     strings.ToUpper(testUserA),
	})
	if err != nil {
		t.Fatalf("ValidateVote user failed: %v", err)
	}
	if got.QuestionID != testQID || got.UserID != testUserA || len(got.VisitorHash) != 0 {
		t.Fatalf("unexpected validated vote: %+v", got)
	}
	if !slices.Equal(got.OptionIDs, []string{testOpt2, testOpt1}) {
		t.Fatalf("deduplicated option IDs = %v, want [%s %s]", got.OptionIDs, testOpt2, testOpt1)
	}

	anon, err := ValidateVote(VoteInput{
		Scope:       "site-main",
		QuestionID:  testQID,
		OptionIDs:   []string{testOpt1},
		AnonymousID: "vis-token-123",
	})
	if err != nil {
		t.Fatalf("ValidateVote visitor failed: %v", err)
	}
	if anon.UserID != "" || len(anon.VisitorHash) != 32 {
		t.Fatalf("expected 32-byte visitor hash, got %+v", anon)
	}
	// Scope-salted: different scope produces different hash for the same token.
	otherHash := HashVisitor("site-other", "vis-token-123")
	if bytes.Equal(anon.VisitorHash, otherHash) {
		t.Fatal("visitor hash must be salted by scope")
	}

	// Rejects empty options, missing actor, and both actors.
	for name, in := range map[string]VoteInput{
		"empty options": {Scope: "s", QuestionID: testQID, UserID: testUserA},
		"bad option":    {Scope: "s", QuestionID: testQID, OptionIDs: []string{"not-uuid"}, UserID: testUserA},
		"no actor":      {Scope: "s", QuestionID: testQID, OptionIDs: []string{testOpt1}},
		"both actors":   {Scope: "s", QuestionID: testQID, OptionIDs: []string{testOpt1}, UserID: testUserA, AnonymousID: "v1"},
	} {
		if _, err := ValidateVote(in); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}

func TestComputeVoterShareAndIsOpen(t *testing.T) {
	if s := ComputeVoterShare(0, 0); s != 0 {
		t.Fatalf("0/0 = %v, want 0", s)
	}
	if s := ComputeVoterShare(2, 2); s != 1.0 {
		t.Fatalf("2/2 = %v, want 1.0", s)
	}
	if s := ComputeVoterShare(1, 2); s != 0.5 {
		t.Fatalf("1/2 = %v, want 0.5", s)
	}

	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	future := now.Add(time.Hour)
	past := now.Add(-time.Hour)

	q := Question{IsActive: true, LiveAt: past, ClosesAt: &future}
	if !q.IsOpen(now) {
		t.Fatal("active live open question reported closed")
	}
	q.IsActive = false
	if q.IsOpen(now) {
		t.Fatal("inactive question reported open")
	}
	q.IsActive = true
	q.LiveAt = future
	if q.IsOpen(now) {
		t.Fatal("future question reported open")
	}
	q.LiveAt = past
	q.ClosesAt = &past
	if q.IsOpen(now) {
		t.Fatal("expired question reported open")
	}
}

func TestParseMonthAndFilterFingerprint(t *testing.T) {
	start, end, canonical, err := ParseMonth("")
	if err != nil || !start.IsZero() || !end.IsZero() || canonical != "" {
		t.Fatalf("empty month: start=%v end=%v canonical=%q err=%v", start, end, canonical, err)
	}

	start, end, canonical, err = ParseMonth("2026-09")
	if err != nil {
		t.Fatalf("valid month 2026-09 failed: %v", err)
	}
	wantStart := time.Date(2026, 9, 1, 0, 0, 0, 0, time.UTC)
	wantEnd := time.Date(2026, 10, 1, 0, 0, 0, 0, time.UTC)
	if !start.Equal(wantStart) || !end.Equal(wantEnd) || canonical != "2026-09" {
		t.Fatalf("2026-09: got start=%v end=%v canonical=%q", start, end, canonical)
	}

	for _, bad := range []string{"2026-9", "2026-00", "2026-13", "26-09", "2026/09", "2026-09-01", "not-a-month"} {
		if _, _, _, err := ParseMonth(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("ParseMonth(%q): got err=%v, want ErrInvalid", bad, err)
		}
	}

	fpNoMonth := QuestionFilterFingerprint("en", nil, true, false)
	if got := QuestionFilterFingerprintForOptions("en", nil, true, false, ""); got != fpNoMonth {
		t.Fatalf("empty month fingerprint mismatch: got %q want %q", got, fpNoMonth)
	}
	fpWithMonth := QuestionFilterFingerprintForOptions("en", nil, true, false, "2026-09")
	if fpWithMonth == fpNoMonth {
		t.Fatal("month filter did not change cursor fingerprint")
	}

	if got := QuestionFilterFingerprintWithApp("", "en", nil, true, false, "2026-09"); got != fpWithMonth {
		t.Fatalf("empty appID fingerprint mismatch: got %q want %q", got, fpWithMonth)
	}
	fpAppA := QuestionFilterFingerprintWithApp("https://site-a.example", "en", nil, true, false, "2026-09")
	fpAppB := QuestionFilterFingerprintWithApp("https://site-b.example", "en", nil, true, false, "2026-09")
	if fpAppA == fpWithMonth || fpAppA == fpAppB {
		t.Fatalf("appID did not isolate cursor fingerprints: empty=%q a=%q b=%q", fpWithMonth, fpAppA, fpAppB)
	}
}

func TestValidateAppID(t *testing.T) {
	if got, err := ValidateAppID("   "); err != nil || got != "" {
		t.Fatalf("empty AppID: got=%q err=%v", got, err)
	}
	if got, err := ValidateAppID(" https://site-a.example "); err != nil || got != "https://site-a.example" {
		t.Fatalf("trimmed AppID: got=%q err=%v", got, err)
	}
	for name, bad := range map[string]string{
		"too long":     strings.Repeat("a", MaxAppIDBytes+1),
		"nul byte":     "site\x00a",
		"invalid utf8": string([]byte{0xff, 0xfe}),
	} {
		if _, err := ValidateAppID(bad); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateAppID(%s): got %v, want ErrInvalid", name, err)
		}
		if _, err := ValidateCreateQuestion(CreateQuestionInput{
			Scope:    "tenant",
			AppID:    bad,
			Question: "Q?",
			Options:  []OptionInput{{Label: "A"}, {Label: "B"}},
		}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateCreateQuestion(%s): got %v, want ErrInvalid", name, err)
		}
		if _, err := ValidateVote(VoteInput{
			Scope:      "tenant",
			AppID:      bad,
			QuestionID: testQID,
			OptionIDs:  []string{testOpt1},
			UserID:     testUserA,
		}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateVote(%s): got %v, want ErrInvalid", name, err)
		}
		if _, _, err := ValidateViewerRef("tenant", ViewerRef{AppID: bad}); !errors.Is(err, ErrInvalid) {
			t.Errorf("ValidateViewerRef(%s): got %v, want ErrInvalid", name, err)
		}
	}
}

func TestValidateUpdateQuestionAndOptionalTime(t *testing.T) {
	// OptionalTime unmarshaling: omitted vs null vs timestamp.
	var omitted UpdateQuestionInput
	if err := json.Unmarshal([]byte(`{"question":"New title?"}`), &omitted); err != nil {
		t.Fatalf("unmarshal omitted closes_at: %v", err)
	}
	if omitted.ClosesAt.Set {
		t.Fatalf("expected ClosesAt.Set=false when omitted")
	}

	var cleared UpdateQuestionInput
	if err := json.Unmarshal([]byte(`{"closes_at":null}`), &cleared); err != nil {
		t.Fatalf("unmarshal null closes_at: %v", err)
	}
	if !cleared.ClosesAt.Set || cleared.ClosesAt.Value != nil {
		t.Fatalf("expected ClosesAt.Set=true, Value=nil; got %+v", cleared.ClosesAt)
	}

	var stamped UpdateQuestionInput
	if err := json.Unmarshal([]byte(`{"closes_at":"2026-12-31T23:59:59Z"}`), &stamped); err != nil {
		t.Fatalf("unmarshal timestamp closes_at: %v", err)
	}
	if !stamped.ClosesAt.Set || stamped.ClosesAt.Value == nil || stamped.ClosesAt.Value.Year() != 2026 {
		t.Fatalf("expected timestamp ClosesAt, got %+v", stamped.ClosesAt)
	}

	// Empty update rejected.
	if _, err := ValidateUpdateQuestion(UpdateQuestionInput{
		Scope:      "site-main",
		QuestionID: testQID,
	}); !errors.Is(err, ErrInvalid) {
		t.Fatalf("empty update: got %v, want ErrInvalid", err)
	}

	// Valid partial update normalizes fields.
	qText := "  Updated question?  "
	lang := " ja "
	mc := 2
	closes := time.Date(2026, 12, 31, 12, 0, 0, 500, time.FixedZone("JST", 9*3600))
	got, err := ValidateUpdateQuestion(UpdateQuestionInput{
		Scope:           " site-main ",
		QuestionID:      testQID,
		Question:        &qText,
		Language:        &lang,
		MaxChoices:      &mc,
		AllowVoteChange: Bool(true),
		ClosesAt:        TimeValue(&closes),
		Options: []OptionInput{
			{Label: " First "},
			{Label: " Second "},
		},
	})
	if err != nil {
		t.Fatalf("ValidateUpdateQuestion valid: %v", err)
	}
	if got.Scope != "site-main" || *got.Question != "Updated question?" || *got.Language != "ja" || *got.MaxChoices != 2 || !*got.AllowVoteChange {
		t.Fatalf("unexpected normalized update: %+v", got)
	}
	if got.ClosesAt.Value == nil || got.ClosesAt.Value.Location() != time.UTC || got.ClosesAt.Value.Nanosecond() != 0 {
		t.Fatalf("closes_at not normalized to UTC microsecond: %+v", got.ClosesAt.Value)
	}
	if len(got.Options) != 2 || got.Options[0].Label != "First" || got.Options[1].Label != "Second" {
		t.Fatalf("unexpected normalized options: %+v", got.Options)
	}

	// Reject invalid cases: empty question, empty options slice, max_choices > len(options), bad language.
	emptyQ := "   "
	badLang := "english_bad!"
	tooMany := 3
	for name, in := range map[string]UpdateQuestionInput{
		"empty question": {Scope: "s", QuestionID: testQID, Question: &emptyQ},
		"empty options":  {Scope: "s", QuestionID: testQID, Options: []OptionInput{}},
		"one option":     {Scope: "s", QuestionID: testQID, Options: []OptionInput{{Label: "Only one"}}},
		"max > options":  {Scope: "s", QuestionID: testQID, MaxChoices: &tooMany, Options: []OptionInput{{Label: "A"}, {Label: "B"}}},
		"bad language":   {Scope: "s", QuestionID: testQID, Language: &badLang},
	} {
		if _, err := ValidateUpdateQuestion(in); !errors.Is(err, ErrInvalid) {
			t.Errorf("%s: got %v, want ErrInvalid", name, err)
		}
	}
}
