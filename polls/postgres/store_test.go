package postgres

import (
	"context"
	"crypto/rand"
	"database/sql"
	"errors"
	"fmt"
	"math"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	_ "github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/migratekit"
	"github.com/open-rails/user-intelligence/polls"
)

const (
	alice = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	bob   = "8ef39e53-19fe-4438-a152-31ef7471fa1d"
)

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func database(t *testing.T) (*pgxpool.Pool, string) {
	t.Helper()
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL polls tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_polls_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})
	check(t, Migrate(t.Context(), pool, schema))
	db, err := sql.Open("pgx", url)
	check(t, err)
	defer db.Close()
	check(t, MigrateDB(t.Context(), db, schema))
	check(t, Validate(t.Context(), pool, schema))
	return pool, schema
}

func newStore(t *testing.T, pool *pgxpool.Pool, schema string, now func() time.Time) *Store {
	t.Helper()
	s, err := New(pool, Config{Schema: schema, Now: now})
	check(t, err)
	return s
}

func approxEqual(a, b float64) bool {
	return math.Abs(a-b) < 1e-9
}

func TestSingleSelectAndValidation(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)

	q, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-a",
		Question: "Favorite release cadence?",
		Options: []polls.OptionInput{
			{Label: "Weekly"},
			{Label: "Monthly"},
			{Label: "Quarterly"},
		},
	})
	check(t, err)
	if q.MaxChoices != 1 || q.AllowVoteChange || !q.IsActive || len(q.Options) != 3 {
		t.Fatalf("unexpected created question: %+v", q)
	}

	// Single-select rejects 2 choices with ErrTooManyChoices.
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{q.Options[0].ID, q.Options[1].ID},
		UserID:     alice,
	}); !errors.Is(err, polls.ErrTooManyChoices) {
		t.Fatalf("2 choices on max_choices=1: got %v, want ErrTooManyChoices", err)
	}

	// Valid single-select vote succeeds.
	voted, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{q.Options[1].ID},
		UserID:     strings.ToUpper(alice),
	})
	check(t, err)
	if voted.TotalVoters != 1 || voted.TotalVotes != 1 || !slices.Equal(voted.ViewerChoices, []string{q.Options[1].ID}) {
		t.Fatalf("unexpected voted state: %+v", voted)
	}
	if voted.Options[1].VoteCount != 1 || !approxEqual(voted.Options[1].VoterShare, 1.0) {
		t.Fatalf("unexpected option 1 stats: %+v", voted.Options[1])
	}

	// Second vote when allow_vote_change=false returns ErrAlreadyVoted.
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{q.Options[0].ID},
		UserID:     alice,
	}); !errors.Is(err, polls.ErrAlreadyVoted) {
		t.Fatalf("second vote without allow_vote_change: got %v, want ErrAlreadyVoted", err)
	}

	// Option belonging to another question returns ErrInvalidOption.
	otherQ, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-a",
		Question: "Other question?",
		Options:  []polls.OptionInput{{Label: "Yes"}, {Label: "No"}},
	})
	check(t, err)
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{otherQ.Options[0].ID},
		UserID:     bob,
	}); !errors.Is(err, polls.ErrInvalidOption) {
		t.Fatalf("cross-question option: got %v, want ErrInvalidOption", err)
	}
}

func TestMultiSelectVoterShareAndVoteChange(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)

	q, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:           "tenant-a",
		Question:        "Pick up to 3 topics",
		MaxChoices:      3,
		AllowVoteChange: true,
		Options: []polls.OptionInput{
			{Label: "Go"},
			{Label: "Postgres"},
			{Label: "React"},
			{Label: "Design"},
		},
	})
	check(t, err)
	optA, optB, optC, optD := q.Options[0].ID, q.Options[1].ID, q.Options[2].ID, q.Options[3].ID

	// Exceeding max_choices=3 is rejected.
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{optA, optB, optC, optD},
		UserID:     alice,
	}); !errors.Is(err, polls.ErrTooManyChoices) {
		t.Fatalf("4 choices on max_choices=3: got %v, want ErrTooManyChoices", err)
	}

	// Voter 1 (alice) picks [A, B] (with a duplicate A that deduplicates cleanly).
	_, err = s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{optA, optB, optA},
		UserID:     alice,
	})
	check(t, err)

	// Voter 2 (bob) picks [A].
	// TotalVoters = 2, TotalVotes = 3:
	//   A: 2 votes -> 100% of unique voters (1.0)
	//   B: 1 vote  ->  50% of unique voters (0.5)
	//   C: 0 votes ->   0% of unique voters (0.0)
	res, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{optA},
		UserID:     bob,
	})
	check(t, err)
	if res.TotalVoters != 2 || res.TotalVotes != 3 {
		t.Fatalf("totals = (voters=%d, votes=%d), want (2, 3)", res.TotalVoters, res.TotalVotes)
	}
	if res.Options[0].VoteCount != 2 || !approxEqual(res.Options[0].VoterShare, 1.0) {
		t.Fatalf("option A = %+v, want count=2 share=1.0", res.Options[0])
	}
	if res.Options[1].VoteCount != 1 || !approxEqual(res.Options[1].VoterShare, 0.5) {
		t.Fatalf("option B = %+v, want count=1 share=0.5", res.Options[1])
	}
	if res.Options[2].VoteCount != 0 || !approxEqual(res.Options[2].VoterShare, 0.0) {
		t.Fatalf("option C = %+v, want count=0 share=0.0", res.Options[2])
	}
	if !slices.Equal(res.ViewerChoices, []string{optA}) {
		t.Fatalf("bob viewer_choices = %v, want [%s]", res.ViewerChoices, optA)
	}

	// AllowVoteChange=true: alice replaces [A, B] with [B, C, D] atomically.
	changed, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: q.ID,
		OptionIDs:  []string{optD, optB, optC},
		UserID:     alice,
	})
	check(t, err)
	if changed.TotalVoters != 2 || changed.TotalVotes != 4 {
		t.Fatalf("after vote change: totals = (voters=%d, votes=%d), want (2, 4)", changed.TotalVoters, changed.TotalVotes)
	}
	// ViewerChoices ordered by option position ASC.
	if !slices.Equal(changed.ViewerChoices, []string{optB, optC, optD}) {
		t.Fatalf("alice viewer_choices = %v, want [%s %s %s]", changed.ViewerChoices, optB, optC, optD)
	}
	for i, wantCount := range []int64{1, 1, 1, 1} {
		if changed.Options[i].VoteCount != wantCount || !approxEqual(changed.Options[i].VoterShare, 0.5) {
			t.Fatalf("option %d = %+v, want count=%d share=0.5", i, changed.Options[i], wantCount)
		}
	}
}

func TestConcurrentVotesNeverExceedMaxChoices(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)

	// 1. allow_vote_change=false: exactly 1 concurrent submission succeeds,
	// all others fail with ErrAlreadyVoted, and stored choices <= max_choices.
	qLocked, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:           "tenant-a",
		Question:        "Pick up to 3 (locked)",
		MaxChoices:      3,
		AllowVoteChange: false,
		Options: []polls.OptionInput{
			{Label: "1"}, {Label: "2"}, {Label: "3"}, {Label: "4"}, {Label: "5"},
		},
	})
	check(t, err)

	var succeeded atomic.Int32
	var alreadyVoted atomic.Int32
	var unexpectedErr atomic.Value
	var wg sync.WaitGroup
	start := make(chan struct{})
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			o1 := qLocked.Options[idx%5].ID
			o2 := qLocked.Options[(idx+1)%5].ID
			o3 := qLocked.Options[(idx+2)%5].ID
			_, err := s.Vote(t.Context(), polls.VoteInput{
				Scope:      "tenant-a",
				QuestionID: qLocked.ID,
				OptionIDs:  []string{o1, o2, o3},
				UserID:     alice,
			})
			switch {
			case err == nil:
				succeeded.Add(1)
			case errors.Is(err, polls.ErrAlreadyVoted):
				alreadyVoted.Add(1)
			default:
				unexpectedErr.Store(err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if v := unexpectedErr.Load(); v != nil {
		t.Fatalf("unexpected concurrent error: %v", v)
	}
	if succeeded.Load() != 1 || alreadyVoted.Load() != 11 {
		t.Fatalf("locked concurrency: succeeded=%d alreadyVoted=%d, want 1 and 11", succeeded.Load(), alreadyVoted.Load())
	}
	got, err := s.GetQuestion(t.Context(), "tenant-a", qLocked.ID, polls.ViewerRef{UserID: alice})
	check(t, err)
	if len(got.ViewerChoices) != 3 || got.TotalVoters != 1 || got.TotalVotes != 3 {
		t.Fatalf("locked concurrent final state violated max_choices: %+v", got)
	}

	// 2. allow_vote_change=true: all concurrent replacements serialize cleanly
	// without deadlocks and final count never exceeds max_choices.
	qChange, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:           "tenant-a",
		Question:        "Pick up to 2 (changeable)",
		MaxChoices:      2,
		AllowVoteChange: true,
		Options: []polls.OptionInput{
			{Label: "1"}, {Label: "2"}, {Label: "3"}, {Label: "4"},
		},
	})
	check(t, err)

	var changeErr atomic.Value
	start2 := make(chan struct{})
	for i := 0; i < 12; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start2
			o1 := qChange.Options[idx%4].ID
			o2 := qChange.Options[(idx+1)%4].ID
			if _, err := s.Vote(t.Context(), polls.VoteInput{
				Scope:      "tenant-a",
				QuestionID: qChange.ID,
				OptionIDs:  []string{o1, o2},
				UserID:     alice,
			}); err != nil {
				changeErr.Store(err)
			}
		}(i)
	}
	close(start2)
	wg.Wait()

	if v := changeErr.Load(); v != nil {
		t.Fatalf("concurrent vote change error: %v", v)
	}
	got2, err := s.GetQuestion(t.Context(), "tenant-a", qChange.ID, polls.ViewerRef{UserID: alice})
	check(t, err)
	if len(got2.ViewerChoices) != 2 || got2.TotalVoters != 1 || got2.TotalVotes != 2 {
		t.Fatalf("changeable concurrent final state violated max_choices: %+v", got2)
	}
}

func TestAnonymousVisitorSubjectFilteringClosingAndScopes(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, func() time.Time { return now })

	postSubj := &polls.Subject{System: "contentkit", Type: "post", ID: "post_101"}
	chanSubj := &polls.Subject{System: "contentkit", Type: "channel", ID: "ch_news"}

	// Live poll attached to post_101 (en).
	qPost, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:      "tenant-a",
		Question:   "Rate this post",
		Language:   "en",
		MaxChoices: 2,
		LiveAt:     now.Add(-time.Hour),
		Subject:    postSubj,
		Options:    []polls.OptionInput{{Label: "Helpful"}, {Label: "Clear"}, {Label: "Too long"}},
	})
	check(t, err)

	// Live poll attached to channel (es).
	_, err = s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-a",
		Question: "¿Tema próximo?",
		Language: "es",
		LiveAt:   now.Add(-30 * time.Minute),
		Subject:  chanSubj,
		Options:  []polls.OptionInput{{Label: "Uno"}, {Label: "Dos"}},
	})
	check(t, err)

	// Future scheduled poll (should not appear in default ListQuestions and reject votes).
	qFuture, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-a",
		Question: "Future poll",
		LiveAt:   now.Add(2 * time.Hour),
		Options:  []polls.OptionInput{{Label: "A"}, {Label: "B"}},
	})
	check(t, err)

	// Other scope poll (must never leak into tenant-a).
	_, err = s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-b",
		Question: "Tenant B poll",
		Subject:  postSubj,
		LiveAt:   now.Add(-time.Hour),
		Options:  []polls.OptionInput{{Label: "X"}, {Label: "Y"}},
	})
	check(t, err)

	// Anonymous visitor votes on qPost.
	voted, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:       "tenant-a",
		QuestionID:  qPost.ID,
		OptionIDs:   []string{qPost.Options[0].ID, qPost.Options[1].ID},
		AnonymousID: "anon-visitor-token-1",
	})
	check(t, err)
	if voted.TotalVoters != 1 || voted.TotalVotes != 2 || !slices.Equal(voted.ViewerChoices, []string{qPost.Options[0].ID, qPost.Options[1].ID}) {
		t.Fatalf("anonymous vote result: %+v", voted)
	}

	// Another scope cannot vote on tenant-a's question.
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:       "tenant-b",
		QuestionID:  qPost.ID,
		OptionIDs:   []string{qPost.Options[0].ID},
		AnonymousID: "anon-visitor-token-1",
	}); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-scope vote: got %v, want ErrNotFound", err)
	}

	// Future poll rejects votes with ErrPollClosed.
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:       "tenant-a",
		QuestionID:  qFuture.ID,
		OptionIDs:   []string{qFuture.Options[0].ID},
		AnonymousID: "anon-visitor-token-1",
	}); !errors.Is(err, polls.ErrPollClosed) {
		t.Fatalf("future poll vote: got %v, want ErrPollClosed", err)
	}

	// ListQuestions filters by subject and populates anonymous viewer_choices.
	listed, err := s.ListQuestions(t.Context(), polls.ListQuestionsOptions{
		Scope:   "tenant-a",
		Subject: postSubj,
		Viewer:  polls.ViewerRef{AnonymousID: "anon-visitor-token-1"},
	})
	check(t, err)
	if len(listed.Items) != 1 || listed.Items[0].ID != qPost.ID || !slices.Equal(listed.Items[0].ViewerChoices, []string{qPost.Options[0].ID, qPost.Options[1].ID}) {
		t.Fatalf("subject list = %+v", listed)
	}

	// Language filter returns only Spanish poll.
	esList, err := s.ListQuestions(t.Context(), polls.ListQuestionsOptions{
		Scope:    "tenant-a",
		Language: "es",
	})
	check(t, err)
	if len(esList.Items) != 1 || esList.Items[0].Language != "es" {
		t.Fatalf("es list = %+v", esList)
	}

	// Scheduled closes_at rejects votes once clock reaches closes_at, while GetQuestion still reads it.
	closesSoon := now.Add(15 * time.Minute)
	qExpiring, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-a",
		Question: "Expiring poll",
		LiveAt:   now.Add(-5 * time.Minute),
		ClosesAt: &closesSoon,
		Options:  []polls.OptionInput{{Label: "Now"}, {Label: "Later"}},
	})
	check(t, err)
	now = closesSoon
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: qExpiring.ID,
		OptionIDs:  []string{qExpiring.Options[0].ID},
		UserID:     bob,
	}); !errors.Is(err, polls.ErrPollClosed) {
		t.Fatalf("expired closes_at vote: got %v, want ErrPollClosed", err)
	}
	if _, err := s.GetQuestion(t.Context(), "tenant-a", qExpiring.ID, polls.ViewerRef{}); err != nil {
		t.Fatalf("GetQuestion on expired poll failed: %v", err)
	}
	now = time.Date(2026, 12, 6, 12, 0, 0, 0, time.UTC)

	// CloseQuestion closes qPost, removes it from active list, and rejects further votes.
	closed, err := s.CloseQuestion(t.Context(), "tenant-a", qPost.ID)
	check(t, err)
	if closed.IsActive || closed.TotalVoters != 1 {
		t.Fatalf("closed question = %+v", closed)
	}
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-a",
		QuestionID: qPost.ID,
		OptionIDs:  []string{qPost.Options[2].ID},
		UserID:     bob,
	}); !errors.Is(err, polls.ErrPollClosed) {
		t.Fatalf("vote after CloseQuestion: got %v, want ErrPollClosed", err)
	}
	activeAfterClose, err := s.ListQuestions(t.Context(), polls.ListQuestionsOptions{
		Scope:   "tenant-a",
		Subject: postSubj,
	})
	check(t, err)
	if len(activeAfterClose.Items) != 0 {
		t.Fatalf("closed question still in active list: %+v", activeAfterClose)
	}
}

func TestEraseUserTxAtomicRollbackAndScopeIsolation(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)

	// Structural check matching inbox.UserEraser without importing inbox.
	type userEraser interface {
		EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error
	}
	var _ userEraser = s

	qA, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:      "tenant-a",
		Question:   "Tenant A poll",
		MaxChoices: 2,
		Options:    []polls.OptionInput{{Label: "A"}, {Label: "B"}},
	})
	check(t, err)
	qB, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-b",
		Question: "Tenant B poll",
		Options:  []polls.OptionInput{{Label: "X"}, {Label: "Y"}},
	})
	check(t, err)

	// Alice, Bob, and an anonymous visitor vote in tenant-a; Alice also votes in tenant-b.
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: qA.ID, OptionIDs: []string{qA.Options[0].ID, qA.Options[1].ID}, UserID: alice})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: qA.ID, OptionIDs: []string{qA.Options[0].ID}, UserID: bob})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: qA.ID, OptionIDs: []string{qA.Options[1].ID}, AnonymousID: "vis-keep"})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-b", QuestionID: qB.ID, OptionIDs: []string{qB.Options[0].ID}, UserID: alice})
	check(t, err)

	// 1. Rolled-back transaction leaves Alice's votes intact.
	tx, err := pool.Begin(t.Context())
	check(t, err)
	check(t, s.EraseUserTx(t.Context(), tx, "tenant-a", strings.ToUpper(alice)))
	check(t, tx.Rollback(t.Context()))

	afterRollback, err := s.GetQuestion(t.Context(), "tenant-a", qA.ID, polls.ViewerRef{UserID: alice})
	check(t, err)
	if afterRollback.TotalVoters != 3 || len(afterRollback.ViewerChoices) != 2 {
		t.Fatalf("rollback did not preserve votes: %+v", afterRollback)
	}

	// 2. Committed transaction deletes only Alice's votes in tenant-a.
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-a", alice)
	}))

	afterCommit, err := s.GetQuestion(t.Context(), "tenant-a", qA.ID, polls.ViewerRef{UserID: alice})
	check(t, err)
	if afterCommit.TotalVoters != 2 || afterCommit.TotalVotes != 2 || len(afterCommit.ViewerChoices) != 0 {
		t.Fatalf("after commit tenant-a state = %+v, want 2 voters / 2 votes / 0 alice choices", afterCommit)
	}
	// Bob's and anonymous visitor's votes are untouched.
	bobView, err := s.GetQuestion(t.Context(), "tenant-a", qA.ID, polls.ViewerRef{UserID: bob})
	check(t, err)
	if !slices.Equal(bobView.ViewerChoices, []string{qA.Options[0].ID}) {
		t.Fatalf("bob choices altered: %v", bobView.ViewerChoices)
	}
	anonView, err := s.GetQuestion(t.Context(), "tenant-a", qA.ID, polls.ViewerRef{AnonymousID: "vis-keep"})
	check(t, err)
	if !slices.Equal(anonView.ViewerChoices, []string{qA.Options[1].ID}) {
		t.Fatalf("anon choices altered: %v", anonView.ViewerChoices)
	}
	// Alice's vote in tenant-b is untouched.
	otherScope, err := s.GetQuestion(t.Context(), "tenant-b", qB.ID, polls.ViewerRef{UserID: alice})
	check(t, err)
	if otherScope.TotalVoters != 1 || !slices.Equal(otherScope.ViewerChoices, []string{qB.Options[0].ID}) {
		t.Fatalf("tenant-b altered: %+v", otherScope)
	}
	// Nil tx rejected.
	if err := s.EraseUserTx(t.Context(), nil, "tenant-a", alice); !errors.Is(err, polls.ErrInvalid) {
		t.Fatalf("nil tx: got %v, want ErrInvalid", err)
	}
}

func TestTableCheckConstraints(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)
	q, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-a",
		Question: "Check test",
		Options:  []polls.OptionInput{{Label: "A"}, {Label: "B"}},
	})
	check(t, err)

	qTable := pgx.Identifier{schema, "poll_questions"}.Sanitize()
	vTable := pgx.Identifier{schema, "poll_votes"}.Sanitize()

	// max_choices < 1 rejected at SQL layer.
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+qTable+` (scope,question,max_choices) VALUES ('tenant-a','Bad',0)`,
	); err == nil {
		t.Error("expected max_choices=0 to fail CHECK")
	}
	// XOR user_id / visitor_hash enforced at SQL layer.
	hash := polls.HashVisitor("tenant-a", "tok")
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+vTable+` (scope,question_id,option_id,user_id,visitor_hash) VALUES ($1,$2,$3,$4,$5)`,
		"tenant-a", q.ID, q.Options[0].ID, alice, hash,
	); err == nil {
		t.Error("expected both user_id and visitor_hash to fail CHECK")
	}
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+vTable+` (scope,question_id,option_id,user_id,visitor_hash) VALUES ($1,$2,$3,NULL,NULL)`,
		"tenant-a", q.ID, q.Options[0].ID,
	); err == nil {
		t.Error("expected neither user_id nor visitor_hash to fail CHECK")
	}
	// Short visitor_hash rejected.
	if _, err := pool.Exec(t.Context(),
		`INSERT INTO `+vTable+` (scope,question_id,option_id,visitor_hash) VALUES ($1,$2,$3,$4)`,
		"tenant-a", q.ID, q.Options[0].ID, []byte("short"),
	); err == nil {
		t.Error("expected short visitor_hash to fail CHECK")
	}
}

func explainPlan(t *testing.T, pool *pgxpool.Pool, query string, args ...any) string {
	t.Helper()
	var plan strings.Builder
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		if _, err := tx.Exec(t.Context(), `SET LOCAL enable_seqscan = off`); err != nil {
			return err
		}
		rows, err := tx.Query(t.Context(), `EXPLAIN `+query, args...)
		if err != nil {
			return err
		}
		defer rows.Close()
		for rows.Next() {
			var line string
			if err := rows.Scan(&line); err != nil {
				return err
			}
			plan.WriteString(line)
			plan.WriteByte('\n')
		}
		return rows.Err()
	}))
	return plan.String()
}

func assertCountersMatchRawVotes(t *testing.T, pool *pgxpool.Pool, s *Store, scope, qid string) {
	t.Helper()
	got, err := s.GetQuestion(t.Context(), scope, qid, polls.ViewerRef{})
	check(t, err)

	var rawVoters, rawVotes int64
	check(t, pool.QueryRow(t.Context(),
		`SELECT (count(DISTINCT user_id) + count(DISTINCT visitor_hash))::bigint, count(*)::bigint
FROM `+s.votes+` WHERE scope=$1 AND question_id=$2`,
		scope, qid,
	).Scan(&rawVoters, &rawVotes))
	if got.TotalVoters != rawVoters || got.TotalVotes != rawVotes {
		t.Fatalf("counter drift on question %s: got (voters=%d, votes=%d), raw=(%d, %d)",
			qid, got.TotalVoters, got.TotalVotes, rawVoters, rawVotes)
	}
	for _, opt := range got.Options {
		var rawOpt int64
		check(t, pool.QueryRow(t.Context(),
			`SELECT count(*)::bigint FROM `+s.votes+` WHERE scope=$1 AND question_id=$2 AND option_id=$3`,
			scope, qid, opt.ID,
		).Scan(&rawOpt))
		if opt.VoteCount != rawOpt {
			t.Fatalf("option %s vote_count drift: got %d, raw %d", opt.ID, opt.VoteCount, rawOpt)
		}
		wantShare := polls.ComputeVoterShare(rawOpt, rawVoters)
		if !approxEqual(opt.VoterShare, wantShare) {
			t.Fatalf("option %s voter_share drift: got %v, want %v", opt.ID, opt.VoterShare, wantShare)
		}
	}
}

func TestMigrationUpgradeFrom0001BackfillsCounters(t *testing.T) {
	url := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if url == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL polls tests")
	}
	pool, err := pgxpool.New(t.Context(), url)
	check(t, err)
	schema := "crm_polls_upg_" + strings.ToLower(rand.Text())
	t.Cleanup(func() {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, err := pool.Exec(ctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
		pool.Close()
		if err != nil {
			t.Error(err)
		}
	})

	// 1. Apply ONLY 0001_polls.up.sql to simulate an existing production schema.
	allMigs, err := chain.Load(schema)
	check(t, err)
	if len(allMigs) < 2 {
		t.Fatalf("expected at least 2 polls migrations, got %d", len(allMigs))
	}
	m, err := migratekit.NewPostgresFromPGXPool(pool, App)
	check(t, err)
	defer m.Close()
	check(t, m.WithSchema(schema).WithImmutableMigrations().ApplyMigrations(t.Context(), allMigs[:1]))

	qTable := pgx.Identifier{schema, "poll_questions"}.Sanitize()
	oTable := pgx.Identifier{schema, "poll_options"}.Sanitize()
	vTable := pgx.Identifier{schema, "poll_votes"}.Sanitize()

	// Seed a multi-select poll and an empty poll on the 0001 schema.
	var qID, emptyQID, opt0, opt1, opt2 string
	check(t, pool.QueryRow(t.Context(),
		`INSERT INTO `+qTable+` (scope,question,max_choices,allow_vote_change) VALUES ('tenant-a','Pre-upgrade multi',3,true) RETURNING id::text`,
	).Scan(&qID))
	check(t, pool.QueryRow(t.Context(),
		`INSERT INTO `+qTable+` (scope,question) VALUES ('tenant-a','Pre-upgrade empty') RETURNING id::text`,
	).Scan(&emptyQID))
	check(t, pool.QueryRow(t.Context(),
		`INSERT INTO `+oTable+` (scope,question_id,position,label) VALUES ('tenant-a',$1,0,'Go') RETURNING id::text`, qID,
	).Scan(&opt0))
	check(t, pool.QueryRow(t.Context(),
		`INSERT INTO `+oTable+` (scope,question_id,position,label) VALUES ('tenant-a',$1,1,'PG') RETURNING id::text`, qID,
	).Scan(&opt1))
	check(t, pool.QueryRow(t.Context(),
		`INSERT INTO `+oTable+` (scope,question_id,position,label) VALUES ('tenant-a',$1,2,'TS') RETURNING id::text`, qID,
	).Scan(&opt2))
	_, err = pool.Exec(t.Context(),
		`INSERT INTO `+oTable+` (scope,question_id,position,label) VALUES ('tenant-a',$1,0,'Yes'),('tenant-a',$1,1,'No')`, emptyQID,
	)
	check(t, err)

	// Insert pre-upgrade votes: alice=[opt0, opt1], bob=[opt0], anon1=[opt1, opt2].
	// Expected backfill: total_voters=3, total_votes=5, counts=[2, 2, 1].
	anonHash := polls.HashVisitor("tenant-a", "vis-pre-1")
	_, err = pool.Exec(t.Context(),
		`INSERT INTO `+vTable+` (scope,question_id,option_id,user_id,visitor_hash) VALUES
		('tenant-a',$1,$2,$5,NULL),
		('tenant-a',$1,$3,$5,NULL),
		('tenant-a',$1,$2,$6,NULL),
		('tenant-a',$1,$3,NULL,$7),
		('tenant-a',$1,$4,NULL,$7)`,
		qID, opt0, opt1, opt2, alice, bob, anonHash,
	)
	check(t, err)

	// 2. Upgrade to 0002 and validate.
	check(t, Migrate(t.Context(), pool, schema))
	check(t, Validate(t.Context(), pool, schema))

	s := newStore(t, pool, schema, nil)
	got, err := s.GetQuestion(t.Context(), "tenant-a", qID, polls.ViewerRef{AnonymousID: "vis-pre-1"})
	check(t, err)
	if got.TotalVoters != 3 || got.TotalVotes != 5 {
		t.Fatalf("backfilled totals = (voters=%d, votes=%d), want (3, 5)", got.TotalVoters, got.TotalVotes)
	}
	if got.Options[0].VoteCount != 2 || got.Options[1].VoteCount != 2 || got.Options[2].VoteCount != 1 {
		t.Fatalf("backfilled option counts = [%d, %d, %d], want [2, 2, 1]",
			got.Options[0].VoteCount, got.Options[1].VoteCount, got.Options[2].VoteCount)
	}
	if !slices.Equal(got.ViewerChoices, []string{opt1, opt2}) {
		t.Fatalf("backfilled anon viewer_choices = %v, want [%s %s]", got.ViewerChoices, opt1, opt2)
	}
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", qID)
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", emptyQID)

	// 3. Re-voting with identical choices keeps counters unchanged (zero delta).
	_, err = s.Vote(t.Context(), polls.VoteInput{
		Scope: "tenant-a", QuestionID: qID, OptionIDs: []string{opt0, opt1}, UserID: alice,
	})
	check(t, err)
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", qID)

	// 4. Changing vote to different choices updates only net deltas and preserves total_voters.
	_, err = s.Vote(t.Context(), polls.VoteInput{
		Scope: "tenant-a", QuestionID: qID, OptionIDs: []string{opt2}, UserID: alice,
	})
	check(t, err)
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", qID)

	// 5. EraseUserTx decrements both vote_count and total_voters atomically.
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-a", alice)
	}))
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", qID)
}

func TestPollQueryPlansAndConcurrentMultiUserVoteAndErase(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)

	q, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:           "tenant-a",
		Question:        "Concurrent multi-voter poll",
		MaxChoices:      2,
		AllowVoteChange: true,
		Options: []polls.OptionInput{
			{Label: "A"}, {Label: "B"}, {Label: "C"}, {Label: "D"},
		},
	})
	check(t, err)

	// Exercise concurrent votes by 16 distinct users + 8 anonymous visitors +
	// vote changes + concurrent EraseUserTx on the same question: zero deadlocks, zero drift.
	userIDs := make([]string, 16)
	for i := range userIDs {
		userIDs[i] = uuid.NewString()
	}

	var wg sync.WaitGroup
	var firstErr atomic.Value
	recordErr := func(err error) {
		if err != nil {
			firstErr.CompareAndSwap(nil, err)
		}
	}
	start := make(chan struct{})
	for i, uid := range userIDs {
		wg.Add(1)
		go func(idx int, user string) {
			defer wg.Done()
			<-start
			o1 := q.Options[idx%4].ID
			o2 := q.Options[(idx+1)%4].ID
			if _, err := s.Vote(t.Context(), polls.VoteInput{
				Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{o1, o2}, UserID: user,
			}); err != nil {
				recordErr(err)
				return
			}
			// Half of users change their vote; a quarter get erased concurrently.
			if idx%2 == 0 {
				o3 := q.Options[(idx+2)%4].ID
				if _, err := s.Vote(t.Context(), polls.VoteInput{
					Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{o3}, UserID: user,
				}); err != nil {
					recordErr(err)
					return
				}
			}
			if idx%4 == 0 {
				if err := pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
					return s.EraseUserTx(t.Context(), tx, "tenant-a", user)
				}); err != nil {
					recordErr(err)
				}
			}
		}(i, uid)
	}
	for i := 0; i < 8; i++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			<-start
			tok := fmt.Sprintf("anon-conc-%d", idx)
			o1 := q.Options[idx%4].ID
			if _, err := s.Vote(t.Context(), polls.VoteInput{
				Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{o1}, AnonymousID: tok,
			}); err != nil {
				recordErr(err)
			}
		}(i)
	}
	close(start)
	wg.Wait()

	if v := firstErr.Load(); v != nil {
		t.Fatalf("concurrent vote/erase failed: %v", v)
	}
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", q.ID)

	// Seed additional questions voted on by userIDs[1] and anon-conc-0 so Postgres
	// prefers the per-question (scope, question_id, user_id|visitor_hash) indexes
	// over the voter-wide (scope, user_id|visitor_hash) erasure indexes when
	// looking up one question's vote.
	for i := 0; i < 40; i++ {
		other, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
			Scope:    "tenant-a",
			Question: fmt.Sprintf("Extra poll %d", i),
			Options:  []polls.OptionInput{{Label: "Yes"}, {Label: "No"}},
		})
		check(t, err)
		_, err = s.Vote(t.Context(), polls.VoteInput{
			Scope: "tenant-a", QuestionID: other.ID, OptionIDs: []string{other.Options[0].ID}, UserID: userIDs[1],
		})
		check(t, err)
		_, err = s.Vote(t.Context(), polls.VoteInput{
			Scope: "tenant-a", QuestionID: other.ID, OptionIDs: []string{other.Options[0].ID}, AnonymousID: "anon-conc-0",
		})
		check(t, err)
	}
	_, err = pool.Exec(t.Context(), `ANALYZE `+s.votes)
	check(t, err)

	// Verify EXPLAIN plans use both per-question voter indexes and the visitor erasure index on poll_votes.
	anonHash := polls.HashVisitor("tenant-a", "anon-conc-0")
	visPlan := explainPlan(t, pool,
		`SELECT question_id::text, option_id::text FROM `+s.votes+` WHERE scope=$1 AND question_id = ANY($2::uuid[]) AND visitor_hash=$3`,
		"tenant-a", []string{q.ID}, anonHash,
	)
	if !strings.Contains(visPlan, "poll_votes_question_visitor_idx") {
		t.Errorf("anonymous viewer choices plan missing poll_votes_question_visitor_idx:\n%s", visPlan)
	}
	visErasePlan := explainPlan(t, pool,
		`SELECT question_id, option_id FROM `+s.votes+` WHERE scope=$1 AND visitor_hash = ANY($2::bytea[])`,
		"tenant-a", [][]byte{anonHash},
	)
	if !strings.Contains(visErasePlan, "poll_votes_visitor_erasure_idx") {
		t.Errorf("visitor erasure plan missing poll_votes_visitor_erasure_idx:\n%s", visErasePlan)
	}
	userPlan := explainPlan(t, pool,
		`SELECT EXISTS(SELECT 1 FROM `+s.votes+` WHERE scope=$1 AND question_id=$2 AND user_id=$3)`,
		"tenant-a", q.ID, userIDs[1],
	)
	if !strings.Contains(userPlan, "poll_votes_question_user_idx") {
		t.Errorf("user vote lookup plan missing poll_votes_question_user_idx:\n%s", userPlan)
	}
}

func TestEraseVisitorHashesTx(t *testing.T) {
	pool, schema := database(t)
	s := newStore(t, pool, schema, nil)

	q, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:      "tenant-a",
		Question:   "Pre-login anonymous votes erasure",
		MaxChoices: 2,
		Options:    []polls.OptionInput{{Label: "A"}, {Label: "B"}, {Label: "C"}},
	})
	check(t, err)

	// Two anonymous pre-login sessions + one unrelated visitor + one signed-in user vote.
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{q.Options[0].ID, q.Options[1].ID}, AnonymousID: "prelogin-session-1"})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{q.Options[1].ID}, AnonymousID: "prelogin-session-2"})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{q.Options[2].ID}, AnonymousID: "other-visitor-keep"})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{Scope: "tenant-a", QuestionID: q.ID, OptionIDs: []string{q.Options[0].ID}, UserID: alice})
	check(t, err)

	// Invalid hash length rejected.
	err = pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseVisitorHashesTx(t.Context(), tx, "tenant-a", [][]byte{[]byte("too-short")})
	})
	if !errors.Is(err, polls.ErrInvalid) {
		t.Fatalf("short hash error = %v, want ErrInvalid", err)
	}

	// Erase both pre-login visitor hashes atomically (including a duplicate to verify deduplication).
	h1 := polls.HashVisitor("tenant-a", "prelogin-session-1")
	h2 := polls.HashVisitor("tenant-a", "prelogin-session-2")
	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseVisitorHashesTx(t.Context(), tx, "tenant-a", [][]byte{h1, h2, h1})
	}))

	// Exact counters: 2 voters remain (other-visitor-keep + alice), 2 votes remain (opt0=1, opt1=0, opt2=1).
	assertCountersMatchRawVotes(t, pool, s, "tenant-a", q.ID)
	got, err := s.GetQuestion(t.Context(), "tenant-a", q.ID, polls.ViewerRef{AnonymousID: "prelogin-session-1"})
	check(t, err)
	if got.TotalVoters != 2 || got.TotalVotes != 2 || len(got.ViewerChoices) != 0 {
		t.Fatalf("after EraseVisitorHashesTx: %+v", got)
	}
	if got.Options[0].VoteCount != 1 || got.Options[1].VoteCount != 0 || got.Options[2].VoteCount != 1 {
		t.Fatalf("unexpected option counts after visitor hash erasure: %+v", got.Options)
	}
}

func TestAppIDIsolationAndTenantWideErasure(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, func() time.Time { return now })

	qA1, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Site A poll 1",
		LiveAt:   now.Add(-2 * time.Hour),
		Options:  []polls.OptionInput{{Label: "A1"}, {Label: "A2"}},
	})
	check(t, err)
	qA2, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Site A poll 2",
		LiveAt:   now.Add(-time.Hour),
		Options:  []polls.OptionInput{{Label: "A3"}, {Label: "A4"}},
	})
	check(t, err)
	qB, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-b.example",
		Question: "Site B poll",
		LiveAt:   now.Add(-30 * time.Minute),
		Options:  []polls.OptionInput{{Label: "B1"}, {Label: "B2"}},
	})
	check(t, err)

	if qA1.AppID != "https://site-a.example" || qB.AppID != "https://site-b.example" {
		t.Fatalf("created questions missing AppID: a=%+v b=%+v", qA1, qB)
	}

	// ListQuestions with AppID isolates sites and binds pagination cursors to AppID.
	pageA1, err := s.ListQuestions(t.Context(), polls.ListQuestionsOptions{
		Scope: "tenant-1",
		AppID: "https://site-a.example",
		Limit: 1,
	})
	check(t, err)
	if len(pageA1.Items) != 1 || pageA1.Items[0].ID != qA2.ID || !pageA1.HasMore {
		t.Fatalf("site-a page 1 = %+v", pageA1)
	}
	// Replaying site-a cursor on site-b must fail with ErrInvalid.
	if _, err := s.ListQuestions(t.Context(), polls.ListQuestionsOptions{
		Scope:  "tenant-1",
		AppID:  "https://site-b.example",
		Limit:  1,
		Cursor: pageA1.NextCursor,
	}); !errors.Is(err, polls.ErrInvalid) {
		t.Fatalf("cross-app cursor: got %v, want ErrInvalid", err)
	}
	// Empty AppID preserves backwards-compatible tenant-wide listing.
	allPage, err := s.ListQuestions(t.Context(), polls.ListQuestionsOptions{Scope: "tenant-1"})
	check(t, err)
	if len(allPage.Items) != 3 {
		t.Fatalf("empty AppID list count = %d, want 3", len(allPage.Items))
	}

	// Cross-app GetQuestion, Vote, and CloseQuestionForApp return ErrNotFound.
	if _, err := s.GetQuestion(t.Context(), "tenant-1", qB.ID, polls.ViewerRef{AppID: "https://site-a.example"}); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app GetQuestion: got %v, want ErrNotFound", err)
	}
	if _, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: qB.ID,
		OptionIDs:  []string{qB.Options[0].ID},
		UserID:     alice,
	}); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app Vote: got %v, want ErrNotFound", err)
	}
	if _, err := s.CloseQuestionForApp(t.Context(), "tenant-1", "https://site-a.example", qB.ID); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app CloseQuestionForApp: got %v, want ErrNotFound", err)
	}

	// Alice votes on both site-a and site-b; tenant-wide EraseUserTx erases BOTH!
	_, err = s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: qA1.ID,
		OptionIDs:  []string{qA1.Options[0].ID},
		UserID:     alice,
	})
	check(t, err)
	_, err = s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-1",
		AppID:      "https://site-b.example",
		QuestionID: qB.ID,
		OptionIDs:  []string{qB.Options[0].ID},
		UserID:     alice,
	})
	check(t, err)

	check(t, pgx.BeginFunc(t.Context(), pool, func(tx pgx.Tx) error {
		return s.EraseUserTx(t.Context(), tx, "tenant-1", alice)
	}))
	afterA, err := s.GetQuestion(t.Context(), "tenant-1", qA1.ID, polls.ViewerRef{AppID: "https://site-a.example", UserID: alice})
	check(t, err)
	afterB, err := s.GetQuestion(t.Context(), "tenant-1", qB.ID, polls.ViewerRef{AppID: "https://site-b.example", UserID: alice})
	check(t, err)
	if afterA.TotalVoters != 0 || afterB.TotalVoters != 0 {
		t.Fatalf("EraseUserTx did not erase across apps: a=%d b=%d", afterA.TotalVoters, afterB.TotalVoters)
	}
}

func TestPublishAndDeleteDraftQuestion(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, func() time.Time { return now })

	// Create a draft saved 2 hours ago.
	draft, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Draft poll to publish",
		IsActive: polls.Bool(false),
		LiveAt:   now.Add(-2 * time.Hour),
		Options:  []polls.OptionInput{{Label: "Yes"}, {Label: "No"}},
	})
	check(t, err)
	if draft.IsActive || draft.ClosesAt != nil {
		t.Fatalf("expected draft state, got %+v", draft)
	}

	// Cross-app PublishQuestion fails with ErrNotFound.
	if _, err := s.PublishQuestion(t.Context(), "tenant-1", "https://site-b.example", draft.ID); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app PublishQuestion: got %v, want ErrNotFound", err)
	}

	// PublishQuestion activates draft and advances past live_at to now.
	published, err := s.PublishQuestion(t.Context(), "tenant-1", "https://site-a.example", draft.ID)
	check(t, err)
	if !published.IsActive || !published.LiveAt.Equal(now) || !published.UpdatedAt.Equal(now) || len(published.Options) != 2 {
		t.Fatalf("unexpected published question: %+v", published)
	}

	// Publishing an already-active poll fails with ErrNotDraft.
	if _, err := s.PublishQuestion(t.Context(), "tenant-1", "https://site-a.example", draft.ID); !errors.Is(err, polls.ErrNotDraft) {
		t.Fatalf("re-publish active poll: got %v, want ErrNotDraft", err)
	}
	// Deleting an active poll fails with ErrNotDraft.
	if err := s.DeleteDraftQuestion(t.Context(), "tenant-1", "https://site-a.example", draft.ID); !errors.Is(err, polls.ErrNotDraft) {
		t.Fatalf("delete active poll: got %v, want ErrNotDraft", err)
	}

	// Closing and attempting to publish fails with ErrNotDraft.
	_, err = s.CloseQuestionForApp(t.Context(), "tenant-1", "https://site-a.example", draft.ID)
	check(t, err)
	if _, err := s.PublishQuestion(t.Context(), "tenant-1", "https://site-a.example", draft.ID); !errors.Is(err, polls.ErrNotDraft) {
		t.Fatalf("publish closed poll: got %v, want ErrNotDraft", err)
	}

	// Draft with future live_at keeps its scheduled live_at when published.
	futureLive := now.Add(4 * time.Hour)
	schedDraft, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Scheduled draft",
		IsActive: polls.Bool(false),
		LiveAt:   futureLive,
		Options:  []polls.OptionInput{{Label: "1"}, {Label: "2"}},
	})
	check(t, err)
	pubSched, err := s.PublishQuestion(t.Context(), "tenant-1", "https://site-a.example", schedDraft.ID)
	check(t, err)
	if !pubSched.IsActive || !pubSched.LiveAt.Equal(futureLive) {
		t.Fatalf("scheduled draft publish altered live_at: got %+v want live_at=%v", pubSched, futureLive)
	}

	// Zero-vote draft can be soft-deleted via DeleteDraftQuestion.
	delDraft, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Draft to delete",
		IsActive: polls.Bool(false),
		Options:  []polls.OptionInput{{Label: "A"}, {Label: "B"}},
	})
	check(t, err)
	if err := s.DeleteDraftQuestion(t.Context(), "tenant-1", "https://site-b.example", delDraft.ID); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app delete draft: got %v, want ErrNotFound", err)
	}
	check(t, s.DeleteDraftQuestion(t.Context(), "tenant-1", "https://site-a.example", delDraft.ID))
	if _, err := s.GetQuestion(t.Context(), "tenant-1", delDraft.ID, polls.ViewerRef{AppID: "https://site-a.example"}); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("deleted draft still visible: got %v, want ErrNotFound", err)
	}
}

func TestUpdateAndReopenQuestion(t *testing.T) {
	pool, schema := database(t)
	now := time.Date(2026, 12, 12, 12, 0, 0, 0, time.UTC)
	s := newStore(t, pool, schema, func() time.Time { return now })

	// 1. Draft poll: editing title, language, allow_vote_change, max_choices, and options succeeds.
	draft, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Original draft?",
		Language: "en",
		IsActive: polls.Bool(false),
		Options:  []polls.OptionInput{{Label: "A"}, {Label: "B"}},
	})
	check(t, err)

	newTitle := "Updated draft?"
	newLang := "ja"
	newMax := 2
	// Cross-app update returns ErrNotFound.
	if _, err := s.UpdateQuestion(t.Context(), polls.UpdateQuestionInput{
		Scope:      "tenant-1",
		AppID:      "https://site-b.example",
		QuestionID: draft.ID,
		Question:   &newTitle,
	}); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app UpdateQuestion: got %v, want ErrNotFound", err)
	}

	// Setting closes_at on a draft is rejected so drafts cannot accidentally become closed.
	futureClose := now.Add(24 * time.Hour)
	if _, err := s.UpdateQuestion(t.Context(), polls.UpdateQuestionInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: draft.ID,
		ClosesAt:   polls.TimeValue(&futureClose),
	}); !errors.Is(err, polls.ErrInvalid) {
		t.Fatalf("draft closes_at update: got %v, want ErrInvalid", err)
	}

	editedDraft, err := s.UpdateQuestion(t.Context(), polls.UpdateQuestionInput{
		Scope:           "tenant-1",
		AppID:           "https://site-a.example",
		QuestionID:      draft.ID,
		Question:        &newTitle,
		Language:        &newLang,
		MaxChoices:      &newMax,
		AllowVoteChange: polls.Bool(true),
		Options:         []polls.OptionInput{{Label: "One"}, {Label: "Two"}, {Label: "Three"}},
	})
	check(t, err)
	if editedDraft.Question != "Updated draft?" || editedDraft.Language != "ja" || editedDraft.MaxChoices != 2 || !editedDraft.AllowVoteChange || len(editedDraft.Options) != 3 {
		t.Fatalf("unexpected edited draft: %+v", editedDraft)
	}

	// Reopening a draft fails with ErrNotClosed.
	if _, err := s.ReopenQuestion(t.Context(), "tenant-1", "https://site-a.example", draft.ID, nil); !errors.Is(err, polls.ErrNotClosed) {
		t.Fatalf("reopen draft: got %v, want ErrNotClosed", err)
	}

	// 2. Publish and vote on the poll -> options/max_choices locked (ErrNotDraft), metadata editable.
	live, err := s.PublishQuestion(t.Context(), "tenant-1", "https://site-a.example", draft.ID)
	check(t, err)
	voted, err := s.Vote(t.Context(), polls.VoteInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: live.ID,
		OptionIDs:  []string{live.Options[0].ID},
		UserID:     alice,
	})
	check(t, err)
	if voted.TotalVoters != 1 {
		t.Fatalf("expected 1 voter, got %d", voted.TotalVoters)
	}

	if _, err := s.UpdateQuestion(t.Context(), polls.UpdateQuestionInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: live.ID,
		Options:    []polls.OptionInput{{Label: "X"}, {Label: "Y"}},
	}); !errors.Is(err, polls.ErrNotDraft) {
		t.Fatalf("edit live options: got %v, want ErrNotDraft", err)
	}

	liveTitle := "Live edited title?"
	editedLive, err := s.UpdateQuestion(t.Context(), polls.UpdateQuestionInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: live.ID,
		Question:   &liveTitle,
		ClosesAt:   polls.TimeValue(&futureClose),
	})
	check(t, err)
	if editedLive.Question != liveTitle || editedLive.ClosesAt == nil || !editedLive.ClosesAt.Equal(futureClose) || editedLive.TotalVoters != 1 {
		t.Fatalf("unexpected edited live poll: %+v", editedLive)
	}

	// Clearing closes_at on an active poll succeeds.
	clearedLive, err := s.UpdateQuestion(t.Context(), polls.UpdateQuestionInput{
		Scope:      "tenant-1",
		AppID:      "https://site-a.example",
		QuestionID: live.ID,
		ClosesAt:   polls.TimeValue(nil),
	})
	check(t, err)
	if clearedLive.ClosesAt != nil {
		t.Fatalf("expected cleared closes_at, got %v", clearedLive.ClosesAt)
	}

	// Reopening an already-active poll fails with ErrNotClosed.
	if _, err := s.ReopenQuestion(t.Context(), "tenant-1", "https://site-a.example", live.ID, nil); !errors.Is(err, polls.ErrNotClosed) {
		t.Fatalf("reopen active poll: got %v, want ErrNotClosed", err)
	}

	// 3. Close the poll, then reopen it: is_active=true, past closes_at cleared, votes preserved.
	closed, err := s.CloseQuestionForApp(t.Context(), "tenant-1", "https://site-a.example", live.ID)
	check(t, err)
	if closed.IsActive || closed.ClosesAt == nil {
		t.Fatalf("expected closed poll, got %+v", closed)
	}

	// Cross-app reopen returns ErrNotFound.
	if _, err := s.ReopenQuestion(t.Context(), "tenant-1", "https://site-b.example", live.ID, nil); !errors.Is(err, polls.ErrNotFound) {
		t.Fatalf("cross-app reopen: got %v, want ErrNotFound", err)
	}

	reopened, err := s.ReopenQuestion(t.Context(), "tenant-1", "https://site-a.example", live.ID, nil)
	check(t, err)
	if !reopened.IsActive || reopened.ClosesAt != nil || reopened.TotalVoters != 1 || reopened.Options[0].VoteCount != 1 {
		t.Fatalf("unexpected reopened poll: %+v", reopened)
	}

	// 4. Time-expired poll (is_active=true, closes_at <= now) can also be reopened with a new closes_at.
	pastClose := now.Add(-time.Minute)
	expired, err := s.CreateQuestion(t.Context(), polls.CreateQuestionInput{
		Scope:    "tenant-1",
		AppID:    "https://site-a.example",
		Question: "Expired poll?",
		IsActive: polls.Bool(true),
		LiveAt:   now.Add(-2 * time.Hour),
		ClosesAt: &pastClose,
		Options:  []polls.OptionInput{{Label: "Yes"}, {Label: "No"}},
	})
	check(t, err)
	reopenedExp, err := s.ReopenQuestion(t.Context(), "tenant-1", "https://site-a.example", expired.ID, &futureClose)
	check(t, err)
	if !reopenedExp.IsActive || reopenedExp.ClosesAt == nil || !reopenedExp.ClosesAt.Equal(futureClose) {
		t.Fatalf("unexpected reopened expired poll: %+v", reopenedExp)
	}
}

func TestMigrationsChainLoad(t *testing.T) {
	migs, err := chain.Load("crm")
	check(t, err)
	if len(migs) != 4 {
		t.Fatalf("len(migs) = %d, want 4", len(migs))
	}
	last := migs[len(migs)-1]
	if !strings.Contains(last.Content, "ADD COLUMN IF NOT EXISTS app_id") || !strings.Contains(last.Content, "poll_questions_scope_app_active_idx") {
		t.Fatalf("unexpected 0004 migration SQL: %s", last.Content)
	}
}
