package activity

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
)

// Outcome ordinals matching contentkit/internal/readingstore 1-to-1.
const (
	OutcomeNone     int16 = 0
	OutcomeBounce   int16 = 1
	OutcomeNeutral  int16 = 2
	OutcomeGood     int16 = 3
	OutcomeComplete int16 = 4
)

// Default debouncing and bounding parameters for ReadingStateExtractor.
const (
	DefaultReadingStateFlushEvery  = 2 * time.Second
	DefaultReadingStateMaxBuffered = 50_000
	DefaultReadingStateFlushWait   = 30 * time.Second
)

// BookmarkOutcome maps a progress report's unit, furthest point, and total
// length into a reading_state outcome ordinal matching contentkit's exact
// gallery/page vs video/second completion rules:
//   - page (or default): furthest >= length -> Complete, >= 50% -> Good, else Neutral
//   - second: >= 90% -> Complete, >= 50% -> Good, else Neutral
func BookmarkOutcome(unit string, furthest, length uint32) int16 {
	if length == 0 {
		return OutcomeNeutral
	}
	if strings.EqualFold(strings.TrimSpace(unit), UnitSecond) {
		if float64(furthest) >= float64(length)*0.9 {
			return OutcomeComplete
		}
		if float64(furthest) >= float64(length)*0.5 {
			return OutcomeGood
		}
		return OutcomeNeutral
	}
	if furthest >= length {
		return OutcomeComplete
	}
	if float64(furthest) >= float64(length)*0.5 {
		return OutcomeGood
	}
	return OutcomeNeutral
}

// ReadingStateDelta is one collapsed signed-in reading_state update pushed by
// User Intelligence's ETL extractor into a host application's reading_state
// table (e.g. ContentKit Postgres).
type ReadingStateDelta struct {
	Scope       string
	UserID      uuid.UUID
	ContentID   uuid.UUID
	ContentKind string
	Day         time.Time
	LastSeen    time.Time
	Outcome     int16
	Furthest    uint32
	Position    *uint32
	Hidden      *bool
}

// ReadingStateSink persists collapsed reading_state deltas for one scope.
type ReadingStateSink interface {
	ApplyReadingStates(ctx context.Context, scope string, deltas []ReadingStateDelta) error
}

// ReadingStateOption configures NewReadingStateExtractor.
type ReadingStateOption func(*ReadingStateExtractor)

// WithReadingStateFlushInterval overrides the periodic batch flush interval
// (default 2s).
func WithReadingStateFlushInterval(d time.Duration) ReadingStateOption {
	return func(e *ReadingStateExtractor) {
		if d > 0 {
			e.flushEvery = d
		}
	}
}

// WithReadingStateMaxBuffered overrides the maximum number of buffered
// (scope, user, content) entries held while the sink is slow or down
// (default 50,000).
func WithReadingStateMaxBuffered(n int) ReadingStateOption {
	return func(e *ReadingStateExtractor) {
		if n > 0 {
			e.maxBuffered = n
		}
	}
}

// WithReadingStateFlushWait overrides the per-flush timeout (default 30s).
func WithReadingStateFlushWait(d time.Duration) ReadingStateOption {
	return func(e *ReadingStateExtractor) {
		if d > 0 {
			e.flushWait = d
		}
	}
}

// WithReadingStateLogger overrides the structured logger used for async flush
// warnings (default slog.Default()).
func WithReadingStateLogger(log *slog.Logger) ReadingStateOption {
	return func(e *ReadingStateExtractor) {
		if log != nil {
			e.log = log
		}
	}
}

type readingStateKey struct {
	scope     string
	userID    uuid.UUID
	contentID uuid.UUID
}

type bufferedDelta struct {
	delta    ReadingStateDelta
	posAt    time.Time
	hiddenAt time.Time
	seq      uint64
}

// ReadingStateExtractor is a non-blocking in-memory debouncer/collapser that
// distills high-volume signed-in content activity rows (open, progress, hide)
// into compact ReadingStateDeltas for a host ReadingStateSink.
//
// Repeated progress ticks for the same (scope, userID, contentID) collapse in
// memory and flush every FlushEvery (default 2s), while ActionOpen and
// ActionHide trigger an immediate asynchronous wake so Resume and Hide update
// within milliseconds.
type ReadingStateExtractor struct {
	sink        ReadingStateSink
	flushEvery  time.Duration
	maxBuffered int
	flushWait   time.Duration
	log         *slog.Logger

	mu      sync.Mutex
	pending map[readingStateKey]*bufferedDelta
	nextSeq uint64
	dropped int

	flushMu sync.Mutex
	wake    chan struct{}
	stop    chan struct{}
	done    chan struct{}
}

// NewReadingStateExtractor builds a ReadingStateExtractor targeting sink.
func NewReadingStateExtractor(sink ReadingStateSink, opts ...ReadingStateOption) *ReadingStateExtractor {
	e := &ReadingStateExtractor{
		sink:        sink,
		flushEvery:  DefaultReadingStateFlushEvery,
		maxBuffered: DefaultReadingStateMaxBuffered,
		flushWait:   DefaultReadingStateFlushWait,
		log:         slog.Default(),
		pending:     make(map[readingStateKey]*bufferedDelta),
		wake:        make(chan struct{}, 1),
	}
	for _, opt := range opts {
		if opt != nil {
			opt(e)
		}
	}
	return e
}

// RecordRow extracts a ReadingStateDelta from a signed-in activity Row.
// Anonymous rows (Access == "" or Access == AccessAnonymous) are ignored.
func (e *ReadingStateExtractor) RecordRow(scope string, row Row) {
	if e == nil || row.Access == "" || row.Access == AccessAnonymous || row.Subject == uuid.Nil {
		return
	}
	e.RecordSignedInRow(scope, row.Subject, row)
}

// RecordSignedInRow extracts a ReadingStateDelta for an explicit signed-in
// userID from row. ActionOpen and ActionHide trigger an immediate async wake;
// ActionProgress batches on the periodic flush ticker.
func (e *ReadingStateExtractor) RecordSignedInRow(scope string, userID uuid.UUID, row Row) {
	if e == nil || e.sink == nil {
		return
	}
	scope = strings.TrimSpace(scope)
	if scope == "" || userID == uuid.Nil || row.ContentID == uuid.Nil {
		return
	}

	at := row.At.UTC()
	if at.IsZero() {
		at = time.Now().UTC()
	}

	var incoming bufferedDelta
	var urgent bool
	switch row.Action {
	case ActionOpen:
		incoming = bufferedDelta{
			delta: ReadingStateDelta{
				Scope:       scope,
				UserID:      userID,
				ContentID:   row.ContentID,
				ContentKind: row.ContentKind,
				Day:         utcDay(at),
				LastSeen:    at,
				Outcome:     OutcomeNone,
			},
		}
		urgent = true
	case ActionProgress:
		var pos *uint32
		if row.Current > 0 {
			p := row.Current
			pos = &p
		}
		incoming = bufferedDelta{
			delta: ReadingStateDelta{
				Scope:       scope,
				UserID:      userID,
				ContentID:   row.ContentID,
				ContentKind: row.ContentKind,
				Day:         utcDay(at),
				LastSeen:    at,
				Outcome:     BookmarkOutcome(row.Unit, row.Furthest, row.Length),
				Furthest:    row.Furthest,
				Position:    pos,
			},
			posAt: at,
		}
	case ActionHide:
		hidden := row.Value > 0
		incoming = bufferedDelta{
			delta: ReadingStateDelta{
				Scope:       scope,
				UserID:      userID,
				ContentID:   row.ContentID,
				ContentKind: row.ContentKind,
				Hidden:      &hidden,
			},
			hiddenAt: at,
		}
		urgent = true
	default:
		return
	}

	k := readingStateKey{scope: scope, userID: userID, contentID: row.ContentID}
	e.mu.Lock()
	e.mergeLocked(k, incoming)
	e.mu.Unlock()

	if urgent {
		e.triggerWake()
	}
}

func (e *ReadingStateExtractor) mergeLocked(k readingStateKey, incoming bufferedDelta) {
	if existing, ok := e.pending[k]; ok {
		mergeBufferedDelta(existing, incoming)
		return
	}
	if len(e.pending) >= e.maxBuffered {
		e.evictOldestLocked()
	}
	e.nextSeq++
	cp := incoming
	cp.seq = e.nextSeq
	if cp.delta.Position != nil {
		p := *cp.delta.Position
		cp.delta.Position = &p
	}
	if cp.delta.Hidden != nil {
		h := *cp.delta.Hidden
		cp.delta.Hidden = &h
	}
	e.pending[k] = &cp
}

func mergeBufferedDelta(dst *bufferedDelta, src bufferedDelta) {
	if src.delta.ContentKind != "" {
		dst.delta.ContentKind = src.delta.ContentKind
	}
	if !src.delta.Day.IsZero() && (dst.delta.Day.IsZero() || src.delta.Day.Before(dst.delta.Day)) {
		dst.delta.Day = src.delta.Day
	}
	if src.delta.LastSeen.After(dst.delta.LastSeen) {
		dst.delta.LastSeen = src.delta.LastSeen
	}
	if src.delta.Outcome > dst.delta.Outcome {
		dst.delta.Outcome = src.delta.Outcome
	}
	if src.delta.Furthest > dst.delta.Furthest {
		dst.delta.Furthest = src.delta.Furthest
	}
	if src.delta.Position != nil && (dst.delta.Position == nil || !src.posAt.Before(dst.posAt)) {
		p := *src.delta.Position
		dst.delta.Position = &p
		dst.posAt = src.posAt
	}
	if src.delta.Hidden != nil && (dst.delta.Hidden == nil || !src.hiddenAt.Before(dst.hiddenAt)) {
		h := *src.delta.Hidden
		dst.delta.Hidden = &h
		dst.hiddenAt = src.hiddenAt
	}
}

func (e *ReadingStateExtractor) evictOldestLocked() {
	var oldestKey readingStateKey
	var oldestSeq uint64
	first := true
	for k, v := range e.pending {
		if first || v.seq < oldestSeq {
			oldestKey = k
			oldestSeq = v.seq
			first = false
		}
	}
	if !first {
		delete(e.pending, oldestKey)
		e.dropped++
	}
}

func (e *ReadingStateExtractor) triggerWake() {
	select {
	case e.wake <- struct{}{}:
	default:
	}
}

// Start launches the background flush loop until Close is called. Idempotent.
func (e *ReadingStateExtractor) Start() {
	if e == nil {
		return
	}
	e.mu.Lock()
	if e.stop != nil {
		e.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	e.stop = stop
	e.done = done
	e.mu.Unlock()

	go func() {
		defer close(done)
		t := time.NewTicker(e.flushEvery)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-e.wake:
				e.flushAsync()
			case <-t.C:
				e.flushAsync()
			}
		}
	}()
}

func (e *ReadingStateExtractor) flushAsync() {
	ctx, cancel := context.WithTimeout(context.Background(), e.flushWait)
	defer cancel()
	if err := e.Flush(ctx); err != nil {
		e.log.Warn("user-intelligence: reading_state flush failed; will retry", "err", err)
	}
}

// Flush pushes all currently buffered deltas to the sink grouped by scope.
// Any scope whose sink call fails is re-merged back into the buffer so no
// updates are lost and newer concurrent updates win on merge.
func (e *ReadingStateExtractor) Flush(ctx context.Context) error {
	if e == nil || e.sink == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	e.mu.Lock()
	snap := e.pending
	dropped := e.dropped
	e.pending = make(map[readingStateKey]*bufferedDelta)
	e.dropped = 0
	e.mu.Unlock()

	if dropped > 0 {
		e.log.Warn("user-intelligence: reading_state buffer full; oldest entries dropped", "entries", dropped)
	}
	if len(snap) == 0 {
		return nil
	}

	byScope := make(map[string][]*bufferedDelta)
	for _, entry := range snap {
		byScope[entry.delta.Scope] = append(byScope[entry.delta.Scope], entry)
	}
	scopes := make([]string, 0, len(byScope))
	for sc := range byScope {
		scopes = append(scopes, sc)
	}
	slices.Sort(scopes)

	var errs []error
	for _, sc := range scopes {
		entries := byScope[sc]
		deltas := make([]ReadingStateDelta, len(entries))
		for i, entry := range entries {
			deltas[i] = cloneDelta(entry.delta)
		}
		if err := e.sink.ApplyReadingStates(ctx, sc, deltas); err != nil {
			errs = append(errs, err)
			e.mu.Lock()
			for _, entry := range entries {
				k := readingStateKey{scope: entry.delta.Scope, userID: entry.delta.UserID, contentID: entry.delta.ContentID}
				e.mergeLocked(k, *entry)
			}
			e.mu.Unlock()
		}
	}
	return errors.Join(errs...)
}

// Close stops the background loop and drains all buffered deltas within ctx.
func (e *ReadingStateExtractor) Close(ctx context.Context) error {
	if e == nil {
		return nil
	}
	e.mu.Lock()
	stop := e.stop
	done := e.done
	e.stop = nil
	e.done = nil
	e.mu.Unlock()

	if stop != nil {
		close(stop)
		<-done
	}
	return e.Flush(ctx)
}

func cloneDelta(d ReadingStateDelta) ReadingStateDelta {
	if d.Position != nil {
		p := *d.Position
		d.Position = &p
	}
	if d.Hidden != nil {
		h := *d.Hidden
		d.Hidden = &h
	}
	return d
}
