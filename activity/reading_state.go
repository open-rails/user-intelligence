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
// length into a reading_state outcome ordinal aligned with ClickHouse
// outcomeSQL using DefaultThresholds.GoodFraction (0.30) and
// DefaultThresholds.CompleteFraction (0.90):
//   - page (or default): furthest >= length -> Complete, >= 30% -> Good, else Neutral
//   - second: >= 90% -> Complete, >= 30% -> Good, else Neutral
func BookmarkOutcome(unit string, furthest, length uint32) int16 {
	if length == 0 {
		return OutcomeNeutral
	}
	if strings.EqualFold(strings.TrimSpace(unit), UnitSecond) {
		if float64(furthest) >= float64(length)*DefaultThresholds.CompleteFraction {
			return OutcomeComplete
		}
		if float64(furthest) >= float64(length)*DefaultThresholds.GoodFraction {
			return OutcomeGood
		}
		return OutcomeNeutral
	}
	if furthest >= length {
		return OutcomeComplete
	}
	if float64(furthest) >= float64(length)*DefaultThresholds.GoodFraction {
		return OutcomeGood
	}
	return OutcomeNeutral
}

// ReadingStateDelta is one collapsed signed-in reading_state update pushed by
// User Intelligence's ETL extractor into User Intelligence's compact
// reading_state table and any optional host sink (e.g. ContentKit Postgres).
type ReadingStateDelta struct {
	Scope       string    `json:"scope,omitempty"`
	UserID      uuid.UUID `json:"user_id"`
	ContentID   uuid.UUID `json:"content_id"`
	ContentKind string    `json:"content_kind,omitempty"`
	VersionID   string    `json:"version_id,omitempty"`
	Day         time.Time `json:"day,omitempty"`
	LastSeen    time.Time `json:"last_seen,omitempty"`
	Outcome     int16     `json:"outcome"`
	Furthest    uint32    `json:"furthest"`
	Position    *uint32   `json:"position,omitempty"`
	Hidden      *bool     `json:"hidden,omitempty"`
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
	delta     ReadingStateDelta
	posAt     time.Time
	hiddenAt  time.Time
	versionAt time.Time
	seq       uint64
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

// SignedInRow pairs a scope and signed-in user ID with an activity Row for
// atomic batch recording into ReadingStateExtractor.
type SignedInRow struct {
	Scope  string
	UserID uuid.UUID
	Row    Row
}

// RecordSignedInRow extracts a ReadingStateDelta for an explicit signed-in
// userID from row. ActionOpen and ActionHide trigger an immediate async wake;
// ActionProgress batches on the periodic flush ticker.
func (e *ReadingStateExtractor) RecordSignedInRow(scope string, userID uuid.UUID, row Row) {
	e.RecordSignedInBatch([]SignedInRow{{Scope: scope, UserID: userID, Row: row}})
}

// RecordSignedInBatch collapses a batch of signed-in activity rows under a
// single lock before triggering at most one async wake, so an ActionOpen and
// ActionProgress arriving in the same request always merge into one delta.
func (e *ReadingStateExtractor) RecordSignedInBatch(rows []SignedInRow) {
	if e == nil || e.sink == nil || len(rows) == 0 {
		return
	}

	type prepared struct {
		key      readingStateKey
		incoming bufferedDelta
	}
	batch := make([]prepared, 0, len(rows))
	urgent := false

	for _, item := range rows {
		scope := strings.TrimSpace(item.Scope)
		if scope == "" || item.UserID == uuid.Nil || item.Row.ContentID == uuid.Nil {
			continue
		}
		at := item.Row.At.UTC()
		if at.IsZero() {
			at = time.Now().UTC()
		}

		var incoming bufferedDelta
		versionID := strings.TrimSpace(item.Row.VersionID)
		switch item.Row.Action {
		case ActionOpen:
			incoming = bufferedDelta{
				delta: ReadingStateDelta{
					Scope:       scope,
					UserID:      item.UserID,
					ContentID:   item.Row.ContentID,
					ContentKind: item.Row.ContentKind,
					VersionID:   versionID,
					Day:         utcDay(at),
					LastSeen:    at,
					Outcome:     OutcomeNone,
				},
			}
			if versionID != "" {
				incoming.versionAt = at
			}
			urgent = true
		case ActionProgress:
			var pos *uint32
			if item.Row.Current > 0 {
				p := item.Row.Current
				pos = &p
			}
			incoming = bufferedDelta{
				delta: ReadingStateDelta{
					Scope:       scope,
					UserID:      item.UserID,
					ContentID:   item.Row.ContentID,
					ContentKind: item.Row.ContentKind,
					VersionID:   versionID,
					Day:         utcDay(at),
					LastSeen:    at,
					Outcome:     BookmarkOutcome(item.Row.Unit, item.Row.Furthest, item.Row.Length),
					Furthest:    item.Row.Furthest,
					Position:    pos,
				},
				posAt: at,
			}
			if versionID != "" {
				incoming.versionAt = at
			}
		case ActionHide:
			hidden := item.Row.Value > 0
			incoming = bufferedDelta{
				delta: ReadingStateDelta{
					Scope:       scope,
					UserID:      item.UserID,
					ContentID:   item.Row.ContentID,
					ContentKind: item.Row.ContentKind,
					Hidden:      &hidden,
				},
				hiddenAt: at,
			}
			urgent = true
		default:
			continue
		}

		batch = append(batch, prepared{
			key:      readingStateKey{scope: scope, userID: item.UserID, contentID: item.Row.ContentID},
			incoming: incoming,
		})
	}
	if len(batch) == 0 {
		return
	}

	e.mu.Lock()
	for _, p := range batch {
		e.mergeLocked(p.key, p.incoming)
	}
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
	if src.delta.VersionID != "" && (dst.delta.VersionID == "" || !src.versionAt.Before(dst.versionAt)) {
		dst.delta.VersionID = src.delta.VersionID
		dst.versionAt = src.versionAt
	}
}

// Drop removes any buffered deltas for (scope, userID) matching contentIDs
// (or all buffered deltas for (scope, userID) when contentIDs is empty).
// Acquiring flushMu ensures any in-flight flush completes before Drop returns
// so subsequent DELETE /v1/reading-state calls never resurrect from buffered
// ticks.
func (e *ReadingStateExtractor) Drop(scope string, userID uuid.UUID, contentIDs ...uuid.UUID) {
	if e == nil || userID == uuid.Nil {
		return
	}
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return
	}
	e.flushMu.Lock()
	defer e.flushMu.Unlock()

	e.mu.Lock()
	defer e.mu.Unlock()
	if len(contentIDs) == 0 {
		for k := range e.pending {
			if k.scope == scope && k.userID == userID {
				delete(e.pending, k)
			}
		}
		return
	}
	for _, cid := range contentIDs {
		if cid == uuid.Nil {
			continue
		}
		delete(e.pending, readingStateKey{scope: scope, userID: userID, contentID: cid})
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
