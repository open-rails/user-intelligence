package clickhouse

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/open-rails/user-intelligence/activity"
)

// FlushEvery is how long the writer gathers rows before one INSERT.
const FlushEvery = time.Second

// MaxBuffered bounds the rows a process holds while ClickHouse is down or
// slow; past it the oldest are dropped.
const MaxBuffered = 50_000

// flushWait bounds one background flush.
const flushWait = 30 * time.Second

// ErrDown indicates ClickHouse is currently unavailable; callers retry later.
var ErrDown = errors.New("clickhouse: ClickHouse is down")

// WriterOption configures NewWriter.
type WriterOption func(*Writer)

// WithFlushInterval overrides the periodic flush interval (default FlushEvery = 1s).
func WithFlushInterval(d time.Duration) WriterOption {
	return func(w *Writer) {
		if d > 0 {
			w.every = d
		}
	}
}

// WithMaxBuffered overrides the buffered row cap (default MaxBuffered = 50_000).
func WithMaxBuffered(n int) WriterOption {
	return func(w *Writer) {
		if n > 0 {
			w.maxBuffered = n
		}
	}
}

// WithFlushWait overrides the per-background-flush timeout (default 30s).
func WithFlushWait(d time.Duration) WriterOption {
	return func(w *Writer) {
		if d > 0 {
			w.flushWait = d
		}
	}
}

type scopedRow struct {
	scope string
	row   activity.Row
}

// Writer is a multi-scope activity intake buffer implementing activity.Writer:
// requests enqueue rows via Add and return immediately while one background
// goroutine writes batches every FlushEvery. Analytics is best effort: rows
// that cannot be written stay queued for retry, and the oldest rows are dropped
// past MaxBuffered.
type Writer struct {
	store       func() *Store // nil while ClickHouse is down
	log         *slog.Logger
	every       time.Duration
	maxBuffered int
	flushWait   time.Duration

	mu      sync.Mutex
	rows    []scopedRow
	dropped int
	stop    chan struct{}
	done    chan struct{}

	flushMu sync.Mutex
}

// Compile-time check that *Writer implements activity.Writer.
var _ activity.Writer = (*Writer)(nil)

// NewWriter buffers multi-scope activity rows for the *Store returned by store
// at each flush (store may return nil while ClickHouse is down).
func NewWriter(store func() *Store, log *slog.Logger, opts ...WriterOption) *Writer {
	if log == nil {
		log = slog.Default()
	}
	w := &Writer{
		store:       store,
		log:         log,
		every:       FlushEvery,
		maxBuffered: MaxBuffered,
		flushWait:   flushWait,
	}
	for _, opt := range opts {
		if opt != nil {
			opt(w)
		}
	}
	return w
}

// Add queues rows under scope for the next flush. Rows past MaxBuffered drop
// the oldest buffered rows first.
func (w *Writer) Add(scope string, rows ...activity.Row) {
	if w == nil || len(rows) == 0 {
		return
	}
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return
	}
	w.mu.Lock()
	for _, r := range rows {
		w.rows = append(w.rows, scopedRow{scope: scope, row: r})
	}
	if over := len(w.rows) - w.maxBuffered; over > 0 {
		w.rows = append(w.rows[:0], w.rows[over:]...)
		w.dropped += over
	}
	w.mu.Unlock()
}

// Start flushes every FlushEvery until Close. Idempotent.
func (w *Writer) Start() {
	if w == nil {
		return
	}
	w.mu.Lock()
	if w.stop != nil {
		w.mu.Unlock()
		return
	}
	stop := make(chan struct{})
	done := make(chan struct{})
	w.stop = stop
	w.done = done
	w.mu.Unlock()

	go func() {
		defer close(done)
		t := time.NewTicker(w.every)
		defer t.Stop()
		for {
			select {
			case <-stop:
				return
			case <-t.C:
				ctx, cancel := context.WithTimeout(context.Background(), w.flushWait)
				if err := w.Flush(ctx); err != nil {
					w.log.Warn("user-intelligence: activity not written yet; will retry", "err", err)
				}
				cancel()
			}
		}
	}()
}

// Flush writes every currently buffered row grouped by scope. Any rows that
// cannot be written stay queued ahead of newer arrivals (subject to MaxBuffered).
func (w *Writer) Flush(ctx context.Context) error {
	if w == nil {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	w.flushMu.Lock()
	defer w.flushMu.Unlock()

	w.mu.Lock()
	rows, dropped := w.rows, w.dropped
	w.rows, w.dropped = nil, 0
	w.mu.Unlock()

	if dropped > 0 {
		w.log.Warn("user-intelligence: activity buffer full; oldest rows dropped", "rows", dropped)
	}
	if len(rows) == 0 {
		return nil
	}

	var store *Store
	if w.store != nil {
		store = w.store()
	}
	if store == nil {
		w.requeue(rows)
		return ErrDown
	}

	byScope := make(map[string][]activity.Row)
	for _, sr := range rows {
		byScope[sr.scope] = append(byScope[sr.scope], sr.row)
	}
	scopes := make([]string, 0, len(byScope))
	for sc := range byScope {
		scopes = append(scopes, sc)
	}
	slices.Sort(scopes)

	var (
		remaining []scopedRow
		errs      []error
	)
	for _, sc := range scopes {
		batch := byScope[sc]
		written, err := store.Insert(ctx, sc, batch)
		if err != nil {
			errs = append(errs, err)
			for _, r := range batch[written:] {
				remaining = append(remaining, scopedRow{scope: sc, row: r})
			}
		}
	}
	if len(remaining) > 0 {
		w.requeue(remaining)
	}
	return errors.Join(errs...)
}

func (w *Writer) requeue(failed []scopedRow) {
	w.mu.Lock()
	w.rows = append(failed, w.rows...)
	if over := len(w.rows) - w.maxBuffered; over > 0 {
		w.rows = w.rows[over:]
		w.dropped += over
	}
	w.mu.Unlock()
}

// Close stops the background loop and drains all buffered rows within ctx.
func (w *Writer) Close(ctx context.Context) error {
	if w == nil {
		return nil
	}
	w.mu.Lock()
	stop := w.stop
	done := w.done
	w.stop = nil
	w.done = nil
	w.mu.Unlock()

	if stop != nil {
		close(stop)
		<-done
	}
	return w.Flush(ctx)
}

// Buffered returns the number of rows currently waiting in memory.
func (w *Writer) Buffered() int {
	if w == nil {
		return 0
	}
	w.mu.Lock()
	defer w.mu.Unlock()
	return len(w.rows)
}
