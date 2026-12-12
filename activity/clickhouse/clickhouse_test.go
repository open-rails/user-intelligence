package clickhouse

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ClickHouse/clickhouse-go/v2/lib/driver"
	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/recommend"
)

func quietLogger() *slog.Logger {
	return slog.New(slog.NewTextHandler(io.Discard, nil))
}

func boolPtr(v bool) *bool { return &v }

// mockRows implements driver.Rows for pure-Go unit tests.
type mockRows struct {
	rows [][]any
	idx  int
	err  error
}

func (m *mockRows) Next() bool {
	if m.idx >= len(m.rows) {
		return false
	}
	m.idx++
	return true
}

func (m *mockRows) Scan(dest ...any) error {
	row := m.rows[m.idx-1]
	if len(dest) != len(row) {
		return fmt.Errorf("mockRows: scan len %d != row len %d", len(dest), len(row))
	}
	for i := range dest {
		dv := reflect.ValueOf(dest[i])
		if dv.Kind() != reflect.Pointer {
			return fmt.Errorf("mockRows: dest[%d] not pointer", i)
		}
		dv.Elem().Set(reflect.ValueOf(row[i]))
	}
	return nil
}

func (m *mockRows) ScanStruct(any) error         { return nil }
func (m *mockRows) ColumnTypes() []driver.ColumnType { return nil }
func (m *mockRows) Totals(...any) error          { return nil }
func (m *mockRows) Columns() []string            { return nil }
func (m *mockRows) Close() error                 { return nil }
func (m *mockRows) Err() error                   { return m.err }

// mockConn implements Conn + Ping for unit tests.
type mockConn struct {
	mu      sync.Mutex
	execFn  func(ctx context.Context, query string, args ...any) error
	queryFn func(ctx context.Context, query string, args ...any) (driver.Rows, error)
	pingFn  func(ctx context.Context) error
	execs   []string
}

func (m *mockConn) Exec(ctx context.Context, query string, args ...any) error {
	m.mu.Lock()
	m.execs = append(m.execs, query)
	fn := m.execFn
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, query, args...)
	}
	return nil
}

func (m *mockConn) Query(ctx context.Context, query string, args ...any) (driver.Rows, error) {
	m.mu.Lock()
	fn := m.queryFn
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx, query, args...)
	}
	return &mockRows{}, nil
}

func (m *mockConn) Ping(ctx context.Context) error {
	m.mu.Lock()
	fn := m.pingFn
	m.mu.Unlock()
	if fn != nil {
		return fn(ctx)
	}
	return nil
}

// memCatalog is a simple in-memory catalog.Store for unit tests.
type memCatalog struct {
	mu    sync.Mutex
	items []catalog.Item
}

func (m *memCatalog) Upsert(_ context.Context, scope string, items ...catalog.Item) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, it := range items {
		norm, err := catalog.ValidateItem(it)
		if err != nil {
			return err
		}
		norm.Scope = scope
		if norm.UpdatedAt.IsZero() {
			norm.UpdatedAt = time.Now().UTC()
		}
		replaced := false
		for i, cur := range m.items {
			if cur.Scope == scope && cur.System == norm.System && cur.Type == norm.Type && cur.ID == norm.ID {
				m.items[i] = norm
				replaced = true
				break
			}
		}
		if !replaced {
			m.items = append(m.items, norm)
		}
	}
	return nil
}

func (m *memCatalog) Delete(_ context.Context, scope string, refs ...catalog.DeleteRef) error {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, ref := range refs {
		r, err := catalog.ValidateDeleteRef(ref)
		if err != nil {
			return err
		}
		kept := m.items[:0]
		for _, it := range m.items {
			if it.Scope == scope && it.System == r.System && it.Type == r.Type && it.ID == r.ID {
				continue
			}
			kept = append(kept, it)
		}
		m.items = kept
	}
	return nil
}

func (m *memCatalog) Get(_ context.Context, scope, system, itemType, id string) (catalog.Item, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	for _, it := range m.items {
		if it.Scope == scope && it.System == system && it.Type == itemType && it.ID == id {
			return it, nil
		}
	}
	return catalog.Item{}, catalog.ErrNotFound
}

func (m *memCatalog) List(_ context.Context, scope string, filter catalog.ListFilter) (catalog.ItemPage, error) {
	m.mu.Lock()
	defer m.mu.Unlock()
	f, err := catalog.ValidateListFilter(filter)
	if err != nil {
		return catalog.ItemPage{}, err
	}
	var out []catalog.Item
	for _, it := range m.items {
		if it.Scope != scope {
			continue
		}
		if f.ActiveOnly && !it.Active {
			continue
		}
		if f.System != "" && it.System != f.System {
			continue
		}
		if f.Type != "" && it.Type != f.Type {
			continue
		}
		if f.Language != "" && !strings.EqualFold(it.Language, f.Language) {
			continue
		}
		if len(f.Tags) > 0 && !containsAll(it.Tags, f.Tags) {
			continue
		}
		if len(f.Creators) > 0 && !containsAny(it.Creators, f.Creators) {
			continue
		}
		out = append(out, it)
	}
	if out == nil {
		out = []catalog.Item{}
	}
	return catalog.ItemPage{Items: out}, nil
}

func TestConfigValidationAndTLS(t *testing.T) {
	if _, err := Open(Config{}); err == nil {
		t.Fatal("expected error for empty Addr")
	}
	if _, err := (Config{TLS: false, CAFile: "/tmp/ca.pem"}).tlsConfig(); err == nil {
		t.Fatal("expected error when CAFile set without TLS")
	}
	badPEM := filepath.Join(t.TempDir(), "bad.pem")
	if err := os.WriteFile(badPEM, []byte("not a cert"), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := (Config{TLS: true, CAFile: badPEM}).tlsConfig(); err == nil {
		t.Fatal("expected error for invalid PEM CAFile")
	}
	tlsCfg, err := (Config{TLS: true}).tlsConfig()
	if err != nil || tlsCfg == nil {
		t.Fatalf("expected valid TLS config without CAFile, got cfg=%v err=%v", tlsCfg, err)
	}
	if !(Config{Cluster: "userintel"}).isReplicated() {
		t.Fatal("expected Cluster != '' to default to replicated")
	}
	if (Config{}).isReplicated() {
		t.Fatal("expected empty Cluster to default to non-replicated")
	}
	if !(Config{Replicated: boolPtr(true)}).isReplicated() {
		t.Fatal("expected explicit Replicated=true to be honored")
	}
	if (Config{Cluster: "userintel", Replicated: boolPtr(false)}).isReplicated() {
		t.Fatal("expected explicit Replicated=false to be honored")
	}
	if got := (Config{}).ledgerApp(); got != DefaultLedgerApp {
		t.Fatalf("ledgerApp = %q, want %q", got, DefaultLedgerApp)
	}
	if got := (Config{LedgerApp: "custom_app"}).ledgerApp(); got != "custom_app" {
		t.Fatalf("ledgerApp = %q, want custom_app", got)
	}
}

func TestMigrationSQLRenderingAndSplitting(t *testing.T) {
	repSteps, err := loadMigrations(true)
	if err != nil {
		t.Fatalf("loadMigrations(true): %v", err)
	}
	if len(repSteps) != 3 {
		t.Fatalf("expected 3 migration steps (0001 + 0002 + 0003), got %d", len(repSteps))
	}
	sql := repSteps[0].Content
	for _, want := range []string{
		"ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}')",
		"ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/{table}', '{replica}', erased_at)",
		"TTL toDate(ts) + toIntervalDay(90)",
		"ttl_only_drop_parts = 1",
		"INDEX idx_activity_ingested",
		"{{ON_CLUSTER}}",
	} {
		if !strings.Contains(sql, want) {
			t.Fatalf("replicated SQL missing %q", want)
		}
	}
	sql2 := repSteps[1].Content
	for _, want := range []string{
		"ALTER TABLE activity {{ON_CLUSTER}}",
		"ADD COLUMN IF NOT EXISTS `event_id` String DEFAULT ''",
		"ADD COLUMN IF NOT EXISTS `event` LowCardinality(String) DEFAULT ''",
		"ADD COLUMN IF NOT EXISTS `signal` LowCardinality(String) DEFAULT ''",
		"ADD COLUMN IF NOT EXISTS `currency` LowCardinality(String) DEFAULT ''",
		"ADD COLUMN IF NOT EXISTS `amount` Float64 DEFAULT 0",
		"ADD COLUMN IF NOT EXISTS `properties` String DEFAULT '' CODEC(ZSTD(3))",
		"ADD INDEX IF NOT EXISTS idx_activity_event event TYPE set(256) GRANULARITY 4",
	} {
		if !strings.Contains(sql2, want) {
			t.Fatalf("0002 migration SQL missing %q", want)
		}
	}

	singleSteps, err := loadMigrations(false)
	if err != nil {
		t.Fatalf("loadMigrations(false): %v", err)
	}
	singleSQL := singleSteps[0].Content
	if strings.Contains(singleSQL, "ReplicatedMergeTree") || strings.Contains(singleSQL, "ReplicatedReplacingMergeTree") {
		t.Fatalf("single-node SQL still contains Replicated engine:\n%s", singleSQL)
	}
	if !strings.Contains(singleSQL, "ENGINE = MergeTree()") || !strings.Contains(singleSQL, "ENGINE = ReplacingMergeTree(erased_at)") {
		t.Fatalf("single-node SQL missing MergeTree()/ReplacingMergeTree(erased_at)")
	}

	rendered := renderStandaloneSQL(singleSQL, "analytics_test", "")
	stmts := splitSQL(rendered)
	if len(stmts) != 4 {
		t.Fatalf("expected 4 SQL statements, got %d", len(stmts))
	}
	for i, tbl := range []string{"analytics_test.activity", "analytics_test.content_daily", "analytics_test.audience_daily", "analytics_test.erasures"} {
		if !strings.Contains(stmts[i], "CREATE TABLE IF NOT EXISTS "+tbl) {
			t.Fatalf("stmt %d missing qualified table %s:\n%s", i, tbl, stmts[i])
		}
	}

	rendered2 := renderStandaloneSQL(singleSteps[1].Content, "analytics_test", "")
	stmts2 := splitSQL(rendered2)
	if len(stmts2) != 2 {
		t.Fatalf("expected 2 ALTER statements in 0002, got %d", len(stmts2))
	}
	for i, s := range stmts2 {
		if !strings.Contains(s, "ALTER TABLE analytics_test.activity") {
			t.Fatalf("0002 stmt %d missing qualified ALTER TABLE analytics_test.activity:\n%s", i, s)
		}
	}

	renderedCluster := renderStandaloneSQL(repSteps[0].Content, "analytics_test", "userintel")
	if !strings.Contains(renderedCluster, "CREATE TABLE IF NOT EXISTS analytics_test.activity") || !strings.Contains(renderedCluster, "ON CLUSTER userintel") {
		t.Fatalf("cluster render missing ON CLUSTER:\n%s", renderedCluster)
	}
	renderedCluster2 := renderStandaloneSQL(repSteps[1].Content, "analytics_test", "userintel")
	if !strings.Contains(renderedCluster2, "ALTER TABLE analytics_test.activity") || !strings.Contains(renderedCluster2, "ON CLUSTER userintel") {
		t.Fatalf("0002 cluster render missing qualified ALTER + ON CLUSTER:\n%s", renderedCluster2)
	}

	sql3 := repSteps[2].Content
	for _, want := range []string{
		"ALTER TABLE activity {{ON_CLUSTER}}",
		"ADD COLUMN IF NOT EXISTS `version_id` String DEFAULT '' AFTER `content_id`",
	} {
		if !strings.Contains(sql3, want) {
			t.Fatalf("0003 migration SQL missing %q", want)
		}
	}
	rendered3 := renderStandaloneSQL(singleSteps[2].Content, "analytics_test", "")
	stmts3 := splitSQL(rendered3)
	if len(stmts3) != 1 || !strings.Contains(stmts3[0], "ALTER TABLE analytics_test.activity") {
		t.Fatalf("0003 standalone render unexpected: %+v", stmts3)
	}
	renderedCluster3 := renderStandaloneSQL(repSteps[2].Content, "analytics_test", "userintel")
	if !strings.Contains(renderedCluster3, "ALTER TABLE analytics_test.activity") || !strings.Contains(renderedCluster3, "ON CLUSTER userintel") {
		t.Fatalf("0003 cluster render missing qualified ALTER + ON CLUSTER:\n%s", renderedCluster3)
	}
}

func mockSchemaConn(replicated bool, mutate func(tableRows [][]any, colRows [][]any) ([][]any, [][]any)) *mockConn {
	var tableRows [][]any
	var colRows [][]any
	for name, spec := range expectedSchema {
		eng := spec.engine
		engFull := eng + "()"
		if spec.version != "" {
			engFull = eng + "(" + spec.version + ")"
		}
		if replicated {
			eng = "Replicated" + spec.engine
			if spec.version != "" {
				engFull = eng + "('/clickhouse/tables/{database}/{table}', '{replica}', " + spec.version + ")"
			} else {
				engFull = eng + "('/clickhouse/tables/{database}/{table}', '{replica}')"
			}
		}
		tableRows = append(tableRows, []any{name, eng, engFull, spec.sortingKey, spec.partitionKey})
		for _, c := range spec.columns {
			colRows = append(colRows, []any{name, c[0], c[1]})
		}
	}
	if mutate != nil {
		tableRows, colRows = mutate(tableRows, colRows)
	}
	return &mockConn{
		queryFn: func(_ context.Context, q string, _ ...any) (driver.Rows, error) {
			if strings.Contains(q, "system.tables") {
				return &mockRows{rows: tableRows}, nil
			}
			if strings.Contains(q, "system.columns") {
				return &mockRows{rows: colRows}, nil
			}
			return &mockRows{}, nil
		},
	}
}

func TestCheckSchemaValidation(t *testing.T) {
	ctx := context.Background()

	if err := CheckSchema(ctx, mockSchemaConn(true, nil), "analytics"); err != nil {
		t.Fatalf("replicated schema should pass: %v", err)
	}
	if err := CheckSchema(ctx, mockSchemaConn(false, nil), "analytics"); err != nil {
		t.Fatalf("single-node schema should pass: %v", err)
	}

	// Mutate schema: drop erasures version column, alter activity column type, add extra column.
	badConn := mockSchemaConn(true, func(tableRows, colRows [][]any) ([][]any, [][]any) {
		for i, r := range tableRows {
			if r[0] == "erasures" {
				tableRows[i][2] = "ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/{table}', '{replica}')"
			}
		}
		for i, c := range colRows {
			if c[0] == "activity" && c[1] == "active_ms" {
				colRows[i][2] = "UInt64"
			}
		}
		colRows = append(colRows, []any{"content_daily", "stray_col", "String"})
		return tableRows, colRows
	})
	err := CheckSchema(ctx, badConn, "analytics")
	var mismatch *activity.SchemaMismatchError
	if !errors.As(err, &mismatch) {
		t.Fatalf("expected *activity.SchemaMismatchError, got %T: %v", err, err)
	}
	joined := strings.Join(mismatch.Problems, "; ")
	for _, want := range []string{"erasures version column", "activity.active_ms type UInt64", "content_daily unexpected column stray_col"} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected problem %q in %q", want, joined)
		}
	}
}

func TestStoreInsertChunkingAndPartialFailure(t *testing.T) {
	ctx := context.Background()
	var calls int
	var totalPlaceholders int
	conn := &mockConn{
		execFn: func(_ context.Context, query string, args ...any) error {
			calls++
			totalPlaceholders += len(args) / 29
			if !strings.HasPrefix(query, "INSERT INTO analytics.activity (") {
				t.Errorf("unexpected query prefix: %s", query)
			}
			return nil
		},
	}
	st, err := NewStore(conn, "analytics")
	if err != nil {
		t.Fatal(err)
	}

	rows := make([]activity.Row, 2500)
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	for i := range rows {
		rows[i] = activity.Row{
			Subject: uuid.New(),
			At:      now,
			Action:  activity.ActionOpen,
		}
	}
	n, err := st.Insert(ctx, "site-a", rows)
	if err != nil || n != 2500 {
		t.Fatalf("Insert = (%d, %v), want (2500, nil)", n, err)
	}
	if calls != 3 || totalPlaceholders != 2500 {
		t.Fatalf("calls=%d rows=%d, want 3 calls / 2500 rows", calls, totalPlaceholders)
	}

	// Partial failure on 2nd chunk reports 1000 written.
	calls = 0
	conn.execFn = func(_ context.Context, _ string, _ ...any) error {
		calls++
		if calls == 2 {
			return errors.New("boom")
		}
		return nil
	}
	n, err = st.Insert(ctx, "site-a", rows)
	if err == nil || n != 1000 {
		t.Fatalf("Insert on partial failure = (%d, %v), want (1000, err)", n, err)
	}
}

func TestWriterAsyncBatchCapOutageAndDrain(t *testing.T) {
	ctx := context.Background()
	var (
		mu       sync.Mutex
		inserted = map[string][]activity.Row{}
		up       atomic.Bool
	)
	conn := &mockConn{
		execFn: func(_ context.Context, _ string, args ...any) error {
			mu.Lock()
			defer mu.Unlock()
			for i := 0; i < len(args); i += 29 {
				scope := args[i].(string)
				inserted[scope] = append(inserted[scope], activity.Row{
					Subject: uuid.MustParse(args[i+1].(string)),
					Action:  args[i+3].(string),
					Query:   args[i+21].(string),
				})
			}
			return nil
		},
	}
	st, err := NewStore(conn, "analytics")
	if err != nil {
		t.Fatal(err)
	}

	w := NewWriter(func() *Store {
		if !up.Load() {
			return nil
		}
		return st
	}, quietLogger(), WithFlushInterval(20*time.Millisecond), WithMaxBuffered(5))

	// Add 7 rows while ClickHouse is down: cap=5 drops the oldest 2 ("q0", "q1").
	for i := range 7 {
		scope := "site-a"
		if i%2 == 1 {
			scope = "site-b"
		}
		w.Add(scope, activity.Row{
			Subject: uuid.New(),
			At:      time.Now().UTC(),
			Action:  activity.ActionSearch,
			Query:   fmt.Sprintf("q%d", i),
		})
	}
	if got := w.Buffered(); got != 5 {
		t.Fatalf("Buffered = %d, want 5", got)
	}

	// Flush while down returns ErrDown and keeps all 5 rows buffered.
	if err := w.Flush(ctx); !errors.Is(err, ErrDown) {
		t.Fatalf("Flush while down = %v, want ErrDown", err)
	}
	if got := w.Buffered(); got != 5 {
		t.Fatalf("Buffered after ErrDown = %d, want 5", got)
	}

	// Bring ClickHouse back up, start background loop, wait for buffered 5 rows
	// to flush on ticker, then add q7 and Close to verify clean drain.
	up.Store(true)
	w.Start()
	waitFor(t, time.Second, func() bool { return w.Buffered() == 0 })
	w.Add("site-a", activity.Row{
		Subject: uuid.New(),
		At:      time.Now().UTC(),
		Action:  activity.ActionSearch,
		Query:   "q7",
	})
	if err := w.Close(ctx); err != nil {
		t.Fatalf("Close: %v", err)
	}
	if got := w.Buffered(); got != 0 {
		t.Fatalf("Buffered after Close = %d, want 0", got)
	}

	mu.Lock()
	defer mu.Unlock()
	total := len(inserted["site-a"]) + len(inserted["site-b"])
	if total != 6 {
		t.Fatalf("total inserted = %d, want 6 (q2..q7)", total)
	}
	seen := map[string]bool{}
	for _, list := range inserted {
		for _, r := range list {
			seen[r.Query] = true
		}
	}
	if seen["q0"] || seen["q1"] {
		t.Fatalf("expected oldest rows q0/q1 to be dropped, saw %v", seen)
	}
	for i := 2; i <= 7; i++ {
		if !seen[fmt.Sprintf("q%d", i)] {
			t.Fatalf("missing q%d in %v", i, seen)
		}
	}
}

func TestSignalPlaneOutageReconnectAndSwap(t *testing.T) {
	var healthy atomic.Bool
	var pingOK atomic.Bool
	pingOK.Store(true)

	conn := mockSchemaConn(false, nil)
	conn.pingFn = func(context.Context) error {
		if !pingOK.Load() {
			return errors.New("connection lost")
		}
		return nil
	}

	plane := NewSignalPlane(
		Config{Database: "analytics"},
		WithPlaneLogger(quietLogger()),
		WithPlaneTimings(50*time.Millisecond, 25*time.Millisecond, 15*time.Millisecond, 50*time.Millisecond),
		WithPlaneConnect(func(ctx context.Context) (Conn, error) {
			if !healthy.Load() {
				return nil, errors.New("clickhouse unreachable")
			}
			if err := CheckSchema(ctx, conn, "analytics"); err != nil {
				return nil, err
			}
			return conn, nil
		}),
	)

	plane.Start(context.Background())
	defer plane.Close()

	// Starts down cleanly without stalling.
	if plane.Store() != nil {
		t.Fatal("expected Store() == nil while ClickHouse is down")
	}
	if err := plane.Ready(context.Background()); err == nil {
		t.Fatal("expected Ready() error while down")
	}

	// Recover ClickHouse -> supervisor connects and swaps Store() atomically.
	healthy.Store(true)
	waitFor(t, time.Second, func() bool { return plane.Store() != nil })
	if err := plane.Ready(context.Background()); err != nil {
		t.Fatalf("expected Ready() == nil when up, got %v", err)
	}

	// Simulate outage via failing Ping -> Store() swaps back to nil.
	healthy.Store(false)
	pingOK.Store(false)
	waitFor(t, time.Second, func() bool { return plane.Store() == nil })

	// Recover again -> reconnects cleanly.
	pingOK.Store(true)
	healthy.Store(true)
	waitFor(t, time.Second, func() bool { return plane.Store() != nil })
}

func waitFor(t *testing.T, timeout time.Duration, cond func() bool) {
	t.Helper()
	deadline := time.Now().Add(timeout)
	for time.Now().Before(deadline) {
		if cond() {
			return
		}
		time.Sleep(5 * time.Millisecond)
	}
	t.Fatal("timed out waiting for condition")
}

func TestLiveDaysAndTrendingScore(t *testing.T) {
	at := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC) // 0.5 day elapsed today
	from := time.Date(2026, 12, 4, 0, 0, 0, 0, time.UTC)

	// Published before window start: 6 past whole days + 0.5 today = 6.5
	if got := LiveDays(time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), from, at); got != 6.5 {
		t.Fatalf("LiveDays(old) = %v, want 6.5", got)
	}
	// Published today: 0 past days + 0.5 today = 0.5
	if got := LiveDays(time.Date(2026, 12, 10, 2, 0, 0, 0, time.UTC), from, at); got != 0.5 {
		t.Fatalf("LiveDays(today) = %v, want 0.5", got)
	}
	// Published today right after midnight: clamped to at least 1 hour (1/24)
	early := time.Date(2026, 12, 10, 0, 5, 0, 0, time.UTC)
	wantMin := 1.0 / 24.0
	if got := LiveDays(early, from, early); got != wantMin {
		t.Fatalf("LiveDays(early) = %v, want %v", got, wantMin)
	}
	if s := TrendingScore(10.0, time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC), from, at); s != 20.0 {
		t.Fatalf("TrendingScore = %v, want 20.0", s)
	}
}

func TestRecommenderOutageFallbackAndAffinityMath(t *testing.T) {
	ctx := context.Background()
	cat := &memCatalog{}
	pub := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	items := []catalog.Item{
		{
			System: "contentkit", Type: "gallery", ID: "g-en-free",
			Title: "Starlight Odyssey", Tags: []string{"sci-fi", "adventure"}, Creators: []string{"nova"},
			Language: "en", AccessTiers: nil, BlockedCountries: []string{"DE"}, PublishedAt: &pub, Active: true,
		},
		{
			System: "contentkit", Type: "gallery", ID: "g-en-vip",
			Title: "Starlight VIP", Tags: []string{"sci-fi"}, Creators: []string{"orion"},
			Language: "en", AccessTiers: []string{"vip"}, PublishedAt: &pub, Active: true,
		},
		{
			System: "contentkit", Type: "gallery", ID: "g-ja-free",
			Title: "Starlight JP", Tags: []string{"sci-fi"}, Creators: []string{"nova"},
			Language: "ja", PublishedAt: &pub, Active: true,
		},
	}
	if err := cat.Upsert(ctx, "site-main", items...); err != nil {
		t.Fatal(err)
	}

	// ClickHouse unavailable -> all three methods fall back transparently to Baseline!
	rec := NewRecommender(func() *Store { return nil }, cat, nil, WithRecommenderLogger(quietLogger()))

	rankRes, err := rec.Rankings(ctx, "site-main", recommend.RankingsQuery{
		Language: "en", AllowedAccessTiers: []string{"free"}, Country: "US",
	})
	if err != nil {
		t.Fatalf("Rankings fallback: %v", err)
	}
	if rankRes.Model != recommend.ModelBaselinePopularity {
		t.Fatalf("Model = %q, want %q", rankRes.Model, recommend.ModelBaselinePopularity)
	}
	if len(rankRes.Items) != 1 || rankRes.Items[0].ID != "g-en-free" {
		t.Fatalf("unexpected Rankings fallback items: %+v", rankRes.Items)
	}

	recRes, err := rec.Recommend(ctx, "site-main", recommend.RecommendQuery{
		UserID: uuid.NewString(), Language: "en", Country: "DE", // g-en-free blocked in DE
	})
	if err != nil {
		t.Fatalf("Recommend fallback: %v", err)
	}
	if recRes.Model != recommend.ModelBaselineAffinity {
		t.Fatalf("Model = %q, want %q", recRes.Model, recommend.ModelBaselineAffinity)
	}
	if len(recRes.Items) != 1 || recRes.Items[0].ID != "g-en-vip" {
		t.Fatalf("unexpected Recommend fallback items: %+v", recRes.Items)
	}

	searchRes, err := rec.Search(ctx, "site-main", recommend.SearchQuery{
		Query: "Starlight", Language: "en", ExcludeIDs: []string{"g-en-vip"},
	})
	if err != nil {
		t.Fatalf("Search fallback: %v", err)
	}
	if searchRes.Model != recommend.ModelBaselineSearch {
		t.Fatalf("Model = %q, want %q", searchRes.Model, recommend.ModelBaselineSearch)
	}
	if len(searchRes.Items) != 1 || searchRes.Items[0].ID != "g-en-free" {
		t.Fatalf("unexpected Search fallback items: %+v", searchRes.Items)
	}

	// Verify positive/negative outcomevalue.Q affinity math directly.
	idA := activity.ContentUUID("site-main", "gallery", "g-en-free")
	idB := activity.ContentUUID("site-main", "gallery", "g-en-vip")
	byUUID := map[uuid.UUID]catalog.Item{idA: items[0], idB: items[1]}
	aff := buildClickHouseAffinity([]activity.Outcome{
		{ContentID: idA, ContentKind: "gallery", Class: activity.ClassComplete, Reaction: activity.ReactionFavorite},
		{ContentID: idB, ContentKind: "gallery", Class: activity.ClassBounce, Reaction: activity.ReactionDislike, Reason: activity.NotInto},
	}, byUUID, activity.Defaults(), activity.SegmentOf)

	if _, neg := aff.negative[idB]; !neg {
		t.Fatal("expected disliked item in negative exclusion set")
	}
	if aff.creators["nova"] <= 0 {
		t.Fatalf("expected positive creator affinity for nova, got %v", aff.creators["nova"])
	}
	if aff.creators["orion"] >= 0 {
		t.Fatalf("expected negative creator affinity for orion, got %v", aff.creators["orion"])
	}
}

func TestRecommenderFilterAndCardParity(t *testing.T) {
	ctx := context.Background()
	cat := &memCatalog{}
	pub := time.Date(2026, 12, 9, 0, 0, 0, 0, time.UTC)
	minPages := 40.0
	if err := cat.Upsert(ctx, "site-main",
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g-match",
			Title: "Starlight Deluxe", Aliases: []string{"スターライト"},
			Tags: []string{"sci-fi"}, Creators: []string{"nova"}, Language: "en",
			Facets:        map[string][]string{"rating": {"all_ages"}},
			NumericFacets: map[string]float64{"pages": 64},
			Card:          map[string]any{"code": "deluxe", "pages": 64},
			PublishedAt:   &pub, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g-skip",
			Title: "Starlight Mini",
			Tags: []string{"sci-fi"}, Creators: []string{"nova"}, Language: "en",
			Facets:        map[string][]string{"rating": {"all_ages"}},
			NumericFacets: map[string]float64{"pages": 8},
			Card:          map[string]any{"code": "mini", "pages": 8},
			PublishedAt:   &pub, Active: true,
		},
	); err != nil {
		t.Fatal(err)
	}

	flt := &catalog.Filter{
		And: []*catalog.Filter{
			{FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"}},
			{NumRange: &catalog.NumRange{Key: "pages", Min: &minPages}},
		},
	}

	// Verify filterItems honors catalog.Filter and toRankedItems clones Card.
	filtered := filterItems(cat.items, facetSpec{filter: flt})
	if len(filtered) != 1 || filtered[0].ID != "g-match" {
		t.Fatalf("filterItems with catalog.Filter = %+v", filtered)
	}
	ranked := toRankedItems([]scoredCandidate{{item: filtered[0], score: 1.0, reason: "test"}}, 10)
	if len(ranked) != 1 || ranked[0].Card["code"] != "deluxe" {
		t.Fatalf("toRankedItems Card = %+v", ranked)
	}

	// Verify fallback through Recommender preserves Filter and Card across all 3 methods.
	rec := NewRecommender(func() *Store { return nil }, cat, nil, WithRecommenderLogger(quietLogger()))
	rRes, err := rec.Rankings(ctx, "site-main", recommend.RankingsQuery{Filter: flt})
	if err != nil || len(rRes.Items) != 1 || rRes.Items[0].ID != "g-match" || rRes.Items[0].Card["code"] != "deluxe" {
		t.Fatalf("Rankings with filter+card: %+v err=%v", rRes, err)
	}
	sRes, err := rec.Search(ctx, "site-main", recommend.SearchQuery{Query: "スターライト", Filter: flt})
	if err != nil || len(sRes.Items) != 1 || sRes.Items[0].ID != "g-match" || sRes.Items[0].Card["code"] != "deluxe" {
		t.Fatalf("Search alias+filter+card: %+v err=%v", sRes, err)
	}
}

func TestSubjectExclusionsQueryAndFallbackOnError(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	cidSeen := uuid.New()
	cidHidden := uuid.New()
	cidBoth := uuid.New()

	var capturedSQL string
	conn := &mockConn{
		queryFn: func(_ context.Context, query string, _ ...any) (driver.Rows, error) {
			capturedSQL = query
			return &mockRows{
				rows: [][]any{
					{cidSeen, true, false},
					{cidHidden, false, true},
					{cidBoth, true, true},
				},
			}, nil
		},
	}
	st, err := NewStore(conn, "analytics")
	if err != nil {
		t.Fatal(err)
	}

	seen, hidden, err := st.SubjectExclusions(ctx, "site-main", []uuid.UUID{uuid.New()}, nil, now.Add(-24*time.Hour), now, true, true, 50000)
	if err != nil {
		t.Fatalf("SubjectExclusions: %v", err)
	}
	for _, want := range []string{
		"action IN ('open', 'progress', 'hide')",
		"subject IN (SELECT subject FROM ui_subjects)",
		"analytics.erasures",
		"argMaxIf(value, ts, action = 'hide') = 1",
		"LIMIT 10000",
		"SETTINGS max_execution_time = 5",
	} {
		if !strings.Contains(capturedSQL, want) {
			t.Fatalf("SubjectExclusions SQL missing %q:\n%s", want, capturedSQL)
		}
	}
	if _, ok := seen[cidSeen]; !ok {
		t.Fatal("expected cidSeen in seen")
	}
	if _, ok := seen[cidBoth]; !ok {
		t.Fatal("expected cidBoth in seen")
	}
	if _, ok := seen[cidHidden]; ok {
		t.Fatal("cidHidden should not be in seen")
	}
	if _, ok := hidden[cidHidden]; !ok {
		t.Fatal("expected cidHidden in hidden")
	}
	if _, ok := hidden[cidBoth]; !ok {
		t.Fatal("expected cidBoth in hidden")
	}
	if _, ok := hidden[cidSeen]; ok {
		t.Fatal("cidSeen should not be in hidden")
	}

	// Verify ClickHouse SubjectExclusions error falls back cleanly in Search and Rankings.
	cat := &memCatalog{}
	pub := now.Add(-24 * time.Hour)
	_ = cat.Upsert(ctx, "site-main", catalog.Item{
		System: "contentkit", Type: "gallery", ID: "g-1", Title: "Starlight", Active: true, PublishedAt: &pub,
	})
	failConn := &mockConn{
		queryFn: func(_ context.Context, query string, _ ...any) (driver.Rows, error) {
			if strings.Contains(query, "argMaxIf(value, ts, action = 'hide')") ||
				strings.Contains(query, "argMaxIf(a.value, a.ts, a.action = 'hide')") {
				return nil, errors.New("clickhouse timeout")
			}
			return &mockRows{}, nil
		},
	}
	failStore, _ := NewStore(failConn, "analytics")
	rec := NewRecommender(func() *Store { return failStore }, cat, nil, WithRecommenderNow(func() time.Time { return now }), WithRecommenderLogger(quietLogger()))

	sRes, err := rec.Search(ctx, "site-main", recommend.SearchQuery{
		Query: "Starlight", UserID: uuid.NewString(), ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil || sRes.Model != recommend.ModelBaselineSearch || len(sRes.Items) != 1 {
		t.Fatalf("Search fallback on exclusions error: %+v err=%v", sRes, err)
	}
	rRes, err := rec.Rankings(ctx, "site-main", recommend.RankingsQuery{
		UserID: uuid.NewString(), ExcludeSeen: true, ExcludeHidden: true,
	})
	if err != nil || rRes.Model != recommend.ModelBaselinePopularity || len(rRes.Items) != 1 {
		t.Fatalf("Rankings fallback on exclusions error: %+v err=%v", rRes, err)
	}
}

func TestJobScheduleAndCallbacks(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 0, 20, 0, 0, time.UTC) // past 00:15 UTC CloseDelay

	var rebuiltDays []string
	var execQueries []string
	conn := &mockConn{
		execFn: func(_ context.Context, q string, _ ...any) error {
			execQueries = append(execQueries, q)
			return nil
		},
	}
	st, err := NewStore(conn, "analytics")
	if err != nil {
		t.Fatal(err)
	}

	// Returns ErrDown when Store() is nil.
	downJob := &Job{Scope: "site-main", Store: func() *Store { return nil }, Log: quietLogger()}
	if err := downJob.RunOnce(ctx); !errors.Is(err, ErrDown) {
		t.Fatalf("expected ErrDown, got %v", err)
	}

	var linksCalls int
	job := &Job{
		Scope: "site-main",
		Store: func() *Store { return st },
		Links: func(_ context.Context, _ string, _ time.Time) ([]activity.Link, error) {
			linksCalls++
			return nil, nil
		},
		OnRebuilt: func(_ context.Context, _ string, day time.Time) error {
			rebuiltDays = append(rebuiltDays, day.Format(time.DateOnly))
			return nil
		},
		Now: func() time.Time { return now },
		Log: quietLogger(),
	}

	// First run at 00:20 UTC: closes yesterday (2026-12-09) AND rolls up today (2026-12-10) AND runs DeleteErased.
	if err := job.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce #1: %v", err)
	}
	if len(rebuiltDays) != 2 || rebuiltDays[0] != "2026-12-09" || rebuiltDays[1] != "2026-12-10" {
		t.Fatalf("rebuiltDays #1 = %v, want [2026-12-09 2026-12-10]", rebuiltDays)
	}
	if linksCalls != 2 {
		t.Fatalf("linksCalls = %d, want 2", linksCalls)
	}

	// Second run 10 minutes later: neither close nor hourly rollup nor daily erase is due.
	now = now.Add(10 * time.Minute)
	rebuiltDays = nil
	if err := job.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce #2: %v", err)
	}
	if len(rebuiltDays) != 0 {
		t.Fatalf("expected no rebuilds within 10m, got %v", rebuiltDays)
	}

	// Third run 1 hour later: today's hourly rollup runs again (not yesterday's close).
	now = now.Add(time.Hour)
	if err := job.RunOnce(ctx); err != nil {
		t.Fatalf("RunOnce #3: %v", err)
	}
	if len(rebuiltDays) != 1 || rebuiltDays[0] != "2026-12-10" {
		t.Fatalf("rebuiltDays #3 = %v, want [2026-12-10]", rebuiltDays)
	}
	if len(execQueries) == 0 {
		t.Fatal("expected ClickHouse DDL/rollup queries to execute")
	}
}

func TestUnifiedEventQueriesSQLGeneration(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var captured []string
	conn := &mockConn{
		queryFn: func(_ context.Context, q string, _ ...any) (driver.Rows, error) {
			captured = append(captured, q)
			return &mockRows{}, nil
		},
	}
	st, err := NewStore(conn, "analytics")
	if err != nil {
		t.Fatal(err)
	}

	if _, err := st.ListEvents(ctx, "site-a", behavior.ListEventsOptions{
		Events: []behavior.Kind{behavior.KindCTAClicked},
		Limit:  10,
	}, nil); err != nil {
		t.Fatalf("ListEvents: %v", err)
	}
	if _, err := st.HasMatchingEvent(ctx, activity.HasMatchingEventQuery{
		Scope:  "site-a",
		UserID: uuid.NewString(),
		Events: []behavior.Kind{behavior.KindCheckoutPaid},
		Since:  now.Add(-time.Hour),
	}); err != nil {
		t.Fatalf("HasMatchingEvent: %v", err)
	}
	if _, err := st.SubjectsMatchingEvent(ctx, activity.SubjectsMatchingEventQuery{
		Scope:    "site-a",
		Event:    behavior.KindCTAClicked,
		Since:    now.Add(-time.Hour),
		MinCount: 2,
	}); err != nil {
		t.Fatalf("SubjectsMatchingEvent: %v", err)
	}
	if _, err := st.Conversions(ctx, activity.ConversionsQuery{
		Scope:            "site-a",
		ConversionEvents: []string{"checkout_paid"},
	}); err != nil {
		t.Fatalf("Conversions: %v", err)
	}
	if _, err := st.EvaluateFunnel(ctx, journey.EvaluateFunnelParams{
		Scope:         "site-a",
		WindowSeconds: 3600,
		Grain:         "day",
		Steps: []journey.FunnelStepDef{
			{Name: "Pricing", Event: "page_viewed", Path: "/pricing*"},
			{Name: "Paid", Event: "checkout_paid"},
		},
	}, nil); err != nil {
		t.Fatalf("EvaluateFunnel: %v", err)
	}
	if _, err := st.SearchAnalytics(ctx, "site-a", behavior.SearchAnalyticsOptions{}); err != nil {
		t.Fatalf("SearchAnalytics: %v", err)
	}
	if _, err := st.EventUsage(ctx, "site-a", behavior.EventUsageOptions{}); err != nil {
		t.Fatalf("EventUsage: %v", err)
	}

	joined := strings.Join(captured, "\n---\n")
	for _, want := range []string{
		"ORDER BY a.ts DESC, a.event_id DESC",
		"subject IN (SELECT subject FROM ui_subjects)",
		"HAVING count() >= ?",
		"LIMIT 1 BY person, if(idem != '', idem, event_id)",
		"windowFunnel(3600000, 'strict_once')",
		"toStartOfDay(a.ts)",
		"startsWith(JSONExtractString(a.properties, '_meta', 'path'), ?)",
		"a.action = 'search'",
		"zero_result_count",
		"uniqExact(a.subject) AS unique_subjects",
		"toString(toDate(a.ts, 'UTC')) AS ev_day",
	} {
		if !strings.Contains(joined, want) {
			t.Fatalf("expected SQL fragment %q in:\n%s", want, joined)
		}
	}
}

func TestOutcomeSQLPaceGuardIndependentReactionsAndForgetSQL(t *testing.T) {
	ctx := context.Background()
	var capturedQueries []string
	var capturedExecs []string
	conn := &mockConn{
		queryFn: func(_ context.Context, query string, _ ...any) (driver.Rows, error) {
			capturedQueries = append(capturedQueries, query)
			return &mockRows{}, nil
		},
		execFn: func(_ context.Context, query string, _ ...any) error {
			capturedExecs = append(capturedExecs, query)
			return nil
		},
	}
	st, err := NewStore(conn, "analytics")
	if err != nil {
		t.Fatal(err)
	}
	now := time.Date(2026, 12, 10, 0, 0, 0, 0, time.UTC)
	if _, err := st.OutcomesWithQuery(ctx, activity.OutcomesQuery{
		Scope:      "site-a",
		Thresholds: activity.DefaultThresholds,
		KindThresholds: map[string]activity.Thresholds{
			"video": {SecondTime: 300 * time.Millisecond},
		},
		Subjects: []uuid.UUID{uuid.New()},
		From:     now.AddDate(0, 0, -1),
		To:       now,
	}); err != nil {
		t.Fatalf("OutcomesWithQuery: %v", err)
	}
	if len(capturedQueries) != 1 {
		t.Fatalf("expected 1 query, got %d", len(capturedQueries))
	}
	q := capturedQueries[0]
	for _, want := range []string{
		"minIf(a.current, a.action = 'progress' AND a.current > 0)",
		"AS day_start",
		"greatest(toInt64(furthest) - toInt64(day_start), 1)",
		"argMaxIf(tuple(a.value, toString(a.reason)), a.ts, a.action = 'reaction') AS last_react",
		"argMaxIf(a.value, a.ts, a.action = 'favorite') AS last_fav",
		"argMaxIf(tuple(a.value, toString(a.reason)), a.ts, a.action = 'hide') AS last_hide",
		"multiIf(last_hide.1 = 1, 'hidden', last_fav = 1, 'favorite', last_react.1 = -1, 'dislike', last_react.1 = 1, 'like', '') AS reaction",
		"multiIf(content_kind = ?, ?, ?)",
	} {
		if !strings.Contains(q, want) {
			t.Fatalf("outcomeSQL missing %q:\n%s", want, q)
		}
	}

	if err := st.Forget(ctx, "site-a", []uuid.UUID{uuid.New()}, "gallery", []uuid.UUID{uuid.New()}); err != nil {
		t.Fatalf("Forget: %v", err)
	}
	if len(capturedExecs) != 1 {
		t.Fatalf("expected 1 Forget DELETE, got %d", len(capturedExecs))
	}
	fq := capturedExecs[0]
	for _, want := range []string{
		"DELETE FROM analytics.activity WHERE tenant = ? AND subject IN ? AND action IN ('open', 'progress', 'hide')",
		"AND content_kind = ?",
		"AND content_id IN ?",
	} {
		if !strings.Contains(fq, want) {
			t.Fatalf("Forget SQL missing %q:\n%s", want, fq)
		}
	}
}

type spyLinkStore struct {
	allCalls  int
	userCalls int
	links     []activity.Link
}

func (s *spyLinkStore) ListVisitorLinks(_ context.Context, _ string, _ time.Time) ([]activity.Link, error) {
	s.allCalls++
	return s.links, nil
}

func (s *spyLinkStore) ListVisitorLinksByUser(_ context.Context, _ string, _ string) ([]activity.Link, error) {
	s.userCalls++
	return s.links, nil
}

type spyBrowseItemsCatalog struct {
	memCatalog
	listKindsCalls   int
	browseCalls      int
	browseItemsCalls int
}

func (s *spyBrowseItemsCatalog) ListByIDs(_ context.Context, _ string, _ []string, _ catalog.ListFilter) ([]catalog.Item, error) {
	return nil, nil
}

func (s *spyBrowseItemsCatalog) ListKinds(_ context.Context, _, _ string) ([]string, error) {
	s.listKindsCalls++
	return []string{"gallery", "video"}, nil
}

func (s *spyBrowseItemsCatalog) Browse(_ context.Context, _ string, _ catalog.BrowseQuery) (catalog.BrowseResult, error) {
	s.browseCalls++
	return catalog.BrowseResult{Items: []catalog.Item{}}, nil
}

func (s *spyBrowseItemsCatalog) CountAndFacets(_ context.Context, _ string, _ catalog.BrowseQuery) (int, map[string][]catalog.FacetCount, error) {
	return 0, nil, nil
}

func (s *spyBrowseItemsCatalog) BrowseItems(_ context.Context, _ string, _ catalog.BrowseQuery) ([]catalog.Item, error) {
	s.browseItemsCalls++
	return []catalog.Item{{System: "contentkit", Type: "gallery", ID: "g-1", Title: "One", Active: true}}, nil
}

func TestRecommenderPhase3CachingAutoLinksAndBrowseItems(t *testing.T) {
	ctx := context.Background()
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	userID := uuid.NewString()
	acct := activity.SubjectUUID("site-a", userID, nil)
	anon := uuid.New()

	// 1. WithRecommenderLinkStore auto-detects ListVisitorLinksByUser and never calls ListVisitorLinks.
	ls := &spyLinkStore{links: []activity.Link{{Anonymous: anon, Account: acct}}}
	rec := NewRecommender(nil, &memCatalog{}, nil,
		WithRecommenderNow(func() time.Time { return now }),
		WithRecommenderLinkStore(ls),
	)
	subjs, links, err := rec.resolveActorSubjects(ctx, "site-a", userID, "")
	if err != nil {
		t.Fatalf("resolveActorSubjects: %v", err)
	}
	if ls.allCalls != 0 || ls.userCalls != 1 || len(subjs) != 2 || len(links) != 1 {
		t.Fatalf("WithRecommenderLinkStore: all=%d user=%d subjs=%d links=%d", ls.allCalls, ls.userCalls, len(subjs), len(links))
	}

	// 2. SetUserVisitorLinkLister auto-wires per-user links when only WithRecommenderLinks was configured.
	ls2 := &spyLinkStore{links: []activity.Link{{Anonymous: anon, Account: acct}}}
	rec2 := NewRecommender(nil, &memCatalog{}, nil,
		WithRecommenderNow(func() time.Time { return now }),
		WithRecommenderLinks(ls2.ListVisitorLinks),
	)
	rec2.SetUserVisitorLinkLister(ls2.ListVisitorLinksByUser)
	if _, _, err := rec2.resolveActorSubjects(ctx, "site-a", userID, ""); err != nil {
		t.Fatalf("resolveActorSubjects(setter): %v", err)
	}
	if ls2.allCalls != 0 || ls2.userCalls != 1 {
		t.Fatalf("SetUserVisitorLinkLister: all=%d user=%d, want 0 and 1", ls2.allCalls, ls2.userCalls)
	}

	// 3. ListKinds singleflight 2m cache hits within TTL and refreshes after expiry.
	spyCat := &spyBrowseItemsCatalog{}
	popQueries := 0
	popConn := &mockConn{
		queryFn: func(_ context.Context, _ string, _ ...any) (driver.Rows, error) {
			popQueries++
			return &mockRows{}, nil
		},
	}
	st, err := NewStore(popConn, "analytics")
	if err != nil {
		t.Fatal(err)
	}
	rec3 := NewRecommender(func() *Store { return st }, spyCat, nil,
		WithRecommenderNow(func() time.Time { return now }),
	)
	k1, err := rec3.cachedListKinds(ctx, spyCat, "site-a", "contentkit", now)
	if err != nil || len(k1) != 2 {
		t.Fatalf("cachedListKinds 1: %v %v", k1, err)
	}
	k2, err := rec3.cachedListKinds(ctx, spyCat, "site-a", "contentkit", now.Add(time.Minute))
	if err != nil || len(k2) != 2 || spyCat.listKindsCalls != 1 {
		t.Fatalf("cachedListKinds 2 (cache hit): calls=%d err=%v", spyCat.listKindsCalls, err)
	}
	_, err = rec3.cachedListKinds(ctx, spyCat, "site-a", "contentkit", now.Add(3*time.Minute))
	if err != nil || spyCat.listKindsCalls != 2 {
		t.Fatalf("cachedListKinds 3 (after TTL): calls=%d err=%v", spyCat.listKindsCalls, err)
	}

	// 4. Popularity 2m cache hits within TTL and refreshes after expiry.
	popQ := activity.PopularityQuery{
		Domain:   "d.test",
		Language: "en",
		AllTime:  true,
		Quality:  map[string]map[string]float64{"gallery": {"complete": 1.0}},
		Strong:   0.5,
	}
	if _, err := rec3.cachedPopularity(ctx, st, "site-a", popQ, now); err != nil {
		t.Fatalf("cachedPopularity 1: %v", err)
	}
	if _, err := rec3.cachedPopularity(ctx, st, "site-a", popQ, now.Add(time.Minute)); err != nil {
		t.Fatalf("cachedPopularity 2: %v", err)
	}
	if popQueries != 1 {
		t.Fatalf("Popularity cache hit expected 1 CH query, got %d", popQueries)
	}
	if _, err := rec3.cachedPopularity(ctx, st, "site-a", popQ, now.Add(3*time.Minute)); err != nil {
		t.Fatalf("cachedPopularity 3: %v", err)
	}
	if popQueries != 2 {
		t.Fatalf("Popularity after TTL expected 2 CH queries, got %d", popQueries)
	}

	// 5. browseItems prefers BrowseItems over Browse (skipping COUNT(*)).
	items, err := rec3.browseItems(ctx, spyCat, "site-a", catalog.BrowseQuery{Limit: 10})
	if err != nil || len(items) != 1 || spyCat.browseItemsCalls != 1 || spyCat.browseCalls != 0 {
		t.Fatalf("browseItems: len=%d browseItemsCalls=%d browseCalls=%d err=%v", len(items), spyCat.browseItemsCalls, spyCat.browseCalls, err)
	}
}
