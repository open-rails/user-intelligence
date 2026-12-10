package clickhouse

import (
	"context"
	"embed"
	"errors"
	"fmt"
	"io/fs"
	"regexp"
	"slices"
	"strings"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jackc/pgx/v5/stdlib"
	"github.com/open-rails/migratekit"
	"github.com/open-rails/migratekit/chmigrate"
	"github.com/open-rails/user-intelligence/activity"
)

// DefaultLedgerApp is the default migratekit/chmigrate Postgres ledger app name.
const DefaultLedgerApp = "user_intelligence_activity"

//go:embed migrations/*.sql
var migrationsEmbed embed.FS

var identRe = regexp.MustCompile(`^[A-Za-z_][A-Za-z0-9_]*$`)

// CreateDatabase creates the activity database (ON CLUSTER when cluster is
// set). migratekit connects to the target database, so it must exist first.
func CreateDatabase(ctx context.Context, conn Exec, database, cluster string) error {
	if conn == nil {
		return errors.New("clickhouse: conn is required")
	}
	database = strings.TrimSpace(database)
	if !identRe.MatchString(database) {
		return fmt.Errorf("clickhouse: invalid database name %q", database)
	}
	onCluster := ""
	cluster = strings.TrimSpace(cluster)
	if cluster != "" {
		if !identRe.MatchString(cluster) {
			return fmt.Errorf("clickhouse: invalid cluster name %q", cluster)
		}
		onCluster = " ON CLUSTER " + cluster
	}
	if err := conn.Exec(ctx, "CREATE DATABASE IF NOT EXISTS "+database+onCluster); err != nil {
		return fmt.Errorf("clickhouse: create database: %w", err)
	}
	return nil
}

// Migrate creates cfg.Database if missing, applies the embedded ClickHouse
// activity migrations via migratekit/chmigrate (tracked and locked in pgPool
// under cfg.LedgerApp or DefaultLedgerApp), and validates the resulting schema
// with CheckSchema. All DDL uses CREATE TABLE IF NOT EXISTS so existing
// analytics.* databases migrate idempotently with zero data loss.
func Migrate(ctx context.Context, pgPool *pgxpool.Pool, cfg Config) error {
	if ctx == nil {
		return errors.New("clickhouse: migration context is required")
	}
	addr := strings.TrimSpace(cfg.Addr)
	database := strings.TrimSpace(cfg.Database)
	cluster := strings.TrimSpace(cfg.Cluster)
	if pgPool == nil || addr == "" || database == "" {
		return errors.New("clickhouse: Migrate requires a PostgreSQL ledger pool, Addr, and Database")
	}
	if !identRe.MatchString(database) {
		return fmt.Errorf("clickhouse: invalid database name %q", database)
	}
	if cluster != "" && !identRe.MatchString(cluster) {
		return fmt.Errorf("clickhouse: invalid cluster name %q", cluster)
	}
	tlsConfig, err := cfg.tlsConfig()
	if err != nil {
		return err
	}

	adminCfg := cfg
	adminCfg.Database = "default"
	admin, err := Open(adminCfg)
	if err != nil {
		return fmt.Errorf("clickhouse: open migration connection: %w", err)
	}
	defer admin.Close()

	if err := CreateDatabase(ctx, admin, database, cluster); err != nil {
		return err
	}

	steps, err := loadMigrations(cfg.isReplicated())
	if err != nil {
		return err
	}

	sqlDB := stdlib.OpenDBFromPool(pgPool)
	defer sqlDB.Close()

	m := chmigrate.New(&chmigrate.Config{
		ClientAddr: addr,
		Database:   database,
		Username:   cfg.Username,
		Password:   cfg.Password,
		Cluster:    cluster,
		TLS:        tlsConfig,
		App:        cfg.ledgerApp(),
		PostgresDB: sqlDB,
	})
	defer m.Close()

	if err := m.ApplyMigrations(ctx, steps); err != nil {
		return fmt.Errorf("clickhouse: apply migrations: %w", err)
	}
	if err := CheckSchema(ctx, admin, database); err != nil {
		return fmt.Errorf("clickhouse: validate migrated schema: %w", err)
	}
	return nil
}

// MigrateStandalone creates database if missing, applies the embedded activity
// DDL directly over conn (without a PostgreSQL ledger), and validates the
// resulting schema with CheckSchema.
//
// When cluster == "" && !replicated, tables are created with single-node
// MergeTree() / ReplacingMergeTree(erased_at) engines; otherwise
// ReplicatedMergeTree / ReplicatedReplacingMergeTree (with ON CLUSTER when
// cluster != "") are used.
func MigrateStandalone(ctx context.Context, conn Conn, database, cluster string, replicated bool) error {
	if ctx == nil {
		return errors.New("clickhouse: migration context is required")
	}
	if conn == nil {
		return errors.New("clickhouse: conn is required")
	}
	database = strings.TrimSpace(database)
	cluster = strings.TrimSpace(cluster)
	if !identRe.MatchString(database) {
		return fmt.Errorf("clickhouse: invalid database name %q", database)
	}
	if cluster != "" && !identRe.MatchString(cluster) {
		return fmt.Errorf("clickhouse: invalid cluster name %q", cluster)
	}
	if err := CreateDatabase(ctx, conn, database, cluster); err != nil {
		return err
	}

	useReplicated := replicated || cluster != ""
	steps, err := loadMigrations(useReplicated)
	if err != nil {
		return err
	}

	for _, step := range steps {
		rendered := renderStandaloneSQL(step.Content, database, cluster)
		for _, stmt := range splitSQL(rendered) {
			if err := conn.Exec(ctx, stmt); err != nil {
				return fmt.Errorf("clickhouse: standalone migration %s: %w", step.Name, err)
			}
		}
	}
	if err := CheckSchema(ctx, conn, database); err != nil {
		return fmt.Errorf("clickhouse: validate standalone schema: %w", err)
	}
	return nil
}

func loadMigrations(replicated bool) ([]migratekit.Migration, error) {
	sub, err := fs.Sub(migrationsEmbed, "migrations")
	if err != nil {
		return nil, fmt.Errorf("clickhouse: open embedded migrations: %w", err)
	}
	steps, err := migratekit.Load(sub, ".")
	if err != nil {
		return nil, fmt.Errorf("clickhouse: load migrations: %w", err)
	}
	if !replicated {
		for i := range steps {
			steps[i].Content = rewriteSingleNodeEngines(steps[i].Content)
		}
	}
	return steps, nil
}

func rewriteSingleNodeEngines(sql string) string {
	sql = strings.ReplaceAll(sql,
		"ReplicatedMergeTree('/clickhouse/tables/{database}/{table}', '{replica}')",
		"MergeTree()")
	sql = strings.ReplaceAll(sql,
		"ReplicatedReplacingMergeTree('/clickhouse/tables/{database}/{table}', '{replica}', erased_at)",
		"ReplacingMergeTree(erased_at)")
	return sql
}

var (
	createTableRe = regexp.MustCompile(`(?i)(CREATE\s+TABLE\s+IF\s+NOT\s+EXISTS\s+)([A-Za-z_][A-Za-z0-9_]*)`)
	alterTableRe  = regexp.MustCompile(`(?i)(ALTER\s+TABLE\s+)([A-Za-z_][A-Za-z0-9_]*)(\s)`)
)

func renderStandaloneSQL(sql, database, cluster string) string {
	onCluster := ""
	if cluster != "" {
		onCluster = " ON CLUSTER " + cluster
	}
	sql = strings.ReplaceAll(sql, "{{ON_CLUSTER}}", onCluster)
	sql = strings.ReplaceAll(sql, "${ON_CLUSTER}", onCluster)
	sql = createTableRe.ReplaceAllString(sql, "${1}"+database+".${2}")
	sql = alterTableRe.ReplaceAllString(sql, "${1}"+database+".${2}${3}")
	return sql
}

// splitSQL splits a ClickHouse SQL migration script on top-level semicolons,
// ignoring single-line `--` comments and single-quoted string literals.
func splitSQL(src string) []string {
	var stmts []string
	var cur strings.Builder
	inQuote := false
	inComment := false
	for i := 0; i < len(src); i++ {
		ch := src[i]
		if inComment {
			if ch == '\n' {
				inComment = false
				cur.WriteByte(ch)
			}
			continue
		}
		if inQuote {
			cur.WriteByte(ch)
			if ch == '\\' && i+1 < len(src) {
				i++
				cur.WriteByte(src[i])
			} else if ch == '\'' {
				inQuote = false
			}
			continue
		}
		if ch == '-' && i+1 < len(src) && src[i+1] == '-' {
			inComment = true
			i++
			continue
		}
		if ch == '\'' {
			inQuote = true
			cur.WriteByte(ch)
			continue
		}
		if ch == ';' {
			if s := strings.TrimSpace(cur.String()); s != "" {
				stmts = append(stmts, s)
			}
			cur.Reset()
			continue
		}
		cur.WriteByte(ch)
	}
	if s := strings.TrimSpace(cur.String()); s != "" {
		stmts = append(stmts, s)
	}
	return stmts
}

type tableSpec struct {
	engine, version, sortingKey, partitionKey string
	columns                                   [][2]string
}

const lc = "LowCardinality(String)"

// expectedSchema is what this version reads and writes: migrations/0001_activity.up.sql
// + migrations/0002_unified_events.up.sql + migrations/0003_version_id.up.sql.
var expectedSchema = map[string]tableSpec{
	"activity": {
		engine:       "MergeTree",
		sortingKey:   "tenant, subject, ts",
		partitionKey: "toDate(ts)",
		columns: [][2]string{
			{"tenant", lc}, {"subject", "UUID"}, {"ts", "DateTime64(3, 'UTC')"}, {"action", lc},
			{"content_kind", lc}, {"content_id", "UUID"}, {"version_id", "String"}, {"domain", lc}, {"language", lc}, {"access", lc}, {"utc_offset", "Int16"},
			{"request_id", "UUID"}, {"surface", lc}, {"position", "UInt16"}, {"active_ms", "UInt32"}, {"furthest", "UInt32"},
			{"current", "UInt32"}, {"length", "UInt32"}, {"unit", lc}, {"value", "Int8"}, {"reason", lc}, {"query", "String"},
			{"results", "Array(UUID)"}, {"ingested_at", "DateTime64(3, 'UTC')"},
			{"event_id", "String"}, {"event", lc}, {"signal", lc}, {"currency", lc}, {"amount", "Float64"}, {"properties", "String"},
		},
	},
	"content_daily": {
		engine:       "MergeTree",
		sortingKey:   "tenant, domain, language, day, content_kind, content_id",
		partitionKey: "toYYYYMM(day)",
		columns: [][2]string{
			{"tenant", lc}, {"domain", lc}, {"language", lc}, {"day", "Date"}, {"content_kind", lc}, {"content_id", "UUID"},
			{"audience", "Bool"}, {"class", lc}, {"reaction", lc}, {"reason", lc}, {"people", "UInt32"}, {"generation", "DateTime64(3, 'UTC')"},
		},
	},
	"audience_daily": {
		engine:       "MergeTree",
		sortingKey:   "tenant, domain, language, day, access",
		partitionKey: "toYYYYMM(day)",
		columns: [][2]string{
			{"tenant", lc}, {"domain", lc}, {"language", lc}, {"day", "Date"}, {"access", lc}, {"people", "UInt32"},
			{"generation", "DateTime64(3, 'UTC')"},
		},
	},
	"erasures": {
		engine:     "ReplacingMergeTree",
		version:    "erased_at",
		sortingKey: "tenant, subject",
		columns: [][2]string{
			{"tenant", lc}, {"subject", "UUID"}, {"erased_at", "DateTime64(3, 'UTC')"},
		},
	},
}

// CheckSchema verifies, read-only, that the database has exactly the tables,
// columns, engines and keys this version uses; table existence alone is not
// compatibility. Needs SELECT on system.tables and system.columns.
func CheckSchema(ctx context.Context, conn Conn, database string) error {
	if conn == nil {
		return errors.New("clickhouse: conn is required")
	}
	database = strings.TrimSpace(database)
	if !identRe.MatchString(database) {
		return fmt.Errorf("clickhouse: invalid database name %q", database)
	}
	type liveTable struct {
		engine, engineFull, sortingKey, partitionKey string
		columns                                      map[string]string
	}
	live := map[string]*liveTable{}
	rows, err := conn.Query(ctx, `SELECT name, engine, engine_full, sorting_key, partition_key FROM system.tables WHERE database = ?`, database)
	if err != nil {
		return fmt.Errorf("clickhouse: read schema tables: %w", err)
	}
	for rows.Next() {
		var name string
		lt := &liveTable{columns: map[string]string{}}
		if err := rows.Scan(&name, &lt.engine, &lt.engineFull, &lt.sortingKey, &lt.partitionKey); err != nil {
			rows.Close()
			return fmt.Errorf("clickhouse: scan schema table: %w", err)
		}
		live[name] = lt
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("clickhouse: read schema tables: %w", err)
	}
	rows, err = conn.Query(ctx, `SELECT table, name, type FROM system.columns WHERE database = ?`, database)
	if err != nil {
		return fmt.Errorf("clickhouse: read schema columns: %w", err)
	}
	for rows.Next() {
		var table, name, typ string
		if err := rows.Scan(&table, &name, &typ); err != nil {
			rows.Close()
			return fmt.Errorf("clickhouse: scan schema column: %w", err)
		}
		if lt, ok := live[table]; ok {
			lt.columns[name] = typ
		}
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return fmt.Errorf("clickhouse: read schema columns: %w", err)
	}
	var problems []string
	names := make([]string, 0, len(expectedSchema))
	for name := range expectedSchema {
		names = append(names, name)
	}
	slices.Sort(names)
	for _, name := range names {
		want := expectedSchema[name]
		got, ok := live[name]
		if !ok {
			problems = append(problems, "missing table "+name)
			continue
		}
		if engine := strings.TrimPrefix(got.engine, "Replicated"); engine != want.engine {
			problems = append(problems, fmt.Sprintf("%s engine %s, want %s", name, got.engine, want.engine))
		}
		if want.version != "" {
			if v := engineVersionColumn(got.engineFull); v != want.version {
				problems = append(problems, fmt.Sprintf("%s version column %q, want %q", name, v, want.version))
			}
		}
		if got.sortingKey != want.sortingKey {
			problems = append(problems, fmt.Sprintf("%s ORDER BY (%s), want (%s)", name, got.sortingKey, want.sortingKey))
		}
		if got.partitionKey != want.partitionKey {
			problems = append(problems, fmt.Sprintf("%s PARTITION BY %q, want %q", name, got.partitionKey, want.partitionKey))
		}
		expected := map[string]bool{}
		for _, c := range want.columns {
			expected[c[0]] = true
			switch typ, ok := got.columns[c[0]]; {
			case !ok:
				problems = append(problems, fmt.Sprintf("%s missing column %s", name, c[0]))
			case typ != c[1]:
				problems = append(problems, fmt.Sprintf("%s.%s type %s, want %s", name, c[0], typ, c[1]))
			}
		}
		var extra []string
		for col := range got.columns {
			if !expected[col] {
				extra = append(extra, col)
			}
		}
		slices.Sort(extra)
		for _, col := range extra {
			problems = append(problems, fmt.Sprintf("%s unexpected column %s", name, col))
		}
	}
	if len(problems) > 0 {
		return &activity.SchemaMismatchError{Database: database, Problems: problems}
	}
	return nil
}

// engineVersionColumn is a Replacing engine's last argument, its version
// column: erased_at in ReplicatedReplacingMergeTree('/path', '{replica}', erased_at)
// or ReplacingMergeTree(erased_at).
func engineVersionColumn(engineFull string) string {
	open := strings.Index(engineFull, "(")
	if open < 0 {
		return ""
	}
	depth := 0
	for i := open; i < len(engineFull); i++ {
		switch engineFull[i] {
		case '(':
			depth++
		case ')':
			depth--
			if depth == 0 {
				args := strings.Split(engineFull[open+1:i], ",")
				last := strings.TrimSpace(args[len(args)-1])
				if strings.HasPrefix(last, "'") {
					return ""
				}
				return last
			}
		}
	}
	return ""
}
