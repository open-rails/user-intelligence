package clickhouse

import (
	"context"
	"fmt"
	"strings"
	"time"

	ch "github.com/ClickHouse/clickhouse-go/v2"
	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
)

// StoreOptions identifies the complete, single-shard replica set that pooled
// connections may use.
type StoreOptions struct {
	Cluster string
}

// Store reads and writes one ClickHouse activity database. Every method takes
// the tenant scope its rows belong to.
type Store struct {
	conn    Conn
	db      string
	cluster string
}

// Compile-time check that *Store implements activity.Store.
var _ activity.Store = (*Store)(nil)

// NewStore returns a Store over an existing connection. The schema comes from
// Migrate or MigrateStandalone; verify it with CheckSchema.
func NewStore(conn Conn, database string, options ...StoreOptions) (*Store, error) {
	if conn == nil {
		return nil, fmt.Errorf("clickhouse: conn is required")
	}
	db := strings.TrimSpace(database)
	if !identRe.MatchString(db) {
		return nil, fmt.Errorf("clickhouse: invalid database name %q", db)
	}
	if len(options) > 1 {
		return nil, fmt.Errorf("clickhouse: at most one store options value is allowed")
	}
	var cluster string
	if len(options) == 1 {
		cluster = strings.TrimSpace(options[0].Cluster)
		if cluster != "" && !identRe.MatchString(cluster) {
			return nil, fmt.Errorf("clickhouse: invalid cluster name %q", cluster)
		}
	}
	return &Store{conn: conn, db: db, cluster: cluster}, nil
}

// Conn returns the store's ClickHouse connection.
func (st *Store) Conn() Conn { return st.conn }

// Database returns the store's ClickHouse database name.
func (st *Store) Database() string { return st.db }

// Cluster returns the store's ClickHouse cluster name (empty on single-node).
func (st *Store) Cluster() string { return st.cluster }

const activityColumns = "tenant, subject, ts, action, content_kind, content_id, version_id, domain, language, access, utc_offset, request_id, surface, position, " +
	"active_ms, furthest, current, length, unit, value, reason, query, results, " +
	"event_id, event, signal, currency, amount, properties"

const activityPlaceholders = "(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)"

// insertRows bounds one INSERT statement.
const insertRows = 1000

// tsLayout is how a row's timestamp is sent: text ClickHouse parses in UTC.
const tsLayout = "2006-01-02 15:04:05.000"

// Insert writes rows as INSERT ... VALUES in 1000-row chunks with
// async_insert=1 and wait_for_async_insert=1: ClickHouse batches parts across
// processes and the call returns once the rows are stored. It reports how many
// rows were written before an error.
func (st *Store) Insert(ctx context.Context, scope string, rows []activity.Row) (int, error) {
	scope = strings.TrimSpace(scope)
	if scope == "" {
		return 0, fmt.Errorf("clickhouse: scope is required")
	}
	if len(rows) == 0 {
		return 0, nil
	}
	ctx = ch.Context(ctx, ch.WithSettings(ch.Settings{"async_insert": 1, "wait_for_async_insert": 1}))
	for start := 0; start < len(rows); start += insertRows {
		chunk := rows[start:min(start+insertRows, len(rows))]
		values := make([]string, len(chunk))
		args := make([]any, 0, len(chunk)*29)
		for i, r := range chunk {
			values[i] = activityPlaceholders
			results := make([]string, len(r.Results))
			for j, id := range r.Results {
				results[j] = id.String()
			}
			at := r.At
			if at.IsZero() {
				at = time.Now().UTC()
			}
			args = append(args,
				scope,
				r.Subject.String(),
				at.UTC().Format(tsLayout),
				r.Action,
				r.ContentKind,
				r.ContentID.String(),
				r.VersionID,
				r.Domain,
				r.Language,
				r.Access,
				r.UTCOffset,
				r.RequestID.String(),
				r.Surface,
				r.Position,
				r.ActiveMS,
				r.Furthest,
				r.Current,
				r.Length,
				r.Unit,
				r.Value,
				r.Reason,
				r.Query,
				results,
				r.EventID,
				r.Event,
				r.Signal,
				r.Currency,
				r.Amount,
				r.Properties,
			)
		}
		q := "INSERT INTO " + st.db + ".activity (" + activityColumns + ") VALUES " + strings.Join(values, ", ")
		if err := st.conn.Exec(ctx, q, args...); err != nil {
			return start, fmt.Errorf("clickhouse: insert activity: %w", err)
		}
	}
	return len(rows), nil
}

// notErased drops rows of erased subjects; it binds the scope (tenant).
func (st *Store) notErased(column string) string {
	return column + " NOT IN (SELECT subject FROM " + st.db + ".erasures WHERE tenant = ?)"
}

func uuidStrings(ids []uuid.UUID) []string {
	out := make([]string, len(ids))
	for i, id := range ids {
		out[i] = id.String()
	}
	return out
}

func utcDay(t time.Time) time.Time {
	u := t.UTC()
	return time.Date(u.Year(), u.Month(), u.Day(), 0, 0, 0, 0, time.UTC)
}
