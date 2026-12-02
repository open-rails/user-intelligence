// Package postgres records delivery receipts inside a host's PostgreSQL
// transaction: one per source message and channel, with its attempts and
// outcome. The host supplies identities, authorization, transport and
// retention.
package postgres

import (
	"context"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

// Table is the receipt table's name in its schema.
const Table = "delivery_receipts"

// DBTX is a PostgreSQL query handle. Writes that must commit with host state
// take the caller's transaction.
type DBTX interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Store queries the receipt table in one schema.
type Store struct{ table string }

// New binds the receipt table in schema; it opens no connections.
func New(schema string) Store {
	return Store{table: pgx.Identifier{schema, Table}.Sanitize()}
}

// Status is where a receipt stands. Queued and Sending are open; every other
// status is final.
type Status string

const (
	Queued          Status = "queued"           // waiting for an attempt
	Sending         Status = "sending"          // an attempt claimed it
	Sent            Status = "sent"             // the transport accepted it
	Failed          Status = "failed"           // an attempt failed for good
	RateLimited     Status = "rate_limited"     // the subject's send cap stopped it
	NoContact       Status = "no_contact"       // the subject has no address on the channel
	Disabled        Status = "disabled"         // the sender's settings turn its category off
	ReadOnly        Status = "read_only"        // the sender's writes are paused
	TestEnvironment Status = "test_environment" // a test environment sends nothing
)

// Statuses lists every status the table accepts.
func Statuses() []Status {
	return []Status{Queued, Sending, Sent, Failed, RateLimited, NoContact, Disabled, ReadOnly, TestEnvironment}
}

// Key names one delivery receipt inside its owning scope.
type Key struct {
	ScopeID uuid.UUID
	ID      uuid.UUID
}

// Receipt is one source message's delivery on one channel.
type Receipt struct {
	Key
	SubjectID, SourceID    uuid.UUID
	Category, Channel      string
	Status                 Status
	Attempts               int32
	Address, LastErrorCode *string
	SentAt                 *time.Time
	CreatedAt, UpdatedAt   time.Time
}

// Delivery is what Enqueue records.
type Delivery struct {
	ScopeID, SubjectID, SourceID uuid.UUID
	Category, Channel            string
}

const fields = "scope_id,id,subject_id,source_id,category,channel,status,attempts,address,last_error_code,sent_at,created_at,updated_at"

func scan(row pgx.Row) (Receipt, error) {
	var r Receipt
	err := row.Scan(&r.ScopeID, &r.ID, &r.SubjectID, &r.SourceID, &r.Category, &r.Channel, &r.Status,
		&r.Attempts, &r.Address, &r.LastErrorCode, &r.SentAt, &r.CreatedAt, &r.UpdatedAt)
	return r, err
}

// Enqueue writes one queued receipt for the source/channel, returning
// pgx.ErrNoRows when a receipt already exists. It does not start delivery.
func (s Store) Enqueue(ctx context.Context, q DBTX, d Delivery) (Receipt, error) {
	return scan(q.QueryRow(ctx, "INSERT INTO "+s.table+" (scope_id,subject_id,source_id,category,channel,status,attempts) "+
		"VALUES ($1,$2,$3,$4,$5,'queued',0) ON CONFLICT (scope_id,source_id,channel) DO NOTHING RETURNING "+fields,
		d.ScopeID, d.SubjectID, d.SourceID, d.Category, d.Channel))
}

// Get reads one receipt.
func (s Store) Get(ctx context.Context, q DBTX, key Key) (Receipt, error) {
	return scan(q.QueryRow(ctx, "SELECT "+fields+" FROM "+s.table+" WHERE scope_id=$1 AND id=$2", key.ScopeID, key.ID))
}

// Page selects a subject's receipts after an optional (AfterAt, AfterID) cursor.
type Page struct {
	ScopeID, SubjectID uuid.UUID
	AfterAt            *time.Time
	AfterID            *uuid.UUID
	Limit              int32
}

// List returns a subject's receipts newest first, using the supplied cursor.
func (s Store) List(ctx context.Context, q DBTX, page Page) ([]Receipt, error) {
	rows, err := q.Query(ctx, "SELECT "+fields+" FROM "+s.table+" WHERE scope_id=$1 AND subject_id=$2 "+
		"AND ($3::timestamptz IS NULL OR (created_at,id)<($3,$4::uuid)) ORDER BY created_at DESC,id DESC LIMIT $5",
		page.ScopeID, page.SubjectID, page.AfterAt, page.AfterID, page.Limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Receipt, error) { return scan(row) })
}

// DeleteSubject removes the receipt history when a host erases a subject.
func (s Store) DeleteSubject(ctx context.Context, q DBTX, scope, subject uuid.UUID) error {
	_, err := q.Exec(ctx, "DELETE FROM "+s.table+" WHERE scope_id=$1 AND subject_id=$2", scope, subject)
	return err
}

// CountScope counts a scope's receipts.
func (s Store) CountScope(ctx context.Context, q DBTX, scope uuid.UUID) (int64, error) {
	var count int64
	err := q.QueryRow(ctx, "SELECT count(*) FROM "+s.table+" WHERE scope_id=$1", scope).Scan(&count)
	return count, err
}

// DeleteScope removes a scope's receipts.
func (s Store) DeleteScope(ctx context.Context, q DBTX, scope uuid.UUID) error {
	_, err := q.Exec(ctx, "DELETE FROM "+s.table+" WHERE scope_id=$1", scope)
	return err
}

// ScopesDue lists a bounded ordered page of scopes with receipts to prune.
func (s Store) ScopesDue(ctx context.Context, q DBTX, cutoff time.Time, after *uuid.UUID, limit int32) ([]uuid.UUID, error) {
	rows, err := q.Query(ctx, "SELECT DISTINCT scope_id FROM "+s.table+
		" WHERE ($1::uuid IS NULL OR scope_id>$1) AND created_at<$2 ORDER BY scope_id LIMIT $3", after, cutoff, limit)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, pgx.RowTo[uuid.UUID])
}

// DeleteBefore prunes up to limit of a scope's receipts created before cutoff.
func (s Store) DeleteBefore(ctx context.Context, q DBTX, scope uuid.UUID, cutoff time.Time, limit int32) (int64, error) {
	tag, err := q.Exec(ctx, "DELETE FROM "+s.table+" WHERE scope_id=$1 AND id IN (SELECT id FROM "+s.table+
		" WHERE scope_id=$1 AND created_at<$2 ORDER BY created_at,id LIMIT $3 FOR UPDATE SKIP LOCKED)", scope, cutoff, limit)
	return tag.RowsAffected(), err
}
