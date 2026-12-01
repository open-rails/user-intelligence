// Package postgres stores delivery receipts inside a host's PostgreSQL
// transaction. The host supplies identity, authorization and transport.
package postgres

import (
	"context"
	_ "embed"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
)

//go:embed schema.sql
var schemaSQL string

const Table = "delivery_receipts"

// SchemaSQL installs the receipt table in an existing schema. A host can
// include this in its own migration and add foreign keys to its identities.
func SchemaSQL(schema string) string {
	return strings.ReplaceAll(schemaSQL, "{{schema}}", pgx.Identifier{schema}.Sanitize())
}

// DBTX is a PostgreSQL query handle. Writes that must commit with host state
// take the caller's transaction.
type DBTX interface {
	Exec(context.Context, string, ...any) (pgconn.CommandTag, error)
	Query(context.Context, string, ...any) (pgx.Rows, error)
	QueryRow(context.Context, string, ...any) pgx.Row
}

type Store struct{ table string }

func New(schema string) Store {
	return Store{table: pgx.Identifier{schema, Table}.Sanitize()}
}

const (
	Queued  = "queued"
	Sending = "sending"
	Sent    = "sent"
)

// Key names one delivery receipt inside its owning scope.
type Key struct {
	ScopeID uuid.UUID
	ID      uuid.UUID
}

type Receipt struct {
	Key
	SubjectID, SourceID       uuid.UUID
	Category, Channel, Status string
	Attempts                  int32
	Address, LastErrorCode    *string
	SentAt                    *time.Time
	CreatedAt, UpdatedAt      time.Time
}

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

func (s Store) Get(ctx context.Context, q DBTX, key Key) (Receipt, error) {
	return scan(q.QueryRow(ctx, "SELECT "+fields+" FROM "+s.table+" WHERE scope_id=$1 AND id=$2", key.ScopeID, key.ID))
}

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

type Requeue struct {
	ScopeID         uuid.UUID
	Statuses        []string
	From, Until     time.Time
	IdleBefore, Now time.Time
}

// Requeue returns receipts the host should queue a new attempt for in the
// same transaction. A sent receipt cannot be requeued; the table's sent
// check refuses it.
func (s Store) Requeue(ctx context.Context, q DBTX, r Requeue) ([]Receipt, error) {
	rows, err := q.Query(ctx, "UPDATE "+s.table+" SET status='queued',updated_at=$6 "+
		"WHERE scope_id=$1 AND status=ANY($2) AND created_at>=$3 AND created_at<$4 "+
		"AND (status<>'sending' OR updated_at<$5) RETURNING "+fields,
		r.ScopeID, r.Statuses, r.From, r.Until, r.IdleBefore, r.Now)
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

func (s Store) CountScope(ctx context.Context, q DBTX, scope uuid.UUID) (int64, error) {
	var count int64
	err := q.QueryRow(ctx, "SELECT count(*) FROM "+s.table+" WHERE scope_id=$1", scope).Scan(&count)
	return count, err
}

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

func (s Store) DeleteBefore(ctx context.Context, q DBTX, scope uuid.UUID, cutoff time.Time, limit int32) (int64, error) {
	tag, err := q.Exec(ctx, "DELETE FROM "+s.table+" WHERE scope_id=$1 AND id IN (SELECT id FROM "+s.table+
		" WHERE scope_id=$1 AND created_at<$2 ORDER BY created_at,id LIMIT $3 FOR UPDATE SKIP LOCKED)", scope, cutoff, limit)
	return tag.RowsAffected(), err
}
