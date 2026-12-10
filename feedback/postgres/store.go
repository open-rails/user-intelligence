// Package postgres stores customer feedback on a host-owned PostgreSQL pool:
// one append-only row per answer. Hosts migrate explicitly before use and
// authorize every customer; it never owns the host's pool.
package postgres

import (
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/feedback"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

// Config binds a store to one tenant scope, the inbox's, in a migrated schema.
type Config struct {
	Schema, Scope string
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to the primary pool passed to New.
	ReadPool *pgxpool.Pool
}

// Store records and lists one scope's answers. Scope is a data isolation
// boundary; authorization remains with the host.
type Store struct {
	pool, readPool *pgxpool.Pool
	scope, table   string
}

// New binds an existing pool; it neither migrates nor opens connections.
func New(pool *pgxpool.Pool, cfg Config) (*Store, error) {
	name, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	if pool == nil || strings.TrimSpace(cfg.Scope) == "" || len(cfg.Scope) > 512 || strings.ContainsRune(cfg.Scope, 0) {
		return nil, fmt.Errorf("%w: pool and scope required", feedback.ErrInvalid)
	}
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = pool
	}
	return &Store{pool: pool, readPool: readPool, scope: cfg.Scope, table: name + `.feedback`}, nil
}

const columns = `id,customer_id,prompt,subject_system,subject_type,subject_id,text,producer,created_at,erased_at`

func scan(row pgx.Row) (feedback.Answer, error) {
	var a feedback.Answer
	var system, kind, id *string
	err := row.Scan(&a.ID, &a.CustomerID, &a.Prompt, &system, &kind, &id, &a.Text, &a.Producer, &a.CreatedAt, &a.ErasedAt)
	if err == nil && id != nil {
		a.Subject = &feedback.Subject{System: *system, Type: *kind, ID: *id}
	}
	return a, err
}

type querier interface {
	QueryRow(context.Context, string, ...any) pgx.Row
}

// Record appends one answer and returns it as stored. An Input.ID already
// recorded for the same customer and producer records nothing and returns the
// stored answer, erased or not; for anyone else it is feedback.ErrConflict.
func (s *Store) Record(ctx context.Context, in feedback.Input) (feedback.Answer, error) {
	return s.record(ctx, s.pool, in)
}

// RecordTx is Record in the host's transaction on this store's database.
func (s *Store) RecordTx(ctx context.Context, tx pgx.Tx, in feedback.Input) (feedback.Answer, error) {
	if tx == nil {
		return feedback.Answer{}, fmt.Errorf("%w: transaction required", feedback.ErrInvalid)
	}
	return s.record(ctx, tx, in)
}

func (s *Store) record(ctx context.Context, q querier, in feedback.Input) (feedback.Answer, error) {
	in, err := feedback.Validate(in)
	if err != nil {
		return feedback.Answer{}, err
	}
	var system, kind, subject, id, at any
	if in.Subject != nil {
		system, kind, subject = in.Subject.System, in.Subject.Type, in.Subject.ID
	}
	if in.ID != "" {
		id = in.ID
	}
	if !in.CreatedAt.IsZero() {
		at = in.CreatedAt
	}
	a, err := scan(q.QueryRow(ctx, `INSERT INTO `+s.table+` (scope,id,customer_id,prompt,subject_system,subject_type,subject_id,text,producer,created_at)
VALUES ($1,coalesce($2::uuid,uuidv7()),$3,$4,$5,$6,$7,$8,$9,coalesce($10::timestamptz,now()))
ON CONFLICT (scope,id) DO NOTHING RETURNING `+columns,
		s.scope, id, in.CustomerID, in.Prompt, system, kind, subject, in.Text, in.Producer, at))
	if in.ID == "" || !errors.Is(err, pgx.ErrNoRows) {
		return a, err
	}
	// A replayed ID: the first answer stands.
	a, err = scan(q.QueryRow(ctx, `SELECT `+columns+` FROM `+s.table+` WHERE scope=$1 AND id=$2`, s.scope, in.ID))
	if err != nil {
		return feedback.Answer{}, err
	}
	if a.CustomerID != in.CustomerID || a.Producer != in.Producer {
		return feedback.Answer{}, feedback.ErrConflict
	}
	return a, nil
}

type cursor struct {
	Scope  string
	Filter string
	At     time.Time
	ID     string
}

// List reads a newest-first page of the scope's answers, erased ones included
// with blank text. A cursor belongs to its scope and filters.
func (s *Store) List(ctx context.Context, o feedback.ListOptions) (feedback.Page, error) {
	out := feedback.Page{Answers: []feedback.Answer{}}
	if o.Limit < 0 || o.Limit > 100 {
		return out, fmt.Errorf("%w: limit must be 0-100", feedback.ErrInvalid)
	}
	if o.Limit == 0 {
		o.Limit = 20
	}
	var err error
	if o.CustomerID != "" {
		if o.CustomerID, err = feedback.CustomerID(o.CustomerID); err != nil {
			return out, err
		}
	}
	if o.Prompt != "" && !feedback.ValidKey(o.Prompt) {
		return out, fmt.Errorf("%w: prompt", feedback.ErrInvalid)
	}
	if err = feedback.ValidateSubject(o.Subject); err != nil {
		return out, err
	}
	if !o.Since.IsZero() && !o.Before.IsZero() && !o.Since.Before(o.Before) {
		return out, fmt.Errorf("%w: since must precede before", feedback.ErrInvalid)
	}
	filter := fingerprint(o)
	var c cursor
	if o.Cursor != "" {
		if len(o.Cursor) > 1024 {
			return out, fmt.Errorf("%w: cursor", feedback.ErrInvalid)
		}
		b, err := base64.RawURLEncoding.DecodeString(o.Cursor)
		if err != nil || json.Unmarshal(b, &c) != nil || c.Scope != s.scope || c.Filter != filter || c.At.IsZero() || uuid.Validate(c.ID) != nil {
			return out, fmt.Errorf("%w: cursor", feedback.ErrInvalid)
		}
	}

	// Only the filters given reach the SQL, so each shape seeks its index.
	args := []any{s.scope}
	arg := func(v any) string {
		args = append(args, v)
		return "$" + strconv.Itoa(len(args))
	}
	where := "scope=$1"
	if o.CustomerID != "" {
		where += " AND customer_id=" + arg(o.CustomerID)
	}
	if o.Prompt != "" {
		where += " AND prompt=" + arg(o.Prompt)
	}
	if o.Subject != nil {
		where += " AND subject_system=" + arg(o.Subject.System) + " AND subject_type=" + arg(o.Subject.Type) + " AND subject_id=" + arg(o.Subject.ID)
	}
	if !o.Since.IsZero() {
		where += " AND created_at>=" + arg(o.Since)
	}
	if !o.Before.IsZero() {
		where += " AND created_at<" + arg(o.Before)
	}
	if o.Cursor != "" {
		where += " AND (created_at,id)<(" + arg(c.At) + "::timestamptz," + arg(c.ID) + "::uuid)"
	}
	rows, err := s.readPool.Query(ctx, `SELECT `+columns+` FROM `+s.table+` WHERE `+where+` ORDER BY created_at DESC,id DESC LIMIT `+arg(o.Limit+1), args...)
	if err != nil {
		return out, fmt.Errorf("feedback: list: %w", err)
	}
	if out.Answers, err = pgx.CollectRows(rows, func(row pgx.CollectableRow) (feedback.Answer, error) { return scan(row) }); err != nil {
		return feedback.Page{Answers: []feedback.Answer{}}, fmt.Errorf("feedback: list: %w", err)
	}
	if len(out.Answers) > o.Limit {
		out.Answers = out.Answers[:o.Limit]
		last := out.Answers[o.Limit-1]
		b, _ := json.Marshal(cursor{Scope: s.scope, Filter: filter, At: last.CreatedAt, ID: last.ID})
		out.NextCursor = base64.RawURLEncoding.EncodeToString(b)
		out.HasMore = true
	}
	return out, nil
}

func fingerprint(o feedback.ListOptions) string {
	b, _ := json.Marshal([]any{o.CustomerID, o.Prompt, o.Subject, o.Since.UTC(), o.Before.UTC()})
	return fmt.Sprintf("%x", sha256.Sum256(b))
}

// EraseCustomerTx blanks the text and clears the subject reference of every
// answer the customer gave in this scope and stamps erased_at, in the host's
// account erasure. The rows stay without the words or subject metadata.
func (s *Store) EraseCustomerTx(ctx context.Context, tx pgx.Tx, customerID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", feedback.ErrInvalid)
	}
	id, err := feedback.CustomerID(customerID)
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE `+s.table+` SET text='',subject_system=NULL,subject_type=NULL,subject_id=NULL,erased_at=coalesce(erased_at,now()) WHERE scope=$1 AND customer_id=$2 AND (erased_at IS NULL OR subject_id IS NOT NULL)`, s.scope, id)
	return err
}
