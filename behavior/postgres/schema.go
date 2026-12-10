package postgres

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/behavior"
)

// Compile-time check that *Store satisfies behavior.SchemaStore.
var _ behavior.SchemaStore = (*Store)(nil)

// GetSchema loads the declarative event schema specification for scope.
// Returns an empty non-strict SchemaSpec (never an error) when no custom
// schema has been saved for scope yet.
func (s *Store) GetSchema(ctx context.Context, scope string) (behavior.SchemaSpec, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, err
	}
	var (
		strict   bool
		rulesRaw []byte
	)
	err = s.readPool.QueryRow(ctx,
		`SELECT strict, rules FROM `+s.eventSchemas+` WHERE scope=$1`,
		scope,
	).Scan(&strict, &rulesRaw)
	if errors.Is(err, pgx.ErrNoRows) {
		return behavior.SchemaSpec{Strict: false, Rules: []behavior.EventRule{}}, nil
	}
	if err != nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("behavior: get event schema: %w", err)
	}
	var rules []behavior.EventRule
	if len(rulesRaw) > 0 {
		if err := json.Unmarshal(rulesRaw, &rules); err != nil {
			return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("behavior: decode event schema rules: %w", err)
		}
	}
	if rules == nil {
		rules = []behavior.EventRule{}
	}
	return behavior.SchemaSpec{
		Strict: strict,
		Rules:  rules,
	}, nil
}

// PutSchema validates and upserts the declarative event schema specification
// for scope, returning the normalized persisted SchemaSpec.
func (s *Store) PutSchema(ctx context.Context, scope string, spec behavior.SchemaSpec) (behavior.SchemaSpec, error) {
	scope, err := behavior.ValidateScope(scope)
	if err != nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, err
	}
	norm, err := behavior.ValidateSchemaSpec(spec)
	if err != nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, err
	}
	if norm.Rules == nil {
		norm.Rules = []behavior.EventRule{}
	}
	rulesJSON, err := json.Marshal(norm.Rules)
	if err != nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("%w: marshal event schema rules: %w", behavior.ErrInvalid, err)
	}
	now := s.now().UTC().Truncate(time.Microsecond)
	if _, err := s.pool.Exec(ctx,
		`INSERT INTO `+s.eventSchemas+` (scope, strict, rules, updated_at)
VALUES ($1, $2, $3::jsonb, $4)
ON CONFLICT (scope) DO UPDATE SET
	strict = EXCLUDED.strict,
	rules = EXCLUDED.rules,
	updated_at = EXCLUDED.updated_at`,
		scope, norm.Strict, rulesJSON, now,
	); err != nil {
		return behavior.SchemaSpec{Rules: []behavior.EventRule{}}, fmt.Errorf("behavior: put event schema: %w", err)
	}
	return norm, nil
}
