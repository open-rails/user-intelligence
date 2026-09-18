package embed

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"fmt"
	"strings"
)

// EnsureModels syncs the configured models into the registry. Documents of a
// model that is no longer configured are dropped: they can never be queried
// and their vectors are the largest thing here.
func (i *Index) EnsureModels(ctx context.Context) error {
	names := make([]string, 0, len(i.models))
	for _, m := range i.models {
		if _, err := i.pool.Exec(ctx, `
			INSERT INTO `+i.tables.models+` (model, dims, modality)
			VALUES ($1,$2,$3)
			ON CONFLICT (model) DO UPDATE SET dims = EXCLUDED.dims, modality = EXCLUDED.modality, updated_at = now()`,
			m.Name, m.Dims, m.Modality); err != nil {
			return fmt.Errorf("embed: register model %q: %w", m.Name, err)
		}
		names = append(names, m.Name)
	}
	if _, err := i.pool.Exec(ctx, `DELETE FROM `+i.tables.models+` WHERE NOT (model = ANY($1::text[]))`, names); err != nil {
		return fmt.Errorf("embed: prune models: %w", err)
	}
	return nil
}

// EnsureIndexes builds the per-model HNSW index. It runs CREATE INDEX
// CONCURRENTLY, so it must not be inside a transaction, and it is slow on a
// populated table: hosts call it from their migrate/maintenance step.
func (i *Index) EnsureIndexes(ctx context.Context) error {
	for _, m := range i.models {
		half := fmt.Sprintf("halfvec(%d)", m.Dims)
		name := fmt.Sprintf("embed_documents_hnsw_%s", suffix(m))
		stmt := fmt.Sprintf(`CREATE INDEX CONCURRENTLY IF NOT EXISTS %s ON %s
			USING hnsw ((embedding::%s) halfvec_cosine_ops)
			WHERE deleted = false AND embedding IS NOT NULL AND model = %s`,
			name, i.tables.documents, half, literal(m.Name))
		if _, err := i.pool.Exec(ctx, stmt); err != nil {
			return fmt.Errorf("embed: build index for %q: %w", m.Name, err)
		}
	}
	return nil
}

// suffix keeps index names stable and within the identifier limit.
func suffix(m Model) string {
	h := sha1.Sum([]byte(fmt.Sprintf("%s:%d", m.Name, m.Dims)))
	return hex.EncodeToString(h[:8])
}

func literal(s string) string { return "'" + strings.ReplaceAll(s, "'", "''") + "'" }
