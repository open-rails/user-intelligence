// Package migrations embeds User Intelligence's one Postgres lineage. It is
// independent of ContentKit's lineages and owns only the user_intelligence
// schema.
package migrations

import (
	"embed"
	"io/fs"
)

//go:embed postgres/*.sql
var postgresFS embed.FS

// Postgres is the lineage, applied under the "user-intelligence" migratekit
// app id into the configured schema.
var Postgres fs.FS = mustSubFS(postgresFS, "postgres")

func mustSubFS(fsys fs.FS, dir string) fs.FS {
	sub, err := fs.Sub(fsys, dir)
	if err != nil {
		panic(err)
	}
	return sub
}
