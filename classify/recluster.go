package classify

import (
	"context"
	"fmt"
)

// Report summarises one re-clustering pass.
type Report struct {
	Version int64 `json:"version"`
	Items   int   `json:"items"`
	Groups  int   `json:"groups"`
}

// Recluster builds a fresh group set for a namespace from the items the host
// supplies (the answers live in ContentKit, so the host passes them in). It
// writes a new version and switches the namespace to it only once every item
// has an assignment: existing assignments are never edited, so a reader mid-
// pass sees the old grouping in full and the new one after.
func (c *Classifier) Recluster(ctx context.Context, namespace string, items []Item) (Report, error) {
	if len(items) == 0 {
		return Report{}, fmt.Errorf("classify: re-clustering needs the current items")
	}
	current, err := c.currentVersion(ctx, namespace)
	if err != nil {
		return Report{}, err
	}
	next := current + 1
	for _, in := range items {
		in.Namespace = namespace
		if in.Revision <= 0 {
			in.Revision = 1
		}
		text := in.Text
		if text == "" {
			return Report{}, fmt.Errorf("classify: item %q has no text to re-cluster", in.ItemID)
		}
		if _, err := c.assign(ctx, in, text, textDigest(text), next); err != nil {
			return Report{}, err
		}
	}
	groups, err := c.groupsAt(ctx, namespace, next)
	if err != nil {
		return Report{}, err
	}
	if _, err := c.pool.Exec(ctx, `
		UPDATE `+c.t.namespaces+` SET current_version = $3, reclustered_at = now()
		WHERE tenant_id = $1 AND namespace = $2 AND current_version = $4`,
		c.tenant, namespace, next, current); err != nil {
		return Report{}, fmt.Errorf("classify: publish version: %w", err)
	}
	return Report{Version: next, Items: len(items), Groups: len(groups)}, nil
}

// Merge folds one group into another at the current version. The items keep
// their assignment rows; only which group they point at changes.
func (c *Classifier) Merge(ctx context.Context, namespace, into, from string) error {
	if into == from || into == "" || from == "" {
		return fmt.Errorf("classify: merge needs two different groups")
	}
	version, err := c.currentVersion(ctx, namespace)
	if err != nil {
		return err
	}
	tx, err := c.pool.Begin(ctx)
	if err != nil {
		return err
	}
	defer tx.Rollback(ctx)
	var n int
	if err := tx.QueryRow(ctx, `SELECT count(*) FROM `+c.t.groups+`
		WHERE tenant_id=$1 AND namespace=$2 AND version=$3 AND id::text = ANY($4::text[])`,
		c.tenant, namespace, version, []string{into, from}).Scan(&n); err != nil {
		return err
	}
	if n != 2 {
		return fmt.Errorf("classify: both groups must exist in the current version")
	}
	if _, err := tx.Exec(ctx, `UPDATE `+c.t.assignments+` SET group_id = $1
		WHERE tenant_id=$2 AND namespace=$3 AND version=$4 AND group_id = $5`,
		into, c.tenant, namespace, version, from); err != nil {
		return err
	}
	if _, err := tx.Exec(ctx, `UPDATE `+c.t.groups+` SET merged_into = $1 WHERE id = $2`, into, from); err != nil {
		return err
	}
	return tx.Commit(ctx)
}

// EraseSubjects deletes a subject's assignments. Groups and other subjects'
// memberships are untouched; counts fall accordingly.
func (c *Classifier) EraseSubjects(ctx context.Context, tenant string, subjects []string) (int64, error) {
	if tenant != c.tenant {
		return 0, fmt.Errorf("classify: erasure for tenant %q on a classifier bound to %q", tenant, c.tenant)
	}
	if len(subjects) == 0 {
		return 0, nil
	}
	tag, err := c.pool.Exec(ctx, `DELETE FROM `+c.t.assignments+`
		WHERE tenant_id = $1 AND subject_id = ANY($2::text[])`, c.tenant, subjects)
	if err != nil {
		return 0, err
	}
	return tag.RowsAffected(), nil
}

// Retained counts a subject's stored assignments.
func (c *Classifier) Retained(ctx context.Context, subject string) (int, error) {
	var n int
	err := c.pool.QueryRow(ctx, `SELECT count(*) FROM `+c.t.assignments+`
		WHERE tenant_id = $1 AND subject_id = $2`, c.tenant, subject).Scan(&n)
	return n, err
}
