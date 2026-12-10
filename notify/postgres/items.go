package postgres

import (
	"context"

	"github.com/open-rails/user-intelligence/notify"
)

// Get reads a named item, including an archived one, for its recipient.
func (s *Store) Get(ctx context.Context, r notify.Recipient, id string) (notify.Item, error) {
	return s.GetRecipients(ctx, []notify.Recipient{r}, id)
}

// GetRecipients reads an item only when its recipient is in the host's fresh
// authorized set. An absent or newly unlinked recipient reads as not found.
func (s *Store) GetRecipients(ctx context.Context, rs []notify.Recipient, id string) (notify.Item, error) {
	audiences, ids, _, err := recipientSet(rs)
	if err != nil {
		return notify.Item{}, err
	}
	if len(ids) == 0 {
		return notify.Item{}, notify.ErrNotFound
	}
	return scan(s.readPool.QueryRow(ctx, `SELECT `+columns+` FROM `+s.table+` WHERE scope=$1 AND (audience,recipient) IN (SELECT * FROM unnest($2::text[],$3::uuid[])) AND id=$4 `+s.readFilter(5), s.scope, audiences, ids, id, s.appID))
}

// SetRead changes only local read state. It never resolves an actionable item.
func (s *Store) SetRead(ctx context.Context, r notify.Recipient, id string, read bool) (notify.Item, error) {
	return s.SetReadRecipients(ctx, []notify.Recipient{r}, id, read)
}

// SetReadRecipients updates an authorized item's read state and returns the
// canonical item. Reading does not dismiss the item or resolve a workflow.
func (s *Store) SetReadRecipients(ctx context.Context, rs []notify.Recipient, id string, read bool) (notify.Item, error) {
	audiences, ids, _, err := recipientSet(rs)
	if err != nil {
		return notify.Item{}, err
	}
	if len(ids) == 0 {
		return notify.Item{}, notify.ErrNotFound
	}
	return scan(s.pool.QueryRow(ctx, `UPDATE `+s.table+` SET read_at=CASE WHEN $5 THEN coalesce(read_at,clock_timestamp()) ELSE NULL END,updated_at=CASE WHEN (read_at IS NOT NULL)=$5 THEN updated_at ELSE clock_timestamp() END,revision=revision+CASE WHEN (read_at IS NOT NULL)=$5 THEN 0 ELSE 1 END WHERE scope=$1 AND (audience,recipient) IN (SELECT * FROM unnest($2::text[],$3::uuid[])) AND id=$4 `+s.readFilter(6)+` RETURNING `+columns, s.scope, audiences, ids, id, read, s.appID))
}

// SetDismissed archives or restores a recipient's item, independently of read
// state and workflow resolution.
func (s *Store) SetDismissed(ctx context.Context, r notify.Recipient, id string, dismissed bool) (notify.Item, error) {
	return s.SetDismissedRecipients(ctx, []notify.Recipient{r}, id, dismissed)
}

// SetDismissedRecipients changes only an item in the host's currently
// authorized set. Retried dismissal preserves its original timestamp.
func (s *Store) SetDismissedRecipients(ctx context.Context, rs []notify.Recipient, id string, dismissed bool) (notify.Item, error) {
	audiences, ids, _, err := recipientSet(rs)
	if err != nil {
		return notify.Item{}, err
	}
	if len(ids) == 0 {
		return notify.Item{}, notify.ErrNotFound
	}
	return scan(s.pool.QueryRow(ctx, `UPDATE `+s.table+` SET dismissed_at=CASE WHEN $5 THEN coalesce(dismissed_at,clock_timestamp()) ELSE NULL END,updated_at=CASE WHEN (dismissed_at IS NOT NULL)=$5 THEN updated_at ELSE clock_timestamp() END,revision=revision+CASE WHEN (dismissed_at IS NOT NULL)=$5 THEN 0 ELSE 1 END WHERE scope=$1 AND (audience,recipient) IN (SELECT * FROM unnest($2::text[],$3::uuid[])) AND id=$4 `+s.readFilter(6)+` RETURNING `+columns, s.scope, audiences, ids, id, dismissed, s.appID))
}
