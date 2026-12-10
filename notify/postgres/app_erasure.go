package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
)

// EraseAppRecipient permanently erases one app's items for a recipient and
// fences its delayed publications. Tenant-wide items and other apps survive.
// This is an erasure boundary, not an inbox dismissal. The app ID comes from
// trusted deployment configuration, never a request.
func (s *Store) EraseAppRecipient(ctx context.Context, r notify.Recipient, appID string) error {
	r, err := notify.ValidateRecipient(r)
	if err != nil {
		return err
	}
	if !validName(appID) {
		return fmt.Errorf("%w: invalid app ID", hnotify.ErrInvalid)
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		if _, err := s.lock(ctx, tx, r); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE `+s.recipients+` SET revision=revision+1 WHERE scope=$1 AND audience=$2 AND recipient=$3`, s.scope, r.Audience, r.ID); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO `+s.appErasures+`(scope,audience,recipient,app_id) VALUES($1,$2,$3,$4) ON CONFLICT DO NOTHING`, s.scope, r.Audience, r.ID, appID); err != nil {
			return err
		}
		_, err := tx.Exec(ctx, `DELETE FROM `+s.table+` WHERE scope=$1 AND audience=$2 AND recipient=$3 AND visibility='app' AND app_id=$4`, s.scope, r.Audience, r.ID, appID)
		return err
	})
}

// AppErasedRecipients pages, in ID order after after (empty for the first
// page), the recipients erased from the account or from appID: the fences a
// host replays when it restores its own account directory from a backup.
func (s *Store) AppErasedRecipients(ctx context.Context, audience notify.Audience, appID, after string, limit int) ([]notify.Recipient, error) {
	if audience != notify.AudienceUser && audience != notify.AudienceOperator {
		return nil, fmt.Errorf("%w: recipient audience", hnotify.ErrInvalid)
	}
	if limit < 1 || limit > 1000 {
		return nil, fmt.Errorf("%w: erasure page limit must be 1-1000", hnotify.ErrInvalid)
	}
	var afterID string
	if after != "" {
		id, err := hnotify.CanonicalID(after)
		if err != nil {
			return nil, err
		}
		afterID = id
	}
	query, args := s.appErasedRecipientsQuery(audience, appID, afterID, limit)
	rows, err := s.readPool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return nil, err
	}
	out := make([]notify.Recipient, len(ids))
	for i, id := range ids {
		out[i] = notify.Recipient{Audience: audience, ID: id}
	}
	return out, nil
}

func (s *Store) appErasedRecipientsQuery(audience notify.Audience, appID, afterID string, limit int) (string, []any) {
	args := []any{s.scope, audience, appID, limit}
	afterFilter := ``
	if afterID != "" {
		args = append(args, afterID)
		afterFilter = ` AND recipient>$5`
	}
	query := `SELECT recipient FROM (
	(SELECT recipient FROM ` + s.recipients + ` WHERE scope=$1 AND audience=$2 AND erased_at IS NOT NULL` + afterFilter + ` ORDER BY recipient LIMIT $4)
	UNION
	(SELECT recipient FROM ` + s.appErasures + ` WHERE scope=$1 AND audience=$2 AND app_id=$3` + afterFilter + ` ORDER BY recipient LIMIT $4)
) erased
ORDER BY recipient LIMIT $4`
	return query, args
}
