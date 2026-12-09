package postgres

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
)

// MergeUserTx atomically synchronizes notification_recipients on targetUserID
// (updating marketing consent to targetMarketing and copying discord_user_id
// from sourceUserID when target's is empty) and fences sourceUserID inside tx.
// Both recipient rows are locked in ascending UUID order to prevent deadlocks.
func (s *Store) MergeUserTx(ctx context.Context, tx pgx.Tx, sourceUserID, targetUserID string, targetMarketing bool) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	src, err := notify.ValidateRecipient(notify.User(sourceUserID))
	if err != nil {
		return err
	}
	tgt, err := notify.ValidateRecipient(notify.User(targetUserID))
	if err != nil {
		return err
	}
	if src.ID == tgt.ID {
		return fmt.Errorf("%w: source and target user IDs must differ", hnotify.ErrInvalid)
	}

	var srcHeld, tgtHeld held
	if src.ID < tgt.ID {
		if srcHeld, err = s.lock(ctx, tx, src); err != nil {
			return err
		}
		if tgtHeld, err = s.lock(ctx, tx, tgt); err != nil {
			return err
		}
	} else {
		if tgtHeld, err = s.lock(ctx, tx, tgt); err != nil {
			return err
		}
		if srcHeld, err = s.lock(ctx, tx, src); err != nil {
			return err
		}
	}

	if tgtHeld.erased {
		return notify.ErrRecipientErased
	}

	hasDiscord, err := s.hasDiscordColumnTx(ctx, tx)
	if err != nil {
		return err
	}

	// Synchronize target's marketing flag to match the merged profile consent.
	if _, err := tx.Exec(ctx,
		`UPDATE `+s.recipients+` SET marketing=$4, marketing_set_at=clock_timestamp()
WHERE scope=$1 AND audience=$2 AND recipient=$3 AND (marketing<>$4 OR marketing_set_at IS NULL)`,
		s.scope, tgt.Audience, tgt.ID, targetMarketing,
	); err != nil {
		return fmt.Errorf("notify: merge target marketing: %w", err)
	}

	// Preserve source's linked Discord snowflake on target when target has none.
	if hasDiscord && tgtHeld.discordUserID == "" && srcHeld.discordUserID != "" {
		if _, err := tx.Exec(ctx,
			`UPDATE `+s.recipients+` SET discord_user_id=$4
WHERE scope=$1 AND audience=$2 AND recipient=$3 AND discord_user_id IS NULL`,
			s.scope, tgt.Audience, tgt.ID, srcHeld.discordUserID,
		); err != nil {
			return fmt.Errorf("notify: merge target discord_user_id: %w", err)
		}
	}

	// Fence source recipient and clear source's notifications.
	if hasDiscord {
		if _, err := tx.Exec(ctx,
			`UPDATE `+s.recipients+` SET erased_at=coalesce(erased_at,clock_timestamp()), marketing=false, marketing_set_at=NULL, discord_user_id=NULL
WHERE scope=$1 AND audience=$2 AND recipient=$3`,
			s.scope, src.Audience, src.ID,
		); err != nil {
			return fmt.Errorf("notify: fence merged source: %w", err)
		}
	} else {
		if _, err := tx.Exec(ctx,
			`UPDATE `+s.recipients+` SET erased_at=coalesce(erased_at,clock_timestamp()), marketing=false, marketing_set_at=NULL
WHERE scope=$1 AND audience=$2 AND recipient=$3`,
			s.scope, src.Audience, src.ID,
		); err != nil {
			return fmt.Errorf("notify: fence merged source: %w", err)
		}
	}

	if _, err := tx.Exec(ctx,
		`DELETE FROM `+s.table+` WHERE scope=$1 AND audience=$2 AND recipient=$3`,
		s.scope, src.Audience, src.ID,
	); err != nil {
		return fmt.Errorf("notify: clear merged source notifications: %w", err)
	}

	return nil
}
