package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/jackc/pgx/v5"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
)

// Apply atomically applies a bound batch of up to hnotify.MaxMutations exact
// identities in a new transaction. See ApplyTx.
func (s *Store) Apply(ctx context.Context, mutations []notify.Mutation) error {
	if len(mutations) == 0 {
		return nil
	}
	batch, locked, err := s.validateBatch(mutations)
	if err != nil {
		return err
	}
	if s.prepare != nil {
		if ctx, err = s.prepare(ctx, batch); err != nil {
			return err
		}
	}
	return pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		return s.apply(ctx, tx, batch, locked)
	})
}

// ApplyTx applies a bound batch (notify.Producer.Bind) in the caller's
// transaction. Users the Directory omits receive nothing, deleted ones receive
// only withdrawals, and erased recipients (account or app) are dropped, so one
// gone recipient never blocks the rest of the batch. A change applies only past
// the notice's stored sequence: an equal or older one is ignored. An invalid
// mutation or one whose visibility differs from its notice's refuses the whole
// batch (ErrInvalid, ErrConflict); an unbound batch or one outside the store's
// app is notify.ErrMisconfigured. Config.Prepare runs before row locks are
// taken; Config.Changed then sees what it showed and withdrew. Its savepoint
// keeps the batch atomic even if the caller handles an error and commits other
// work.
func (s *Store) ApplyTx(ctx context.Context, tx pgx.Tx, mutations []notify.Mutation) error {
	if len(mutations) == 0 {
		return nil
	}
	if tx == nil {
		return fmt.Errorf("%w: transaction required", hnotify.ErrInvalid)
	}
	batch, locked, err := s.validateBatch(mutations)
	if err != nil {
		return err
	}
	if s.prepare != nil {
		if ctx, err = s.prepare(ctx, batch); err != nil {
			return err
		}
	}
	return pgx.BeginFunc(ctx, tx, func(batchTx pgx.Tx) error {
		return s.apply(ctx, batchTx, batch, locked)
	})
}

func (s *Store) validateBatch(mutations []notify.Mutation) ([]notify.Mutation, []notify.Recipient, error) {
	if len(mutations) > hnotify.MaxMutations {
		return nil, nil, fmt.Errorf("%w: at most %d mutations", hnotify.ErrInvalid, hnotify.MaxMutations)
	}
	batch := make([]notify.Mutation, len(mutations))
	recipients := make([]notify.Recipient, len(mutations))
	for i, in := range mutations {
		// The publisher leaves these to the receiver; their absence means the
		// host skipped Producer.Bind, which no retry of the batch can fix.
		if in.Origin.System == "" || in.Origin.Scope == "" || in.Visibility == "" {
			return nil, nil, fmt.Errorf("%w: batch not bound to a producer", notify.ErrMisconfigured)
		}
		var err error
		if batch[i], err = notify.ValidateMutation(in); err != nil {
			return nil, nil, err
		}
		if !s.visible(batch[i].Input) {
			return nil, nil, fmt.Errorf("%w: producer app %q outside the store's app %q", notify.ErrMisconfigured, batch[i].AppID, s.appID)
		}
		recipients[i] = batch[i].Recipient
	}
	// Every batch locks recipients in the same order, independently of the
	// producer's input order. These locks also fence concurrent erasure.
	locked, err := canonical(recipients)
	if err != nil {
		return nil, nil, err
	}
	return batch, locked, nil
}

func (s *Store) apply(ctx context.Context, tx pgx.Tx, batch []notify.Mutation, locked []notify.Recipient) error {
	var err error
	if s.directory != nil {
		users := slices.DeleteFunc(slices.Clone(locked), func(r notify.Recipient) bool { return r.Audience != notify.AudienceUser })
		states, err := s.directory(ctx, tx, users)
		if err != nil {
			return err
		}
		batch = slices.DeleteFunc(batch, func(m notify.Mutation) bool {
			if m.Recipient.Audience != notify.AudienceUser {
				return false
			}
			switch states[m.Recipient] {
			case notify.RecipientActive:
				return false
			case notify.RecipientDeleted:
				return !m.Withdrawn
			}
			return true
		})
		locked = slices.DeleteFunc(locked, func(r notify.Recipient) bool {
			return !slices.ContainsFunc(batch, func(m notify.Mutation) bool { return m.Recipient == r })
		})
	}
	state := map[notify.Recipient]held{}
	for _, r := range locked {
		if state[r], err = s.lock(ctx, tx, r); err != nil {
			return err
		}
	}
	fences, err := s.appFences(ctx, tx, locked)
	if err != nil {
		return err
	}
	var changes []Change
	for _, in := range batch {
		if state[in.Recipient].erased || in.Visibility == notify.VisibilityApp && fences[appFence{in.Recipient, in.AppID}] {
			continue
		}
		c, err := s.applyOne(ctx, tx, in)
		if err != nil {
			return err
		}
		if c != nil {
			c.Marketing = state[in.Recipient].marketing
			c.DiscordUserID = state[in.Recipient].discordUserID
			changes = append(changes, *c)
		}
	}
	if s.changed == nil || len(changes) == 0 {
		return nil
	}
	return s.changed(ctx, tx, changes)
}

type appFence struct {
	notify.Recipient
	AppID string
}

// appFences reads the app erasures of locked recipients.
func (s *Store) appFences(ctx context.Context, tx pgx.Tx, locked []notify.Recipient) (map[appFence]bool, error) {
	fences := map[appFence]bool{}
	if len(locked) == 0 {
		return fences, nil
	}
	audiences, ids := make([]string, len(locked)), make([]string, len(locked))
	for i, r := range locked {
		audiences[i], ids[i] = string(r.Audience), r.ID
	}
	rows, err := tx.Query(ctx, `SELECT audience,recipient,app_id FROM `+s.appErasures+` WHERE scope=$1 AND (audience,recipient) IN (SELECT * FROM unnest($2::text[],$3::uuid[]))`, s.scope, audiences, ids)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var f appFence
		if err := rows.Scan(&f.Audience, &f.ID, &f.AppID); err != nil {
			return nil, err
		}
		fences[f] = true
	}
	return fences, rows.Err()
}

// mutationHash identifies a mutation's state, not its sequence: a retry with
// insignificant JSON differences hashes the same, and so does the same state
// published again under a newer sequence.
func mutationHash(in notify.Mutation) ([]byte, error) {
	in.Sequence = 0
	if len(in.Data) > 0 {
		// Canonicalize object-key order without converting exact JSON numbers
		// to float64. A retry can have different insignificant JSON whitespace.
		decoder := json.NewDecoder(bytes.NewReader(in.Data))
		decoder.UseNumber()
		var data any
		if err := decoder.Decode(&data); err != nil {
			return nil, err
		}
		var err error
		in.Data, err = json.Marshal(data)
		if err != nil {
			return nil, err
		}
	}
	b, err := json.Marshal(in)
	if err != nil {
		return nil, err
	}
	digest := sha256.Sum256(b)
	return digest[:], nil
}

// applyOne applies one bound mutation and returns the change it made to what
// its recipient is shown, nil for none.
func (s *Store) applyOne(ctx context.Context, tx pgx.Tx, in notify.Mutation) (*Change, error) {
	key := []any{s.scope, in.Recipient.Audience, in.Recipient.ID, in.Origin.System, in.Origin.Scope, in.Origin.ID}
	const identity = `scope=$1 AND audience=$2 AND recipient=$3 AND source=$4 AND source_scope=$5 AND source_id=$6`
	var id string
	var sequence int64
	var previousHash []byte
	var visibility notify.Visibility
	var appID string
	var previousKind, previousSeverity string
	var withdrawn, alerted bool
	err := tx.QueryRow(ctx, `SELECT id,producer_revision,producer_hash,visibility,app_id,withdrawn,kind,severity,severity_alerted FROM `+s.table+` WHERE `+identity+` FOR UPDATE`, key...).
		Scan(&id, &sequence, &previousHash, &visibility, &appID, &withdrawn, &previousKind, &previousSeverity, &alerted)
	found := err == nil
	if err != nil && !errors.Is(err, pgx.ErrNoRows) {
		return nil, err
	}
	digest, err := mutationHash(in)
	if err != nil {
		return nil, err
	}
	shown := &Change{Item: notify.Item{Input: in.Input, ProducerSequence: in.Sequence}}
	origin := notify.OriginScope{System: in.Origin.System, Scope: in.Origin.Scope}
	alerts := !in.Withdrawn && s.alertOnSeverity != nil && s.alertOnSeverity(origin, in.Kind, in.Severity)
	if !found {
		createdAt, data := in.CreatedAt, in.Data
		if in.Withdrawn {
			// A withdrawal of a notice never published is its tombstone.
			createdAt, data = time.Now().UTC(), json.RawMessage(`{}`)
		}
		shown.Item.ID = rand.Text()
		_, err = tx.Exec(ctx, `INSERT INTO `+s.table+`(scope,audience,recipient,source,source_scope,source_id,
id,kind,data,created_at,status,severity,action_requested,source_subject,visibility,app_id,producer_revision,producer_hash,withdrawn,severity_alerted)
VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,$13,$14,$15,$16,$17,$18,$19,$20)`,
			append(key, shown.Item.ID, in.Kind, data, createdAt, in.Status, in.Severity, in.ActionRequested, in.Origin.Subject, in.Visibility, in.AppID, in.Sequence, digest, in.Withdrawn, alerts)...)
		if err != nil || in.Withdrawn {
			return nil, err
		}
		return shown, nil
	}
	if visibility != in.Visibility || appID != in.AppID {
		return nil, fmt.Errorf("%w: origin visibility differs", hnotify.ErrConflict)
	}
	shown.Item.ID = id
	switch {
	case sequence >= in.Sequence:
		// A replay or a delayed older change: the stored state stands.
		return nil, nil
	case bytes.Equal(previousHash, digest):
		// The same state again: only the fence moves; the recipient's state stays.
		_, err = tx.Exec(ctx, `UPDATE `+s.table+` SET producer_revision=$7 WHERE `+identity, append(key, in.Sequence)...)
		return nil, err
	case in.Withdrawn:
		// The tombstone keeps only the sequence fence, never the content.
		_, err = tx.Exec(ctx, `UPDATE `+s.table+` SET producer_revision=$7,producer_hash=$8,withdrawn=true,
kind='',data='{}',severity='',severity_alerted=false,source_subject='',status='',action_requested=false,resolved_at=NULL,read_at=NULL,dismissed_at=NULL,
updated_at=clock_timestamp(),revision=revision+1 WHERE `+identity, append(key, in.Sequence, digest)...)
		if err != nil || withdrawn {
			return nil, err
		}
		shown.Withdrawn = true
		return shown, nil
	}
	// A publication after a withdrawal is a new notice; one over a shown notice
	// is an update, unread again unless the host keeps updates quiet.
	readAt := `NULL`
	if s.quietUpdates {
		readAt = `CASE WHEN withdrawn THEN NULL ELSE read_at END`
	}
	// A row written before severity tracking can already be at the alerting severity.
	alerted = !withdrawn && (alerted || (s.alertOnSeverity != nil && s.alertOnSeverity(origin, previousKind, previousSeverity)))
	_, err = tx.Exec(ctx, `UPDATE `+s.table+` SET producer_revision=$7,producer_hash=$8,
kind=$9,data=$10,created_at=$11,status=$12,severity=$13,action_requested=$14,source_subject=$15,
read_at=`+readAt+`,dismissed_at=CASE WHEN withdrawn THEN NULL ELSE dismissed_at END,
withdrawn=false,severity_alerted=$16,resolved_at=NULL,updated_at=clock_timestamp(),revision=revision+1 WHERE `+identity,
		append(key, in.Sequence, digest, in.Kind, in.Data, in.CreatedAt, in.Status, in.Severity, in.ActionRequested, in.Origin.Subject, alerted || alerts)...)
	if err != nil || (!withdrawn && (!alerts || alerted)) {
		return nil, err
	}
	return shown, nil
}
