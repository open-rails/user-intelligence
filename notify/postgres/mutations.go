package postgres

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"slices"
	"strings"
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
	state, err := s.lockMany(ctx, tx, locked)
	if err != nil {
		return err
	}
	fences, err := s.appFences(ctx, tx, locked)
	if err != nil {
		return err
	}
	active := make([]notify.Mutation, 0, len(batch))
	for _, in := range batch {
		if state[in.Recipient].erased || in.Visibility == notify.VisibilityApp && fences[appFence{in.Recipient, in.AppID}] {
			continue
		}
		active = append(active, in)
	}
	changes, err := s.applyBatch(ctx, tx, active, state)
	if err != nil {
		return err
	}
	if s.changed == nil || len(changes) == 0 {
		return nil
	}
	return s.changed(ctx, tx, changes)
}

// lockMany ensures recipient rows exist and takes row-level FOR UPDATE locks on
// all canonical recipients in deterministic (audience, recipient) order in 2
// round-trips regardless of batch size.
func (s *Store) lockMany(ctx context.Context, tx pgx.Tx, locked []notify.Recipient) (map[notify.Recipient]held, error) {
	state := make(map[notify.Recipient]held, len(locked))
	if len(locked) == 0 {
		return state, nil
	}
	audiences := make([]string, len(locked))
	ids := make([]string, len(locked))
	for i, r := range locked {
		audiences[i], ids[i] = string(r.Audience), r.ID
	}
	if _, err := tx.Exec(ctx,
		`INSERT INTO `+s.recipients+`(scope,audience,recipient)
SELECT $1, a, r FROM unnest($2::text[], $3::uuid[]) AS t(a, r)
ON CONFLICT DO NOTHING`,
		s.scope, audiences, ids,
	); err != nil {
		return nil, err
	}
	rows, err := tx.Query(ctx,
		`SELECT audience, recipient::text, erased_at IS NOT NULL, marketing, coalesce(discord_user_id,'')
FROM `+s.recipients+`
WHERE scope=$1 AND (audience, recipient) IN (SELECT * FROM unnest($2::text[], $3::uuid[]))
ORDER BY audience, recipient
FOR UPDATE`,
		s.scope, audiences, ids,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	for rows.Next() {
		var r notify.Recipient
		var h held
		if err := rows.Scan(&r.Audience, &r.ID, &h.erased, &h.marketing, &h.discordUserID); err != nil {
			return nil, err
		}
		state[r] = h
	}
	return state, rows.Err()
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

type notifKey struct {
	audience    notify.Audience
	recipient   string
	source      string
	sourceScope string
	sourceID    string
}

func compareNotifKey(a, b notifKey) int {
	if c := strings.Compare(string(a.audience), string(b.audience)); c != 0 {
		return c
	}
	if c := strings.Compare(a.recipient, b.recipient); c != 0 {
		return c
	}
	if c := strings.Compare(a.source, b.source); c != 0 {
		return c
	}
	if c := strings.Compare(a.sourceScope, b.sourceScope); c != 0 {
		return c
	}
	return strings.Compare(a.sourceID, b.sourceID)
}

type notifRow struct {
	key              notifKey
	existedInDB      bool
	id               string
	sequence         int64
	hash             []byte
	visibility       notify.Visibility
	appID            string
	withdrawn        bool
	kind             string
	data             json.RawMessage
	createdAt        time.Time
	status           notify.Status
	severity         string
	actionRequested  bool
	sourceSubject    string
	alerted          bool
	dirty            bool
	fullUpdate       bool
	revisionDelta    int64
	clearReadAt      bool
	clearDismissedAt bool
}

// applyBatch loads all existing rows for active in 1 FOR UPDATE query, applies
// the mutation state machine in memory in input order, and flushes all inserts
// and updates via unnest in 1-2 round-trips.
func (s *Store) applyBatch(ctx context.Context, tx pgx.Tx, active []notify.Mutation, state map[notify.Recipient]held) ([]Change, error) {
	if len(active) == 0 {
		return nil, nil
	}
	digests := make([][]byte, len(active))
	keys := make([]notifKey, len(active))
	uniqueKeys := make([]notifKey, 0, len(active))
	for i, in := range active {
		d, err := mutationHash(in)
		if err != nil {
			return nil, err
		}
		digests[i] = d
		k := notifKey{
			audience:    in.Recipient.Audience,
			recipient:   in.Recipient.ID,
			source:      in.Origin.System,
			sourceScope: in.Origin.Scope,
			sourceID:    in.Origin.ID,
		}
		keys[i] = k
		uniqueKeys = append(uniqueKeys, k)
	}
	slices.SortFunc(uniqueKeys, compareNotifKey)
	uniqueKeys = slices.Compact(uniqueKeys)

	// Load and lock all existing matching rows in deterministic order (1 RT).
	rowsByKey, err := s.loadExistingForUpdate(ctx, tx, uniqueKeys)
	if err != nil {
		return nil, err
	}

	var changes []Change
	for i, in := range active {
		k := keys[i]
		digest := digests[i]
		st := state[in.Recipient]
		origin := notify.OriginScope{System: in.Origin.System, Scope: in.Origin.Scope}
		alerts := !in.Withdrawn && s.alertOnSeverity != nil && s.alertOnSeverity(origin, in.Kind, in.Severity)

		r, found := rowsByKey[k]
		if !found {
			createdAt, data := in.CreatedAt, in.Data
			if in.Withdrawn {
				// A withdrawal of a notice never published is its tombstone.
				createdAt, data = time.Now().UTC(), json.RawMessage(`{}`)
			}
			r = &notifRow{
				key:             k,
				id:              rand.Text(),
				sequence:        in.Sequence,
				hash:            digest,
				visibility:      in.Visibility,
				appID:           in.AppID,
				withdrawn:       in.Withdrawn,
				kind:            in.Kind,
				data:            data,
				createdAt:       createdAt,
				status:          in.Status,
				severity:        in.Severity,
				actionRequested: in.ActionRequested,
				sourceSubject:   in.Origin.Subject,
				alerted:         alerts,
				dirty:           true,
			}
			rowsByKey[k] = r
			if !in.Withdrawn {
				changes = append(changes, Change{
					Item:          notify.Item{ID: r.id, Input: in.Input, ProducerSequence: in.Sequence},
					Marketing:     st.marketing,
					DiscordUserID: st.discordUserID,
				})
			}
			continue
		}

		if r.visibility != in.Visibility || r.appID != in.AppID {
			return nil, fmt.Errorf("%w: origin visibility differs", hnotify.ErrConflict)
		}
		switch {
		case r.sequence >= in.Sequence:
			// A replay or a delayed older change: the stored state stands.
		case bytes.Equal(r.hash, digest):
			// The same state again: only the fence moves; the recipient's state stays.
			r.sequence = in.Sequence
			r.dirty = true
		case in.Withdrawn:
			wasWithdrawn := r.withdrawn
			r.sequence = in.Sequence
			r.hash = digest
			r.withdrawn = true
			r.kind = ""
			r.data = json.RawMessage(`{}`)
			r.severity = ""
			r.alerted = false
			r.sourceSubject = ""
			r.status = ""
			r.actionRequested = false
			r.dirty = true
			r.fullUpdate = true
			r.revisionDelta++
			r.clearReadAt = true
			r.clearDismissedAt = true
			if !wasWithdrawn {
				changes = append(changes, Change{
					Item:          notify.Item{ID: r.id, Input: in.Input, ProducerSequence: in.Sequence},
					Withdrawn:     true,
					Marketing:     st.marketing,
					DiscordUserID: st.discordUserID,
				})
			}
		default:
			wasWithdrawn := r.withdrawn
			// A row written before severity tracking can already be at the alerting severity.
			prevAlerted := !wasWithdrawn && (r.alerted || (s.alertOnSeverity != nil && s.alertOnSeverity(origin, r.kind, r.severity)))
			r.sequence = in.Sequence
			r.hash = digest
			r.kind = in.Kind
			r.data = in.Data
			r.createdAt = in.CreatedAt
			r.status = in.Status
			r.severity = in.Severity
			r.actionRequested = in.ActionRequested
			r.sourceSubject = in.Origin.Subject
			r.withdrawn = false
			r.alerted = prevAlerted || alerts
			r.dirty = true
			r.fullUpdate = true
			r.revisionDelta++
			if wasWithdrawn || !s.quietUpdates {
				r.clearReadAt = true
			}
			if wasWithdrawn {
				r.clearDismissedAt = true
			}
			if wasWithdrawn || (alerts && !prevAlerted) {
				changes = append(changes, Change{
					Item:          notify.Item{ID: r.id, Input: in.Input, ProducerSequence: in.Sequence},
					Marketing:     st.marketing,
					DiscordUserID: st.discordUserID,
				})
			}
		}
	}

	var inserts, seqUpdates, fullUpdates []*notifRow
	for _, k := range uniqueKeys {
		r := rowsByKey[k]
		if r == nil || !r.dirty {
			continue
		}
		switch {
		case !r.existedInDB:
			inserts = append(inserts, r)
		case r.fullUpdate:
			fullUpdates = append(fullUpdates, r)
		default:
			seqUpdates = append(seqUpdates, r)
		}
	}

	if err := s.flushInserts(ctx, tx, inserts); err != nil {
		return nil, err
	}
	if err := s.flushSeqUpdates(ctx, tx, seqUpdates); err != nil {
		return nil, err
	}
	if err := s.flushFullUpdates(ctx, tx, fullUpdates); err != nil {
		return nil, err
	}
	return changes, nil
}

func (s *Store) loadExistingForUpdate(ctx context.Context, tx pgx.Tx, uniqueKeys []notifKey) (map[notifKey]*notifRow, error) {
	audiences := make([]string, len(uniqueKeys))
	recipients := make([]string, len(uniqueKeys))
	sources := make([]string, len(uniqueKeys))
	sourceScopes := make([]string, len(uniqueKeys))
	sourceIDs := make([]string, len(uniqueKeys))
	for i, k := range uniqueKeys {
		audiences[i] = string(k.audience)
		recipients[i] = k.recipient
		sources[i] = k.source
		sourceScopes[i] = k.sourceScope
		sourceIDs[i] = k.sourceID
	}
	rows, err := tx.Query(ctx,
		`SELECT audience, recipient::text, source, source_scope, source_id,
       id, producer_revision, producer_hash, visibility, app_id,
       withdrawn, kind, severity, severity_alerted
FROM `+s.table+`
WHERE scope=$1 AND (audience, recipient, source, source_scope, source_id) IN (
    SELECT * FROM unnest($2::text[], $3::uuid[], $4::text[], $5::text[], $6::text[])
)
ORDER BY audience, recipient, source, source_scope, source_id
FOR UPDATE`,
		s.scope, audiences, recipients, sources, sourceScopes, sourceIDs,
	)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	out := make(map[notifKey]*notifRow, len(uniqueKeys))
	for rows.Next() {
		r := &notifRow{existedInDB: true}
		if err := rows.Scan(
			&r.key.audience, &r.key.recipient, &r.key.source, &r.key.sourceScope, &r.key.sourceID,
			&r.id, &r.sequence, &r.hash, &r.visibility, &r.appID,
			&r.withdrawn, &r.kind, &r.severity, &r.alerted,
		); err != nil {
			return nil, err
		}
		out[r.key] = r
	}
	return out, rows.Err()
}

func (s *Store) flushInserts(ctx context.Context, tx pgx.Tx, rows []*notifRow) error {
	if len(rows) == 0 {
		return nil
	}
	n := len(rows)
	audiences := make([]string, n)
	recipients := make([]string, n)
	sources := make([]string, n)
	sourceScopes := make([]string, n)
	sourceIDs := make([]string, n)
	ids := make([]string, n)
	kinds := make([]string, n)
	datas := make([]string, n)
	createdAts := make([]time.Time, n)
	statuses := make([]string, n)
	severities := make([]string, n)
	actionReqs := make([]bool, n)
	sourceSubjects := make([]string, n)
	visibilities := make([]string, n)
	appIDs := make([]string, n)
	revs := make([]int64, n)
	hashes := make([][]byte, n)
	withdrawns := make([]bool, n)
	alerteds := make([]bool, n)
	rowRevs := make([]int64, n)
	for i, r := range rows {
		audiences[i] = string(r.key.audience)
		recipients[i] = r.key.recipient
		sources[i] = r.key.source
		sourceScopes[i] = r.key.sourceScope
		sourceIDs[i] = r.key.sourceID
		ids[i] = r.id
		kinds[i] = r.kind
		datas[i] = string(r.data)
		createdAts[i] = r.createdAt
		statuses[i] = string(r.status)
		severities[i] = r.severity
		actionReqs[i] = r.actionRequested
		sourceSubjects[i] = r.sourceSubject
		visibilities[i] = string(r.visibility)
		appIDs[i] = r.appID
		revs[i] = r.sequence
		hashes[i] = r.hash
		withdrawns[i] = r.withdrawn
		alerteds[i] = r.alerted
		rowRevs[i] = 1 + r.revisionDelta
	}
	_, err := tx.Exec(ctx,
		`INSERT INTO `+s.table+`(scope,audience,recipient,source,source_scope,source_id,
id,kind,data,created_at,status,severity,action_requested,source_subject,visibility,app_id,producer_revision,producer_hash,withdrawn,severity_alerted,revision)
SELECT $1, audience, recipient, source, source_scope, source_id,
       id, kind, data, created_at, status, severity, action_requested, source_subject, visibility, app_id, producer_revision, producer_hash, withdrawn, severity_alerted, revision
FROM unnest(
    $2::text[], $3::uuid[], $4::text[], $5::text[], $6::text[],
    $7::text[], $8::text[], $9::jsonb[], $10::timestamptz[], $11::text[],
    $12::text[], $13::boolean[], $14::text[], $15::text[], $16::text[],
    $17::bigint[], $18::bytea[], $19::boolean[], $20::boolean[], $21::bigint[]
) AS v(audience, recipient, source, source_scope, source_id,
       id, kind, data, created_at, status,
       severity, action_requested, source_subject, visibility, app_id,
       producer_revision, producer_hash, withdrawn, severity_alerted, revision)`,
		s.scope, audiences, recipients, sources, sourceScopes, sourceIDs,
		ids, kinds, datas, createdAts, statuses,
		severities, actionReqs, sourceSubjects, visibilities, appIDs,
		revs, hashes, withdrawns, alerteds, rowRevs,
	)
	return err
}

func (s *Store) flushSeqUpdates(ctx context.Context, tx pgx.Tx, rows []*notifRow) error {
	if len(rows) == 0 {
		return nil
	}
	ids := make([]string, len(rows))
	revs := make([]int64, len(rows))
	for i, r := range rows {
		ids[i] = r.id
		revs[i] = r.sequence
	}
	_, err := tx.Exec(ctx,
		`UPDATE `+s.table+` AS t SET producer_revision=v.rev
FROM unnest($2::text[], $3::bigint[]) AS v(id, rev)
WHERE t.scope=$1 AND t.id=v.id`,
		s.scope, ids, revs,
	)
	return err
}

func (s *Store) flushFullUpdates(ctx context.Context, tx pgx.Tx, rows []*notifRow) error {
	if len(rows) == 0 {
		return nil
	}
	n := len(rows)
	ids := make([]string, n)
	revs := make([]int64, n)
	hashes := make([][]byte, n)
	kinds := make([]string, n)
	datas := make([]string, n)
	createdAts := make([]*time.Time, n)
	statuses := make([]string, n)
	severities := make([]string, n)
	actionReqs := make([]bool, n)
	sourceSubjects := make([]string, n)
	withdrawns := make([]bool, n)
	alerteds := make([]bool, n)
	clearRead := make([]bool, n)
	clearDismissed := make([]bool, n)
	revDeltas := make([]int64, n)
	for i, r := range rows {
		ids[i] = r.id
		revs[i] = r.sequence
		hashes[i] = r.hash
		kinds[i] = r.kind
		datas[i] = string(r.data)
		if !r.withdrawn {
			t := r.createdAt
			createdAts[i] = &t
		}
		statuses[i] = string(r.status)
		severities[i] = r.severity
		actionReqs[i] = r.actionRequested
		sourceSubjects[i] = r.sourceSubject
		withdrawns[i] = r.withdrawn
		alerteds[i] = r.alerted
		clearRead[i] = r.clearReadAt
		clearDismissed[i] = r.clearDismissedAt
		revDeltas[i] = r.revisionDelta
	}
	_, err := tx.Exec(ctx,
		`UPDATE `+s.table+` AS t SET
    producer_revision = v.producer_revision,
    producer_hash = v.producer_hash,
    kind = v.kind,
    data = v.data,
    created_at = COALESCE(v.created_at, t.created_at),
    status = v.status,
    severity = v.severity,
    action_requested = v.action_requested,
    source_subject = v.source_subject,
    read_at = CASE WHEN v.clear_read THEN NULL ELSE t.read_at END,
    dismissed_at = CASE WHEN v.clear_dismissed THEN NULL ELSE t.dismissed_at END,
    withdrawn = v.withdrawn,
    severity_alerted = v.severity_alerted,
    resolved_at = NULL,
    updated_at = clock_timestamp(),
    revision = t.revision + v.rev_delta
FROM unnest(
    $2::text[], $3::bigint[], $4::bytea[], $5::text[], $6::jsonb[],
    $7::timestamptz[], $8::text[], $9::text[], $10::boolean[], $11::text[],
    $12::boolean[], $13::boolean[], $14::boolean[], $15::boolean[], $16::bigint[]
) AS v(id, producer_revision, producer_hash, kind, data,
       created_at, status, severity, action_requested, source_subject,
       withdrawn, severity_alerted, clear_read, clear_dismissed, rev_delta)
WHERE t.scope = $1 AND t.id = v.id`,
		s.scope, ids, revs, hashes, kinds, datas,
		createdAts, statuses, severities, actionReqs, sourceSubjects,
		withdrawns, alerteds, clearRead, clearDismissed, revDeltas,
	)
	return err
}
