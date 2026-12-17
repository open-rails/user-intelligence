package embedded

import (
	"context"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

// DeliverabilityStore persists deliverability events and manages the
// suppression ledger for embedded.Engine.
type DeliverabilityStore interface {
	RecordDeliverabilityEvents(ctx context.Context, scope string, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error)
	ListSuppressions(ctx context.Context, scope string, opts client.ListSuppressionsOptions) ([]client.Suppression, error)
	LiftSuppression(ctx context.Context, scope string, req client.LiftSuppressionRequest) (int64, error)
}

// NormalizedDeliverabilityEvent is the validated, canonicalized representation
// of a provider/carrier deliverability event.
type NormalizedDeliverabilityEvent struct {
	Kind    client.DeliverabilityEventKind
	Channel string
	Reason  string
	UserID  string
	Address string
	Source  string
}

// NormalizeDeliverabilityEvent validates and canonicalizes one deliverability event.
func NormalizeDeliverabilityEvent(ev client.DeliverabilityEvent) (NormalizedDeliverabilityEvent, error) {
	kind := client.DeliverabilityEventKind(strings.ToLower(strings.TrimSpace(string(ev.Kind))))
	var defaultChannel, reason string
	switch kind {
	case client.DeliverabilityHardBounce:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonHardBounce
	case client.DeliverabilitySoftBounce:
		defaultChannel = outbox.ChannelEmail
	case client.DeliverabilitySpamComplaint:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonSpamComplaint
	case client.DeliverabilitySMSStop:
		defaultChannel, reason = outbox.ChannelSMS, outbox.ReasonSMSStop
	case client.DeliverabilitySMSStart:
		defaultChannel, reason = outbox.ChannelSMS, outbox.ReasonSMSStop
	case client.DeliverabilityUnsubscribe:
		defaultChannel, reason = outbox.ChannelEmail, outbox.ReasonUnsubscribe
	case client.DeliverabilityDiscordDMClosed:
		defaultChannel, reason = outbox.ChannelDiscordDM, outbox.ReasonDiscordDMClosed
	default:
		return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: unsupported deliverability event kind %q", outbox.ErrInvalid, ev.Kind)
	}

	ch := strings.ToLower(strings.TrimSpace(ev.Channel))
	if ch == "" {
		ch = defaultChannel
	}
	if !outbox.ValidChannel(ch) {
		return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: invalid channel %q", outbox.ErrInvalid, ev.Channel)
	}
	if (kind == client.DeliverabilitySMSStop || kind == client.DeliverabilitySMSStart) && ch != outbox.ChannelSMS {
		return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires channel sms", outbox.ErrInvalid, kind)
	}
	if kind == client.DeliverabilityDiscordDMClosed && ch != outbox.ChannelDiscordDM {
		return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires channel discord_dm", outbox.ErrInvalid, kind)
	}

	var uid string
	if rawUID := strings.TrimSpace(ev.UserID); rawUID != "" {
		var err error
		uid, err = profiles.ValidateUserID(rawUID)
		if err != nil {
			return NormalizedDeliverabilityEvent{}, err
		}
	}

	var addr string
	switch ch {
	case outbox.ChannelEmail:
		addr = strings.TrimSpace(ev.Email)
	case outbox.ChannelSMS:
		addr = strings.TrimSpace(ev.Phone)
		if addr != "" && !outbox.ValidE164(addr) {
			return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: phone must be E.164", outbox.ErrInvalid)
		}
	case outbox.ChannelDiscordDM:
		addr = strings.TrimSpace(ev.DiscordUserID)
		if addr != "" && !outbox.ValidDiscordUserID(addr) {
			return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", outbox.ErrInvalid)
		}
	}

	if kind != client.DeliverabilitySoftBounce && uid == "" && addr == "" {
		return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: %s requires user_id or channel address", outbox.ErrInvalid, kind)
	}

	source := strings.TrimSpace(ev.Source)
	if source == "" {
		source = "deliverability_" + string(kind)
	}
	if len(source) > outbox.MaxSuppressionSourceBytes || !utf8.ValidString(source) || strings.ContainsRune(source, 0) {
		return NormalizedDeliverabilityEvent{}, fmt.Errorf("%w: source must be <= %d valid UTF-8 bytes", outbox.ErrInvalid, outbox.MaxSuppressionSourceBytes)
	}

	return NormalizedDeliverabilityEvent{
		Kind:    kind,
		Channel: ch,
		Reason:  reason,
		UserID:  uid,
		Address: addr,
		Source:  source,
	}, nil
}

// NormalizeLiftRequest validates and canonicalizes a suppression-lift request.
func NormalizeLiftRequest(req client.LiftSuppressionRequest) (channel, userID, address string, err error) {
	channel = strings.ToLower(strings.TrimSpace(req.Channel))
	if !outbox.ValidChannel(channel) {
		return "", "", "", fmt.Errorf("%w: channel must be email, sms, or discord_dm", outbox.ErrInvalid)
	}
	if rawUID := strings.TrimSpace(req.UserID); rawUID != "" {
		userID, err = profiles.ValidateUserID(rawUID)
		if err != nil {
			return "", "", "", err
		}
	}
	switch channel {
	case outbox.ChannelEmail:
		address = strings.TrimSpace(req.Email)
	case outbox.ChannelSMS:
		address = strings.TrimSpace(req.Phone)
		if address != "" && !outbox.ValidE164(address) {
			return "", "", "", fmt.Errorf("%w: phone must be E.164", outbox.ErrInvalid)
		}
	case outbox.ChannelDiscordDM:
		address = strings.TrimSpace(req.DiscordUserID)
		if address != "" && !outbox.ValidDiscordUserID(address) {
			return "", "", "", fmt.Errorf("%w: discord_user_id must be a 17-22 digit snowflake", outbox.ErrInvalid)
		}
	}
	if userID == "" && address == "" {
		return "", "", "", fmt.Errorf("%w: user_id or channel address is required", outbox.ErrInvalid)
	}
	if reason := strings.TrimSpace(req.Reason); reason != "" && !outbox.ValidSuppressionReason(reason) {
		return "", "", "", fmt.Errorf("%w: invalid suppression reason %q", outbox.ErrInvalid, req.Reason)
	}
	return channel, userID, address, nil
}

type pgDeliverabilityStore struct {
	pool     *pgxpool.Pool
	schema   string
	profiles *profilespg.Store
	outbox   *outbox.Outbox
	now      func() time.Time
}

func (s *pgDeliverabilityStore) nowUTC() time.Time {
	if s.now != nil {
		return s.now().UTC().Truncate(time.Microsecond)
	}
	return time.Now().UTC().Truncate(time.Microsecond)
}

// RecordDeliverabilityEvents persists up to 500 deliverability events in one
// PostgreSQL transaction using bulk unnest SQL pipelined in a single pgx.Batch
// (reducing up to ~2,000 sequential round-trips to a constant <= 3 wire RTs).
func (s *pgDeliverabilityStore) RecordDeliverabilityEvents(ctx context.Context, scope string, events []client.DeliverabilityEvent) (client.DeliverabilityIngestResult, error) {
	if len(events) == 0 {
		return client.DeliverabilityIngestResult{}, nil
	}
	scope, err := profiles.ValidateScope(scope)
	if err != nil {
		return client.DeliverabilityIngestResult{}, err
	}
	norm := make([]NormalizedDeliverabilityEvent, len(events))
	for i, ev := range events {
		n, err := NormalizeDeliverabilityEvent(ev)
		if err != nil {
			return client.DeliverabilityIngestResult{}, err
		}
		norm[i] = n
	}

	// Group non-ignored events into contiguous runs of lifts vs suppressions so
	// interleaved sms_stop / sms_start sequences preserve exact sequential
	// semantics while typical homogeneous batches execute in a single phase.
	type delivRun struct {
		isLift bool
		events []NormalizedDeliverabilityEvent
	}
	var runs []delivRun
	var res client.DeliverabilityIngestResult
	for _, ev := range norm {
		if ev.Kind == client.DeliverabilitySoftBounce {
			res.Ignored++
			continue
		}
		isLift := ev.Kind == client.DeliverabilitySMSStart
		if len(runs) == 0 || runs[len(runs)-1].isLift != isLift {
			runs = append(runs, delivRun{isLift: isLift})
		}
		runs[len(runs)-1].events = append(runs[len(runs)-1].events, ev)
		if isLift {
			res.Processed++
		} else {
			res.Suppressed++
			res.Processed++
		}
	}
	if len(runs) == 0 {
		return res, nil
	}

	suppressionsTbl := pgx.Identifier{s.schema, "suppressions"}.Sanitize()
	profilesTbl := pgx.Identifier{s.schema, "profiles"}.Sanitize()
	recipientsTbl := pgx.Identifier{s.schema, "notification_recipients"}.Sanitize()
	outboxTbl := pgx.Identifier{s.schema, "outbox"}.Sanitize()
	cancelClassifications := []string{outbox.ClassificationMarketing, outbox.ClassificationOutreach}
	now := s.nowUTC()

	batch := &pgx.Batch{}
	var isLiftOp []bool

	queueOp := func(lift bool, sql string, args ...any) {
		batch.Queue(sql, args...)
		isLiftOp = append(isLiftOp, lift)
	}

	for _, run := range runs {
		if run.isLift {
			uids := make([]string, len(run.events))
			hashes := make([][]byte, len(run.events))
			for i, ev := range run.events {
				uids[i] = ev.UserID
				hashes[i] = outbox.HashDestination(scope, outbox.ChannelSMS, ev.Address)
			}
			queueOp(true,
				`UPDATE `+suppressionsTbl+` AS sup
SET lifted_at = $1
FROM unnest($3::text[], $4::bytea[]) AS v(user_id, dest_hash)
WHERE sup.scope = $2
  AND sup.channel = 'sms'
  AND sup.reason = 'sms_stop'
  AND sup.lifted_at IS NULL
  AND (
    (v.user_id <> '' AND sup.user_id = v.user_id)
    OR (v.dest_hash IS NOT NULL AND sup.destination_hash = v.dest_hash)
  )`,
				now, scope, uids, hashes,
			)
			continue
		}

		// Suppress run:
		// 1) Bulk insert suppressions (+ dual-key coverage for events with both user_id and address).
		channels := make([]string, len(run.events))
		uids := make([]string, len(run.events))
		hashes := make([][]byte, len(run.events))
		reasons := make([]string, len(run.events))
		sources := make([]string, len(run.events))
		normAddrs := make([]string, len(run.events))

		var dualChannels, dualUIDs, dualReasons, dualSources []string
		var dualHashes [][]byte

		type consentRevoke struct {
			email   bool
			sms     bool
			discord bool
			source  string
		}
		revokeByUser := make(map[string]*consentRevoke)
		var revokeOrder []string
		emailUIDSet := make(map[string]struct{})
		var emailUIDs []string

		for i, ev := range run.events {
			destHash := outbox.HashDestination(scope, ev.Channel, ev.Address)
			channels[i] = ev.Channel
			uids[i] = ev.UserID
			hashes[i] = destHash
			reasons[i] = ev.Reason
			sources[i] = ev.Source
			if ev.Channel == outbox.ChannelEmail {
				normAddrs[i] = strings.ToLower(ev.Address)
			} else {
				normAddrs[i] = ev.Address
			}

			if ev.UserID != "" && len(destHash) > 0 {
				dualChannels = append(dualChannels, ev.Channel)
				dualUIDs = append(dualUIDs, ev.UserID)
				dualHashes = append(dualHashes, destHash)
				dualReasons = append(dualReasons, ev.Reason)
				dualSources = append(dualSources, ev.Source)
			}

			if ev.UserID != "" {
				r, ok := revokeByUser[ev.UserID]
				if !ok {
					r = &consentRevoke{}
					revokeByUser[ev.UserID] = r
					revokeOrder = append(revokeOrder, ev.UserID)
				}
				switch ev.Channel {
				case outbox.ChannelEmail:
					r.email = true
					if _, seen := emailUIDSet[ev.UserID]; !seen {
						emailUIDSet[ev.UserID] = struct{}{}
						emailUIDs = append(emailUIDs, ev.UserID)
					}
				case outbox.ChannelSMS:
					r.sms = true
				case outbox.ChannelDiscordDM:
					r.discord = true
				}
				r.source = ev.Source
			}
		}

		queueOp(false,
			`INSERT INTO `+suppressionsTbl+` (scope, channel, user_id, destination_hash, reason, source, created_at)
SELECT $1, v.channel, NULLIF(v.user_id, ''), v.dest_hash, v.reason, v.source, $7
FROM unnest($2::text[], $3::text[], $4::bytea[], $5::text[], $6::text[]) AS v(channel, user_id, dest_hash, reason, source)
ON CONFLICT DO NOTHING`,
			scope, channels, uids, hashes, reasons, sources, now,
		)
		if len(dualChannels) > 0 {
			// When both user_id and destination_hash were supplied and one of the
			// two partial unique indexes already had an active row, ensure the
			// complementary key is also covered (matches outbox.SuppressTx).
			queueOp(false,
				`INSERT INTO `+suppressionsTbl+` (scope, channel, user_id, destination_hash, reason, source, created_at)
SELECT $1, v.channel, v.user_id, NULL, v.reason, v.source, $6
FROM unnest($2::text[], $3::text[], $4::text[], $5::text[]) AS v(channel, user_id, reason, source)
ON CONFLICT DO NOTHING`,
				scope, dualChannels, dualUIDs, dualReasons, dualSources, now,
			)
			queueOp(false,
				`INSERT INTO `+suppressionsTbl+` (scope, channel, user_id, destination_hash, reason, source, created_at)
SELECT $1, v.channel, NULL, v.dest_hash, v.reason, v.source, $6
FROM unnest($2::text[], $3::bytea[], $4::text[], $5::text[]) AS v(channel, dest_hash, reason, source)
ON CONFLICT DO NOTHING`,
				scope, dualChannels, dualHashes, dualReasons, dualSources, now,
			)
		}

		// 2) Bulk revoke profile channel consent per unique user_id.
		if len(revokeOrder) > 0 {
			rUIDs := make([]string, len(revokeOrder))
			rEmail := make([]bool, len(revokeOrder))
			rSMS := make([]bool, len(revokeOrder))
			rDiscord := make([]bool, len(revokeOrder))
			rSources := make([]string, len(revokeOrder))
			for i, uid := range revokeOrder {
				r := revokeByUser[uid]
				rUIDs[i] = uid
				rEmail[i] = r.email
				rSMS[i] = r.sms
				rDiscord[i] = r.discord
				rSources[i] = r.source
			}
			queueOp(false,
				`UPDATE `+profilesTbl+` AS p
SET
  consent_email_marketing = CASE WHEN v.revoke_email THEN false ELSE p.consent_email_marketing END,
  consent_sms_marketing = CASE WHEN v.revoke_sms THEN false ELSE p.consent_sms_marketing END,
  consent_discord_dm = CASE WHEN v.revoke_discord THEN false ELSE p.consent_discord_dm END,
  consent_source = v.source,
  updated_at = $7
FROM unnest($2::uuid[], $3::boolean[], $4::boolean[], $5::boolean[], $6::text[]) AS v(user_id, revoke_email, revoke_sms, revoke_discord, source)
WHERE p.scope = $1 AND p.user_id = v.user_id AND p.erased_at IS NULL`,
				scope, rUIDs, rEmail, rSMS, rDiscord, rSources, now,
			)
		}

		// 3) Bulk sync notify notification_recipients marketing=false for email revocations.
		if len(emailUIDs) > 0 {
			queueOp(false,
				`INSERT INTO `+recipientsTbl+` (scope, audience, recipient, marketing, marketing_set_at)
SELECT $1, 'user', u, false, clock_timestamp()
FROM unnest($2::uuid[]) AS u
ON CONFLICT (scope, audience, recipient) DO UPDATE
SET marketing = false, marketing_set_at = clock_timestamp()
WHERE `+recipientsTbl+`.erased_at IS NULL
  AND (`+recipientsTbl+`.marketing <> false OR `+recipientsTbl+`.marketing_set_at IS NULL)`,
				scope, emailUIDs,
			)
		}

		// 4) Bulk cancel queued/held marketing & outreach deliveries matching any suppressed user/address.
		queueOp(false,
			`UPDATE `+outboxTbl+` AS o
SET status = 'suppressed', due_at = NULL, error = v.reason, updated_at = $2
FROM unnest($4::text[], $5::text[], $6::text[], $7::text[]) AS v(channel, user_id, norm_addr, reason)
WHERE o.scope = $1
  AND o.channel = v.channel
  AND o.status IN ('queued', 'held')
  AND o.classification = ANY($3::text[])
  AND (
    (v.user_id <> '' AND o.user_id = v.user_id)
    OR (v.norm_addr <> '' AND (
      (v.channel = 'email' AND lower(o.address) = v.norm_addr)
      OR (v.channel <> 'email' AND o.address = v.norm_addr)
    ))
  )`,
			scope, now, cancelClassifications, channels, uids, normAddrs, reasons,
		)
	}

	var liftedTotal int64
	err = pgx.BeginFunc(ctx, s.pool, func(tx pgx.Tx) error {
		br := tx.SendBatch(ctx, batch)
		for i, isLift := range isLiftOp {
			tag, execErr := br.Exec()
			if execErr != nil {
				_ = br.Close()
				return fmt.Errorf("embedded: deliverability batch step %d: %w", i, execErr)
			}
			if isLift {
				liftedTotal += tag.RowsAffected()
			}
		}
		return br.Close()
	})
	if err != nil {
		return client.DeliverabilityIngestResult{}, err
	}
	res.Lifted = int(liftedTotal)
	return res, nil
}

func (s *pgDeliverabilityStore) ListSuppressions(ctx context.Context, scope string, opts client.ListSuppressionsOptions) ([]client.Suppression, error) {
	rows, err := s.outbox.ListSuppressions(ctx, scope, outbox.ListSuppressionsOptions{
		Channel:       opts.Channel,
		UserID:        opts.UserID,
		Reason:        opts.Reason,
		IncludeLifted: opts.IncludeLifted,
		Limit:         opts.Limit,
	})
	if err != nil {
		return nil, err
	}
	out := make([]client.Suppression, len(rows))
	for i, r := range rows {
		out[i] = client.Suppression{
			ID:              r.ID,
			Scope:           r.Scope,
			Channel:         r.Channel,
			UserID:          r.UserID,
			DestinationHash: r.DestinationHash,
			Reason:          r.Reason,
			Source:          r.Source,
			CreatedAt:       r.CreatedAt,
			LiftedAt:        r.LiftedAt,
		}
	}
	return out, nil
}

func (s *pgDeliverabilityStore) LiftSuppression(ctx context.Context, scope string, req client.LiftSuppressionRequest) (int64, error) {
	ch, uid, addr, err := NormalizeLiftRequest(req)
	if err != nil {
		return 0, err
	}
	return s.outbox.LiftSuppression(ctx, scope, ch, uid, addr, strings.TrimSpace(req.Reason))
}
