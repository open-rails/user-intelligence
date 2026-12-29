package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"math/rand/v2"
	"strings"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/user-intelligence/profiles"
)

const (
	// batch is how many due sends Process claims at once.
	batch = 20
	// lease is how long a claimed send is the claimer's; a send still
	// sending after it (its worker died) is due again.
	lease = 5 * time.Minute
	// firstRetry doubles per attempt, up to maxRetry.
	firstRetry = 30 * time.Second
	maxRetry   = 2 * time.Hour
	// expireBatch bounds one retention DELETE.
	expireBatch = 1000
	// expireEvery is the least time between a process's retention passes;
	// each wait adds up to expireJitter.
	expireEvery  = time.Hour
	expireJitter = 15 * time.Minute
)

// Run sends queued messages until ctx ends: at once after this process
// queues one, and every Poll for those other processes queue and for
// retries. Run it in one or more processes; each send is claimed once, by a
// process with a sender for its channel. It also deletes, in every scope,
// the sent and failed records past Retain: when it starts, then about
// hourly. Without senders it only deletes.
func (o *Outbox) Run(ctx context.Context) error {
	var retention sync.WaitGroup
	defer retention.Wait()
	if !o.cfg.RetainForever {
		retention.Go(func() { o.retain(ctx) })
	}
	tick := time.NewTicker(o.cfg.Poll)
	defer tick.Stop()
	for {
		for {
			n, err := o.Process(ctx)
			if err != nil && ctx.Err() == nil {
				o.log.ErrorContext(ctx, "outbox: process", "error", err)
			}
			if err != nil || n < batch {
				break
			}
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-tick.C:
		case <-o.wake:
		}
	}
}

type claimed struct {
	scope, id, channel, category, classification, address string
	messageID, userID                                     *string
	trackingToken, trackedURL                             *string
	threadID, rfcMessageID, inReplyTo                     *string
	rawContent                                            []byte
	rawGuardrails                                         []byte
	content                                               content
	held                                                  bool
	attempts                                              int
	prevDueAt                                             time.Time
}

func (o *Outbox) scopeFiltered() bool {
	return o.cfg.Scope != "" && !o.cfg.ProcessAllScopes
}

const claimColumns = "o.scope,o.id::text,o.message_id,o.user_id,o.channel,o.category,o.classification,o.address,o.content,o.attempts,o.tracking_token,o.tracked_url,o.guardrails,o.thread_id::text,o.rfc_message_id,o.in_reply_to,claimed.prev_due_at"

func (o *Outbox) claimQuery(now time.Time) (string, []any) {
	if o.scopeFiltered() {
		return `UPDATE ` + o.table + ` o SET status='sending',attempts=o.attempts+1,due_at=$2,updated_at=$1
FROM (SELECT scope,id,due_at AS prev_due_at FROM ` + o.table + ` WHERE scope=$5 AND due_at<=$1 AND channel=ANY($4) ORDER BY due_at LIMIT $3 FOR UPDATE SKIP LOCKED) claimed
WHERE o.scope=claimed.scope AND o.id=claimed.id
RETURNING ` + claimColumns + `,false`,
			[]any{now, now.Add(lease), batch, o.channels, o.cfg.Scope}
	}
	return `UPDATE ` + o.table + ` o SET status='sending',attempts=o.attempts+1,due_at=$2,updated_at=$1
FROM (SELECT scope,id,due_at AS prev_due_at FROM ` + o.table + ` WHERE due_at<=$1 AND channel=ANY($4) ORDER BY due_at LIMIT $3 FOR UPDATE SKIP LOCKED) claimed
WHERE o.scope=claimed.scope AND o.id=claimed.id
RETURNING ` + claimColumns + `,false`,
		[]any{now, now.Add(lease), batch, o.channels}
}

// claimWithHolds resolves holds without occupying a pool connection. The
// update claims only rows whose due time still matches the evaluated snapshot.
func (o *Outbox) claimWithHolds(ctx context.Context, now time.Time) ([]claimed, error) {
	query := `SELECT scope,id::text,due_at,channel,COALESCE(message_id,''),category,COALESCE(user_id,''),
COALESCE(content->'origin'->>'system',''),COALESCE(content->'origin'->>'scope','')
FROM ` + o.table + ` WHERE due_at<=$1 AND channel=ANY($2)`
	args := []any{now, o.channels, batch}
	if o.scopeFiltered() {
		query += ` AND scope=$4`
		args = append(args, o.cfg.Scope)
	}
	rows, err := o.cfg.Pool.Query(ctx, query+` ORDER BY due_at,id LIMIT $3`, args...)
	if err != nil {
		return nil, err
	}
	type candidate struct {
		msg DeliveryMessage
		id  string
		due time.Time
	}
	pending, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (candidate, error) {
		var c candidate
		err := row.Scan(&c.msg.Scope, &c.id, &c.due, &c.msg.Channel, &c.msg.ID, &c.msg.Category, &c.msg.UserID, &c.msg.Origin.System, &c.msg.Origin.Scope)
		return c, err
	})
	if err != nil || len(pending) == 0 {
		return nil, err
	}

	scopes := make([]string, len(pending))
	ids := make([]string, len(pending))
	due := make([]time.Time, len(pending))
	holds := make([]bool, len(pending))
	for i, c := range pending {
		scopes[i], ids[i], due[i] = c.msg.Scope, c.id, c.due
		holds[i] = o.ShouldHold(ctx, c.msg)
	}
	now = o.cfg.Now().UTC()
	return o.claim(ctx, `UPDATE `+o.table+` o
SET status=CASE WHEN claimed.hold THEN 'held' ELSE 'sending' END,
    due_at=CASE WHEN claimed.hold THEN NULL ELSE $2::timestamptz END,
    attempts=o.attempts+CASE WHEN claimed.hold THEN 0 ELSE 1 END,updated_at=$1
FROM (
  SELECT q.scope,q.id,q.due_at AS prev_due_at,p.hold FROM `+o.table+` q
  JOIN unnest($3::text[],$4::text[],$5::timestamptz[],$6::boolean[]) p(scope,id,due,hold)
    ON q.scope=p.scope AND q.id=p.id::uuid AND q.due_at=p.due
  FOR UPDATE OF q SKIP LOCKED
) claimed
WHERE o.scope=claimed.scope AND o.id=claimed.id
RETURNING `+claimColumns+`,claimed.hold`, now, now.Add(lease), scopes, ids, due, holds)
}

func (o *Outbox) claim(ctx context.Context, query string, args ...any) ([]claimed, error) {
	rows, err := o.cfg.Pool.Query(ctx, query, args...)
	if err != nil {
		return nil, err
	}
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (claimed, error) {
		var c claimed
		err := row.Scan(&c.scope, &c.id, &c.messageID, &c.userID, &c.channel, &c.category, &c.classification, &c.address, &c.rawContent, &c.attempts, &c.trackingToken, &c.trackedURL, &c.rawGuardrails, &c.threadID, &c.rfcMessageID, &c.inReplyTo, &c.prevDueAt, &c.held)
		return c, err
	})
}

func (o *Outbox) expireQuery(cutoff time.Time) (string, []any) {
	if o.scopeFiltered() {
		return `DELETE FROM ` + o.table + ` WHERE (scope,id) IN (SELECT scope,id FROM ` + o.table + `
WHERE scope=$3 AND due_at IS NULL AND status IN ('sent','failed','suppressed','suppressed_holdout','aborted','discarded') AND updated_at<$1 ORDER BY updated_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
			[]any{cutoff, expireBatch, o.cfg.Scope}
	}
	return `DELETE FROM ` + o.table + ` WHERE (scope,id) IN (SELECT scope,id FROM ` + o.table + `
WHERE due_at IS NULL AND status IN ('sent','failed','suppressed','suppressed_holdout','aborted','discarded') AND updated_at<$1 ORDER BY updated_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
		[]any{cutoff, expireBatch}
}

func (o *Outbox) expireInboundQuery(cutoff time.Time) (string, []any) {
	if o.scopeFiltered() {
		return `DELETE FROM ` + o.inbound + ` WHERE (scope,id) IN (SELECT scope,id FROM ` + o.inbound + `
WHERE scope=$3 AND created_at<$1 ORDER BY created_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
			[]any{cutoff, expireBatch, o.cfg.Scope}
	}
	return `DELETE FROM ` + o.inbound + ` WHERE (scope,id) IN (SELECT scope,id FROM ` + o.inbound + `
WHERE created_at<$1 ORDER BY created_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
		[]any{cutoff, expireBatch}
}

// Process claims the sends now due on the channels it has a sender for, sends
// each through that sender and records the outcome. When Config.Scope is set
// and ProcessAllScopes is false, only rows in Config.Scope are claimed. It
// returns how many it claimed. A send on another channel waits for a process
// with its sender.
func (o *Outbox) Process(ctx context.Context) (int, error) {
	if len(o.channels) == 0 {
		return 0, nil
	}
	now := o.cfg.Now().UTC()
	var sends []claimed
	var err error
	if o.cfg.HoldMessage == nil {
		query, args := o.claimQuery(now)
		sends, err = o.claim(ctx, query, args...)
	} else {
		sends, err = o.claimWithHolds(ctx, now)
	}
	if err != nil {
		return 0, err
	}
	for _, c := range sends {
		if c.held {
			continue
		}
		if err := json.Unmarshal(c.rawContent, &c.content); err != nil {
			if markErr := o.markCorrupt(ctx, c); markErr != nil {
				return len(sends), markErr
			}
			continue
		}
		if err := o.deliver(ctx, c); err != nil {
			return len(sends), err
		}
	}
	return len(sends), nil
}

const settleWhere = ` WHERE scope=$1 AND id=$2 AND attempts=$3 AND status='sending'`

// settle records a terminal or retry outcome on a claimed sending row, using a
// detached timeout context so outcomes still persist if ctx cancelled mid-send.
func (o *Outbox) settle(ctx context.Context, c claimed, status string, dueAt *time.Time, errReason string, sent bool) error {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	now := o.cfg.Now().UTC()
	var errArg *string
	if errReason != "" {
		s := boundedText(errReason)
		errArg = &s
	}
	if sent {
		_, err := o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='sent',due_at=NULL,sent_at=$4,error=NULL,updated_at=$4`+settleWhere,
			c.scope, c.id, c.attempts, now)
		return err
	}
	_, err := o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status=$4,due_at=$5,error=$6,updated_at=$7`+settleWhere,
		c.scope, c.id, c.attempts, status, dueAt, errArg, now)
	return err
}

// snooze returns a claimed row to queued at nextDue without consuming an attempt.
func (o *Outbox) snooze(ctx context.Context, c claimed, nextDue time.Time) error {
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	now := o.cfg.Now().UTC()
	_, err := o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='queued',due_at=$4,attempts=GREATEST(attempts-1,0),updated_at=$5`+settleWhere,
		c.scope, c.id, c.attempts, nextDue, now)
	return err
}

// markCorrupt permanently fails a single row whose content JSON cannot be
// decoded so it neither stalls healthy rows in the same batch nor loops
// forever across leases.
func (o *Outbox) markCorrupt(ctx context.Context, c claimed) error {
	o.log.WarnContext(ctx, "outbox: corrupt queued content", "scope", c.scope, "id", c.id, "category", c.category, "channel", c.channel, "attempts", c.attempts)
	return o.settle(ctx, c, StatusFailed, nil, "corrupt content", false)
}

// deliver sends one claimed row and settles it: suppressed if blocked by
// suppressions/consent or Discord 50007; sent; failed on a refusal or the last
// attempt; else queued again after a backoff.
func (o *Outbox) deliver(ctx context.Context, c claimed) error {
	var uid string
	if c.userID != nil {
		uid = *c.userID
	}

	// Re-check suppression ledger and channel opt-in right before invoking the
	// external transport so late unsubscribes, bounces, or consent revocations
	// settle cleanly without sending. Reuse the fetched profile below to avoid
	// a second Profiles.Get round trip per delivery.
	suppressed, supReason, prof, profileOK, supErr := o.isSuppressedWithProfile(ctx, c.scope, c.channel, c.classification, false, uid, c.address)
	if supErr != nil {
		return supErr
	}
	if suppressed {
		return o.settle(ctx, c, StatusSuppressed, nil, supReason, false)
	}

	var policy *GuardrailPolicy
	if len(c.rawGuardrails) > 0 {
		var gp GuardrailPolicy
		if err := json.Unmarshal(c.rawGuardrails, &gp); err != nil {
			o.log.WarnContext(ctx, "outbox: failed to decode guardrails policy", "scope", c.scope, "id", c.id, "error", err)
		} else {
			policy = &gp
		}
	}

	// Send-time re-enforcement of outreach proactive/topic consent,
	// abort_if_event, and quiet_hours to eliminate TOCTOU races across
	// overnight quiet-hours holds or retry backoffs.
	var userTZ string
	if profileOK {
		userTZ = prof.Timezone
	}
	needProfile := o.cfg.Profiles != nil && uid != "" &&
		(c.classification == ClassificationOutreach || (policy != nil && policy.QuietHours != nil && c.classification != ClassificationTransactional))
	if needProfile && !profileOK {
		p, perr := o.cfg.Profiles.Get(ctx, c.scope, uid)
		switch {
		case perr == nil:
			prof = p
			userTZ = p.Timezone
			profileOK = true
		case errors.Is(perr, profiles.ErrNotFound):
			profileOK = false
		default:
			return perr
		}
	}

	if c.classification == ClassificationOutreach && o.cfg.Profiles != nil && uid != "" {
		var topic string
		if policy != nil {
			topic = policy.Topic
		}
		var blockReason string
		if !profileOK {
			blockReason = profiles.ReasonNotOptedIn
		} else if ok, reason := profiles.CanSendChannel(prof, c.channel, topic, o.cfg.Now().UTC(), 0, 0); !ok {
			blockReason = reason
		}
		if blockReason != "" {
			return o.settle(ctx, c, StatusSuppressed, nil, blockReason, false)
		}
	}

	if policy != nil && policy.AbortIfEvent != nil && uid != "" {
		matched, aerr := o.hasAbortEvent(ctx, c.scope, uid, *policy.AbortIfEvent)
		if aerr != nil {
			return aerr
		}
		if matched {
			return o.settle(ctx, c, StatusAborted, nil, "aborted: abort_if_event", false)
		}
	}

	if policy != nil && policy.QuietHours != nil && c.classification != ClassificationTransactional {
		now := o.cfg.Now().UTC()
		if inQuiet, nextAllowed := EvaluateQuietHours(now, userTZ, *policy.QuietHours); inQuiet {
			if policy.QuietHours.Action == QuietHoursActionAbort {
				return o.settle(ctx, c, StatusAborted, nil, "aborted: quiet_hours", false)
			}
			return o.snooze(ctx, c, nextAllowed)
		}
	}

	if o.cfg.MaxQueueAge > 0 && !c.prevDueAt.IsZero() {
		if o.cfg.Now().UTC().Sub(c.prevDueAt.UTC()) > o.cfg.MaxQueueAge {
			return o.settle(ctx, c, StatusAborted, nil, "aborted: max_queue_age", false)
		}
	}

	if o.cfg.TransactionalRateCap != nil && c.classification == ClassificationTransactional {
		now := o.cfg.Now().UTC()
		snoozeUntil, capped, rerr := o.transactionalRateCapSnooze(ctx, c.scope, c.channel, uid, c.address, now, *o.cfg.TransactionalRateCap)
		if rerr != nil {
			return rerr
		}
		if capped {
			return o.snooze(ctx, c, snoozeUntil)
		}
	}

	m := message.Message{Category: c.category, Title: c.content.Title, Body: c.content.Body, Fields: c.content.Fields,
		Link: c.content.Link, Locale: o.resolveLocale(c.content.Locale, c.content.Brand), From: c.content.From, ReplyTo: c.content.ReplyTo, Brand: c.content.Brand,
		Unsubscribe: c.content.Unsubscribe}
	if c.messageID != nil {
		m.ID = *c.messageID
	}
	if uid != "" {
		m.To.UserID = uid
	}
	m.To.Name = c.content.ToName
	var sender message.Sender
	sendCtx := ctx
	switch c.channel {
	case ChannelSMS:
		sender, m.To.Phone = o.cfg.SMS, c.address
	case ChannelDiscordDM:
		sender = o.cfg.DiscordDM
		m = WithDiscordUserID(m, c.address)
	default:
		sender = o.cfg.Email
		m.To.Email = c.address
		var extraFields []message.Field
		if o.tracker != nil && c.trackingToken != nil && *c.trackingToken != "" {
			pixelURL := o.tracker.openURL(*c.trackingToken)
			sendCtx = withTrackingPixel(sendCtx, pixelURL)
			extraFields = append(extraFields, message.Field{Key: FieldTrackingPixel, Value: pixelURL, Type: message.FieldData})
			if c.trackedURL != nil && *c.trackedURL != "" && m.Link != nil {
				linkCopy := *m.Link
				linkCopy.URL = o.tracker.clickURL(*c.trackingToken)
				m.Link = &linkCopy
			}
		}
		var th EmailThreadHeaders
		if c.threadID != nil && *c.threadID != "" {
			th.ThreadID = *c.threadID
			extraFields = append(extraFields, message.Field{Key: FieldThreadID, Value: th.ThreadID, Type: message.FieldData})
		}
		if c.rfcMessageID != nil && *c.rfcMessageID != "" {
			th.RFCMessageID = *c.rfcMessageID
			extraFields = append(extraFields, message.Field{Key: FieldRFCMessageID, Value: th.RFCMessageID, Type: message.FieldData})
		}
		if c.inReplyTo != nil && *c.inReplyTo != "" {
			th.InReplyTo = *c.inReplyTo
			th.References = *c.inReplyTo
			extraFields = append(extraFields,
				message.Field{Key: FieldInReplyTo, Value: th.InReplyTo, Type: message.FieldData},
				message.Field{Key: FieldReferences, Value: th.References, Type: message.FieldData},
			)
		}
		if th != (EmailThreadHeaders{}) {
			sendCtx = withEmailThreadHeaders(sendCtx, th)
		}
		if len(extraFields) > 0 {
			fields := make([]message.Field, len(m.Fields), len(m.Fields)+len(extraFields))
			copy(fields, m.Fields)
			fields = append(fields, extraFields...)
			m.Fields = fields
		}
	}
	err := sendViaTransport(sendCtx, sender, m)
	now := o.cfg.Now().UTC()
	switch {
	case err == nil:
		if serr := o.settle(ctx, c, StatusSent, nil, "", true); serr != nil {
			return serr
		}
		if c.classification == ClassificationOutreach && uid != "" {
			if rec, ok := o.cfg.Profiles.(ProactiveRecorder); ok {
				sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
				defer cancel()
				if _, rerr := rec.RecordProactiveSend(sctx, c.scope, uid, now); rerr != nil {
					o.log.WarnContext(ctx, "outbox: record proactive send failed", "scope", c.scope, "id", c.id, "error", rerr)
				}
			}
		}
		return nil
	case errors.Is(err, ErrDiscordDMClosed):
		o.log.InfoContext(ctx, "outbox: suppressing recipient after discord dm closed (50007)", "scope", c.scope, "category", c.category, "channel", c.channel, "attempts", c.attempts)
		sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		defer cancel()
		if txErr := pgx.BeginFunc(sctx, o.cfg.Pool, func(tx pgx.Tx) error {
			if _, uerr := tx.Exec(sctx, `UPDATE `+o.table+` SET status='suppressed',due_at=NULL,error=$4,updated_at=$5`+settleWhere,
				c.scope, c.id, c.attempts, ReasonDiscordDMClosed, now); uerr != nil {
				return uerr
			}
			return o.SuppressTx(sctx, tx, c.scope, ChannelDiscordDM, uid, c.address, ReasonDiscordDMClosed, "discord_api_50007")
		}); txErr != nil {
			o.log.WarnContext(ctx, "outbox: failed to settle discord_dm_closed suppression", "scope", c.scope, "category", c.category, "error", txErr)
		}
		// Never return an error for a single closed DM recipient so remaining
		// messages in the batch are never poisoned or stalled.
		return nil
	case isPermanentError(err) || c.attempts >= o.cfg.MaxAttempts:
		reason := boundedText(outcome(err))
		o.log.WarnContext(ctx, "outbox: send failed", "scope", c.scope, "category", c.category, "channel", c.channel, "attempts", c.attempts, "error", reason)
		return o.settle(ctx, c, StatusFailed, nil, reason, false)
	}
	nextDue := now.Add(backoff(c.attempts))
	return o.settle(ctx, c, StatusQueued, &nextDue, outcome(err), false)
}

// retain expires records now, then after every expireEvery plus jitter,
// until ctx ends.
func (o *Outbox) retain(ctx context.Context) {
	for {
		o.expire(ctx)
		select {
		case <-ctx.Done():
			return
		case <-time.After(expireEvery + rand.N(expireJitter)):
		}
	}
}

// expire deletes final outbox records and inbound replies older than Retain, a
// batch at a time until none is left. A final outbox row is never updated, so
// its updated_at is when it became final. Rows another process is deleting are
// skipped, so replicas share the work.
func (o *Outbox) expire(ctx context.Context) {
	if o.cfg.RetainForever {
		return
	}
	cutoff := o.cfg.Now().UTC().Add(-o.cfg.Retain)
	var deleted int64
	query, args := o.expireQuery(cutoff)
	for {
		tag, err := o.cfg.Pool.Exec(ctx, query, args...)
		if err != nil {
			if ctx.Err() == nil {
				o.log.ErrorContext(ctx, "outbox: expire records", "error", err)
			}
			break
		}
		deleted += tag.RowsAffected()
		if tag.RowsAffected() < expireBatch {
			break
		}
	}
	if deleted > 0 {
		o.log.InfoContext(ctx, "outbox: deleted expired records", "count", deleted)
	}

	var deletedInbound int64
	inbQuery, inbArgs := o.expireInboundQuery(cutoff)
	for {
		tag, err := o.cfg.Pool.Exec(ctx, inbQuery, inbArgs...)
		if err != nil {
			if ctx.Err() == nil {
				o.log.ErrorContext(ctx, "outbox: expire inbound records", "error", err)
			}
			break
		}
		deletedInbound += tag.RowsAffected()
		if tag.RowsAffected() < expireBatch {
			break
		}
	}
	if deletedInbound > 0 {
		o.log.InfoContext(ctx, "outbox: deleted expired inbound records", "count", deletedInbound)
	}
}

// backoff is the wait after a failed attempt: 30s, doubling to two hours.
func backoff(attempts int) time.Duration {
	d := firstRetry
	for i := 1; i < attempts && d < maxRetry; i++ {
		d *= 2
	}
	return min(d, maxRetry)
}

func (o *Outbox) transactionalRateCapSnooze(ctx context.Context, scope, channel, uid, address string, now time.Time, cap FrequencyCap) (time.Time, bool, error) {
	windowStart := now.Add(-cap.Window)
	offset := cap.MaxSends - 1
	var (
		oldestBlocking time.Time
		err            error
	)
	switch {
	case uid != "":
		err = o.cfg.Pool.QueryRow(ctx,
			`SELECT sent_at FROM `+o.table+`
WHERE scope=$1 AND user_id=$2 AND channel=$3 AND classification='transactional' AND status='sent' AND sent_at > $4
ORDER BY sent_at DESC
OFFSET $5 LIMIT 1`,
			scope, uid, channel, windowStart, offset,
		).Scan(&oldestBlocking)
	case address != "":
		addrExpr := `address=$2`
		addrVal := address
		if channel == ChannelEmail {
			addrExpr = `lower(address)=$2`
			addrVal = strings.ToLower(address)
		}
		err = o.cfg.Pool.QueryRow(ctx,
			`SELECT sent_at FROM `+o.table+`
WHERE scope=$1 AND `+addrExpr+` AND channel=$3 AND classification='transactional' AND status='sent' AND sent_at > $4
ORDER BY sent_at DESC
OFFSET $5 LIMIT 1`,
			scope, addrVal, channel, windowStart, offset,
		).Scan(&oldestBlocking)
	default:
		return time.Time{}, false, nil
	}
	if errors.Is(err, pgx.ErrNoRows) {
		return time.Time{}, false, nil
	}
	if err != nil {
		return time.Time{}, false, err
	}
	nextAllowed := oldestBlocking.UTC().Add(cap.Window)
	if !nextAllowed.After(now) {
		nextAllowed = now.Add(time.Second)
	}
	return nextAllowed, true, nil
}
