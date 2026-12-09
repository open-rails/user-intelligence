package outbox

import (
	"context"
	"encoding/json"
	"math/rand/v2"
	"sync"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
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
	retention.Go(func() { o.retain(ctx) })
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
	scope, id, channel, category, address string
	messageID, userID                     *string
	trackingToken, trackedURL             *string
	rawContent                            []byte
	content                               content
	attempts                              int
}

func (o *Outbox) scopeFiltered() bool {
	return o.cfg.Scope != "" && !o.cfg.ProcessAllScopes
}

func (o *Outbox) claimQuery(now time.Time) (string, []any) {
	if o.scopeFiltered() {
		return `UPDATE ` + o.table + ` SET status='sending',attempts=attempts+1,due_at=$2,updated_at=$1
WHERE (scope,id) IN (SELECT scope,id FROM ` + o.table + ` WHERE scope=$5 AND due_at<=$1 AND channel=ANY($4) ORDER BY due_at LIMIT $3 FOR UPDATE SKIP LOCKED)
RETURNING scope,id::text,message_id,user_id,channel,category,address,content,attempts,tracking_token,tracked_url`,
			[]any{now, now.Add(lease), batch, o.channels, o.cfg.Scope}
	}
	return `UPDATE ` + o.table + ` SET status='sending',attempts=attempts+1,due_at=$2,updated_at=$1
WHERE (scope,id) IN (SELECT scope,id FROM ` + o.table + ` WHERE due_at<=$1 AND channel=ANY($4) ORDER BY due_at LIMIT $3 FOR UPDATE SKIP LOCKED)
RETURNING scope,id::text,message_id,user_id,channel,category,address,content,attempts,tracking_token,tracked_url`,
		[]any{now, now.Add(lease), batch, o.channels}
}

func (o *Outbox) expireQuery(cutoff time.Time) (string, []any) {
	if o.scopeFiltered() {
		return `DELETE FROM ` + o.table + ` WHERE (scope,id) IN (SELECT scope,id FROM ` + o.table + `
WHERE scope=$3 AND due_at IS NULL AND updated_at<$1 ORDER BY updated_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
			[]any{cutoff, expireBatch, o.cfg.Scope}
	}
	return `DELETE FROM ` + o.table + ` WHERE (scope,id) IN (SELECT scope,id FROM ` + o.table + `
WHERE due_at IS NULL AND updated_at<$1 ORDER BY updated_at LIMIT $2 FOR UPDATE SKIP LOCKED)`,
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
	query, args := o.claimQuery(now)
	rows, err := o.cfg.Pool.Query(ctx, query, args...)
	if err != nil {
		return 0, err
	}
	sends, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (claimed, error) {
		var c claimed
		err := row.Scan(&c.scope, &c.id, &c.messageID, &c.userID, &c.channel, &c.category, &c.address, &c.rawContent, &c.attempts, &c.trackingToken, &c.trackedURL)
		return c, err
	})
	if err != nil {
		return 0, err
	}
	for _, c := range sends {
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

// markCorrupt permanently fails a single row whose content JSON cannot be
// decoded so it neither stalls healthy rows in the same batch nor loops
// forever across leases.
func (o *Outbox) markCorrupt(ctx context.Context, c claimed) error {
	o.log.WarnContext(ctx, "outbox: corrupt queued content", "scope", c.scope, "id", c.id, "category", c.category, "channel", c.channel, "attempts", c.attempts)
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	now := o.cfg.Now().UTC()
	_, err := o.cfg.Pool.Exec(sctx,
		`UPDATE `+o.table+` SET status='failed',due_at=NULL,error=$4,updated_at=$5 WHERE scope=$1 AND id=$2 AND attempts=$3 AND status='sending'`,
		c.scope, c.id, c.attempts, "corrupt content", now)
	return err
}

// deliver sends one claimed row and settles it: sent; failed on a refusal
// or the last attempt; else queued again after a backoff.
func (o *Outbox) deliver(ctx context.Context, c claimed) error {
	m := message.Message{Category: c.category, Title: c.content.Title, Body: c.content.Body, Fields: c.content.Fields,
		Link: c.content.Link, Locale: o.resolveLocale(c.content.Locale, c.content.Brand), From: c.content.From, ReplyTo: c.content.ReplyTo, Brand: c.content.Brand,
		Unsubscribe: c.content.Unsubscribe}
	if c.messageID != nil {
		m.ID = *c.messageID
	}
	if c.userID != nil {
		m.To.UserID = *c.userID
	}
	m.To.Name = c.content.ToName
	sender := o.cfg.Email
	sendCtx := ctx
	if c.channel == ChannelSMS {
		sender, m.To.Phone = o.cfg.SMS, c.address
	} else {
		m.To.Email = c.address
		if o.tracker != nil && c.trackingToken != nil && *c.trackingToken != "" {
			pixelURL := o.tracker.openURL(*c.trackingToken)
			sendCtx = withTrackingPixel(ctx, pixelURL)
			fields := make([]message.Field, len(m.Fields), len(m.Fields)+1)
			copy(fields, m.Fields)
			fields = append(fields, message.Field{Key: FieldTrackingPixel, Value: pixelURL, Type: message.FieldData})
			m.Fields = fields
			if c.trackedURL != nil && *c.trackedURL != "" && m.Link != nil {
				linkCopy := *m.Link
				linkCopy.URL = o.tracker.clickURL(*c.trackingToken)
				m.Link = &linkCopy
			}
		}
	}
	err := sender.Send(sendCtx, m)
	// The outcome is recorded even when ctx ended during the send.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	now := o.cfg.Now().UTC()
	const where = ` WHERE scope=$1 AND id=$2 AND attempts=$3 AND status='sending'`
	switch {
	case err == nil:
		_, err = o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='sent',due_at=NULL,sent_at=$4,error=NULL,updated_at=$4`+where, c.scope, c.id, c.attempts, now)
		return err
	case isPermanentError(err) || c.attempts >= o.cfg.MaxAttempts:
		reason := boundedText(outcome(err))
		o.log.WarnContext(ctx, "outbox: send failed", "scope", c.scope, "category", c.category, "channel", c.channel, "attempts", c.attempts, "error", reason)
		_, err = o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='failed',due_at=NULL,error=$4,updated_at=$5`+where, c.scope, c.id, c.attempts, reason, now)
		return err
	}
	reason := boundedText(outcome(err))
	_, err = o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='queued',due_at=$6,error=$4,updated_at=$5`+where,
		c.scope, c.id, c.attempts, reason, now, now.Add(backoff(c.attempts)))
	return err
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

// expire deletes the sent and failed records that became final more than
// Retain ago, a batch at a time until none is left. A final row is never
// updated, so its updated_at is when it became final. Rows another process
// is deleting are skipped, so replicas share the work.
func (o *Outbox) expire(ctx context.Context) {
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
}

// backoff is the wait after a failed attempt: 30s, doubling to two hours.
func backoff(attempts int) time.Duration {
	d := firstRetry
	for i := 1; i < attempts && d < maxRetry; i++ {
		d *= 2
	}
	return min(d, maxRetry)
}
