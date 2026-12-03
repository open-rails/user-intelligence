package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"strings"
	"time"
	"unicode/utf8"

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
)

// Run sends queued messages until ctx ends: at once after this process
// queues one, and every Poll for those other processes queue and for
// retries. Run it in one or more processes; each send is claimed once.
func (o *Outbox) Run(ctx context.Context) error {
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
	content                               content
	attempts                              int
}

// Process claims the sends now due, in every scope, sends each through its
// channel's sender and records the outcome. It returns how many it claimed.
func (o *Outbox) Process(ctx context.Context) (int, error) {
	now := o.cfg.Now().UTC()
	rows, err := o.cfg.Pool.Query(ctx, `UPDATE `+o.table+` SET status='sending',attempts=attempts+1,due_at=$2,updated_at=$1
WHERE (scope,id) IN (SELECT scope,id FROM `+o.table+` WHERE due_at<=$1 ORDER BY due_at LIMIT $3 FOR UPDATE SKIP LOCKED)
RETURNING scope,id::text,message_id,user_id,channel,category,address,content,attempts`, now, now.Add(lease), batch)
	if err != nil {
		return 0, err
	}
	sends, err := pgx.CollectRows(rows, func(row pgx.CollectableRow) (claimed, error) {
		var c claimed
		var data []byte
		err := row.Scan(&c.scope, &c.id, &c.messageID, &c.userID, &c.channel, &c.category, &c.address, &data, &c.attempts)
		if err == nil {
			err = json.Unmarshal(data, &c.content)
		}
		return c, err
	})
	if err != nil {
		return 0, err
	}
	for _, c := range sends {
		if err := o.deliver(ctx, c); err != nil {
			return len(sends), err
		}
	}
	return len(sends), nil
}

// deliver sends one claimed row and settles it: sent; failed on a refusal,
// a missing sender or the last attempt; else queued again after a backoff.
func (o *Outbox) deliver(ctx context.Context, c claimed) error {
	m := message.Message{Category: c.category, Title: c.content.Title, Body: c.content.Body, Fields: c.content.Fields,
		Link: c.content.Link, Locale: c.content.Locale, From: c.content.From, ReplyTo: c.content.ReplyTo, Brand: c.content.Brand,
		Unsubscribe: c.content.Unsubscribe}
	if c.messageID != nil {
		m.ID = *c.messageID
	}
	if c.userID != nil {
		m.To.UserID = *c.userID
	}
	var sender message.Sender
	switch c.channel {
	case ChannelEmail:
		sender, m.To.Email = o.cfg.Email, c.address
	case ChannelSMS:
		sender, m.To.Phone = o.cfg.SMS, c.address
	}
	err := errors.New("no sender for this channel")
	if sender != nil {
		err = sender.Send(ctx, m)
	}
	// The outcome is recorded even when ctx ended during the send.
	sctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	now := o.cfg.Now().UTC()
	const where = ` WHERE scope=$1 AND id=$2 AND attempts=$3 AND status='sending'`
	switch {
	case err == nil:
		_, err = o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='sent',due_at=NULL,sent_at=$4,error=NULL,updated_at=$4`+where, c.scope, c.id, c.attempts, now)
		return err
	case sender == nil || message.IsRefused(err) || errors.Is(err, message.ErrNoAddress) || c.attempts >= o.cfg.MaxAttempts:
		o.log.WarnContext(ctx, "outbox: send failed", "category", c.category, "channel", c.channel, "attempts", c.attempts, "error", err)
		_, err = o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='failed',due_at=NULL,error=$4,updated_at=$5`+where, c.scope, c.id, c.attempts, bounded(err), now)
		return err
	}
	_, err = o.cfg.Pool.Exec(sctx, `UPDATE `+o.table+` SET status='queued',due_at=$6,error=$4,updated_at=$5`+where,
		c.scope, c.id, c.attempts, bounded(err), now, now.Add(backoff(c.attempts)))
	return err
}

// backoff is the wait after a failed attempt: 30s, doubling to two hours.
func backoff(attempts int) time.Duration {
	d := firstRetry
	for i := 1; i < attempts && d < maxRetry; i++ {
		d *= 2
	}
	return min(d, maxRetry)
}

// bounded is err's text as the error column takes it: valid UTF-8 without
// NUL, within 1024 bytes.
func bounded(err error) string {
	s := strings.ReplaceAll(strings.ToValidUTF8(err.Error(), ""), "\x00", "")
	if len(s) > 1024 {
		s = s[:1024]
		for !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	if s == "" {
		s = "failed"
	}
	return s
}
