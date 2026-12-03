// Package outbox is User Intelligence's message.Sender
// (github.com/open-rails/helpers/message): it queues each message, sends it
// through the direct sender the host configures for its channel, retries, and
// keeps the record. A sensitive message (a code, a sign-in or reset link) is
// sent at once and recorded without its address or content.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
)

// Channels a row is sent on.
const (
	ChannelEmail = "email"
	ChannelSMS   = "sms"
)

// Config is the host's outbox.
type Config struct {
	// Pool reaches the schema Migrate prepared.
	Pool   *pgxpool.Pool
	Schema string
	// Scope is the tenant namespace messages are recorded in, as the inbox's.
	Scope string
	// Email and SMS are the direct senders (helpers' message/email and
	// message/twilio); nil turns the channel off.
	Email message.Sender
	SMS   message.Sender
	// Notices, when set, also shows each non-sensitive message to a user in
	// their inbox: inbox.Inbox.Publisher on this database, so the notice
	// commits with the queued send. The notice's kind is the category and
	// its data the content.
	Notices notify.Publisher
	// MaxAttempts bounds a queued send's tries; 0 is 10. A refusal ends it
	// at once.
	MaxAttempts int
	// Poll is how often Run looks for sends another process queued or a
	// retry made due; 0 is five seconds.
	Poll time.Duration
	// Logger records failed sends and records; nil is slog.Default().
	Logger *slog.Logger
	// Now is the clock; nil is time.Now.
	Now func() time.Time
}

// Outbox is a configured outbox, safe for concurrent use.
type Outbox struct {
	cfg   Config
	table string
	log   *slog.Logger
	wake  chan struct{}
}

var _ message.Sender = (*Outbox)(nil)

// New checks cfg. It neither migrates nor connects.
func New(cfg Config) (*Outbox, error) {
	name, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	if cfg.Pool == nil {
		return nil, errors.New("outbox: a PostgreSQL pool is required")
	}
	if strings.TrimSpace(cfg.Scope) == "" || len(cfg.Scope) > 512 {
		return nil, errors.New("outbox: a scope is required")
	}
	if cfg.Email == nil && cfg.SMS == nil {
		return nil, errors.New("outbox: an email or SMS sender is required")
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 10
	}
	if cfg.Poll <= 0 {
		cfg.Poll = 5 * time.Second
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	o := &Outbox{cfg: cfg, table: name + ".outbox", log: cfg.Logger, wake: make(chan struct{}, 1)}
	if o.log == nil {
		o.log = slog.Default()
	}
	return o, nil
}

// content is what a queued row keeps of its message, and an inbox notice's
// data.
type content struct {
	Title   string           `json:"title"`
	Body    string           `json:"body,omitempty"`
	Fields  []message.Field  `json:"fields,omitempty"`
	Link    *message.Link    `json:"link,omitempty"`
	Locale  string           `json:"locale,omitempty"`
	From    *message.Address `json:"from,omitempty"`
	ReplyTo *message.Address `json:"reply_to,omitempty"`
	Brand   string           `json:"brand,omitempty"`
}

type route struct {
	channel, address string
	sender           message.Sender
}

// routes are the channels m reaches: email and SMS, each with an address and
// a sender.
func (o *Outbox) routes(m message.Message) []route {
	var out []route
	if a := strings.TrimSpace(m.To.Email); a != "" && o.cfg.Email != nil {
		out = append(out, route{ChannelEmail, a, o.cfg.Email})
	}
	if a := strings.TrimSpace(m.To.Phone); a != "" && o.cfg.SMS != nil {
		out = append(out, route{ChannelSMS, a, o.cfg.SMS})
	}
	return out
}

// Send queues m on every channel it reaches and returns once that commits;
// Run sends it. A message with an ID is queued once per ID and channel. A
// sensitive message is sent now instead, on each channel, and Send returns
// an error only when no channel took it. A message no configured channel
// reaches is message.ErrNoAddress.
func (o *Outbox) Send(ctx context.Context, m message.Message) error {
	if err := m.Validate(); err != nil {
		return err
	}
	routes := o.routes(m)
	if len(routes) == 0 {
		return message.ErrNoAddress
	}
	if m.Sensitive {
		return o.sendNow(ctx, m, routes)
	}
	data, err := json.Marshal(content{Title: m.Title, Body: m.Body, Fields: m.Fields, Link: m.Link, Locale: m.Locale, From: m.From,
		ReplyTo: m.ReplyTo, Brand: m.Brand})
	if err != nil {
		return err
	}
	now := o.cfg.Now().UTC()
	err = pgx.BeginFunc(ctx, o.cfg.Pool, func(tx pgx.Tx) error {
		var first string
		for _, r := range routes {
			var id string
			err := tx.QueryRow(ctx, `INSERT INTO `+o.table+` (scope,message_id,user_id,channel,category,sensitive,address,content,status,attempts,due_at,created_at,updated_at)
VALUES ($1,$2,$3,$4,$5,false,$6,$7,'queued',0,$8,$8,$8) ON CONFLICT (scope,message_id,channel) DO NOTHING RETURNING id::text`,
				o.cfg.Scope, text(m.ID), text(m.To.UserID), r.channel, m.Category, r.address, data, now).Scan(&id)
			if errors.Is(err, pgx.ErrNoRows) {
				continue // queued before under this ID
			}
			if err != nil {
				return err
			}
			if first == "" {
				first = id
			}
		}
		if first == "" || o.cfg.Notices == nil {
			return nil
		}
		user, err := notify.CanonicalID(m.To.UserID)
		if err != nil {
			return nil // not an inbox user
		}
		key := m.ID
		if key == "" {
			key = first
		}
		return o.cfg.Notices.Publish(ctx, []notify.Publication{{RecipientID: user, ID: "message:" + key,
			Sequence: now.UnixMicro(), Kind: m.Category, Data: data, CreatedAt: now}}, tx)
	})
	if err != nil {
		return fmt.Errorf("outbox: queue %s: %w", m.Category, err)
	}
	select {
	case o.wake <- struct{}{}:
	default:
	}
	return nil
}

// recordTimeout bounds the record of a sensitive send: the send never waits
// on the database.
const recordTimeout = 2 * time.Second

// sendNow sends a sensitive message on each route and records each outcome
// without address or content.
func (o *Outbox) sendNow(ctx context.Context, m message.Message, routes []route) error {
	var errs []error
	sent := false
	for _, r := range routes {
		one := m
		one.To = message.Recipient{UserID: m.To.UserID}
		if r.channel == ChannelEmail {
			one.To.Email = r.address
		} else {
			one.To.Phone = r.address
		}
		err := r.sender.Send(ctx, one)
		now := o.cfg.Now().UTC()
		status, sentAt, reason := "sent", &now, ""
		if err != nil {
			errs = append(errs, err)
			status, sentAt, reason = "failed", nil, outcome(err)
		} else {
			sent = true
		}
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		_, rerr := o.cfg.Pool.Exec(rctx, `INSERT INTO `+o.table+` (scope,message_id,user_id,channel,category,sensitive,status,attempts,error,sent_at,created_at,updated_at)
VALUES ($1,$2,$3,$4,$5,true,$6,1,$7,$8,$9,$9) ON CONFLICT (scope,message_id,channel) DO NOTHING`,
			o.cfg.Scope, text(m.ID), text(m.To.UserID), r.channel, m.Category, status, text(reason), sentAt, now)
		cancel()
		if rerr != nil {
			o.log.WarnContext(ctx, "outbox: a sensitive send went unrecorded", "category", m.Category, "channel", r.channel, "status", status, "error", rerr)
		}
	}
	if sent {
		return nil
	}
	return errors.Join(errs...)
}

// outcome is what the record of a sensitive send keeps of its error: the
// refusal's reason, never the provider's text, which can quote the address.
func outcome(err error) string {
	var r *message.Refused
	if errors.As(err, &r) {
		return "refused: " + r.Reason
	}
	if errors.Is(err, message.ErrNoAddress) {
		return "no address"
	}
	return "failed"
}

// CheckHealth is nil when every configured sender is healthy.
func (o *Outbox) CheckHealth(ctx context.Context) error {
	var errs []error
	for _, s := range []message.Sender{o.cfg.Email, o.cfg.SMS} {
		if s != nil {
			errs = append(errs, s.CheckHealth(ctx))
		}
	}
	return errors.Join(errs...)
}

// text is v, or nil for SQL NULL when it is empty.
func text(v string) *string {
	if v = strings.TrimSpace(v); v == "" {
		return nil
	}
	return &v
}
