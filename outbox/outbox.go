// Package outbox is User Intelligence's queue of messages
// (github.com/open-rails/helpers/message): Outbox.Email and Outbox.SMS are its
// message.Senders, one per channel. It sends each message through the direct
// sender the host configures for its channel, retries, and keeps the record.
// A sensitive message (a code, a sign-in or reset link) is sent at once and
// recorded without its address or content.
package outbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"regexp"
	"strings"
	"sync"
	"time"
	"unicode/utf8"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/internal/locale"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/notify"
	notifypg "github.com/open-rails/user-intelligence/notify/postgres"
)

// Channels a row is sent on.
const (
	ChannelEmail = "email"
	ChannelSMS   = "sms"
)

// DeliveryMode controls whether newly persisted outbox messages are queued for
// immediate delivery or held for operator review.
type DeliveryMode string

const (
	// DeliveryModeLive queues messages with due_at=now and wakes the worker.
	DeliveryModeLive DeliveryMode = "live"
	// DeliveryModeHold persists messages as status='held' with due_at=NULL so
	// the worker never sends them until an operator releases them.
	DeliveryModeHold DeliveryMode = "hold"
)

// ErrDeliveryHeld is returned when a sensitive message cannot be sent because
// the scope's effective delivery mode is DeliveryModeHold.
var ErrDeliveryHeld = errors.New("outbox: delivery held")

// DeliveryMessage identifies a send without exposing its address or content.
// An inbox notice has no outbox message ID when its hold is first evaluated.
type DeliveryMessage struct {
	Scope, Channel, ID, Category, UserID string
	Origin                               notify.OriginScope
}

// MessageHold reports whether an individual message must wait for release.
type MessageHold func(context.Context, DeliveryMessage) bool

// Config is the host's outbox.
type Config struct {
	// Pool reaches the schema Migrate prepared.
	Pool *pgxpool.Pool
	// ReadPool optionally routes pure read-only history, suppression-list, and
	// analytics queries to a read replica. Nil falls back to Pool. Writes,
	// worker claims, pruners, and pre-send suppression/guardrail checks always
	// use Pool.
	ReadPool *pgxpool.Pool
	Schema   string
	// Scope is the default tenant namespace messages are recorded in, as the
	// inbox's. When Scope is non-empty and ProcessAllScopes is false (the
	// default), Run and Process only claim and expire rows in Scope so hosts
	// sharing one outbox table never send each other's messages. Leave Scope
	// empty (or set ProcessAllScopes: true) for a dedicated multi-scope worker.
	Scope string
	// ProcessAllScopes, when true, allows Run and Process to claim and expire
	// rows across every scope even when Scope is non-empty. Keep false (the
	// default) whenever multiple sites share one outbox table with different
	// mailers, brands, or tracking secrets.
	ProcessAllScopes bool
	// Email, SMS, and DiscordDM are the direct senders (helpers' message/email,
	// message/twilio, or NewDiscordDMSender); nil turns a channel off. Without
	// senders, the outbox sends nothing but still lists, erases and expires
	// records.
	Email     message.Sender
	SMS       message.Sender
	DiscordDM message.Sender
	// SMSSender is an optional vendor-neutral SMS transport (alternative to
	// SMS) adapted via NewSMSSender using SMSMaxLength and SMSDomain. Set at
	// most one of SMS or SMSSender.
	SMSSender SMSSender
	// DiscordDMSender is an optional vendor-neutral Discord DM transport
	// (alternative to DiscordDM) adapted via NewDiscordDMSender. Set at most
	// one of DiscordDM or DiscordDMSender.
	DiscordDMSender DiscordDMSender
	// Profiles optionally supplies customer profiles for per-channel consent
	// enforcement on marketing and outreach sends.
	Profiles ProfileReader
	// Contacts optionally resolves recipient addresses on demand for Dispatch
	// when DispatchRequest.Destination is empty.
	Contacts ContactResolver
	// SMSMaxLength bounds the rendered SMS body length (in GSM-7 septets or
	// UTF-16 code units); 0 defaults to DefaultSMSMaxLength (160).
	SMSMaxLength int
	// SMSDomain is the site host appended as "@domain #code" for WebOTP SMS
	// messages sent through SMSSender and accounted for during length checks.
	SMSDomain string
	// DefaultLocale is the default BCP-47 language tag used when a message and
	// its brand specify none (empty defaults to "en").
	DefaultLocale string
	// BrandLocale maps a message's Brand key to its default BCP-47 language
	// tag when the message itself specifies no locale.
	BrandLocale map[string]string
	// Notices, when set, also shows each non-sensitive message to a user in
	// their inbox: inbox.Inbox.Publisher on this database, so the notice
	// commits with the queued send. The notice's kind is the category and
	// its data the content.
	Notices hnotify.Publisher
	// MaxAttempts bounds a queued send's tries; 0 is 10. A refusal ends it
	// at once.
	MaxAttempts int
	// Poll is how often Run looks for sends another process queued or a
	// retry made due; 0 is five seconds.
	Poll time.Duration
	// Retain is how long a sent or failed record is kept; 0 is 90 days. Run
	// deletes older ones unless RetainForever is true. A queued or sending
	// message is never deleted by age.
	Retain time.Duration
	// RetainForever, when true, disables age-based pruning of final outbox
	// records in Run while keeping GDPR EraseUser / EraseUserTx / EraseAddress
	// deletion intact. Defaults to false (90-day retention when Retain <= 0).
	RetainForever bool
	// Logger records failed sends and records; nil is slog.Default().
	Logger *slog.Logger
	// Now is the clock; nil is time.Now.
	Now func() time.Time
	// TrackingBaseURL and TrackingSecret enable signed open-pixel and CTA
	// click-redirect tracking for non-sensitive emails. Both must be set
	// together; leaving both empty disables tracking. Sensitive messages and
	// SMS messages are never tracked.
	TrackingBaseURL string
	TrackingSecret  string
	// TrackingPreviousSecrets lists older tracking signing secrets accepted
	// during verification while rotating keys.
	TrackingPreviousSecrets []string
	// ReplyToSecret enables HMAC-SHA256 signed Reply-To correlation tokens
	// (binding scope and thread_id with zero plaintext scope/PII) for inbound
	// customer replies. Accepts 16-256 byte raw secrets or whsec_ base64 secrets.
	ReplyToSecret string
	// ReplyToPreviousSecrets lists older Reply-To signing secrets accepted
	// during verification while rotating keys.
	ReplyToPreviousSecrets []string
	// ReplyToDomain, when set alongside ReplyToSecret, automatically stamps
	// RFC 5321-safe signed Reply-To addresses (<prefix>+<53-char-base32>@<domain>)
	// on non-sensitive outbound emails that have no explicit ReplyTo, and serves
	// as the default MessageIDDomain when MessageIDDomain is empty.
	ReplyToDomain string
	// ReplyToLocalPartPrefix sets the "+" tag prefix on minted Reply-To
	// addresses (max 10 bytes so local-part stays <= 64 bytes); empty defaults
	// to DefaultReplyToLocalPartPrefix ("reply").
	ReplyToLocalPartPrefix string
	// ReplyToName optionally sets the display name on auto-stamped Reply-To addresses.
	ReplyToName string
	// MessageIDDomain, when set (or falling back to ReplyToDomain), causes
	// non-sensitive outbound emails without an explicit RFCMessageID to receive
	// a deterministic RFC-5322 Message-ID (<delivery_id>@<domain>).
	MessageIDDomain string
	// JourneySchema, when set, names the PostgreSQL schema containing
	// journey_events used by Summary for re-subscribe / recovery conversion
	// attribution unless overridden per call.
	JourneySchema string
	// AbortEvents optionally evaluates AbortIfEvent guardrails against an
	// external event store (such as ClickHouse activity) instead of PostgreSQL
	// behavior_events. When nil, Dispatch and Process fall back to PostgreSQL.
	AbortEvents AbortEventChecker
	// Attribution optionally supplies default conversion events for Summary
	// (such as from ClickHouse activity) when SummaryOptions.Attribution is nil.
	Attribution AttributionQuery
	// DeliveryMode controls the default delivery posture for newly queued
	// messages: DeliveryModeLive (default when empty) or DeliveryModeHold.
	DeliveryMode DeliveryMode
	// DeliveryModeOf optionally resolves the delivery posture per scope. When
	// non-nil and returning a non-empty mode, it overrides DeliveryMode.
	DeliveryModeOf func(ctx context.Context, scope string) (DeliveryMode, error)
	// HoldMessage can hold individual inbox sends at admission and outbox rows at claim.
	// If the condition still holds after release, the worker holds the row again.
	HoldMessage MessageHold
	// TransactionalRateCap optionally limits transactional deliveries per
	// recipient per channel over a rolling window. When exceeded, the worker
	// snoozes due_at past the window instead of failing or dropping.
	TransactionalRateCap *FrequencyCap
	// MaxQueueAge optionally aborts queued messages whose due_at fell more than
	// MaxQueueAge behind the worker clock. Zero disables age expiration.
	MaxQueueAge time.Duration
}

type notifyStoreCache struct {
	mu     sync.RWMutex
	stores map[string]*notifypg.Store
}

// Outbox is a configured outbox, safe for concurrent use.
type Outbox struct {
	cfg                  Config
	readPool             *pgxpool.Pool
	rawSchema            string
	table                string
	suppressions         string
	inbound              string
	notificationsTable   string
	analyticsEventsTable string
	eventsTable          string
	tracker              *tracker
	replyTo              *replyToSigner
	messageIDDomain      string
	log                  *slog.Logger
	wake                 chan struct{}
	smsMaxLength         int
	smsDomain            string
	defaultLocale        string
	brandLocale          map[string]string
	notifyStores         *notifyStoreCache
	// channels are those with a sender: the only ones Process claims.
	channels []string
}

// New checks cfg. It neither migrates nor connects. An outbox without
// senders erases and expires the records of one that had them.
func New(cfg Config) (*Outbox, error) {
	name, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, err
	}
	if cfg.Pool == nil {
		return nil, errors.New("outbox: a PostgreSQL pool is required")
	}
	if cfg.Scope != "" && !validScope(cfg.Scope) {
		return nil, errors.New("outbox: invalid scope")
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 10
	}
	if cfg.Poll <= 0 {
		cfg.Poll = 5 * time.Second
	}
	if cfg.Retain <= 0 {
		cfg.Retain = 90 * 24 * time.Hour
	}
	if cfg.DeliveryMode == "" {
		cfg.DeliveryMode = DeliveryModeLive
	}
	if cfg.DeliveryMode != DeliveryModeLive && cfg.DeliveryMode != DeliveryModeHold {
		return nil, fmt.Errorf("%w: invalid DeliveryMode %q", ErrInvalid, cfg.DeliveryMode)
	}
	if cfg.TransactionalRateCap != nil {
		vfc, err := ValidateFrequencyCap(*cfg.TransactionalRateCap)
		if err != nil {
			return nil, fmt.Errorf("outbox: TransactionalRateCap: %w", err)
		}
		cfg.TransactionalRateCap = &vfc
	}
	if cfg.MaxQueueAge < 0 {
		return nil, fmt.Errorf("%w: MaxQueueAge must be >= 0", ErrInvalid)
	}
	if cfg.Now == nil {
		cfg.Now = time.Now
	}
	if cfg.SMS != nil && cfg.SMSSender != nil {
		return nil, errors.New("outbox: set SMS or SMSSender, not both")
	}
	if cfg.DiscordDM != nil && cfg.DiscordDMSender != nil {
		return nil, errors.New("outbox: set DiscordDM or DiscordDMSender, not both")
	}
	smsMaxLength := cfg.SMSMaxLength
	if smsMaxLength == 0 {
		smsMaxLength = DefaultSMSMaxLength
	}
	if smsMaxLength < 1 || smsMaxLength > MaxSMSLength {
		return nil, fmt.Errorf("outbox: SMSMaxLength must be 1-%d", MaxSMSLength)
	}
	smsDomain := strings.TrimSpace(cfg.SMSDomain)
	if strings.ContainsAny(smsDomain, " \t\r\n\x00") {
		return nil, fmt.Errorf("outbox: invalid SMSDomain %q", cfg.SMSDomain)
	}
	if cfg.SMSSender != nil {
		adapted, err := NewSMSSender(cfg.SMSSender, WithSMSMaxLength(smsMaxLength), WithSMSDomain(smsDomain))
		if err != nil {
			return nil, err
		}
		cfg.SMS = adapted
	}
	if cfg.DiscordDMSender != nil {
		adapted, err := NewDiscordDMSender(cfg.DiscordDMSender)
		if err != nil {
			return nil, err
		}
		cfg.DiscordDM = adapted
	}
	defaultLocale, err := locale.Parse(cfg.DefaultLocale)
	if err != nil {
		return nil, fmt.Errorf("outbox: DefaultLocale: %w", err)
	}
	if defaultLocale == "" {
		defaultLocale = locale.Default
	}
	brandLocale := make(map[string]string, len(cfg.BrandLocale))
	for brand, raw := range cfg.BrandLocale {
		if strings.TrimSpace(brand) == "" {
			return nil, errors.New("outbox: BrandLocale key must not be empty")
		}
		tag, err := locale.Parse(raw)
		if err != nil || tag == "" {
			return nil, fmt.Errorf("outbox: BrandLocale[%q]: %w", brand, locale.ErrInvalid)
		}
		brandLocale[brand] = tag
	}
	tr, err := newTracker(cfg.TrackingBaseURL, cfg.TrackingSecret, cfg.TrackingPreviousSecrets)
	if err != nil {
		return nil, err
	}
	rt, err := newReplyToSigner(cfg.ReplyToSecret, cfg.ReplyToPreviousSecrets, cfg.ReplyToDomain, cfg.ReplyToLocalPartPrefix, cfg.ReplyToName)
	if err != nil {
		return nil, err
	}
	msgIDDomain, err := validateDomainHost(cfg.MessageIDDomain)
	if err != nil {
		return nil, fmt.Errorf("outbox: MessageIDDomain: %w", err)
	}
	if msgIDDomain == "" && rt != nil {
		msgIDDomain = rt.domain
	}
	var analyticsEventsTable string
	eventsTable := name + ".behavior_events"
	if cfg.JourneySchema != "" {
		jname, err := pgmigrate.Identifier(cfg.JourneySchema)
		if err != nil {
			return nil, fmt.Errorf("outbox: journey schema: %w", err)
		}
		eventsTable = jname + ".behavior_events"
		analyticsEventsTable = eventsTable
	}
	readPool := cfg.ReadPool
	if readPool == nil {
		readPool = cfg.Pool
	}
	o := &Outbox{
		cfg:                  cfg,
		readPool:             readPool,
		rawSchema:            cfg.Schema,
		table:                name + ".outbox",
		suppressions:         name + ".suppressions",
		inbound:              name + ".outbox_inbound_messages",
		notificationsTable:   name + ".notifications",
		analyticsEventsTable: analyticsEventsTable,
		eventsTable:          eventsTable,
		tracker:              tr,
		replyTo:              rt,
		messageIDDomain:      msgIDDomain,
		log:                  cfg.Logger,
		wake:                 make(chan struct{}, 1),
		smsMaxLength:         smsMaxLength,
		smsDomain:            smsDomain,
		defaultLocale:        defaultLocale,
		brandLocale:          brandLocale,
		notifyStores:         &notifyStoreCache{stores: map[string]*notifypg.Store{}},
	}
	if o.log == nil {
		o.log = slog.Default()
	}
	if cfg.Email != nil {
		o.channels = append(o.channels, ChannelEmail)
	}
	if cfg.SMS != nil {
		o.channels = append(o.channels, ChannelSMS)
	}
	if cfg.DiscordDM != nil {
		o.channels = append(o.channels, ChannelDiscordDM)
	}
	return o, nil
}

func validScope(v string) bool {
	return strings.TrimSpace(v) != "" && len(v) <= 512 && !strings.ContainsRune(v, 0)
}

// ForScope returns an outbox bound to scope on the same pool, senders and
// worker wake channel. When scope differs from the receiver's Scope, Notices
// is cleared so another scope's messages are never published into a publisher
// bound to the parent's scope.
func (o *Outbox) ForScope(scope string) (*Outbox, error) {
	if !validScope(scope) {
		return nil, errors.New("outbox: a scope is required")
	}
	if scope == o.cfg.Scope {
		return o, nil
	}
	cp := *o
	cp.cfg.Scope = scope
	cp.cfg.Notices = nil
	return &cp, nil
}

func (o *Outbox) notifyStore(scope string) (*notifypg.Store, error) {
	if o.notifyStores != nil {
		o.notifyStores.mu.RLock()
		if s, ok := o.notifyStores.stores[scope]; ok {
			o.notifyStores.mu.RUnlock()
			return s, nil
		}
		o.notifyStores.mu.RUnlock()
	}
	s, err := notifypg.New(o.cfg.Pool, notifypg.Config{Schema: o.rawSchema, Scope: scope, ReadPool: o.readPool})
	if err != nil {
		return nil, err
	}
	if o.notifyStores != nil {
		o.notifyStores.mu.Lock()
		if existing, ok := o.notifyStores.stores[scope]; ok {
			o.notifyStores.mu.Unlock()
			return existing, nil
		}
		o.notifyStores.stores[scope] = s
		o.notifyStores.mu.Unlock()
	}
	return s, nil
}

// content is what a queued row keeps of its message, and an inbox notice's
// data.
type content struct {
	Title   string             `json:"title"`
	Body    string             `json:"body,omitempty"`
	Fields  []message.Field    `json:"fields,omitempty"`
	Link    *message.Link      `json:"link,omitempty"`
	Locale  string             `json:"locale,omitempty"`
	From    *message.Address   `json:"from,omitempty"`
	ReplyTo *message.Address   `json:"reply_to,omitempty"`
	Brand   string             `json:"brand,omitempty"`
	ToName  string             `json:"to_name,omitempty"`
	Origin  notify.OriginScope `json:"origin,omitzero"`
	// Unsubscribe is a marketing message's one-click unsubscribe.
	Unsubscribe string `json:"unsubscribe,omitempty"`
}

// channel is one of the outbox's channels as a message.Sender.
type channel struct {
	o      *Outbox
	name   string
	sender message.Sender
}

// Email is the outbox's email channel, a message.Sender: it queues each
// message to To.Email through the email sender, and its CheckHealth is that
// sender's alone. Nil without an email sender.
func (o *Outbox) Email() message.Sender { return o.channel(ChannelEmail, o.cfg.Email) }

// SMS is Email for text messages to To.Phone, through the SMS sender.
func (o *Outbox) SMS() message.Sender { return o.channel(ChannelSMS, o.cfg.SMS) }

// DiscordDM is the outbox's opt-in Discord DM channel, a message.Sender: it
// queues each message to the recipient's Discord user snowflake (set via
// WithDiscordUserID) through the Discord DM sender. Nil without a Discord DM sender.
func (o *Outbox) DiscordDM() message.Sender { return o.channel(ChannelDiscordDM, o.cfg.DiscordDM) }

func (o *Outbox) channel(name string, sender message.Sender) message.Sender {
	if sender == nil {
		return nil
	}
	return &channel{o: o, name: name, sender: sender}
}

// Send queues m to this channel's address and returns once that commits;
// Run sends it. A message with an ID is queued once per ID and channel. A
// sensitive message is sent now instead. A message without this channel's
// address is message.ErrNoAddress.
func (c *channel) Send(ctx context.Context, m message.Message) error {
	if c.o.cfg.Scope == "" {
		return errors.New("outbox: a scope is required")
	}
	m, addr, cls, err := c.o.addressedMeta(c.name, m)
	if err != nil {
		return err
	}
	if m.Sensitive {
		return c.sendNow(ctx, m, addr, cls)
	}
	return c.queue(ctx, m, addr, cls)
}

func (o *Outbox) resolveLocale(msgLocale, brand string) string {
	return locale.Resolve(msgLocale, o.brandLocale[brand], o.defaultLocale)
}

// addressedMeta validates m, resolves its locale and classification, enforces
// channel-specific safety bounds (E.164 phone, SMS length, Discord snowflake
// and DM length), and returns the canonical destination address and classification.
func (o *Outbox) addressedMeta(channel string, m message.Message) (message.Message, string, string, error) {
	cls := strings.ToLower(strings.TrimSpace(m.Value(FieldClassification)))
	if cls == "" {
		if strings.TrimSpace(m.Unsubscribe) != "" {
			cls = ClassificationMarketing
		} else {
			cls = ClassificationTransactional
		}
	}
	if !ValidClassification(cls) {
		return m, "", "", fmt.Errorf("%w: invalid classification %q", ErrInvalid, cls)
	}

	to := message.Recipient{UserID: canonicalUserID(m.To.UserID), Name: m.To.Name}
	var addr string
	switch channel {
	case ChannelEmail:
		if err := validateOutboxMessage(m); err != nil {
			return m, "", "", err
		}
		to.Email = strings.TrimSpace(m.To.Email)
		if to.Email == "" {
			return m, "", "", message.ErrNoAddress
		}
		addr = to.Email
	case ChannelSMS:
		if err := validateOutboxMessage(m); err != nil {
			return m, "", "", err
		}
		to.Phone = strings.TrimSpace(m.To.Phone)
		if to.Phone == "" {
			return m, "", "", message.ErrNoAddress
		}
		if !ValidE164(to.Phone) {
			return m, "", "", ErrInvalidPhone
		}
		if err := checkSMSBody(FormatSMS(m, o.smsDomain), o.smsMaxLength); err != nil {
			return m, "", "", err
		}
		addr = to.Phone
	case ChannelDiscordDM:
		discordID := strings.TrimSpace(m.Value(FieldDiscordUserID))
		if discordID == "" {
			return m, "", "", message.ErrNoAddress
		}
		if !ValidDiscordUserID(discordID) {
			return m, "", "", ErrInvalidDiscordUserID
		}
		if err := validateDiscordMessage(m); err != nil {
			return m, "", "", err
		}
		if err := checkDiscordDMContent(FormatDiscordDM(m), DefaultDiscordDMMaxLength); err != nil {
			return m, "", "", err
		}
		addr = discordID
		m = WithDiscordUserID(m, discordID)
	default:
		return m, "", "", fmt.Errorf("outbox: channel %q", channel)
	}
	m.To = to
	m.Locale = o.resolveLocale(m.Locale, m.Brand)
	return m, addr, cls, nil
}

func stripInternalFields(fields []message.Field) []message.Field {
	if len(fields) == 0 {
		return nil
	}
	var out []message.Field
	for _, f := range fields {
		if f.Type == message.FieldData {
			switch f.Key {
			case FieldDiscordUserID, FieldClassification, FieldThreadID, FieldRFCMessageID, FieldInReplyTo, FieldReferences:
				continue
			}
		}
		out = append(out, f)
	}
	return out
}

// CheckHealth is this channel's sender's.
func (c *channel) CheckHealth(ctx context.Context) error { return c.sender.CheckHealth(ctx) }

func (o *Outbox) effectiveDeliveryMode(ctx context.Context, scope string) (DeliveryMode, error) {
	if o.cfg.DeliveryModeOf != nil {
		mode, err := o.cfg.DeliveryModeOf(ctx, scope)
		if err != nil {
			return "", fmt.Errorf("outbox: resolve delivery mode: %w", err)
		}
		if mode != "" {
			if mode != DeliveryModeLive && mode != DeliveryModeHold {
				return "", fmt.Errorf("%w: invalid delivery mode %q", ErrInvalid, mode)
			}
			return mode, nil
		}
	}
	if o.cfg.DeliveryMode == "" {
		return DeliveryModeLive, nil
	}
	return o.cfg.DeliveryMode, nil
}

// ShouldHold evaluates the per-message policy before an inbox opens its transaction.
func (o *Outbox) ShouldHold(ctx context.Context, m DeliveryMessage) bool {
	return o.cfg.HoldMessage != nil && o.cfg.HoldMessage(ctx, m)
}

func (c *channel) queue(ctx context.Context, m message.Message, addr, cls string) error {
	o := c.o
	var held bool
	err := pgx.BeginFunc(ctx, o.cfg.Pool, func(tx pgx.Tx) error {
		id, data, rowHeld, err := o.insert(ctx, tx, c.name, m, addr, cls, notify.OriginScope{}, false)
		held = rowHeld
		if id == "" || err != nil || o.cfg.Notices == nil {
			return err
		}
		user, err := hnotify.CanonicalID(m.To.UserID)
		if err != nil {
			return nil // not an inbox user
		}
		key := m.ID
		if key == "" {
			key = id
		}
		now := o.cfg.Now().UTC()
		return o.cfg.Notices.Publish(ctx, []hnotify.Publication{{RecipientID: user, ID: "message:" + key,
			Sequence: now.UnixMicro(), Kind: m.Category, Data: data, CreatedAt: now}}, tx)
	})
	if err != nil {
		return fmt.Errorf("outbox: queue %s: %w", m.Category, err)
	}
	if !held {
		o.poke()
	}
	return nil
}

// QueueTx queues m on channel (ChannelEmail, ChannelSMS, or ChannelDiscordDM)
// in the caller's transaction, on the outbox's database; Run sends it once that
// commits. A message with an ID is queued once per ID and channel. It never
// publishes m as a notice. A message without the channel's address is
// message.ErrNoAddress; a sensitive one, which is never queued, is refused.
func (o *Outbox) QueueTx(ctx context.Context, tx pgx.Tx, channel string, m message.Message) error {
	return o.QueueNoticeTx(ctx, tx, channel, m, notify.OriginScope{}, false)
}

// QueueNoticeTx queues an inbox-generated send and preserves the producer
// origin for HoldMessage, including when a different worker claims the send.
// Pass the result of ShouldHold evaluated before opening the transaction.
func (o *Outbox) QueueNoticeTx(ctx context.Context, tx pgx.Tx, channel string, m message.Message, origin notify.OriginScope, hold bool) error {
	switch {
	case o.cfg.Scope == "":
		return errors.New("outbox: a scope is required")
	case channel == ChannelEmail && o.cfg.Email == nil,
		channel == ChannelSMS && o.cfg.SMS == nil,
		channel == ChannelDiscordDM && o.cfg.DiscordDM == nil:
		return fmt.Errorf("outbox: no %s sender", channel)
	case !ValidChannel(channel):
		return fmt.Errorf("outbox: channel %q", channel)
	case m.Sensitive:
		return errors.New("outbox: a sensitive message is sent at once, never queued")
	}
	m, addr, cls, err := o.addressedMeta(channel, m)
	if err != nil {
		return err
	}
	_, _, held, err := o.insert(ctx, tx, channel, m, addr, cls, origin, hold)
	if err != nil {
		return fmt.Errorf("outbox: queue %s: %w", m.Category, err)
	}
	if !held {
		o.poke()
	}
	return nil
}

// insert queues or holds an addressed message on channel and returns its row's
// ID, content, and whether it was held; an empty ID means it was already
// persisted under its message ID.
func (o *Outbox) insert(ctx context.Context, tx pgx.Tx, channel string, m message.Message, addr, cls string, origin notify.OriginScope, hold bool) (string, []byte, bool, error) {
	mode, err := o.effectiveDeliveryMode(ctx, o.cfg.Scope)
	if err != nil {
		return "", nil, false, err
	}
	held := mode == DeliveryModeHold || hold
	uid := canonicalUserID(m.To.UserID)
	rowID := newUUIDv7()
	threadID := newUUIDv7()
	var rfcMessageID string
	if channel == ChannelEmail && o.messageIDDomain != "" {
		rfcMessageID = "<" + rowID + "@" + o.messageIDDomain + ">"
	}
	replyTo := m.ReplyTo
	if channel == ChannelEmail && replyTo == nil && o.replyTo != nil && o.replyTo.domain != "" {
		replyAddr, rerr := o.replyTo.mintAddress(o.cfg.Scope, threadID)
		if rerr != nil {
			return "", nil, held, rerr
		}
		replyTo = &message.Address{Name: o.replyTo.name, Email: replyAddr}
	}
	data, err := json.Marshal(content{Title: m.Title, Body: m.Body, Fields: stripInternalFields(m.Fields), Link: m.Link, Locale: m.Locale, From: m.From,
		ReplyTo: replyTo, Brand: m.Brand, ToName: m.To.Name, Origin: origin, Unsubscribe: m.Unsubscribe})
	if err != nil {
		return "", nil, held, err
	}
	var trackingToken, trackedURL *string
	if o.tracker != nil && channel == ChannelEmail {
		tok, err := newRawTrackingToken()
		if err != nil {
			return "", nil, held, err
		}
		trackingToken = &tok
		if m.Link != nil && isSafeRedirectURL(m.Link.URL) {
			u := m.Link.URL
			trackedURL = &u
		}
	}
	now := o.cfg.Now().UTC()
	status := StatusQueued
	var dueAt *time.Time
	if held {
		status = StatusHeld
	} else {
		t := now
		dueAt = &t
	}
	var id string
	err = tx.QueryRow(ctx, `INSERT INTO `+o.table+` (scope,id,message_id,user_id,channel,category,classification,sensitive,address,content,status,attempts,due_at,created_at,updated_at,tracking_token,tracked_url,thread_id,rfc_message_id,author_kind)
VALUES ($1,$2::uuid,$3,$4,$5,$6,$7,false,$8,$9,$10,0,$11,$12,$12,$13,$14,$15::uuid,$16,$17) ON CONFLICT (scope,message_id,channel) DO NOTHING RETURNING id::text`,
		o.cfg.Scope, rowID, text(m.ID), text(uid), channel, m.Category, cls, addr, data, status, dueAt, now, trackingToken, trackedURL, threadID, text(rfcMessageID), AuthorKindSystem).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", data, held, nil
	}
	return id, data, held, err
}

// CancelTx deletes, in the caller's transaction, a user's queued or held
// messages whose ID starts with prefix. One being sent or already sent stays.
func (o *Outbox) CancelTx(ctx context.Context, tx pgx.Tx, userID, prefix string) error {
	if o.cfg.Scope == "" {
		return errors.New("outbox: a scope is required")
	}
	if strings.TrimSpace(userID) == "" || prefix == "" {
		return errors.New("outbox: a user and an ID prefix are required")
	}
	_, err := tx.Exec(ctx, `DELETE FROM `+o.table+` WHERE scope=$1 AND user_id=$2 AND status IN ('queued','held') AND starts_with(message_id,$3)`,
		o.cfg.Scope, canonicalUserID(userID), prefix)
	return err
}

// poke wakes Run; a send queued in a transaction not yet committed waits for
// the next Poll.
func (o *Outbox) poke() {
	select {
	case o.wake <- struct{}{}:
	default:
	}
}

// recordTimeout bounds the record of a sensitive send: the send never waits
// on the database.
const recordTimeout = 2 * time.Second

// sendNow sends a sensitive message and records the outcome without
// address or content. In DeliveryModeHold, sensitive messages are neither
// delivered nor stored with secret content.
func (c *channel) sendNow(ctx context.Context, m message.Message, addr, cls string) error {
	uid := canonicalUserID(m.To.UserID)
	mode, err := c.o.effectiveDeliveryMode(ctx, c.o.cfg.Scope)
	if err != nil {
		return err
	}
	if mode == DeliveryModeHold {
		now := c.o.cfg.Now().UTC()
		rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
		defer cancel()
		_, rerr := c.o.cfg.Pool.Exec(rctx, `INSERT INTO `+c.o.table+` (scope,message_id,user_id,channel,category,classification,sensitive,status,attempts,error,sent_at,created_at,updated_at)
VALUES ($1,$2,$3,$4,$5,$6,true,'discarded',0,$7,NULL,$8,$8) ON CONFLICT (scope,message_id,channel) DO NOTHING`,
			c.o.cfg.Scope, text(m.ID), text(uid), c.name, m.Category, cls, text("delivery_mode_hold: sensitive message not sent"), now)
		if rerr != nil {
			c.o.log.WarnContext(ctx, "outbox: held sensitive refusal went unrecorded", "category", m.Category, "channel", c.name, "error", rerr)
		}
		return ErrDeliveryHeld
	}
	if c.name == ChannelDiscordDM {
		if suppressed, reason, serr := c.o.IsSuppressed(ctx, c.o.cfg.Scope, c.name, cls, true, uid, addr); serr == nil && suppressed {
			now := c.o.cfg.Now().UTC()
			rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
			defer cancel()
			_, _ = c.o.cfg.Pool.Exec(rctx, `INSERT INTO `+c.o.table+` (scope,message_id,user_id,channel,category,classification,sensitive,status,attempts,error,sent_at,created_at,updated_at)
VALUES ($1,$2,$3,$4,$5,$6,true,'suppressed',0,$7,NULL,$8,$8) ON CONFLICT (scope,message_id,channel) DO NOTHING`,
				c.o.cfg.Scope, text(m.ID), text(uid), c.name, m.Category, cls, text(boundedText(reason)), now)
			if reason == ReasonDiscordDMClosed {
				return ErrDiscordDMClosed
			}
			return message.Refuse(reason)
		}
	}
	err = sendViaTransport(ctx, c.sender, m)
	now := c.o.cfg.Now().UTC()
	status, sentAt, reason := StatusSent, &now, ""
	if err != nil {
		if errors.Is(err, ErrDiscordDMClosed) {
			status, sentAt, reason = StatusSuppressed, nil, ReasonDiscordDMClosed
		} else {
			status, sentAt, reason = StatusFailed, nil, outcome(err)
		}
	}
	rctx, cancel := context.WithTimeout(context.WithoutCancel(ctx), recordTimeout)
	defer cancel()
	_, rerr := c.o.cfg.Pool.Exec(rctx, `INSERT INTO `+c.o.table+` (scope,message_id,user_id,channel,category,classification,sensitive,status,attempts,error,sent_at,created_at,updated_at)
VALUES ($1,$2,$3,$4,$5,$6,true,$7,1,$8,$9,$10,$10) ON CONFLICT (scope,message_id,channel) DO NOTHING`,
		c.o.cfg.Scope, text(m.ID), text(uid), c.name, m.Category, cls, status, text(reason), sentAt, now)
	if rerr != nil {
		c.o.log.WarnContext(ctx, "outbox: a sensitive send went unrecorded", "category", m.Category, "channel", c.name, "status", status, "error", rerr)
	}
	if errors.Is(err, ErrDiscordDMClosed) {
		if serr := c.o.Suppress(rctx, c.o.cfg.Scope, ChannelDiscordDM, uid, addr, ReasonDiscordDMClosed, "discord_api_50007"); serr != nil {
			c.o.log.WarnContext(ctx, "outbox: failed to record discord_dm_closed suppression", "category", m.Category, "error", serr)
		}
	}
	return err
}

var (
	emailRedactRE     = regexp.MustCompile(`(?i)\b[a-z0-9._%+\-]+@[a-z0-9.\-]+\.[a-z]{2,}\b`)
	phoneRedactRE     = regexp.MustCompile(`(^|[\s<(\["':=])(\+[1-9](?:[\s.\-]?\d){6,14})\b`)
	snowflakeRedactRE = regexp.MustCompile(`\b[0-9]{17,22}\b`)
)

// sanitizeErrorText strips invalid UTF-8/NUL bytes and redacts email addresses,
// international phone numbers, and Discord snowflakes so recipient PII never
// reaches logs, outbox.error, or FailureSummary.
func sanitizeErrorText(s string) string {
	s = strings.ReplaceAll(strings.ToValidUTF8(s, ""), "\x00", "")
	s = emailRedactRE.ReplaceAllString(s, "[redacted-email]")
	s = phoneRedactRE.ReplaceAllString(s, "${1}[redacted-phone]")
	s = snowflakeRedactRE.ReplaceAllString(s, "[redacted-id]")
	return strings.TrimSpace(s)
}

// isPermanentError reports whether err is a permanent delivery or validation
// failure that should not be retried.
func isPermanentError(err error) bool {
	return message.IsRefused(err) ||
		errors.Is(err, message.ErrNoAddress) ||
		errors.Is(err, ErrInvalidPhone) ||
		errors.Is(err, ErrSMSTooLong) ||
		errors.Is(err, ErrInvalidDiscordUserID) ||
		errors.Is(err, ErrDiscordDMTooLong)
}

// outcome classifies a delivery error into a short, PII-free reason safe for
// persistence in outbox.error, structured logs, and FailureSummary aggregation.
// Raw provider text (which often quotes recipient emails, phone numbers, or
// Discord snowflakes) is never stored.
func outcome(err error) string {
	var r *message.Refused
	if errors.As(err, &r) {
		reason := sanitizeErrorText(r.Reason)
		if reason == "" {
			return "refused"
		}
		return "refused: " + reason
	}
	switch {
	case errors.Is(err, ErrDiscordDMClosed):
		return ReasonDiscordDMClosed
	case errors.Is(err, message.ErrNoAddress):
		return "no address"
	case errors.Is(err, ErrInvalidPhone):
		return "invalid phone"
	case errors.Is(err, ErrSMSTooLong):
		return "sms too long"
	case errors.Is(err, ErrInvalidDiscordUserID):
		return "invalid discord user id"
	case errors.Is(err, ErrDiscordDMTooLong):
		return "discord dm too long"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "canceled"
	default:
		return "failed"
	}
}

// canonicalUserID trims v and, when it parses as a valid UUID, normalizes it
// to canonical lowercase hyphenated form so case differences never miss
// lookups, cancellations, or GDPR erasures. Non-UUID IDs are returned trimmed.
func canonicalUserID(v string) string {
	v = strings.TrimSpace(v)
	if v == "" {
		return ""
	}
	if u, err := uuid.Parse(v); err == nil {
		return u.String()
	}
	return v
}

// boundedText prepares an error string for the error column: valid UTF-8
// without NUL, redacted, within 1024 bytes.
func boundedText(s string) string {
	s = sanitizeErrorText(s)
	if len(s) > 1024 {
		s = s[:1024]
		for !utf8.ValidString(s) {
			s = s[:len(s)-1]
		}
	}
	if s == "" {
		return "failed"
	}
	return s
}

// text is v, or nil for SQL NULL when it is empty.
func text(v string) *string {
	if v = strings.TrimSpace(v); v == "" {
		return nil
	}
	return &v
}
