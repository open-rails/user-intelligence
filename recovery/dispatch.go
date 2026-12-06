package recovery

import (
	"context"
	"encoding/json"
	"fmt"
	"net/url"
	"strings"
	"time"

	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/outbox"
)

// MessageContent is the channel-neutral copy rendered for a recovery job.
type MessageContent struct {
	Title  string
	Body   string
	Fields []message.Field
	Link   *message.Link
	Locale string
	Brand  string
	From   *message.Address
}

// MultiDispatcher delivers recovery jobs across email, inbox, discord, and
// optional dedicated marketing SMS transports.
type MultiDispatcher struct {
	// EmailOutbox queues recovery emails per scope via EmailOutbox.ForScope(scope)
	// with deterministic message.ID = "recovery:" + job.ID and RFC 8058 unsubscribe.
	EmailOutbox *outbox.Outbox

	// MarketingSMSOutbox is a dedicated non-AuthKit outbox for marketing recovery
	// SMS only. Keep this isolated from AuthKit 2FA / transactional SMS senders.
	// SMS delivery is only permitted when Policy.SMSEnabled is true and the user
	// holds an opted-in sms consent with a non-empty DisclosureVersion.
	MarketingSMSOutbox *outbox.Outbox

	// Contacts resolves recipient Email, Phone, and Name for email/sms channels.
	Contacts message.Contacts
	// ContactScope maps a recovery job's scope to a message.Scope for Contacts.
	// Nil defaults to message.Scope{Tenant: scope}.
	ContactScope func(scope string) message.Scope

	// UnsubscribeURL builds the RFC 8058 HTTPS one-click unsubscribe URL for
	// recovery marketing emails. Required when sending over ChannelEmail.
	UnsubscribeURL func(scope, userID string) string

	// InboxPublisher returns the notify.Publisher for scope when delivering over
	// ChannelInbox.
	InboxPublisher func(scope string) (hnotify.Publisher, error)

	// Discord delivers optional Discord DM recovery messages.
	Discord DiscordSender

	// Compose renders channel-neutral content for a recovery job. Nil uses
	// DefaultCompose.
	Compose func(job Job) (MessageContent, error)

	// Now overrides the clock for inbox publication timestamps; nil uses time.Now.
	Now func() time.Time
}

var _ Dispatcher = (*MultiDispatcher)(nil)

// Dispatch sends job over job.Channel.
func (d *MultiDispatcher) Dispatch(ctx context.Context, job Job) error {
	compose := d.Compose
	if compose == nil {
		compose = DefaultCompose
	}
	content, err := compose(job)
	if err != nil {
		return err
	}
	switch job.Channel {
	case ChannelEmail:
		return d.dispatchEmail(ctx, job, content)
	case ChannelSMS:
		return d.dispatchSMS(ctx, job, content)
	case ChannelInbox:
		return d.dispatchInbox(ctx, job, content)
	case ChannelDiscord:
		return d.dispatchDiscord(ctx, job, content)
	default:
		return fmt.Errorf("%w: unsupported channel %q", ErrInvalid, job.Channel)
	}
}

func (d *MultiDispatcher) contactScope(scope string) message.Scope {
	if d.ContactScope != nil {
		return d.ContactScope(scope)
	}
	return message.Scope{Tenant: scope}
}

func (d *MultiDispatcher) lookupContact(ctx context.Context, scope, userID string) (message.Recipient, error) {
	if d.Contacts == nil {
		return message.Recipient{}, fmt.Errorf("%w: contacts directory not configured", ErrNoChannelDispatcher)
	}
	book, err := d.Contacts.Recipients(ctx, d.contactScope(scope), []string{userID})
	if err != nil {
		return message.Recipient{}, err
	}
	rec, ok := book[userID]
	if !ok {
		return message.Recipient{}, message.ErrNoAddress
	}
	return rec, nil
}

func (d *MultiDispatcher) dispatchEmail(ctx context.Context, job Job, c MessageContent) error {
	if d.EmailOutbox == nil || d.EmailOutbox.Email() == nil {
		return fmt.Errorf("%w: email outbox sender", ErrNoChannelDispatcher)
	}
	if d.UnsubscribeURL == nil {
		return fmt.Errorf("%w: recovery email requires RFC 8058 unsubscribe URL", ErrInvalid)
	}
	unsub := strings.TrimSpace(d.UnsubscribeURL(job.Scope, job.UserID))
	if !isHTTPSURL(unsub) {
		return fmt.Errorf("%w: recovery email unsubscribe URL must be https", ErrInvalid)
	}
	rec, err := d.lookupContact(ctx, job.Scope, job.UserID)
	if err != nil {
		return err
	}
	if strings.TrimSpace(rec.Email) == "" {
		return message.ErrNoAddress
	}
	scoped, err := d.EmailOutbox.ForScope(job.Scope)
	if err != nil {
		return err
	}
	msg := message.Message{
		ID: MessageIDPrefix + job.ID,
		To: message.Recipient{
			UserID: job.UserID,
			Email:  strings.TrimSpace(rec.Email),
			Name:   rec.Name,
		},
		Category:    "recovery." + string(job.RuleKind),
		Title:       c.Title,
		Body:        c.Body,
		Fields:      c.Fields,
		Link:        c.Link,
		Locale:      c.Locale,
		Brand:       c.Brand,
		From:        c.From,
		Unsubscribe: unsub,
	}
	return scoped.Email().Send(ctx, msg)
}

func (d *MultiDispatcher) dispatchSMS(ctx context.Context, job Job, c MessageContent) error {
	if d.MarketingSMSOutbox == nil || d.MarketingSMSOutbox.SMS() == nil {
		return fmt.Errorf("%w: dedicated marketing SMS outbox sender", ErrNoChannelDispatcher)
	}
	if strings.TrimSpace(job.SMSDisclosureVersion) == "" {
		return fmt.Errorf("%w: %w", ErrInvalid, ErrSMSDisclosureRequired)
	}
	rec, err := d.lookupContact(ctx, job.Scope, job.UserID)
	if err != nil {
		return err
	}
	if strings.TrimSpace(rec.Phone) == "" {
		return message.ErrNoAddress
	}
	scoped, err := d.MarketingSMSOutbox.ForScope(job.Scope)
	if err != nil {
		return err
	}
	msg := message.Message{
		ID: MessageIDPrefix + job.ID,
		To: message.Recipient{
			UserID: job.UserID,
			Phone:  strings.TrimSpace(rec.Phone),
			Name:   rec.Name,
		},
		Category: "recovery." + string(job.RuleKind),
		Title:    c.Title,
		Body:     c.Body,
		Fields:   c.Fields,
		Link:     c.Link,
		Locale:   c.Locale,
		Brand:    c.Brand,
	}
	return scoped.SMS().Send(ctx, msg)
}

func (d *MultiDispatcher) dispatchInbox(ctx context.Context, job Job, c MessageContent) error {
	if d.InboxPublisher == nil {
		return fmt.Errorf("%w: inbox publisher", ErrNoChannelDispatcher)
	}
	pub, err := d.InboxPublisher(job.Scope)
	if err != nil {
		return err
	}
	if pub == nil {
		return fmt.Errorf("%w: inbox publisher", ErrNoChannelDispatcher)
	}
	now := time.Now().UTC()
	if d.Now != nil {
		now = d.Now().UTC()
	}
	dataMap := map[string]any{
		"title":     c.Title,
		"body":      c.Body,
		"rule_kind": string(job.RuleKind),
	}
	if c.Link != nil {
		dataMap["link"] = c.Link
	}
	if c.Locale != "" {
		dataMap["locale"] = c.Locale
	}
	if c.Brand != "" {
		dataMap["brand"] = c.Brand
	}
	if job.CheckoutSessionID != "" {
		dataMap["checkout_session_id"] = job.CheckoutSessionID
	}
	raw, err := json.Marshal(dataMap)
	if err != nil {
		return err
	}
	seq := now.UnixMicro()
	if seq <= 0 {
		seq = 1
	}
	return pub.Publish(ctx, []hnotify.Publication{{
		RecipientID:     job.UserID,
		ID:              MessageIDPrefix + job.ID,
		Sequence:        seq,
		Kind:            "recovery." + string(job.RuleKind),
		Data:            raw,
		CreatedAt:       now,
		ActionRequested: true,
	}})
}

func (d *MultiDispatcher) dispatchDiscord(ctx context.Context, job Job, c MessageContent) error {
	if d.Discord == nil {
		return fmt.Errorf("%w: discord sender", ErrNoChannelDispatcher)
	}
	msg := DiscordMessage{
		Scope:    job.Scope,
		UserID:   job.UserID,
		JobID:    job.ID,
		RuleKind: job.RuleKind,
		Title:    c.Title,
		Body:     c.Body,
	}
	if c.Link != nil {
		msg.LinkLabel = c.Link.Label
		msg.LinkURL = c.Link.URL
	}
	return d.Discord.SendDM(ctx, msg)
}

// DefaultCompose builds default recovery copy from job.RuleKind and job.Payload.
func DefaultCompose(job Job) (MessageContent, error) {
	c := MessageContent{
		Locale: payloadString(job.Payload, "locale"),
		Brand:  payloadString(job.Payload, "brand"),
	}
	switch job.RuleKind {
	case RuleFailedFirstPayment:
		c.Title = "Complete your payment"
		c.Body = "Your recent payment could not be completed. You can retry with another payment method whenever you are ready."
	case RuleBrowseAbandonment:
		c.Title = "Still thinking it over?"
		c.Body = "Pick up right where you left off when you are ready."
	default:
		c.Title = "Complete your checkout"
		c.Body = "You left a checkout in progress. You can resume it any time."
	}
	if title := payloadString(job.Payload, "title"); title != "" {
		c.Title = title
	}
	if body := payloadString(job.Payload, "body"); body != "" {
		c.Body = body
	}
	if linkURL := payloadString(job.Payload, "resume_url", "checkout_url", "url"); linkURL != "" {
		label := payloadString(job.Payload, "link_label")
		if label == "" {
			label = "Resume checkout"
		}
		c.Link = &message.Link{Label: label, URL: linkURL}
	}
	return c, nil
}

func payloadString(payload map[string]any, keys ...string) string {
	for _, k := range keys {
		if v, ok := payload[k]; ok {
			if s, ok := v.(string); ok {
				s = strings.TrimSpace(s)
				if s != "" {
					return s
				}
			}
		}
	}
	return ""
}

func isHTTPSURL(raw string) bool {
	if raw == "" {
		return false
	}
	u, err := url.Parse(raw)
	return err == nil && u.Scheme == "https" && u.Host != ""
}
