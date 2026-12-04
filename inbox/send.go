package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
)

// checkRules refuses rules the configuration cannot send.
func (in *Inbox) checkRules(rules map[string]Rule) error {
	if len(rules) == 0 {
		return nil
	}
	if in.cfg.Outbox == nil || in.cfg.Contacts == nil {
		return errors.New("rules need an Outbox and Contacts")
	}
	for kind, r := range rules {
		probe := message.Message{Category: kind, Title: kind, To: message.Recipient{Email: "probe@example.invalid"}}
		switch {
		case probe.Validate() != nil:
			return fmt.Errorf("kind %q: lowercase dotted words", kind)
		case !r.Email && !r.SMS:
			return fmt.Errorf("kind %q: a rule sends by email, SMS or both", kind)
		case r.Email && in.cfg.Outbox.Email() == nil:
			return fmt.Errorf("kind %q: the outbox has no email sender", kind)
		case r.SMS && in.cfg.Outbox.SMS() == nil:
			return fmt.Errorf("kind %q: the outbox has no SMS sender", kind)
		case r.Marketing && r.Email && in.unsubscribe == nil:
			return fmt.Errorf("kind %q: marketing email needs Config.Unsubscribe", kind)
		}
	}
	return nil
}

// content is what a sent notice's data holds, besides anything its producer
// adds for the inbox. Livemode false marks a notice of test data (as
// OpenRails marks a fact on a test PSP): shown, never sent.
type content struct {
	Title    string          `json:"title"`
	Body     string          `json:"body"`
	Fields   []message.Field `json:"fields"`
	Link     *message.Link   `json:"link"`
	Locale   string          `json:"locale"`
	Brand    string          `json:"brand"`
	Livemode *bool           `json:"livemode"`
}

// noticePrefix starts the outbox message IDs of a notice's sends.
func noticePrefix(itemID string) string { return "notice:" + itemID + ":" }

// send is the store's Changed hook for scope: in the applying transaction it
// queues each shown notice a rule names, but one its producer marks livemode
// false, and cancels the queued sends of each withdrawn one. It asks Contacts
// where each recipient is reached with the notice's origin scope as the
// tenant (message.Scope), so a host serving several producers' tenants reads
// each from its own directory.
func (in *Inbox) send(scope string) func(context.Context, pgx.Tx, []postgres.Change) error {
	return func(ctx context.Context, tx pgx.Tx, changes []postgres.Change) error {
		type pending struct {
			m      message.Message
			rule   Rule
			tenant string
		}
		var sends []pending
		users := map[string][]string{}
		seen := map[[2]string]bool{}
		for _, c := range changes {
			n := c.Item
			if c.Withdrawn {
				if err := in.cfg.Outbox.CancelTx(ctx, tx, n.Recipient.ID, noticePrefix(n.ID)); err != nil {
					return err
				}
				continue
			}
			rule, ok := in.rules[notify.OriginScope{System: n.Origin.System, Scope: n.Origin.Scope}][n.Kind]
			if !ok {
				continue
			}
			m, live, err := compose(n)
			if err != nil {
				return err
			}
			if !live || rule.Marketing && !c.Marketing {
				continue
			}
			tenant := n.Origin.Scope
			sends = append(sends, pending{m, rule, tenant})
			if key := [2]string{tenant, n.Recipient.ID}; !seen[key] {
				seen[key] = true
				users[tenant] = append(users[tenant], n.Recipient.ID)
			}
		}
		if len(sends) == 0 {
			return nil
		}
		books := make(map[string]map[string]message.Recipient, len(users))
		for tenant, ids := range users {
			book, err := in.cfg.Contacts.Recipients(ctx, message.Scope{Tenant: tenant}, ids)
			if err != nil {
				return fmt.Errorf("inbox: contacts: %w", err)
			}
			books[tenant] = book
		}
		for _, p := range sends {
			to := books[p.tenant][p.m.To.UserID]
			if p.rule.Email && to.Email != "" {
				m := p.m
				m.To.Email = to.Email
				if p.rule.Marketing {
					m.Unsubscribe = in.unsubscribe.link(scope, m.To.UserID)
				}
				if err := in.cfg.Outbox.QueueTx(ctx, tx, outbox.ChannelEmail, m); err != nil {
					return err
				}
			}
			if p.rule.SMS && to.Phone != "" {
				m := p.m
				m.To.Phone = to.Phone
				if err := in.cfg.Outbox.QueueTx(ctx, tx, outbox.ChannelSMS, m); err != nil {
					return err
				}
			}
		}
		return nil
	}
}

// compose is the message a shown notice is sent as: its kind the category,
// its data's title, body, fields, link, locale and brand the words; live
// unless its data says livemode false. Content no sender can send is the
// batch's own fault (hnotify.ErrInvalid).
func compose(n notify.Item) (_ message.Message, live bool, _ error) {
	var c content
	if err := json.Unmarshal(n.Data, &c); err != nil {
		return message.Message{}, false, fmt.Errorf("%w: a %s notice is sent: data must hold its title, body, fields and link: %v", hnotify.ErrInvalid, n.Kind, err)
	}
	m := message.Message{ID: noticePrefix(n.ID) + strconv.FormatInt(n.ProducerSequence, 10), To: message.Recipient{UserID: n.Recipient.ID},
		Category: n.Kind, Title: c.Title, Body: c.Body, Fields: c.Fields, Link: c.Link, Locale: c.Locale, Brand: c.Brand}
	probe := m
	probe.To.Email = "probe@example.invalid"
	if err := probe.Validate(); err != nil {
		return m, false, fmt.Errorf("%w: a %s notice is sent: %v", hnotify.ErrInvalid, n.Kind, err)
	}
	return m, c.Livemode == nil || *c.Livemode, nil
}
