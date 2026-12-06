package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
)

func validCategory(c string) bool {
	probe := message.Message{Category: c, Title: "x", To: message.Recipient{Email: "probe@example.invalid"}}
	return probe.Validate() == nil
}

func checkRuleKey(kind string) error {
	if kind == "*" {
		return nil
	}
	if prefix, ok := strings.CutSuffix(kind, ".*"); ok {
		if len(kind) <= 128 && validCategory(prefix) {
			return nil
		}
		return fmt.Errorf("kind %q: lowercase dotted words, prefix wildcard (\"prefix.*\"), or \"*\"", kind)
	}
	if !validCategory(kind) {
		return fmt.Errorf("kind %q: lowercase dotted words, prefix wildcard (\"prefix.*\"), or \"*\"", kind)
	}
	return nil
}

func checkAddress(a message.Address) error {
	if strings.ContainsAny(a.Name+a.Email, "\r\n") {
		return errors.New("from must be one line")
	}
	parsed, err := mail.ParseAddress(a.Email)
	if err != nil || parsed.Name != "" || parsed.Address != a.Email {
		return fmt.Errorf("from %q must be one email address", a.Email)
	}
	return nil
}

func checkBrandFrom(brand string, a message.Address) error {
	if strings.TrimSpace(brand) == "" {
		return errors.New("brand_from key must not be empty")
	}
	if err := checkAddress(a); err != nil {
		return fmt.Errorf("brand %q: %w", brand, err)
	}
	return nil
}

func checkContactsScope(s message.Scope) error {
	for name, v := range map[string]string{"tenant": s.Tenant, "issuer": s.Issuer} {
		if len(v) > 512 || strings.ContainsRune(v, 0) {
			return fmt.Errorf("contacts %s is invalid", name)
		}
	}
	return nil
}

// checkRules refuses rules the configuration cannot send.
func (in *Inbox) checkRules(rules map[string]Rule) error {
	if len(rules) == 0 {
		return nil
	}
	if in.cfg.Outbox == nil || in.cfg.Contacts == nil {
		return errors.New("rules need an Outbox and Contacts")
	}
	for kind, r := range rules {
		if err := checkRuleKey(kind); err != nil {
			return err
		}
		switch {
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

// matchRule returns the rule for kind: an exact match first, then the longest
// "<prefix>.*" match, then "*" if declared.
func matchRule(rules map[string]Rule, kind string) (Rule, bool) {
	if len(rules) == 0 {
		return Rule{}, false
	}
	if r, ok := rules[kind]; ok {
		return r, true
	}
	for i := strings.LastIndexByte(kind, '.'); i > 0; i = strings.LastIndexByte(kind[:i], '.') {
		if r, ok := rules[kind[:i]+".*"]; ok {
			return r, true
		}
	}
	r, ok := rules["*"]
	return r, ok
}

func (in *Inbox) contactScope(origin notify.OriginScope) message.Scope {
	s := in.contactScopes[origin]
	if s.Tenant == "" {
		s.Tenant = origin.Scope
	}
	return s
}

func (in *Inbox) emailFrom(origin notify.OriginScope, brand string) *message.Address {
	if brand != "" {
		if a, ok := in.brandFrom[brand]; ok {
			return &a
		}
	}
	if a := in.producerFrom[origin]; a != nil {
		cp := *a
		return &cp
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

type contactsKey struct{}

type contactLookupKey struct {
	scope  message.Scope
	userID string
}

// prepare is the store's Prepare hook: it resolves Contacts.Recipients before
// the applying transaction opens (and before row locks are taken), grouping by
// each producer's message.Scope{Tenant, Issuer}.
func (in *Inbox) prepare() func(context.Context, []notify.Mutation) (context.Context, error) {
	return func(ctx context.Context, batch []notify.Mutation) (context.Context, error) {
		users := map[message.Scope][]string{}
		seen := map[contactLookupKey]bool{}
		for _, m := range batch {
			if m.Withdrawn {
				continue
			}
			origin := notify.OriginScope{System: m.Origin.System, Scope: m.Origin.Scope}
			if _, ok := matchRule(in.rules[origin], m.Kind); !ok {
				continue
			}
			_, live, err := compose(notify.Item{Input: m.Input, ProducerSequence: m.Sequence})
			if err != nil || !live {
				continue
			}
			cs := in.contactScope(origin)
			if key := (contactLookupKey{scope: cs, userID: m.Recipient.ID}); !seen[key] {
				seen[key] = true
				users[cs] = append(users[cs], m.Recipient.ID)
			}
		}
		if len(users) == 0 {
			return ctx, nil
		}
		books := make(map[message.Scope]map[string]message.Recipient, len(users))
		for cs, ids := range users {
			book, err := in.cfg.Contacts.Recipients(ctx, cs, ids)
			if err != nil {
				return ctx, fmt.Errorf("inbox: contacts: %w", err)
			}
			books[cs] = book
		}
		return context.WithValue(ctx, contactsKey{}, books), nil
	}
}

// send is the store's Changed hook for scope: in the applying transaction it
// queues each shown notice a rule names (using contacts resolved outside the
// transaction by prepare), but one its producer marks livemode false, and
// cancels the queued sends of each withdrawn one. Sends are queued in scope.
func (in *Inbox) send(scope string) func(context.Context, pgx.Tx, []postgres.Change) error {
	return func(ctx context.Context, tx pgx.Tx, changes []postgres.Change) error {
		scopedOutbox, err := in.cfg.Outbox.ForScope(scope)
		if err != nil {
			return err
		}
		type pending struct {
			m            message.Message
			rule         Rule
			origin       notify.OriginScope
			contactScope message.Scope
		}
		var sends []pending
		for _, c := range changes {
			n := c.Item
			if c.Withdrawn {
				if err := scopedOutbox.CancelTx(ctx, tx, n.Recipient.ID, noticePrefix(n.ID)); err != nil {
					return err
				}
				continue
			}
			origin := notify.OriginScope{System: n.Origin.System, Scope: n.Origin.Scope}
			rule, ok := matchRule(in.rules[origin], n.Kind)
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
			sends = append(sends, pending{m: m, rule: rule, origin: origin, contactScope: in.contactScope(origin)})
		}
		if len(sends) == 0 {
			return nil
		}
		books, ok := ctx.Value(contactsKey{}).(map[message.Scope]map[string]message.Recipient)
		if !ok {
			return errors.New("inbox: contacts were not prepared outside the transaction")
		}
		for _, p := range sends {
			to := books[p.contactScope][p.m.To.UserID]
			if p.rule.Email && to.Email != "" {
				m := p.m
				m.To.Email = to.Email
				m.To.Name = to.Name
				m.From = in.emailFrom(p.origin, m.Brand)
				if in.cfg.Greeting != nil {
					if name := strings.TrimSpace(to.Name); name != "" {
						if g := strings.TrimSpace(in.cfg.Greeting(name, m.Locale)); g != "" {
							if m.Body != "" {
								m.Body = g + "\n\n" + m.Body
							} else {
								m.Body = g
							}
						}
					}
				}
				if p.rule.Marketing {
					m.Unsubscribe = in.unsubscribe.link(scope, m.To.UserID)
				}
				if err := scopedOutbox.QueueTx(ctx, tx, outbox.ChannelEmail, m); err != nil {
					return err
				}
			}
			if p.rule.SMS && to.Phone != "" {
				m := p.m
				m.To.Phone = to.Phone
				m.To.Name = to.Name
				if err := scopedOutbox.QueueTx(ctx, tx, outbox.ChannelSMS, m); err != nil {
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
