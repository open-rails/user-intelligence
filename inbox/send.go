package inbox

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/mail"
	"net/url"
	"slices"
	"strconv"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/internal/locale"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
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

func checkBrandLocale(brand, raw string) error {
	if strings.TrimSpace(brand) == "" {
		return errors.New("brand_locale key must not be empty")
	}
	tag, err := locale.Parse(raw)
	if err != nil || tag == "" {
		return fmt.Errorf("brand %q locale: %w", brand, locale.ErrInvalid)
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
	if in.cfg.Outbox == nil {
		return errors.New("rules need an Outbox and Contacts or RecipientContacts")
	}
	needsContacts := false
	for kind, r := range rules {
		if err := checkRuleKey(kind); err != nil {
			return err
		}
		if r.LinkBaseURL != "" {
			u, err := url.Parse(r.LinkBaseURL)
			if err != nil || u.Host == "" || (u.Scheme != "https" && u.Scheme != "http") || u.User != nil || u.ForceQuery || u.RawQuery != "" || u.Fragment != "" {
				return fmt.Errorf("kind %q: link base must be an absolute HTTP(S) URL without credentials, query or fragment", kind)
			}
		}
		if r.Email || r.SMS {
			needsContacts = true
		}
		switch {
		case !r.Email && !r.SMS && !r.DiscordDM:
			return fmt.Errorf("kind %q: a rule sends by email, SMS, Discord DM or a combination", kind)
		case r.Email && in.cfg.Outbox.Email() == nil:
			return fmt.Errorf("kind %q: the outbox has no email sender", kind)
		case r.SMS && in.cfg.Outbox.SMS() == nil:
			return fmt.Errorf("kind %q: the outbox has no SMS sender", kind)
		case r.DiscordDM && in.cfg.Outbox.DiscordDM() == nil:
			return fmt.Errorf("kind %q: the outbox has no Discord DM sender", kind)
		case r.Marketing && r.Email && in.unsubscribe == nil:
			return fmt.Errorf("kind %q: marketing email needs Config.Unsubscribe", kind)
		}
	}
	if needsContacts && in.cfg.Contacts == nil && in.cfg.RecipientContacts == nil {
		return errors.New("rules need an Outbox and Contacts or RecipientContacts")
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

func matchingDeliveryRule(rules map[string]Rule, kind, severity string) (Rule, bool) {
	rule, ok := matchRule(rules, kind)
	return rule, ok && (rule.Severity == "" || rule.Severity == severity)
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

func (in *Inbox) fallbackLocale(origin notify.OriginScope, brand string) string {
	return locale.Resolve(in.brandLocale[brand], in.producerLocale[origin], in.defaultLocale)
}

func (in *Inbox) resolveLocale(recipientLang, noticeLocale, fallback string) string {
	return locale.Resolve(recipientLang, noticeLocale, fallback)
}

func (in *Inbox) render(ctx context.Context, channel, resolvedLocale, fallbackLocale string, to Recipient, base message.Message) (message.Message, error) {
	if in.cfg.Renderer == nil {
		base.Locale = resolvedLocale
		return base, nil
	}
	var tries []string
	addTry := func(loc string) {
		if loc == "" {
			return
		}
		for _, existing := range tries {
			if existing == loc {
				return
			}
		}
		tries = append(tries, loc)
	}
	addTry(resolvedLocale)
	addTry(fallbackLocale)
	addTry(locale.Default)

	for _, tryLoc := range tries {
		candidate := base
		candidate.Locale = tryLoc
		rendered, ok, err := in.cfg.Renderer.Render(ctx, RenderRequest{
			Channel:        channel,
			Locale:         tryLoc,
			FallbackLocale: fallbackLocale,
			Recipient:      to,
			Message:        candidate,
		})
		if err != nil {
			return message.Message{}, err
		}
		if ok {
			rendered.ID = base.ID
			rendered.Category = base.Category
			rendered.To = base.To
			rendered.Sensitive = base.Sensitive
			rendered.Unsubscribe = base.Unsubscribe
			if tag, err := locale.Parse(rendered.Locale); err == nil && tag != "" {
				rendered.Locale = tag
			} else {
				rendered.Locale = tryLoc
			}
			return rendered, nil
		}
	}
	base.Locale = locale.Resolve(base.Locale, fallbackLocale)
	return base, nil
}

// content is what a sent notice's data holds, besides anything its producer
// adds for the inbox. Livemode false marks a notice of test data (as
// OpenRails marks a fact on a test PSP): shown, never sent. SMS, when set,
// supplies a concise plain-text override for SMS delivery.
type content struct {
	Title         string          `json:"title"`
	Body          string          `json:"body"`
	SMS           string          `json:"sms"`
	Fields        []message.Field `json:"fields"`
	Link          json.RawMessage `json:"link"`
	Locale        string          `json:"locale"`
	Brand         string          `json:"brand"`
	Livemode      *bool           `json:"livemode"`
	EmailEligible *bool           `json:"email_eligible"`
}

// noticePrefix starts the outbox message IDs of a notice's sends.
func noticePrefix(itemID string) string { return "notice:" + itemID + ":" }

type deliveryPreparationKey struct{}

type preparedDelivery struct {
	contacts   map[message.Scope]map[string]Recipient
	heldEmails map[noticeKey]bool
}

type noticeKey struct {
	origin    notify.Origin
	recipient notify.Recipient
	sequence  int64
}

type contactLookupKey struct {
	scope  message.Scope
	userID string
}

// prepare resolves contacts and email holds before opening the applying transaction.
func (in *Inbox) prepare(scope string) func(context.Context, []notify.Mutation) (context.Context, error) {
	return func(ctx context.Context, batch []notify.Mutation) (context.Context, error) {
		users := map[message.Scope][]string{}
		seen := map[contactLookupKey]bool{}
		ready := preparedDelivery{heldEmails: map[noticeKey]bool{}}
		for _, m := range batch {
			if m.Withdrawn {
				continue
			}
			origin := notify.OriginScope{System: m.Origin.System, Scope: m.Origin.Scope}
			rule, ok := matchingDeliveryRule(in.rules[origin], m.Kind, m.Severity)
			if !ok {
				continue
			}
			_, _, live, err := compose(notify.Item{Input: m.Input, ProducerSequence: m.Sequence}, &rule)
			if err != nil || !live {
				continue
			}
			if rule.Email && in.cfg.Outbox.ShouldHold(ctx, outbox.DeliveryMessage{
				Scope: scope, Channel: outbox.ChannelEmail, Category: m.Kind, UserID: m.Recipient.ID, Origin: origin,
			}) {
				ready.heldEmails[noticeKey{m.Origin, m.Recipient, m.Sequence}] = true
			}
			cs := in.contactScope(origin)
			if key := (contactLookupKey{scope: cs, userID: m.Recipient.ID}); !seen[key] {
				seen[key] = true
				users[cs] = append(users[cs], m.Recipient.ID)
			}
		}
		if len(users) == 0 || (in.cfg.Contacts == nil && in.cfg.RecipientContacts == nil) {
			return context.WithValue(ctx, deliveryPreparationKey{}, ready), nil
		}
		books, err := in.lookupRecipients(ctx, users)
		if err != nil {
			return ctx, fmt.Errorf("inbox: contacts: %w", err)
		}
		ready.contacts = books
		return context.WithValue(ctx, deliveryPreparationKey{}, ready), nil
	}
}

func (in *Inbox) lookupRecipients(ctx context.Context, users map[message.Scope][]string) (map[message.Scope]map[string]Recipient, error) {
	rc := in.cfg.RecipientContacts
	if rc == nil && in.cfg.Contacts != nil {
		if ext, ok := in.cfg.Contacts.(RecipientContacts); ok {
			rc = ext
		}
	}
	books := make(map[message.Scope]map[string]Recipient, len(users))
	for cs, ids := range users {
		if rc != nil {
			book, err := rc.RecipientProfiles(ctx, cs, ids)
			if err != nil {
				return nil, err
			}
			books[cs] = book
			continue
		}
		raw, err := in.cfg.Contacts.Recipients(ctx, cs, ids)
		if err != nil {
			return nil, err
		}
		book := make(map[string]Recipient, len(raw))
		for id, r := range raw {
			phone := strings.TrimSpace(r.Phone)
			book[id] = Recipient{
				UserID:        r.UserID,
				Name:          r.Name,
				Email:         r.Email,
				Phone:         phone,
				PhoneVerified: phone != "",
			}
		}
		books[cs] = book
	}
	return books, nil
}

// send is the store's Changed hook for scope: in the applying transaction it
// queues eligible sends for shown notices using the contacts prepared outside
// the transaction. It cancels queued and held sends for withdrawn notices.
func (in *Inbox) send(scope string) func(context.Context, pgx.Tx, []postgres.Change) error {
	return func(ctx context.Context, tx pgx.Tx, changes []postgres.Change) error {
		scopedOutbox, err := in.cfg.Outbox.ForScope(scope)
		if err != nil {
			return err
		}
		type pending struct {
			itemID        string
			m             message.Message
			smsBody       string
			rule          Rule
			origin        notify.OriginScope
			contactScope  message.Scope
			marketing     bool
			discordUserID string
			key           noticeKey
		}
		var sends []pending
		for _, c := range changes {
			n := c.Item
			if c.Withdrawn {
				sends = slices.DeleteFunc(sends, func(p pending) bool { return p.itemID == n.ID })
				if err := scopedOutbox.CancelTx(ctx, tx, n.Recipient.ID, noticePrefix(n.ID)); err != nil {
					return err
				}
				continue
			}
			origin := notify.OriginScope{System: n.Origin.System, Scope: n.Origin.Scope}
			rule, ok := matchingDeliveryRule(in.rules[origin], n.Kind, n.Severity)
			if !ok {
				continue
			}
			m, smsBody, live, err := compose(n, &rule)
			if err != nil {
				return err
			}
			if !live {
				continue
			}
			if rule.Marketing && in.cfg.Profiles == nil && !c.Marketing {
				continue
			}
			sends = append(sends, pending{
				itemID:        n.ID,
				m:             m,
				smsBody:       smsBody,
				rule:          rule,
				origin:        origin,
				contactScope:  in.contactScope(origin),
				marketing:     c.Marketing,
				discordUserID: c.DiscordUserID,
				key:           noticeKey{n.Origin, n.Recipient, n.ProducerSequence},
			})
		}
		if len(sends) == 0 {
			return nil
		}
		ready, ok := ctx.Value(deliveryPreparationKey{}).(preparedDelivery)
		if !ok && (in.cfg.Contacts != nil || in.cfg.RecipientContacts != nil) {
			return errors.New("inbox: contacts were not prepared outside the transaction")
		}
		for _, p := range sends {
			to := ready.contacts[p.contactScope][p.m.To.UserID]
			fallbackLoc := in.fallbackLocale(p.origin, p.m.Brand)
			resolvedLoc := in.resolveLocale(to.Language, p.m.Locale, fallbackLoc)
			classification := outbox.ClassificationTransactional
			emailAllowed, smsAllowed, discordAllowed := true, true, true
			if p.rule.Marketing {
				classification = outbox.ClassificationMarketing
				emailAllowed, smsAllowed, discordAllowed = p.marketing, p.marketing, p.marketing
				if in.cfg.Profiles != nil {
					prof, perr := in.cfg.Profiles.GetTx(ctx, tx, scope, p.m.To.UserID)
					if perr != nil && !errors.Is(perr, profiles.ErrNotFound) {
						return perr
					}
					if perr == nil {
						if prof.ErasedAt != nil {
							emailAllowed, smsAllowed, discordAllowed = false, false, false
						} else {
							emailAllowed = prof.Consent.EmailMarketing || (prof.Consent.ConsentedAt == nil && prof.Consent.ConsentSource == "" && p.marketing)
							smsAllowed = prof.Consent.SMSMarketing
							discordAllowed = prof.Consent.DiscordDM
						}
					}
				}
			}
			if p.rule.Email && emailAllowed && strings.TrimSpace(to.Email) != "" {
				m := p.m
				m.To.Email = strings.TrimSpace(to.Email)
				m.To.Name = to.Name
				m.From = in.emailFrom(p.origin, m.Brand)
				m, err = in.render(ctx, outbox.ChannelEmail, resolvedLoc, fallbackLoc, to, m)
				if err != nil {
					return err
				}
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
				m = outbox.WithClassification(m, classification)
				if err := scopedOutbox.QueueNoticeTx(ctx, tx, outbox.ChannelEmail, m, p.origin, ready.heldEmails[p.key]); err != nil {
					return err
				}
			}
			if p.rule.SMS && smsAllowed {
				phone := strings.TrimSpace(to.Phone)
				if to.PhoneVerified && outbox.ValidE164(phone) {
					m := p.m
					if p.smsBody != "" {
						m.Body = p.smsBody
						m.Fields = nil
					}
					m.To.Phone = phone
					m.To.Name = to.Name
					m.From = nil
					m.ReplyTo = nil
					m.Unsubscribe = ""
					m, err = in.render(ctx, outbox.ChannelSMS, resolvedLoc, fallbackLoc, to, m)
					if err != nil {
						return err
					}
					m = outbox.WithClassification(m, classification)
					if err := scopedOutbox.QueueTx(ctx, tx, outbox.ChannelSMS, m); err != nil {
						if errors.Is(err, outbox.ErrSMSTooLong) || errors.Is(err, outbox.ErrInvalidPhone) {
							in.log.WarnContext(ctx, "inbox: skipping invalid sms for recipient",
								"scope", scope, "category", m.Category, "locale", m.Locale, "error", err)
							continue
						}
						return err
					}
				}
			}
			if p.rule.DiscordDM && discordAllowed {
				discordID := strings.TrimSpace(to.DiscordUserID)
				if discordID == "" {
					discordID = strings.TrimSpace(p.discordUserID)
				}
				if discordID != "" && outbox.ValidDiscordUserID(discordID) {
					m := p.m
					m.To.Email = ""
					m.To.Phone = ""
					m.To.Name = to.Name
					m.From = nil
					m.ReplyTo = nil
					m.Unsubscribe = ""
					m, err = in.render(ctx, outbox.ChannelDiscordDM, resolvedLoc, fallbackLoc, to, m)
					if err != nil {
						return err
					}
					m = outbox.WithDiscordUserID(m, discordID)
					m = outbox.WithClassification(m, classification)
					if err := scopedOutbox.QueueTx(ctx, tx, outbox.ChannelDiscordDM, m); err != nil {
						if errors.Is(err, outbox.ErrDiscordDMTooLong) || errors.Is(err, outbox.ErrInvalidDiscordUserID) {
							in.log.WarnContext(ctx, "inbox: skipping invalid discord dm for recipient",
								"scope", scope, "category", m.Category, "locale", m.Locale, "error", err)
							continue
						}
						return err
					}
				}
			}
		}
		return nil
	}
}

// compose is the message a shown notice is sent as: its kind the category,
// its data's title, body, fields, link, locale and brand the words; live
// unless its data says livemode false. It removes email from the rule when
// the producer marks the notice ineligible for email.
func compose(n notify.Item, rule *Rule) (_ message.Message, smsBody string, live bool, _ error) {
	var c content
	err := json.Unmarshal(n.Data, &c)
	if c.EmailEligible != nil && !*c.EmailEligible {
		rule.Email = false
		if !rule.SMS && !rule.DiscordDM {
			return message.Message{}, "", false, nil
		}
	}
	if err != nil {
		return message.Message{}, "", false, fmt.Errorf("%w: a %s notice is sent: data must hold its title, body, fields and link: %v", hnotify.ErrInvalid, n.Kind, err)
	}
	link, err := deliveryLink(c.Link, rule.LinkBaseURL)
	if err != nil {
		return message.Message{}, "", false, fmt.Errorf("%w: a %s notice has an invalid link: %v", hnotify.ErrInvalid, n.Kind, err)
	}
	m := message.Message{ID: noticePrefix(n.ID) + strconv.FormatInt(n.ProducerSequence, 10), To: message.Recipient{UserID: n.Recipient.ID},
		Category: n.Kind, Title: c.Title, Body: c.Body, Fields: c.Fields, Link: link, Locale: c.Locale, Brand: c.Brand}
	probe := m
	probe.To.Email = "probe@example.invalid"
	if err := probe.Validate(); err != nil {
		return m, "", false, fmt.Errorf("%w: a %s notice is sent: %v", hnotify.ErrInvalid, n.Kind, err)
	}
	return m, strings.TrimSpace(c.SMS), c.Livemode == nil || *c.Livemode, nil
}

func deliveryLink(raw json.RawMessage, baseURL string) (*message.Link, error) {
	if len(raw) == 0 {
		return nil, nil
	}
	if raw[0] != '"' {
		var link *message.Link
		err := json.Unmarshal(raw, &link)
		return link, err
	}
	var target string
	if err := json.Unmarshal(raw, &target); err != nil {
		return nil, err
	}
	if strings.HasPrefix(target, "/") && !strings.HasPrefix(target, "//") {
		if baseURL == "" {
			return nil, nil
		}
		target = strings.TrimRight(baseURL, "/") + target
	}
	return &message.Link{Label: "View details", URL: target}, nil
}
