// Package inbox is what a host mounts of User Intelligence: the customer
// inbox's and feedback's HTTP routes over the notify/postgres and
// feedback/postgres stores, the producers it admits, the notices it also sends
// through the outbox and the host's server-side access. The host's own authentication says who each request is (Identify);
// this package never authenticates and never imports an auth system.
package inbox

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"maps"
	"net/http"
	"sync"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/internal/locale"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	profilespg "github.com/open-rails/user-intelligence/profiles/postgres"
)

// Viewer is who a request is, as the host's authentication proved it.
type Viewer struct {
	// Scope is the inbox namespace of the viewer's tenant, such as "site" or
	// a tenant ID. Every request needs one.
	Scope string
	// UserID is the user's stable UUID, set only when the user signed in
	// themselves. Leave it empty for an API key, a personal access token or a
	// client's delegated token: those never read or change a user's inbox or
	// answer for them.
	UserID string
}

// Identify is the host's authentication. It returns an error wrapping
// ErrUnauthenticated for a request without valid credentials (401); any other
// error answers 500.
type Identify func(*http.Request) (Viewer, error)

// ErrUnauthenticated is Identify's answer for a request it cannot attribute.
var ErrUnauthenticated = errors.New("inbox: unauthenticated")

// Producer is one source of notifications the host admits. The binding is
// fixed here, never by a batch.
type Producer struct {
	// Name is its path segment: 1-64 of a-z, 0-9, '-' and '_', starting with
	// a letter.
	Name string
	// Origin is the system and scope its notifications come from.
	Origin notify.OriginScope
	// Visibility is notify.VisibilityTenant (every app of the tenant) or
	// notify.VisibilityApp (this deployment's app, Config.AppID).
	Visibility notify.Visibility
	// Webhook admits its batches over HTTP (POST /notifications/{Name}),
	// signed per Standard Webhooks. Nil means in-process only.
	Webhook *Webhook
	// Rules also sends its notices of a kind by email, SMS or Discord DM when a
	// publication shows one: first, or again after a withdrawal. An update
	// can send on the first publication matching a severity filter. A kind
	// without a rule stays in the inbox. Keys
	// are kinds (lowercase dotted words such as "openrails.payment_method_failed"),
	// prefix wildcards ("openrails.*"), or "*" for every kind from this
	// producer. An exact match overrides a prefix wildcard, a longer prefix
	// wildcard overrides a shorter one, and any prefix wildcard overrides "*".
	Rules map[string]Rule
	// Contacts, when set, names whose people this producer's notices address
	// in Config.Contacts (Tenant and Issuer). An empty Tenant defaults to
	// Origin.Scope; an empty Issuer means the host's own users.
	Contacts message.Scope
	// From, when set, replaces the email sender's default From address for
	// notices from this producer when Config.BrandFrom does not name the
	// notice's brand.
	From *message.Address
	// DefaultLocale, when set, is the default BCP-47 language tag for notices
	// from this producer when neither the recipient, notice, nor BrandLocale
	// specifies one.
	DefaultLocale string
}

// Rule is how a kind of notice is sent besides the inbox.
// Email, SMS, and DiscordDM are all false (off) by default.
type Rule struct {
	Email, SMS, DiscordDM bool
	// Severity, when set, sends on the first publication with this exact
	// severity in each cycle. A withdrawal ends the cycle.
	Severity string
	// LinkBaseURL prefixes path-only links supplied as strings. Without it,
	// path-only links stay in the inbox and are omitted from outbound messages.
	LinkBaseURL string
	// Marketing sends it only to people who opted in for that channel, each
	// email with a one-click unsubscribe (Config.Unsubscribe). Otherwise the
	// kind is transactional, such as a receipt or a failed payment, and always
	// sent (unless suppressed by a hard bounce, spam complaint, or closed DM).
	Marketing bool
}

// Recipient is a person's delivery addresses and preferences returned by
// RecipientContacts.
type Recipient struct {
	UserID string
	Name   string
	Email  string
	// Phone is an E.164 phone number (for example, "+14155550100").
	Phone string
	// PhoneVerified reports whether Phone has been verified for SMS delivery.
	// SMS delivery skips recipients whose phone is empty or unverified.
	PhoneVerified bool
	// DiscordUserID is an optional 17-22 digit Discord user snowflake for
	// opt-in DM delivery. When empty, inbox falls back to any snowflake stored
	// on notification_recipients.
	DiscordUserID string
	// Language is the recipient's preferred BCP-47 language tag (for example,
	// "en", "ja", "es", or "pt-BR"). Empty falls back to notice locale,
	// brand/producer/host defaults, and finally "en".
	Language string
}

// RecipientContacts resolves per-recipient contact details including verified
// phone state and preferred BCP-47 language tag. Hosts may supply this via
// Config.RecipientContacts or implement it on the value passed to Config.Contacts.
type RecipientContacts interface {
	RecipientProfiles(ctx context.Context, scope message.Scope, ids []string) (map[string]Recipient, error)
}

// RecipientContactsFunc adapts a function to RecipientContacts.
type RecipientContactsFunc func(ctx context.Context, scope message.Scope, ids []string) (map[string]Recipient, error)

// RecipientProfiles calls f.
func (f RecipientContactsFunc) RecipientProfiles(ctx context.Context, scope message.Scope, ids []string) (map[string]Recipient, error) {
	return f(ctx, scope, ids)
}

// RenderRequest describes one notice being prepared for a delivery channel in
// a resolved BCP-47 locale.
type RenderRequest struct {
	// Channel is outbox.ChannelEmail, outbox.ChannelSMS, or outbox.ChannelDiscordDM.
	Channel string
	// Locale is the BCP-47 language tag currently being attempted.
	Locale string
	// FallbackLocale is the resolved brand/producer/host default BCP-47 tag
	// (or "en" when none is configured).
	FallbackLocale string
	Recipient      Recipient
	// Message carries the notice's content, fields, link, brand, and Locale.
	Message message.Message
}

// Renderer optionally translates or formats a notice for a channel and locale
// before it is queued in the outbox. Return (msg, true, nil) to send msg, or
// (_, false, nil) when no translation exists for req.Locale; the inbox then
// falls back to FallbackLocale, then "en", then the notice's original words.
type Renderer interface {
	Render(ctx context.Context, req RenderRequest) (message.Message, bool, error)
}

// RendererFunc adapts a function to Renderer.
type RendererFunc func(ctx context.Context, req RenderRequest) (message.Message, bool, error)

// Render calls f.
func (f RendererFunc) Render(ctx context.Context, req RenderRequest) (message.Message, bool, error) {
	return f(ctx, req)
}

// Webhook is a remote producer's admission: the scope its batches apply in and
// the secrets that may sign them (webhook.ParseSecret). List the new secret
// beside the old while rotating.
type Webhook struct {
	Scope   string
	Secrets []string
}

type remote struct {
	scope   string
	secrets []webhook.Secret
}

// UserEraser erases a user's records in scope inside the host's account-erasure
// transaction. Stores such as journey/postgres.Store and recovery/postgres.Store
// satisfy this interface directly via their EraseUserTx method.
type UserEraser interface {
	EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error
}

// UserEraserFunc adapts a function to UserEraser.
type UserEraserFunc func(ctx context.Context, tx pgx.Tx, scope, userID string) error

// EraseUserTx calls f(ctx, tx, scope, userID).
func (f UserEraserFunc) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	return f(ctx, tx, scope, userID)
}

// Config is the host's inbox.
type Config struct {
	// Pool reaches the schema notify/postgres.Migrate and
	// feedback/postgres.Migrate prepared.
	Pool *pgxpool.Pool
	// ReadPool optionally routes pure read-only queries to a read replica.
	// Nil falls back to Pool.
	ReadPool *pgxpool.Pool
	Schema   string
	// AppID is this deployment's app. Reads show tenant-wide notifications
	// and this app's; empty shows every app's and admits no app-visible
	// producer.
	AppID string
	// Directory reports which users exist (notify.Directory). Nil treats every
	// recipient as active.
	Directory notify.Directory
	// QuietUpdates keeps a notice read when a publication updates its content.
	// By default an update marks it unread again. Either way it stays one
	// notification.
	QuietUpdates bool
	Producers    []Producer
	// Outbox sends the notices producers' Rules name, queued in the
	// transaction that applies them (in the notice's inbox scope): it is on
	// the inbox's database. When set, EraseUserTx also deletes the user's
	// outbox records in the same transaction.
	Outbox *outbox.Outbox
	// Profiles optionally connects unified customer profile consent so
	// per-channel marketing rules and one-click unsubscribes stay atomic with
	// profiles and suppressions in a single transaction.
	Profiles *profilespg.Store
	// Erasers are optional additional User Intelligence stores (such as
	// journey/postgres.Store and recovery/postgres.Store) invoked atomically
	// inside EraseUserTx in the same transaction.
	Erasers []UserEraser
	// Contacts is the host's directory (AuthKit's Client.Contacts()): where
	// a notice is sent. Required with Rules unless RecipientContacts is set.
	// Read outside the applying transaction. A value implementing
	// RecipientContacts automatically supplies verified phone and language data.
	Contacts message.Contacts
	// RecipientContacts is an alternative to Contacts when the host's directory
	// supplies verified phone state and per-customer BCP-47 language tags
	// directly. Set at most one of Contacts or RecipientContacts.
	RecipientContacts RecipientContacts
	// DefaultLocale is the host's default BCP-47 language tag when neither the
	// recipient, notice, brand, nor producer specifies one; empty defaults to "en".
	DefaultLocale string
	// BrandLocale maps a notice's brand key (data.brand) to its default BCP-47
	// language tag.
	BrandLocale map[string]string
	// Renderer optionally localizes or formats notices for email and SMS
	// delivery using the resolved BCP-47 locale with automatic fallback.
	Renderer Renderer
	// BrandFrom maps a notice's brand key (data.brand, matching
	// email.Config.Brands) to the email From address used for that brand.
	// When absent, Producer.From (if set) or the email transport's default
	// From is used.
	BrandFrom map[string]message.Address
	// Greeting, when set, returns a greeting line (such as "Hi Alice,")
	// prepended as a paragraph before an email's body when Contacts returns
	// a non-empty recipient Name. Return "" to omit the greeting. When nil,
	// the body is sent unchanged (Recipient.Name is still copied onto the
	// message for custom senders).
	Greeting func(name, locale string) string
	// Unsubscribe signs marketing email's one-click unsubscribe links;
	// required with a marketing email rule.
	Unsubscribe *Unsubscribe
	// Logger records server failures; nil is slog.Default().
	Logger *slog.Logger
}

// Inbox is a configured inbox, safe for concurrent use.
type Inbox struct {
	cfg            Config
	producers      map[string]Producer
	remotes        map[string]remote
	rules          map[notify.OriginScope]map[string]Rule
	contactScopes  map[notify.OriginScope]message.Scope
	producerFrom   map[notify.OriginScope]*message.Address
	producerLocale map[notify.OriginScope]string
	brandFrom      map[string]message.Address
	brandLocale    map[string]string
	defaultLocale  string
	unsubscribe    *unsubscriber
	erasers        []UserEraser
	log            *slog.Logger

	storesMu  sync.RWMutex
	stores    map[string]*postgres.Store
	feedbacks map[string]*feedbackpg.Store
}

// New checks cfg. It neither migrates nor opens connections.
func New(cfg Config) (*Inbox, error) {
	if cfg.Pool == nil {
		return nil, errors.New("inbox: a PostgreSQL pool is required")
	}
	// A store checks the schema name and app ID; any scope will do.
	if _, err := postgres.New(cfg.Pool, postgres.Config{Schema: cfg.Schema, Scope: "inbox", AppID: cfg.AppID}); err != nil {
		return nil, fmt.Errorf("inbox: %w", err)
	}
	if cfg.Contacts != nil && cfg.RecipientContacts != nil {
		return nil, errors.New("inbox: set Contacts or RecipientContacts, not both")
	}
	defaultLocale, err := locale.Parse(cfg.DefaultLocale)
	if err != nil {
		return nil, fmt.Errorf("inbox: DefaultLocale: %w", err)
	}
	if defaultLocale == "" {
		defaultLocale = locale.Default
	}
	in := &Inbox{
		cfg:            cfg,
		producers:      make(map[string]Producer, len(cfg.Producers)),
		remotes:        map[string]remote{},
		rules:          map[notify.OriginScope]map[string]Rule{},
		contactScopes:  map[notify.OriginScope]message.Scope{},
		producerFrom:   map[notify.OriginScope]*message.Address{},
		producerLocale: map[notify.OriginScope]string{},
		brandFrom:      make(map[string]message.Address, len(cfg.BrandFrom)),
		brandLocale:    make(map[string]string, len(cfg.BrandLocale)),
		defaultLocale:  defaultLocale,
		log:            cfg.Logger,
		stores:         map[string]*postgres.Store{},
		feedbacks:      map[string]*feedbackpg.Store{},
	}
	if in.log == nil {
		in.log = slog.Default()
	}
	for _, e := range cfg.Erasers {
		if e != nil {
			in.erasers = append(in.erasers, e)
		}
	}
	for brand, addr := range cfg.BrandFrom {
		if err := checkBrandFrom(brand, addr); err != nil {
			return nil, fmt.Errorf("inbox: %w", err)
		}
		in.brandFrom[brand] = addr
	}
	for brand, raw := range cfg.BrandLocale {
		if err := checkBrandLocale(brand, raw); err != nil {
			return nil, fmt.Errorf("inbox: %w", err)
		}
		tag, _ := locale.Parse(raw)
		in.brandLocale[brand] = tag
	}
	if cfg.Unsubscribe != nil {
		var err error
		if in.unsubscribe, err = newUnsubscriber(*cfg.Unsubscribe); err != nil {
			return nil, fmt.Errorf("inbox: %w", err)
		}
	}
	origins := map[notify.OriginScope]string{}
	for _, p := range cfg.Producers {
		if !webhook.ValidProducerName(p.Name) {
			return nil, fmt.Errorf("inbox: invalid producer name %q", p.Name)
		}
		if _, ok := in.producers[p.Name]; ok {
			return nil, fmt.Errorf("inbox: producer %q is declared twice", p.Name)
		}
		if p.Webhook != nil {
			r, err := in.remote(p.Webhook)
			if err != nil {
				return nil, fmt.Errorf("inbox: producer %q webhook: %w", p.Name, err)
			}
			in.remotes[p.Name] = r
		}
		if err := in.binding(p).Validate(); err != nil {
			return nil, fmt.Errorf("inbox: producer %q: %w", p.Name, err)
		}
		// An item's identity is its origin, not its producer's name: two
		// producers on one origin could rewrite each other's items.
		if other, ok := origins[p.Origin]; ok {
			return nil, fmt.Errorf("inbox: producers %q and %q share an origin", other, p.Name)
		}
		origins[p.Origin] = p.Name
		if err := in.checkRules(p.Rules); err != nil {
			return nil, fmt.Errorf("inbox: producer %q: %w", p.Name, err)
		}
		if err := checkContactsScope(p.Contacts); err != nil {
			return nil, fmt.Errorf("inbox: producer %q: %w", p.Name, err)
		}
		if p.From != nil {
			if err := checkAddress(*p.From); err != nil {
				return nil, fmt.Errorf("inbox: producer %q from: %w", p.Name, err)
			}
			cp := *p.From
			in.producerFrom[p.Origin] = &cp
		}
		if p.DefaultLocale != "" {
			tag, err := locale.Parse(p.DefaultLocale)
			if err != nil {
				return nil, fmt.Errorf("inbox: producer %q default_locale: %w", p.Name, err)
			}
			in.producerLocale[p.Origin] = tag
		}
		if p.Contacts != (message.Scope{}) {
			in.contactScopes[p.Origin] = p.Contacts
		}
		if len(p.Rules) > 0 {
			in.rules[p.Origin] = maps.Clone(p.Rules)
		}
		in.producers[p.Name] = p
	}
	return in, nil
}

func (in *Inbox) remote(w *Webhook) (remote, error) {
	// Validate scope without caching a store before producer rules finish loading.
	if _, err := postgres.New(in.cfg.Pool, postgres.Config{Schema: in.cfg.Schema, Scope: w.Scope, AppID: in.cfg.AppID}); err != nil {
		return remote{}, err
	}
	if len(w.Secrets) == 0 {
		return remote{}, errors.New("a signing secret is required")
	}
	r := remote{scope: w.Scope}
	for _, raw := range w.Secrets {
		secret, err := webhook.ParseSecret(raw)
		if err != nil {
			return remote{}, err
		}
		r.secrets = append(r.secrets, secret)
	}
	return r, nil
}

func (in *Inbox) binding(p Producer) notify.Producer {
	b := notify.Producer{Origin: p.Origin, Visibility: p.Visibility}
	if p.Visibility == notify.VisibilityApp {
		b.AppID = in.cfg.AppID
	}
	return b
}

// Store is scope's inbox as this deployment shows it: the host's server-side
// reads, read and dismissal changes, workflow transitions and erasure.
// Scope-bound stores are cached and reused across requests.
func (in *Inbox) Store(scope string) (*postgres.Store, error) {
	in.storesMu.RLock()
	if s, ok := in.stores[scope]; ok {
		in.storesMu.RUnlock()
		return s, nil
	}
	in.storesMu.RUnlock()

	cfg := postgres.Config{Schema: in.cfg.Schema, Scope: scope, ReadPool: in.cfg.ReadPool, AppID: in.cfg.AppID, Directory: in.cfg.Directory, QuietUpdates: in.cfg.QuietUpdates}
	if in.cfg.Outbox != nil {
		if len(in.rules) > 0 {
			cfg.Prepare = in.prepare(scope)
			cfg.AlertOnSeverity = func(origin notify.OriginScope, kind, severity string) bool {
				rule, ok := matchingDeliveryRule(in.rules[origin], kind, severity)
				return ok && rule.Severity != ""
			}
		}
		cfg.Changed = in.send(scope)
		cfg.OnMarketingTx = func(ctx context.Context, tx pgx.Tx, userID string, optedIn bool) error {
			if !optedIn {
				return nil
			}
			_, err := in.cfg.Outbox.LiftSuppressionTx(ctx, tx, scope, outbox.ChannelEmail, userID, "", outbox.ReasonUnsubscribe)
			return err
		}
	}
	s, err := postgres.New(in.cfg.Pool, cfg)
	if err != nil {
		return nil, err
	}
	in.storesMu.Lock()
	if existing, ok := in.stores[scope]; ok {
		in.storesMu.Unlock()
		return existing, nil
	}
	in.stores[scope] = s
	in.storesMu.Unlock()
	return s, nil
}

// Feedback is scope's customer feedback: the host's server-side Record (an
// importer's answers) and List (staff reads). Scope-bound stores are cached.
func (in *Inbox) Feedback(scope string) (*feedbackpg.Store, error) {
	in.storesMu.RLock()
	if s, ok := in.feedbacks[scope]; ok {
		in.storesMu.RUnlock()
		return s, nil
	}
	in.storesMu.RUnlock()

	s, err := feedbackpg.New(in.cfg.Pool, feedbackpg.Config{Schema: in.cfg.Schema, Scope: scope, ReadPool: in.cfg.ReadPool})
	if err != nil {
		return nil, err
	}
	in.storesMu.Lock()
	if existing, ok := in.feedbacks[scope]; ok {
		in.storesMu.Unlock()
		return existing, nil
	}
	in.feedbacks[scope] = s
	in.storesMu.Unlock()
	return s, nil
}

// EraseUser erases what User Intelligence holds of a user in scope, in a new
// transaction. See EraseUserTx.
func (in *Inbox) EraseUser(ctx context.Context, scope, userID string) error {
	return pgx.BeginFunc(ctx, in.cfg.Pool, func(tx pgx.Tx) error { return in.EraseUserTx(ctx, tx, scope, userID) })
}

// EraseUserTx joins the host's account erasure: it deletes the user's inbox,
// fences delayed publications (postgres.Store.EraseRecipientTx), blanks the
// text of their feedback and, when configured, deletes their outbox records
// and invokes every registered Config.Erasers hook (such as journey and
// recovery) in scope in the same transaction.
func (in *Inbox) EraseUserTx(ctx context.Context, tx pgx.Tx, scope, userID string) error {
	store, err := in.Store(scope)
	if err != nil {
		return err
	}
	answers, err := in.Feedback(scope)
	if err != nil {
		return err
	}
	if err := store.EraseRecipientTx(ctx, tx, notify.User(userID)); err != nil {
		return err
	}
	if err := answers.EraseCustomerTx(ctx, tx, userID); err != nil {
		return err
	}
	if in.cfg.Outbox != nil || in.cfg.Profiles != nil || len(in.erasers) > 0 {
		canonicalID, err := hnotify.CanonicalID(userID)
		if err != nil {
			return err
		}
		if in.cfg.Profiles != nil {
			if err := in.cfg.Profiles.EraseUserTx(ctx, tx, scope, canonicalID); err != nil {
				return err
			}
		}
		if in.cfg.Outbox != nil {
			if err := in.cfg.Outbox.EraseUserTx(ctx, tx, scope, canonicalID); err != nil {
				return err
			}
		}
		for _, e := range in.erasers {
			if err := e.EraseUserTx(ctx, tx, scope, canonicalID); err != nil {
				return err
			}
		}
	}
	return nil
}

// Publisher is a declared producer's in-process channel into scope's inbox,
// on the inbox's own database (postgres.Store.Publisher).
func (in *Inbox) Publisher(scope, producer string) (hnotify.Publisher, error) {
	p, ok := in.producers[producer]
	if !ok {
		return nil, fmt.Errorf("inbox: producer %q is not declared", producer)
	}
	store, err := in.Store(scope)
	if err != nil {
		return nil, err
	}
	return store.Publisher(in.binding(p))
}

// Apply binds a batch a declared producer delivered and applies it in scope:
// the producer route's receiver, and a host's own transport's.
func (in *Inbox) Apply(ctx context.Context, scope, producer string, batch []notify.Mutation) error {
	p, ok := in.producers[producer]
	if !ok {
		return fmt.Errorf("%w: producer %q is not declared", notify.ErrMisconfigured, producer)
	}
	bound, err := in.binding(p).Bind(batch)
	if err != nil {
		return err
	}
	store, err := in.Store(scope)
	if err != nil {
		return fmt.Errorf("%w: %w", notify.ErrMisconfigured, err)
	}
	return store.Apply(ctx, bound)
}
