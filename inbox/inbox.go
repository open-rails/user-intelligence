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

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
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
	// Rules also sends its notices of a kind, by email, SMS or both, when a
	// publication shows one: first, or again after a withdrawal. An update
	// sends nothing more, and a kind without a rule stays in the inbox. Keys
	// are kinds, lowercase dotted words such as "openrails.payment_failed".
	Rules map[string]Rule
}

// Rule is how a kind of notice is sent besides the inbox.
type Rule struct {
	Email, SMS bool
	// Marketing sends it only to people who opted in
	// (postgres.Store.SetMarketing), each email with a one-click unsubscribe
	// (Config.Unsubscribe). Otherwise the kind is transactional, such as a
	// receipt or a failed payment, and always sent.
	Marketing bool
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

// Config is the host's inbox.
type Config struct {
	// Pool reaches the schema notify/postgres.Migrate and
	// feedback/postgres.Migrate prepared.
	Pool   *pgxpool.Pool
	Schema string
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
	// transaction that applies them: it is on the inbox's database.
	Outbox *outbox.Outbox
	// Contacts are the addresses a notice is sent to; required with Rules.
	Contacts Contacts
	// Unsubscribe signs marketing email's one-click unsubscribe links;
	// required with a marketing email rule.
	Unsubscribe *Unsubscribe
	// Logger records server failures; nil is slog.Default().
	Logger *slog.Logger
}

// Contacts is the host's address book: the email and phone of each user it
// finds, keyed by the canonical IDs given. A user it omits, or an address it
// leaves empty, is not sent to on that channel. tx is the applying
// transaction, as for Directory.
type Contacts func(ctx context.Context, tx pgx.Tx, userIDs []string) (map[string]message.Recipient, error)

// Inbox is a configured inbox, safe for concurrent use.
type Inbox struct {
	cfg         Config
	producers   map[string]Producer
	remotes     map[string]remote
	rules       map[notify.OriginScope]map[string]Rule
	unsubscribe *unsubscriber
	log         *slog.Logger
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
	in := &Inbox{cfg: cfg, producers: make(map[string]Producer, len(cfg.Producers)), remotes: map[string]remote{},
		rules: map[notify.OriginScope]map[string]Rule{}, log: cfg.Logger}
	if in.log == nil {
		in.log = slog.Default()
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
		if len(p.Rules) > 0 {
			in.rules[p.Origin] = maps.Clone(p.Rules)
		}
		in.producers[p.Name] = p
	}
	return in, nil
}

func (in *Inbox) remote(w *Webhook) (remote, error) {
	if _, err := in.Store(w.Scope); err != nil {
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
func (in *Inbox) Store(scope string) (*postgres.Store, error) {
	cfg := postgres.Config{Schema: in.cfg.Schema, Scope: scope, AppID: in.cfg.AppID, Directory: in.cfg.Directory, QuietUpdates: in.cfg.QuietUpdates}
	if in.cfg.Outbox != nil {
		cfg.Changed = in.send(scope)
	}
	return postgres.New(in.cfg.Pool, cfg)
}

// Feedback is scope's customer feedback: the host's server-side Record (an
// importer's answers) and List (staff reads).
func (in *Inbox) Feedback(scope string) (*feedbackpg.Store, error) {
	return feedbackpg.New(in.cfg.Pool, feedbackpg.Config{Schema: in.cfg.Schema, Scope: scope})
}

// EraseUser erases what User Intelligence holds of a user in scope, in a new
// transaction. See EraseUserTx.
func (in *Inbox) EraseUser(ctx context.Context, scope, userID string) error {
	return pgx.BeginFunc(ctx, in.cfg.Pool, func(tx pgx.Tx) error { return in.EraseUserTx(ctx, tx, scope, userID) })
}

// EraseUserTx joins the host's account erasure: it deletes the user's inbox,
// fences delayed publications (postgres.Store.EraseRecipientTx) and blanks the
// text of their feedback.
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
	return answers.EraseCustomerTx(ctx, tx, userID)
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
