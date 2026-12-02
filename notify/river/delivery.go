// Package river queues notification delivery in the producer's database and
// works it in the host's River fleet. It numbers each notice's versions as it
// queues them; producers only publish and withdraw.
package river

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"log/slog"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	riverkit "github.com/open-rails/helpers/river"
	"github.com/open-rails/user-intelligence/internal/pgmigrate"
	"github.com/open-rails/user-intelligence/notify"
	riverqueue "github.com/riverqueue/river"
	"github.com/riverqueue/river/riverdriver/riverpgxv5"
)

const (
	// Queue is the River queue of delivery jobs.
	Queue = "crm_notifications"
	// Kind is the River job kind of one queued batch.
	Kind = "crm_notification_delivery"
)

// ErrPermanent marks a transport failure no retry can fix, such as a refused
// credential or a rejected batch. Wrap it to cancel the job.
var ErrPermanent = errors.New("notify delivery: permanent failure")

// Transport delivers a batch to one host-configured destination: a local
// store (Producer.Bind, then Store.ApplyTx) or a remote receiver. It runs in
// the worker; the host supplies destination credentials. An error wrapping
// ErrPermanent, notify.ErrInvalid or notify.ErrConflict is a fault in the batch
// and cancels the job; any other error, notify.ErrMisconfigured included,
// retries it with River's backoff.
type Transport func(context.Context, []notify.Mutation) error

// Delivery queues batches in the source database and contributes their worker
// to the host fleet.
//
//   - Every node working the queue needs the same destinations: one that lacks
//     a job's destination fails the attempt and the job retries, so a rolling
//     deploy that adds a destination loses nothing.
//   - Drain a destination's jobs before removing or renaming it. Otherwise they
//     retry until River discards them, about three weeks, holding payloads.
//   - Jobs hold their recipients' payloads. River keeps finished jobs too: by
//     default completed and cancelled ones for 24 hours and discarded ones for
//     7 days. Keep those retention periods short in the host's River config,
//     and erase a recipient here as well as in the inbox (EraseRecipientTx).
type Delivery struct {
	pool     *pgxpool.Pool
	schema   string
	versions string
	targets  map[string]Transport
	producer *riverqueue.Client[pgx.Tx]
}

// Config is a producer's queue.
type Config struct {
	// Pool is the producer's database: batches queue in its transactions.
	Pool *pgxpool.Pool
	// RiverSchema holds River's tables; the host migrates River.
	RiverSchema string
	// Schema holds the notice versions Migrate installed, conventionally crm.
	Schema string
	// Destinations are the trusted transports, by name.
	Destinations map[string]Transport
	// Logger is the River client's; nil is slog.Default().
	Logger *slog.Logger
}

// NewDelivery binds a producer's database to trusted destinations. The host
// migrates River and this package (Migrate), composes RiverJobs and owns the
// client lifecycle.
func NewDelivery(cfg Config) (*Delivery, error) {
	if cfg.Pool == nil || cfg.RiverSchema == "" || len(cfg.Destinations) == 0 {
		return nil, errors.New("notify delivery: source pool, River schema and destinations are required")
	}
	schema, err := pgmigrate.Identifier(cfg.Schema)
	if err != nil {
		return nil, fmt.Errorf("notify delivery: %w", err)
	}
	targets := make(map[string]Transport, len(cfg.Destinations))
	for name, deliver := range cfg.Destinations {
		if name == "" || deliver == nil {
			return nil, fmt.Errorf("notify delivery: invalid destination %q", name)
		}
		targets[name] = deliver
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	client, err := riverqueue.NewClient(riverpgxv5.New(cfg.Pool), &riverqueue.Config{Schema: cfg.RiverSchema, Logger: log})
	if err != nil {
		return nil, err
	}
	return &Delivery{pool: cfg.Pool, schema: cfg.RiverSchema, versions: schema + ".notification_versions", targets: targets, producer: client}, nil
}

// Publisher returns the producer channel for a configured destination.
func (d *Delivery) Publisher(name string) (notify.Publisher, error) {
	if d == nil {
		return nil, errors.New("notify delivery: delivery is nil")
	}
	if _, ok := d.targets[name]; !ok {
		return nil, fmt.Errorf("notify delivery: unknown destination %q", name)
	}
	return &publisher{delivery: d, destination: name}, nil
}

type deliveryArgs struct {
	Destination string            `json:"destination"`
	Mutations   []notify.Mutation `json:"mutations"`
}

func (deliveryArgs) Kind() string { return Kind }

// RiverJobs registers the worker and verifies that the fleet's pool reaches
// the source database, so it sees the committed jobs.
func (d *Delivery) RiverJobs() riverkit.Contribution {
	return riverkit.NewContribution("crm-notification-delivery", func(_ context.Context, cfg *riverqueue.Config) error {
		if cfg.Schema != d.schema {
			return errors.New("notify delivery: River schema mismatch")
		}
		if q, ok := cfg.Queues[Queue]; ok && q.MaxWorkers < 1 {
			return errors.New("notify delivery: queue requires workers")
		} else if !ok {
			cfg.Queues[Queue] = riverqueue.QueueConfig{MaxWorkers: 2}
		}
		return riverqueue.AddWorkerSafely(cfg.Workers, &deliveryWorker{delivery: d})
	}, func(ctx context.Context, b riverkit.Binding) error {
		return requireSameDatabase(ctx, d.pool, b.Pool)
	}, func() error { return nil })
}

// EraseRecipient is EraseRecipientTx in a new transaction on the source pool.
func (d *Delivery) EraseRecipient(ctx context.Context, recipientID string) error {
	return pgx.BeginFunc(ctx, d.pool, func(tx pgx.Tx) error { return d.EraseRecipientTx(ctx, tx, recipientID) })
}

// EraseRecipientTx removes a recipient's mutations from every delivery job in
// the source database, finished ones included, and their notices' versions, in
// the host's erasure transaction on that database. An attempt already running
// may still deliver them; the inbox drops them once the recipient is erased
// there.
func (d *Delivery) EraseRecipientTx(ctx context.Context, tx pgx.Tx, recipientID string) error {
	if tx == nil {
		return fmt.Errorf("%w: transaction required", notify.ErrInvalid)
	}
	id, err := notify.CanonicalID(recipientID)
	if err != nil {
		return err
	}
	match, err := json.Marshal([]map[string]map[string]string{{"recipient": {"id": id}}})
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `UPDATE `+pgx.Identifier{d.schema, "river_job"}.Sanitize()+` SET args=jsonb_set(args,'{mutations}',
coalesce((SELECT jsonb_agg(m ORDER BY i) FROM jsonb_array_elements(args->'mutations') WITH ORDINALITY e(m,i) WHERE m->'recipient'->>'id' IS DISTINCT FROM $2),'[]'))
WHERE kind=$1 AND args->'mutations' @> $3::jsonb`, Kind, id, string(match))
	if err != nil {
		return err
	}
	_, err = tx.Exec(ctx, `DELETE FROM `+d.versions+` WHERE recipient=$1`, id)
	return err
}

// EncodeBatch encodes the bounded mutation payload used by HTTP destinations.
func EncodeBatch(changes []notify.Mutation) ([]byte, error) {
	if len(changes) > notify.MaxMutations {
		return nil, fmt.Errorf("%w: too many notification mutations", notify.ErrInvalid)
	}
	var body bytes.Buffer
	encoder := json.NewEncoder(&body)
	// Keep valid batches below the receiver's bound even when data contains HTML.
	encoder.SetEscapeHTML(false)
	if err := encoder.Encode(struct {
		Mutations []notify.Mutation `json:"mutations"`
	}{changes}); err != nil {
		return nil, err
	}
	if body.Len() > notify.MaxBatchBytes {
		return nil, fmt.Errorf("%w: notification batch exceeds request bound", notify.ErrInvalid)
	}
	return body.Bytes(), nil
}

type publisher struct {
	delivery    *Delivery
	destination string
}

func (p *publisher) Publish(ctx context.Context, batch []notify.Publication, tx ...pgx.Tx) error {
	changes, err := notify.Publications(batch)
	if err != nil {
		return err
	}
	return p.accept(ctx, changes, tx)
}

func (p *publisher) Withdraw(ctx context.Context, batch []notify.Withdrawal, tx ...pgx.Tx) error {
	changes, err := notify.Withdrawals(batch)
	if err != nil {
		return err
	}
	return p.accept(ctx, changes, tx)
}

func (p *publisher) accept(ctx context.Context, changes []notify.Mutation, transactions []pgx.Tx) error {
	tx, err := notify.OneTx(transactions)
	if err != nil {
		return err
	}
	if _, err := EncodeBatch(changes); err != nil {
		return err
	}
	if len(changes) == 0 {
		return nil
	}
	enqueue := func(batch pgx.Tx) error {
		if err := p.delivery.number(ctx, batch, changes); err != nil {
			return err
		}
		_, err := p.delivery.producer.InsertTx(ctx, batch, deliveryArgs{Destination: p.destination, Mutations: changes},
			&riverqueue.InsertOpts{Queue: Queue})
		return err
	}
	if tx == nil {
		return pgx.BeginFunc(ctx, p.delivery.pool, enqueue)
	}
	return pgx.BeginFunc(ctx, tx, enqueue)
}

// nowMicros is the database clock in microseconds.
const nowMicros = `(extract(epoch FROM clock_timestamp())*1000000)::bigint`

// number gives each notice in a batch its next version in tx: the producer
// database's clock in microseconds, and always past the notice's last one. The
// notice's row stays locked until tx ends, so for one notice commit order is
// version order. A version table restored from a backup resumes from the
// clock, past every version numbered before the restore.
func (d *Delivery) number(ctx context.Context, tx pgx.Tx, batch []notify.Mutation) error {
	recipients, ids := make([]string, len(batch)), make([]string, len(batch))
	for i, m := range batch {
		recipients[i], ids[i] = m.Recipient.ID, m.Origin.ID
	}
	// Sorted, so batches sharing notices lock them in one order.
	rows, err := tx.Query(ctx, `INSERT INTO `+d.versions+` AS v (recipient,id,version)
SELECT r,i,`+nowMicros+` FROM unnest($1::uuid[],$2::text[]) b(r,i) ORDER BY r,i
ON CONFLICT (recipient,id) DO UPDATE SET version=greatest(`+nowMicros+`,v.version+1)
RETURNING recipient::text,id,version`, recipients, ids)
	if err != nil {
		return err
	}
	defer rows.Close()
	versions := make(map[[2]string]int64, len(batch))
	for rows.Next() {
		var recipient, id string
		var version int64
		if err := rows.Scan(&recipient, &id, &version); err != nil {
			return err
		}
		versions[[2]string{recipient, id}] = version
	}
	if err := rows.Err(); err != nil {
		return err
	}
	for i, m := range batch {
		version, ok := versions[[2]string{m.Recipient.ID, m.Origin.ID}]
		if !ok {
			return fmt.Errorf("notify delivery: notice %q was not numbered", m.Origin.ID)
		}
		batch[i].Revision = version
	}
	return nil
}

type deliveryWorker struct {
	riverqueue.WorkerDefaults[deliveryArgs]
	delivery *Delivery
}

func (*deliveryWorker) Timeout(*riverqueue.Job[deliveryArgs]) time.Duration { return time.Minute }

func (w *deliveryWorker) Work(ctx context.Context, job *riverqueue.Job[deliveryArgs]) error {
	deliver, ok := w.delivery.targets[job.Args.Destination]
	if !ok {
		// A node from before a deploy that added the destination retries it
		// until a newer node takes the job.
		return fmt.Errorf("notify delivery: destination %q is not configured on this node", job.Args.Destination)
	}
	if len(job.Args.Mutations) > notify.MaxMutations {
		return riverqueue.JobCancel(fmt.Errorf("%w: too many notification mutations", notify.ErrInvalid))
	}
	if len(job.Args.Mutations) == 0 {
		return nil
	}
	err := deliver(ctx, job.Args.Mutations)
	if errors.Is(err, ErrPermanent) || errors.Is(err, notify.ErrInvalid) || errors.Is(err, notify.ErrConflict) {
		return riverqueue.JobCancel(err)
	}
	return err
}
