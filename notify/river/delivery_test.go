package river

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"testing"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/notify"
	riverqueue "github.com/riverqueue/river"
)

func TestWorkerDeliversExistingJobEnvelope(t *testing.T) {
	queued := []byte(`{"destination":"accounts","mutations":[
		{"recipient":{"audience":"user","id":"8ef39e53-19fe-4438-a152-31ef7471fa1d"},
		 "origin":{"system":"comments","scope":"main","id":"comment.reply:42","subject":"source-user"},
		 "kind":"comment.reply","data":{"message":"<comment>"},"created_at":"2026-10-06T15:00:00Z",
		 "status":"open","severity":"info","action_requested":true,"revision":4},
		{"recipient":{"audience":"user","id":"8ef39e53-19fe-4438-a152-31ef7471fa1d"},
		 "origin":{"system":"","scope":"","id":"comment.reply:43"},"kind":"","data":null,
		 "created_at":"0001-01-01T00:00:00Z","revision":7,"withdrawn":true}
	]}`)
	var args deliveryArgs
	if err := json.Unmarshal(queued, &args); err != nil {
		t.Fatal(err)
	}
	if args.Kind() != "authkit_notification_delivery" || Queue != "authkit_notifications" {
		t.Fatal("queued notification identity changed")
	}
	before, err := EncodeBatch(args.Mutations)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Contains(before, []byte(`"message":"<comment>"`)) {
		t.Fatalf("payload lost its original HTML characters: %s", before)
	}

	unavailable := errors.New("destination unavailable")
	var deliveries [][]notify.Mutation
	d := &Delivery{targets: map[string]Transport{
		"accounts": func(_ context.Context, received []notify.Mutation) error {
			deliveries = append(deliveries, received)
			if len(deliveries) == 1 {
				return unavailable
			}
			return nil
		},
	}}
	worker := &deliveryWorker{delivery: d}
	job := &riverqueue.Job[deliveryArgs]{Args: args}
	if err := worker.Work(t.Context(), job); !errors.Is(err, unavailable) {
		t.Fatalf("first attempt must return the transport failure for retry, got %v", err)
	}
	if err := worker.Work(t.Context(), job); err != nil {
		t.Fatalf("retry must deliver to the same name, got %v", err)
	}
	if len(deliveries) != 2 || !reflect.DeepEqual(deliveries[1], args.Mutations) {
		t.Fatalf("worker changed the queued mutations: %+v", deliveries)
	}
	after, err := EncodeBatch(deliveries[1])
	if err != nil || !bytes.Equal(after, before) {
		t.Fatalf("transport envelope changed on retry: %s %v", after, err)
	}
}

func TestPublisherRejectsInvalidBatchesBeforeEnqueue(t *testing.T) {
	d := &Delivery{targets: map[string]Transport{"accounts": func(context.Context, []notify.Mutation) error {
		t.Fatal("publication must queue rather than call transport")
		return nil
	}}}
	if _, err := d.Publisher("not-configured"); err == nil {
		t.Fatal("missing destination was accepted")
	}
	p, err := d.Publisher("accounts")
	if err != nil {
		t.Fatal(err)
	}
	if err := p.Publish(t.Context(), nil); err != nil {
		t.Fatalf("empty batches should need no database, got %v", err)
	}
	var absent pgx.Tx
	if err := p.Publish(t.Context(), nil, absent); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("nil transaction was accepted, got %v", err)
	}
	if err := p.Withdraw(t.Context(), make([]notify.Withdrawal, notify.MaxMutations+1)); !errors.Is(err, notify.ErrInvalid) {
		t.Fatalf("oversized batch was accepted, got %v", err)
	}
}
