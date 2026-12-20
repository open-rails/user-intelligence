package embedded

import (
	"context"
	"encoding/json"
	"fmt"
	"log/slog"
	"strings"
	"sync"
	"time"

	"github.com/google/uuid"
	"github.com/open-rails/user-intelligence/activity"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/webhook"
)

// ReadingStateWebhookConfig configures signed outbound webhook delivery of
// reading_state.updated and reading_state.deleted events for one scope.
type ReadingStateWebhookConfig struct {
	Scope    string           `json:"scope"`
	Endpoint webhook.Endpoint `json:"endpoint"`
}

const maxConcurrentReadingStateWebhooks = 16

type readingStateWebhookEmitter struct {
	dispatcher *webhook.Dispatcher
	endpoints  map[string]webhook.Endpoint
	log        *slog.Logger
	now        func() time.Time
	sem        chan struct{}
	wg         sync.WaitGroup
}

func newReadingStateWebhookEmitter(cfgs []ReadingStateWebhookConfig, dispatcher *webhook.Dispatcher, log *slog.Logger, now func() time.Time) (*readingStateWebhookEmitter, error) {
	if len(cfgs) == 0 {
		return nil, nil
	}
	eps := make(map[string]webhook.Endpoint, len(cfgs))
	for i, c := range cfgs {
		scope, err := behavior.ValidateScope(c.Scope)
		if err != nil {
			return nil, fmt.Errorf("embedded: reading_state webhook %d invalid scope: %w", i, err)
		}
		if err := c.Endpoint.Validate(); err != nil {
			return nil, fmt.Errorf("embedded: reading_state webhook %d for scope %q: %w", i, scope, err)
		}
		if _, dup := eps[scope]; dup {
			return nil, fmt.Errorf("embedded: duplicate reading_state webhook for scope %q", scope)
		}
		eps[scope] = c.Endpoint
	}
	if dispatcher == nil {
		dispatcher = webhook.NewDispatcher(webhook.DispatcherConfig{Now: now})
	}
	if log == nil {
		log = slog.Default()
	}
	if now == nil {
		now = time.Now
	}
	return &readingStateWebhookEmitter{
		dispatcher: dispatcher,
		endpoints:  eps,
		log:        log,
		now:        now,
		sem:        make(chan struct{}, maxConcurrentReadingStateWebhooks),
	}, nil
}

func (em *readingStateWebhookEmitter) emitAsync(scope, eventType string, payload any) {
	if em == nil {
		return
	}
	ep, ok := em.endpoints[scope]
	if !ok {
		return
	}
	raw, err := json.Marshal(payload)
	if err != nil {
		em.log.Warn("user-intelligence: reading_state webhook marshal failed", "scope", scope, "type", eventType, "err", err)
		return
	}
	ev := webhook.Event{
		ID:         newEventUUID(),
		Type:       eventType,
		Scope:      scope,
		OccurredAt: em.now().UTC(),
		Data:       raw,
	}
	em.wg.Add(1)
	go func() {
		defer em.wg.Done()
		select {
		case em.sem <- struct{}{}:
			defer func() { <-em.sem }()
		default:
			// Backpressure: wait for a slot bounded by delivery timeout.
			timer := time.NewTimer(webhook.DefaultTimeout)
			defer timer.Stop()
			select {
			case em.sem <- struct{}{}:
				defer func() { <-em.sem }()
			case <-timer.C:
				em.log.Warn("user-intelligence: reading_state webhook dropped (dispatcher saturated)", "scope", scope, "type", eventType)
				return
			}
		}
		ctx, cancel := context.WithTimeout(context.Background(), webhook.DefaultTimeout)
		defer cancel()
		if err := em.dispatcher.Deliver(ctx, ep, ev); err != nil {
			em.log.Warn("user-intelligence: reading_state webhook delivery failed", "scope", scope, "type", eventType, "err", err)
		}
	}()
}

func (em *readingStateWebhookEmitter) wait(ctx context.Context) error {
	if em == nil {
		return nil
	}
	done := make(chan struct{})
	go func() {
		em.wg.Wait()
		close(done)
	}()
	if ctx == nil {
		<-done
		return nil
	}
	select {
	case <-done:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

type readingStateFanoutSink struct {
	local   activity.ReadingStateStore
	host    activity.ReadingStateSink
	emitter *readingStateWebhookEmitter
}

func (f *readingStateFanoutSink) ApplyReadingStates(ctx context.Context, scope string, deltas []activity.ReadingStateDelta) error {
	if len(deltas) == 0 {
		return nil
	}
	if f.local != nil {
		if err := f.local.ApplyReadingStates(ctx, scope, deltas); err != nil {
			return err
		}
	}
	if f.host != nil {
		if err := f.host.ApplyReadingStates(ctx, scope, deltas); err != nil {
			return err
		}
	}
	if f.emitter != nil {
		cp := make([]activity.ReadingStateDelta, len(deltas))
		copy(cp, deltas)
		f.emitter.emitAsync(scope, activity.WebhookEventReadingStateUpdated, map[string]any{
			"deltas": cp,
		})
	}
	return nil
}

func (e *Engine) dropReadingStateUser(scope, userID string, contentIDs ...uuid.UUID) {
	if e.readingState == nil {
		return
	}
	if uid, err := uuid.Parse(strings.TrimSpace(userID)); err == nil && uid != uuid.Nil {
		e.readingState.Drop(scope, uid, contentIDs...)
	}
}

func (b *scopedBackend) resolveUserSubjects(ctx context.Context, userID string) ([]uuid.UUID, error) {
	acct := activity.SubjectUUID(b.scope, userID, nil)
	if acct == uuid.Nil {
		return nil, nil
	}
	subjects := []uuid.UUID{acct}
	links, err := b.listVisitorLinksForUser(ctx, userID)
	if err != nil {
		return nil, err
	}
	for _, l := range links {
		if l.Account == acct && l.Anonymous != uuid.Nil {
			subjects = append(subjects, l.Anonymous)
		}
	}
	return subjects, nil
}

func (b *scopedBackend) ListReadingState(ctx context.Context, userID string, opts activity.ListReadingStateOptions) (activity.ReadingStatePage, error) {
	empty := activity.ReadingStatePage{Items: []activity.ReadingState{}}
	if b.engine.readingStateStore == nil {
		return empty, fmt.Errorf("%w: reading_state", ErrNotConfigured)
	}
	page, err := b.engine.readingStateStore.ListReadingState(ctx, b.scope, userID, opts)
	if page.Items == nil {
		page.Items = []activity.ReadingState{}
	}
	return page, err
}

func (b *scopedBackend) DeleteReadingState(ctx context.Context, userID, contentID string) error {
	if b.engine.readingStateStore == nil {
		return fmt.Errorf("%w: reading_state", ErrNotConfigured)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return fmt.Errorf("%w: %v", activity.ErrInvalid, err)
	}
	cid, err := activity.ValidateContentID(contentID)
	if err != nil {
		return err
	}
	cidUUID := activity.ContentUUID(b.scope, "", cid)
	if cidUUID != uuid.Nil {
		b.engine.dropReadingStateUser(b.scope, uid, cidUUID)
	}
	if err := b.engine.readingStateStore.DeleteReadingState(ctx, b.scope, uid, cid); err != nil {
		return err
	}
	if b.engine.activityForget != nil && cidUUID != uuid.Nil {
		subjects, err := b.resolveUserSubjects(ctx, uid)
		if err != nil {
			return fmt.Errorf("embedded: resolve forget subjects: %w", err)
		}
		if err := b.engine.activityForget.Forget(ctx, b.scope, subjects, "", []uuid.UUID{cidUUID}); err != nil {
			return fmt.Errorf("embedded: forget activity: %w", err)
		}
	}
	if b.engine.rsWebhooks != nil {
		b.engine.rsWebhooks.emitAsync(b.scope, activity.WebhookEventReadingStateDeleted, map[string]any{
			"user_id":    uid,
			"content_id": cid,
		})
	}
	return nil
}

func (b *scopedBackend) ClearReadingState(ctx context.Context, userID, contentKind string) (int64, error) {
	if b.engine.readingStateStore == nil {
		return 0, fmt.Errorf("%w: reading_state", ErrNotConfigured)
	}
	uid, err := behavior.ValidateUserID(userID)
	if err != nil {
		return 0, fmt.Errorf("%w: %v", activity.ErrInvalid, err)
	}
	kind, err := activity.ValidateOptionalContentKind(contentKind)
	if err != nil {
		return 0, err
	}
	b.engine.dropReadingStateUser(b.scope, uid)
	deleted, err := b.engine.readingStateStore.ClearReadingState(ctx, b.scope, uid, kind)
	if err != nil {
		return 0, err
	}
	if b.engine.activityForget != nil {
		subjects, err := b.resolveUserSubjects(ctx, uid)
		if err != nil {
			return deleted, fmt.Errorf("embedded: resolve forget subjects: %w", err)
		}
		if err := b.engine.activityForget.Forget(ctx, b.scope, subjects, kind, nil); err != nil {
			return deleted, fmt.Errorf("embedded: forget activity: %w", err)
		}
	}
	if b.engine.rsWebhooks != nil {
		payload := map[string]any{
			"user_id": uid,
			"cleared": true,
			"deleted": deleted,
		}
		if kind != "" {
			payload["content_kind"] = kind
		}
		b.engine.rsWebhooks.emitAsync(b.scope, activity.WebhookEventReadingStateDeleted, payload)
	}
	return deleted, nil
}

func (b *scopedBackend) ListReadingStateChanges(ctx context.Context, opts activity.ListReadingStateChangesOptions) (activity.ReadingStateChangesPage, error) {
	empty := activity.ReadingStateChangesPage{Changes: []activity.ReadingState{}}
	if b.engine.readingStateStore == nil {
		return empty, fmt.Errorf("%w: reading_state", ErrNotConfigured)
	}
	page, err := b.engine.readingStateStore.ListReadingStateChanges(ctx, b.scope, opts)
	if page.Changes == nil {
		page.Changes = []activity.ReadingState{}
	}
	return page, err
}
