// Command server is the browser tests' host: the inbox handler on a disposable
// PostgreSQL schema, a stand-in Identify (a bearer user ID is the signed-in
// user), a fixture publisher, a feedback reader and the built fixture page.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"log"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/helpers/notify/webhook"
	"github.com/open-rails/user-intelligence/behavior"
	behaviorpg "github.com/open-rails/user-intelligence/behavior/postgres"
	"github.com/open-rails/user-intelligence/catalog"
	catalogpg "github.com/open-rails/user-intelligence/catalog/postgres"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/feedback"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/journey"
	journeypg "github.com/open-rails/user-intelligence/journey/postgres"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/polls"
	pollspg "github.com/open-rails/user-intelligence/polls/postgres"
	"github.com/open-rails/user-intelligence/querytoken"
)

type fixtureEmailSender struct {
	mu   sync.Mutex
	sent map[string]message.Message
}

func (s *fixtureEmailSender) Send(_ context.Context, m message.Message) error {
	if m.To.Email == "bounce@example.invalid" {
		return message.Refuse("rejected")
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.sent == nil {
		s.sent = map[string]message.Message{}
	}
	s.sent[m.ID] = m
	return nil
}

func (s *fixtureEmailSender) CheckHealth(context.Context) error { return nil }

func (s *fixtureEmailSender) last(id string) (message.Message, bool) {
	s.mu.Lock()
	defer s.mu.Unlock()
	m, ok := s.sent[id]
	return m, ok
}

const scope = "site"

func main() {
	addr := flag.String("addr", "127.0.0.1:4317", "listen address")
	static := flag.String("static", "e2e/.app", "the built fixture page")
	flag.Parse()
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		log.Fatal("set USER_INTELLIGENCE_TEST_URL")
	}
	// Bounded: the test runner stops it, and it stops itself regardless.
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Minute)
	defer cancel()

	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		log.Fatal(err)
	}
	defer pool.Close()
	schema := "crm_browser_" + strings.ToLower(rand.Text())
	defer func() {
		drop, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		if _, err := pool.Exec(drop, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`); err != nil {
			log.Print(err)
		}
	}()
	if err := postgres.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}
	if err := feedbackpg.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}
	if err := outbox.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}
	if err := behaviorpg.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}
	if err := catalogpg.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}
	if err := pollspg.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}
	if err := journeypg.Migrate(ctx, pool, schema); err != nil {
		log.Panic(err)
	}

	emailSender := &fixtureEmailSender{}
	trackingBase := "http://" + *addr + "/api/inbox"
	out, err := outbox.New(outbox.Config{
		Pool:            pool,
		Schema:          schema,
		Scope:           scope,
		Email:           emailSender,
		TrackingBaseURL: trackingBase,
		TrackingSecret:  webhook.NewSecret(),
		JourneySchema:   schema,
	})
	if err != nil {
		log.Fatal(err)
	}
	bstore, err := behaviorpg.New(pool, behaviorpg.Config{Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	catStore, err := catalogpg.New(pool, catalogpg.Config{Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	pollsStore, err := pollspg.New(pool, pollspg.Config{Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	journeyStore, err := journeypg.New(pool, journeypg.Config{Schema: schema})
	if err != nil {
		log.Fatal(err)
	}
	discEngine, err := embedded.NewWithStores(embedded.Stores{
		Behavior: bstore,
		Catalog:  catStore,
	})
	if err != nil {
		log.Fatal(err)
	}
	qtKey := querytoken.SigningKey{
		Scope:  scope,
		Secret: []byte("e2e-browser-fixture-query-token-secret-012345"),
		Name:   "e2e-v1",
	}
	qtSigner, err := querytoken.NewSigner(qtKey)
	if err != nil {
		log.Fatal(err)
	}
	qtVerifier, err := querytoken.NewVerifier(qtKey)
	if err != nil {
		log.Fatal(err)
	}

	in, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Outbox: out, Producers: []inbox.Producer{
		{Name: "application", Origin: notify.OriginScope{System: "application", Scope: "browser"}, Visibility: notify.VisibilityTenant},
	}})
	if err != nil {
		log.Fatal(err)
	}
	publisher, err := in.Publisher(scope, "application")
	if err != nil {
		log.Fatal(err)
	}
	identify := func(r *http.Request) (inbox.Viewer, error) {
		user, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || user == "" {
			return inbox.Viewer{}, inbox.ErrUnauthenticated
		}
		return inbox.Viewer{Scope: scope, UserID: user}, nil
	}

	// The fixture's producer orders its changes by one counter.
	var sequences atomic.Int64
	mux := http.NewServeMux()
	mux.Handle("/api/inbox/", http.StripPrefix("/api/inbox", in.Handler(identify)))
	identifyOperator := func(r *http.Request) (outbox.Operator, error) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			return outbox.Operator{}, outbox.ErrUnauthenticated
		}
		if tok != "operator" {
			return outbox.Operator{}, outbox.ErrForbidden
		}
		return outbox.Operator{Scope: scope}, nil
	}
	mux.Handle("/api/admin/email-analytics/", http.StripPrefix("/api/admin/email-analytics", in.EmailAnalyticsHandler(identifyOperator)))
	identifyPollsAdmin := func(r *http.Request) (polls.Viewer, error) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			return polls.Viewer{}, polls.ErrUnauthenticated
		}
		if tok != "operator" {
			return polls.Viewer{}, polls.ErrForbidden
		}
		return polls.Viewer{Scope: scope}, nil
	}
	mux.Handle("/api/admin/user-polls/", http.StripPrefix("/api/admin/user-polls", polls.AdminHandler(pollsStore, identifyPollsAdmin)))
	identifyJourneyAdmin := func(r *http.Request) (journey.Operator, error) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			return journey.Operator{}, journey.ErrUnauthenticated
		}
		if tok == "viewer" {
			return journey.Operator{Scope: scope, ReadOnly: true}, nil
		}
		if tok != "operator" {
			return journey.Operator{}, journey.ErrForbidden
		}
		return journey.Operator{Scope: scope}, nil
	}
	mux.Handle("/api/admin/journey/", http.StripPrefix("/api/admin/journey", journey.AdminHandler(journeyStore, identifyJourneyAdmin)))
	identifyBehaviorAdmin := func(r *http.Request) (behavior.Operator, error) {
		tok, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer ")
		if !ok || tok == "" {
			return behavior.Operator{}, behavior.ErrUnauthenticated
		}
		if tok != "operator" {
			return behavior.Operator{}, behavior.ErrForbidden
		}
		return behavior.Operator{Scope: scope}, nil
	}
	mux.Handle("/api/admin/search-analytics/", http.StripPrefix("/api/admin/search-analytics", behavior.AdminAnalyticsHandler(bstore, identifyBehaviorAdmin)))
	identifyEvents := func(r *http.Request) (behavior.Viewer, error) {
		if user, ok := strings.CutPrefix(r.Header.Get("Authorization"), "Bearer "); ok && user != "" {
			return behavior.Viewer{Scope: scope, UserID: user}, nil
		}
		return behavior.Viewer{Scope: scope}, nil
	}
	mux.Handle("/api/v1/", http.StripPrefix("/api/v1", behavior.Handler(bstore, identifyEvents)))
	mux.Handle("/api/v1/intelligence/", http.StripPrefix("/api/v1/intelligence", discEngine.DiscoveryHandler(qtVerifier)))
	mux.HandleFunc("POST /__fixture/catalog", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Items []catalog.Item `json:"items"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 1<<20)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if err := catStore.Upsert(r.Context(), scope, req.Items...); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /__fixture/query-token", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			System           string          `json:"system,omitempty"`
			UserID           string          `json:"user_id,omitempty"`
			AnonymousID      string          `json:"anonymous_id,omitempty"`
			ForcedFilters    *catalog.Filter `json:"forced_filters,omitempty"`
			AllowedEndpoints []string        `json:"allowed_endpoints,omitempty"`
			Expired          bool            `json:"expired,omitempty"`
		}
		if r.Body != nil && r.ContentLength != 0 {
			if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 16384)).Decode(&req); err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
		}
		claims := querytoken.Claims{
			Scope:            scope,
			System:           req.System,
			UserID:           req.UserID,
			AnonymousID:      req.AnonymousID,
			ForcedFilters:    req.ForcedFilters,
			AllowedEndpoints: req.AllowedEndpoints,
		}
		if req.Expired {
			past := time.Now().UTC().Add(-10 * time.Minute)
			claims.IssuedAt = past.Add(-5 * time.Minute).Unix()
			claims.ExpiresAt = past.Unix()
		}
		tok, err := qtSigner.Sign(claims)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]string{"token": tok})
	})
	mux.HandleFunc("GET /__fixture/events", func(w http.ResponseWriter, r *http.Request) {
		user := strings.TrimSpace(r.URL.Query().Get("user"))
		if user == "" {
			http.Error(w, "user query parameter is required", http.StatusBadRequest)
			return
		}
		events, err := bstore.ListByUser(r.Context(), scope, user, behavior.ListOptions{Limit: 100})
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		if events == nil {
			events = []behavior.Event{}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(events)
	})
	mux.HandleFunc("POST /__fixture/email", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID        string
			UserID    string
			Email     string
			Category  string
			Title     string
			LinkURL   string
			Sensitive bool
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		m := message.Message{
			ID:        req.ID,
			To:        message.Recipient{UserID: req.UserID, Email: req.Email},
			Category:  req.Category,
			Title:     req.Title,
			Body:      "Fixture message body.",
			Sensitive: req.Sensitive,
		}
		if req.LinkURL != "" {
			m.Link = &message.Link{Label: "Take action", URL: req.LinkURL}
		}
		_ = out.Email().Send(r.Context(), m)
		if !req.Sensitive {
			if _, err := out.Process(r.Context()); err != nil {
				http.Error(w, err.Error(), http.StatusInternalServerError)
				return
			}
		}
		resp := struct {
			OpenURL  string `json:"open_url"`
			ClickURL string `json:"click_url"`
		}{}
		if delivered, ok := emailSender.last(req.ID); ok {
			if px := delivered.Value(outbox.FieldTrackingPixel); px != "" {
				resp.OpenURL = strings.TrimPrefix(px, "http://"+*addr)
			}
			if delivered.Link != nil && strings.HasPrefix(delivered.Link.URL, trackingBase) {
				resp.ClickURL = strings.TrimPrefix(delivered.Link.URL, "http://"+*addr)
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(resp)
	})
	mux.HandleFunc("POST /__fixture/conversion", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			UserID     string
			ExternalID string
			EventType  string
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 4096)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		props := map[string]any{}
		if req.EventType != "" {
			props["event_type"] = req.EventType
		}
		if _, err := bstore.Record(r.Context(), behavior.EventInput{
			Scope:          scope,
			Event:          behavior.KindCheckoutPaid,
			UserID:         req.UserID,
			IdempotencyKey: req.ExternalID,
			Properties:     props,
		}); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /__fixture/journey-event", func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			Event       string         `json:"event"`
			UserID      string         `json:"user_id,omitempty"`
			AnonymousID string         `json:"anonymous_id,omitempty"`
			ItemID      string         `json:"item_id,omitempty"`
			Surface     string         `json:"surface,omitempty"`
			RequestID   string         `json:"request_id,omitempty"`
			Position    *int           `json:"position,omitempty"`
			ResultCount *int           `json:"result_count,omitempty"`
			SignedIn    bool           `json:"signed_in,omitempty"`
			Path        string         `json:"path,omitempty"`
			ProductKey  string         `json:"product_key,omitempty"`
			OccurredAt  string         `json:"occurred_at,omitempty"`
			Properties  map[string]any `json:"properties,omitempty"`
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&req); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var occurredAt time.Time
		if req.OccurredAt != "" {
			t, err := time.Parse(time.RFC3339Nano, req.OccurredAt)
			if err != nil {
				http.Error(w, err.Error(), http.StatusBadRequest)
				return
			}
			occurredAt = t.UTC()
		}
		if _, err := bstore.Record(r.Context(), behavior.EventInput{
			Scope:       scope,
			Event:       behavior.Kind(req.Event),
			UserID:      req.UserID,
			AnonymousID: req.AnonymousID,
			ItemID:      req.ItemID,
			Surface:     req.Surface,
			RequestID:   req.RequestID,
			Position:    req.Position,
			ResultCount: req.ResultCount,
			SignedIn:    req.SignedIn,
			Path:        req.Path,
			ProductKey:  req.ProductKey,
			OccurredAt:  occurredAt,
			Properties:  req.Properties,
		}); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("POST /__fixture/notification", func(w http.ResponseWriter, r *http.Request) {
		var n struct {
			UserID, ID string
			Withdrawn  bool
			Data       json.RawMessage
		}
		if err := json.NewDecoder(http.MaxBytesReader(w, r.Body, 8192)).Decode(&n); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		sequence := sequences.Add(1)
		if n.Withdrawn {
			err = publisher.Withdraw(r.Context(), []hnotify.Withdrawal{{RecipientID: n.UserID, ID: n.ID, Sequence: sequence}})
		} else {
			err = publisher.Publish(r.Context(), []hnotify.Publication{{RecipientID: n.UserID, ID: n.ID, Sequence: sequence,
				Kind: "export.ready", Data: n.Data, CreatedAt: time.Unix(1700000000, 0)}})
		}
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		w.WriteHeader(http.StatusNoContent)
	})
	mux.HandleFunc("GET /__fixture/feedback", func(w http.ResponseWriter, r *http.Request) {
		store, err := in.Feedback(scope)
		if err == nil {
			var page feedback.Page
			if page, err = store.List(r.Context(), feedback.ListOptions{CustomerID: r.URL.Query().Get("user"), Limit: 100}); err == nil {
				w.Header().Set("Content-Type", "application/json")
				_ = json.NewEncoder(w).Encode(page.Answers)
				return
			}
		}
		http.Error(w, err.Error(), http.StatusBadRequest)
	})
	mux.Handle("/", http.FileServer(http.Dir(*static)))

	srv := &http.Server{Addr: *addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutdown)
	}()
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		log.Print(err)
	}
}
