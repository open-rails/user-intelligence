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
	"sync/atomic"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	hnotify "github.com/open-rails/helpers/notify"
	"github.com/open-rails/user-intelligence/feedback"
	feedbackpg "github.com/open-rails/user-intelligence/feedback/postgres"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/notify/postgres"
)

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

	in, err := inbox.New(inbox.Config{Pool: pool, Schema: schema, Producers: []inbox.Producer{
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
