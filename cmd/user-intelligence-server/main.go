// Command user-intelligence-server runs the standalone User Intelligence HTTP
// service backed by PostgreSQL.
package main

import (
	"context"
	"errors"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	userintelligence "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/server"
)

func main() {
	logger := slog.New(slog.NewJSONHandler(os.Stdout, &slog.HandlerOptions{Level: slog.LevelInfo}))
	if err := run(logger); err != nil {
		logger.Error("user-intelligence-server exited with error", "error", err)
		os.Exit(1)
	}
}

func run(logger *slog.Logger) error {
	databaseURL := strings.TrimSpace(os.Getenv("DATABASE_URL"))
	if databaseURL == "" {
		return errors.New("DATABASE_URL is required")
	}
	databaseReadURL := strings.TrimSpace(os.Getenv("DATABASE_READ_URL"))
	schema := strings.TrimSpace(os.Getenv("UI_SCHEMA"))
	if schema == "" {
		schema = userintelligence.DefaultSchema
	}
	listenAddr := strings.TrimSpace(os.Getenv("UI_LISTEN_ADDR"))
	if listenAddr == "" {
		listenAddr = ":8090"
	}
	autoMigrate := true
	if raw := strings.TrimSpace(os.Getenv("UI_AUTO_MIGRATE")); raw != "" {
		parsed, err := strconv.ParseBool(raw)
		if err != nil {
			return errors.New("UI_AUTO_MIGRATE must be a boolean")
		}
		autoMigrate = parsed
	}
	keys, err := server.ParseAPIKeysEnv(os.Getenv("UI_API_KEYS"))
	if err != nil {
		return err
	}
	queryTokenIssuers, err := querytoken.ParseIssuersEnv(os.Getenv("UI_QUERY_TOKEN_ISSUERS"))
	if err != nil {
		return err
	}
	queryTokenKeys, err := querytoken.ParseSigningKeysEnv(os.Getenv("UI_QUERY_TOKEN_KEYS"))
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	pool, err := pgxpool.New(ctx, databaseURL)
	if err != nil {
		return err
	}
	defer pool.Close()

	if err := pool.Ping(ctx); err != nil {
		return err
	}

	var readPool *pgxpool.Pool
	if databaseReadURL != "" {
		readPool, err = pgxpool.New(ctx, databaseReadURL)
		if err != nil {
			return err
		}
		defer readPool.Close()
		if err := readPool.Ping(ctx); err != nil {
			return err
		}
	}

	if autoMigrate {
		logger.Info("running user-intelligence schema migrations", "schema", schema)
		if err := userintelligence.Migrate(ctx, pool, schema); err != nil {
			return err
		}
	}

	srvHandler, err := server.NewPostgres(server.PostgresConfig{
		Pool:              pool,
		ReadPool:          readPool,
		Schema:            schema,
		Keys:              keys,
		QueryTokenIssuers: queryTokenIssuers,
		QueryTokenKeys:    queryTokenKeys,
		Logger:            logger,
	})
	if err != nil {
		return err
	}
	srvHandler.Start()

	httpServer := &http.Server{
		Addr:              listenAddr,
		Handler:           srvHandler,
		ReadHeaderTimeout: 10 * time.Second,
		ReadTimeout:       30 * time.Second,
		WriteTimeout:      30 * time.Second,
		IdleTimeout:       60 * time.Second,
	}

	errCh := make(chan error, 1)
	go func() {
		logger.Info("user-intelligence-server listening", "addr", listenAddr, "schema", schema, "keys", len(keys))
		if err := httpServer.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			errCh <- err
			return
		}
		errCh <- nil
	}()

	select {
	case err := <-errCh:
		drainCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		_ = srvHandler.Close(drainCtx)
		return err
	case <-ctx.Done():
		logger.Info("shutting down user-intelligence-server")
		shutdownCtx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
		defer cancel()
		if err := httpServer.Shutdown(shutdownCtx); err != nil {
			_ = srvHandler.Close(shutdownCtx)
			return err
		}
		_ = srvHandler.Close(shutdownCtx)
		return <-errCh
	}
}
