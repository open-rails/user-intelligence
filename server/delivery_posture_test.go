package server_test

import (
	"context"
	"crypto/rand"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/open-rails/helpers/message/email"
	"github.com/open-rails/helpers/smtp"
	"github.com/open-rails/helpers/smtp/smtptest"
	ui "github.com/open-rails/user-intelligence"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/server"
)

func TestDeliveryHoldReleaseDiscardParityStandaloneAndEmbedded(t *testing.T) {
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL server/embedded delivery parity test")
	}

	runMode := func(t *testing.T, mode string) {
		t.Helper()
		ctx := t.Context()
		pool, err := pgxpool.New(ctx, dsn)
		if err != nil {
			t.Fatalf("pgxpool.New: %v", err)
		}
		schema := "crm_deliv_parity_" + strings.ToLower(rand.Text())
		t.Cleanup(func() {
			cctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			_, _ = pool.Exec(cctx, `DROP SCHEMA IF EXISTS `+pgx.Identifier{schema}.Sanitize()+` CASCADE`)
			pool.Close()
		})
		if err := ui.Migrate(ctx, pool, schema); err != nil {
			t.Fatalf("ui.Migrate: %v", err)
		}

		smtpSrv := smtptest.Start(t, smtptest.Options{})
		transport, err := smtp.New(smtp.Config{Host: smtpSrv.Host, Port: smtpSrv.Port, From: "Shop <support@shop.example>"})
		if err != nil {
			t.Fatalf("smtp.New: %v", err)
		}
		mailSender, err := email.New(email.Config{Transport: transport, Brand: email.Brand{Name: "Shop"}})
		if err != nil {
			t.Fatalf("email.New: %v", err)
		}

		ob, err := outbox.New(outbox.Config{
			Pool:         pool,
			Schema:       schema,
			Scope:        "site-parity",
			Email:        mailSender,
			DeliveryMode: outbox.DeliveryModeHold,
		})
		if err != nil {
			t.Fatalf("outbox.New: %v", err)
		}

		var cli *client.Client
		switch mode {
		case "standalone":
			srv, err := server.NewPostgres(server.PostgresConfig{
				Pool:   pool,
				Schema: schema,
				Outbox: ob,
				Keys: []server.APIKey{
					{Secret: "admin_secret_1234567890", Scope: "site-parity", Role: server.RoleAdmin, Name: "admin"},
				},
			})
			if err != nil {
				t.Fatalf("server.NewPostgres: %v", err)
			}
			ts := httptest.NewServer(srv)
			t.Cleanup(ts.Close)
			cli, err = client.New(client.Config{
				BaseURL:       ts.URL,
				APIKey:        "admin_secret_1234567890",
				ExpectedScope: "site-parity",
			})
			if err != nil {
				t.Fatalf("client.New: %v", err)
			}
		case "embedded":
			eng, err := embedded.New(ctx, embedded.Config{
				Schema:         schema,
				SkipMigrations: true,
			}, embedded.Deps{
				Postgres: pool,
				Outbox:   ob,
			})
			if err != nil {
				t.Fatalf("embedded.New: %v", err)
			}
			cli = eng.Scope("site-parity")
		}

		const userID = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
		for i, id := range []string{"d1", "d2", "d3"} {
			res, err := cli.DispatchOutreach(ctx, client.DispatchOutreachRequest{
				ID:             id,
				UserID:         userID,
				Channel:        client.ChannelEmail,
				Category:       "openrails.receipt",
				Classification: outbox.ClassificationTransactional,
				Destination:    "alice@example.com",
				Title:          "Receipt " + id,
				Body:           "Body " + string(rune('1'+i)),
			})
			if err != nil {
				t.Fatalf("DispatchOutreach(%s): %v", id, err)
			}
			if res.Decision != client.DecisionHeld {
				t.Fatalf("DispatchOutreach(%s) decision = %q, want %q", id, res.Decision, client.DecisionHeld)
			}
		}

		page, err := cli.ListDeliveries(ctx, client.ListDeliveriesOptions{Status: client.StatusHeld})
		if err != nil || len(page.Items) != 3 {
			t.Fatalf("ListDeliveries(held): len=%d err=%v", len(page.Items), err)
		}

		// Discard first, release second by ID, release remaining with All=true.
		discarded, err := cli.DiscardDeliveries(ctx, client.DiscardDeliveriesRequest{
			IDs:    []string{page.Items[0].ID},
			Reason: "dry_run_discard",
		})
		if err != nil || discarded != 1 {
			t.Fatalf("DiscardDeliveries: discarded=%d err=%v", discarded, err)
		}

		released, err := cli.ReleaseDeliveries(ctx, client.ReleaseDeliveriesRequest{
			IDs: []string{page.Items[1].ID},
		})
		if err != nil || released != 1 {
			t.Fatalf("ReleaseDeliveries(id): released=%d err=%v", released, err)
		}

		releasedAll, err := cli.ReleaseDeliveries(ctx, client.ReleaseDeliveriesRequest{
			All:     true,
			Channel: client.ChannelEmail,
		})
		if err != nil || releasedAll != 1 {
			t.Fatalf("ReleaseDeliveries(all): released=%d err=%v", releasedAll, err)
		}

		claimed, err := ob.Process(ctx)
		if err != nil || claimed != 2 || len(smtpSrv.Messages()) != 2 {
			t.Fatalf("Process: claimed=%d sent=%d err=%v", claimed, len(smtpSrv.Messages()), err)
		}

		discPage, err := cli.ListDeliveries(ctx, client.ListDeliveriesOptions{Status: client.StatusDiscarded})
		if err != nil || len(discPage.Items) != 1 || discPage.Items[0].Error != "dry_run_discard" {
			t.Fatalf("ListDeliveries(discarded): %+v err=%v", discPage.Items, err)
		}
	}

	t.Run("standalone", func(t *testing.T) { runMode(t, "standalone") })
	t.Run("embedded", func(t *testing.T) { runMode(t, "embedded") })
}
