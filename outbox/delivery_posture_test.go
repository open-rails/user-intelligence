package outbox_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message"
	"github.com/open-rails/helpers/smtp/smtptest"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/outbox"
)

func TestMessageHoldAtAdmissionAndClaim(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})
	billing := notify.OriginScope{System: "openrails", Scope: "merchant"}
	readOnly := false
	cfg := outbox.Config{Pool: pool, Schema: schema, Scope: "tenant", Email: sender,
		HoldMessage: func(ctx context.Context, m outbox.DeliveryMessage) bool {
			if m.Channel != outbox.ChannelEmail || m.Origin != billing {
				return false
			}
			ctx, cancel := context.WithTimeout(ctx, time.Second)
			defer cancel()
			var hold bool
			must(t, pool.QueryRow(ctx, "SELECT $1::boolean", readOnly).Scan(&hold))
			return hold
		},
	}
	admission, _ := newOutbox(t, cfg)
	worker, err := outbox.New(cfg)
	must(t, err)
	queue := func(id string, origin notify.OriginScope) {
		t.Helper()
		msg := receipt(id)
		hold := admission.ShouldHold(ctx, outbox.DeliveryMessage{Scope: "tenant", Channel: outbox.ChannelEmail, ID: id, Category: msg.Category, UserID: msg.To.UserID, Origin: origin})
		must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
			return admission.QueueNoticeTx(ctx, tx, outbox.ChannelEmail, msg, origin, hold)
		}))
	}
	rows := func(status string) []outbox.Record {
		t.Helper()
		page, err := worker.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: status})
		must(t, err)
		return page.Items
	}
	process := func(want int) {
		t.Helper()
		n, err := worker.Process(ctx)
		must(t, err)
		if n != want {
			t.Fatalf("claimed %d, want %d", n, want)
		}
	}
	queue("before_readonly", billing)
	if got := rows(outbox.StatusQueued); len(got) != 1 {
		t.Fatalf("expected one queued billing email, got %+v", got)
	}
	readOnly = true
	queue("during_readonly", billing)
	if got := rows(outbox.StatusHeld); len(got) != 1 {
		t.Fatalf("expected one held billing email at admission, got %+v", got)
	}
	queue("unrelated", notify.OriginScope{System: "content", Scope: "merchant"})
	queue("other_merchant", notify.OriginScope{System: "openrails", Scope: "other"})
	process(3)
	if got := rows(outbox.StatusHeld); len(got) != 2 || got[0].Attempts != 0 || got[1].Attempts != 0 {
		t.Fatalf("expected two held billing emails with no delivery attempts, got %+v", got)
	}
	if got := srv.Wait(t, 2, 5*time.Second); len(got) != 2 {
		t.Fatalf("expected both unrelated emails to go out, sent %d", len(got))
	}
	readOnly = false
	process(0)
	released, err := worker.ReleaseAll(ctx, "tenant", outbox.ReleaseFilter{})
	must(t, err)
	if released != 2 {
		t.Fatalf("released %d, want 2", released)
	}
	process(2)
	srv.Wait(t, 4, 5*time.Second)
}

func TestDeliveryModeHoldStaticAndDynamic(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})

	// Static DeliveryModeHold: Send, QueueTx, and Dispatch all persist status='held',
	// due_at=NULL, and worker.Process sends zero emails.
	o, _ := newOutbox(t, outbox.Config{
		Pool:         pool,
		Schema:       schema,
		Scope:        "site-hold",
		Email:        sender,
		DeliveryMode: outbox.DeliveryModeHold,
	})

	must(t, o.Email().Send(ctx, receipt("hold_send_1")))

	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return o.QueueTx(ctx, tx, outbox.ChannelEmail, receipt("hold_tx_1"))
	}))

	dispRes, err := o.Dispatch(ctx, "site-hold", outbox.DispatchRequest{
		ID:             "hold_disp_1",
		UserID:         ana,
		Channel:        outbox.ChannelEmail,
		Category:       "openrails.receipt",
		Classification: outbox.ClassificationTransactional,
		Destination:    "ana@example.com",
		Title:          "Dispatched while held",
		Body:           "Held body",
	})
	must(t, err)
	if dispRes.Decision != outbox.DecisionHeld || dispRes.DeliveryID == "" {
		t.Fatalf("Dispatch in hold mode = %+v, want decision=held with delivery_id", dispRes)
	}

	// Sensitive message in hold mode must NEVER send or store address/content.
	sensitiveMsg := message.Message{
		ID:        "hold_otp_1",
		Sensitive: true,
		To:        message.Recipient{UserID: ana, Email: "ana@example.com"},
		Category:  "auth.otp",
		Title:     "Your secret code is 987654",
		Body:      "Do not share 987654",
	}
	if err := o.Email().Send(ctx, sensitiveMsg); !errors.Is(err, outbox.ErrDeliveryHeld) {
		t.Fatalf("sensitive Send in hold mode = %v, want ErrDeliveryHeld", err)
	}
	var sensStatus string
	var sensAddr, sensContent *string
	must(t, pool.QueryRow(ctx,
		`SELECT status, address, content::text FROM `+pgx.Identifier{schema, "outbox"}.Sanitize()+` WHERE scope='site-hold' AND message_id='hold_otp_1'`,
	).Scan(&sensStatus, &sensAddr, &sensContent))
	if sensStatus != outbox.StatusDiscarded || sensAddr != nil || sensContent != nil {
		t.Fatalf("sensitive row in hold mode: status=%q addr=%v content=%v, want discarded with NULL addr/content", sensStatus, sensAddr, sensContent)
	}

	// Verify all three non-sensitive rows are held with due_at IS NULL.
	var heldCount, nonNullDue int
	must(t, pool.QueryRow(ctx,
		`SELECT count(*) FILTER (WHERE status='held'), count(*) FILTER (WHERE status='held' AND due_at IS NOT NULL) FROM `+pgx.Identifier{schema, "outbox"}.Sanitize()+` WHERE scope='site-hold'`,
	).Scan(&heldCount, &nonNullDue))
	if heldCount != 3 || nonNullDue != 0 {
		t.Fatalf("held=%d nonNullDue=%d, want 3 and 0", heldCount, nonNullDue)
	}

	// Process sends ZERO emails while rows are held.
	claimed, err := o.Process(ctx)
	must(t, err)
	if claimed != 0 || len(srv.Messages()) != 0 {
		t.Fatalf("Process while held: claimed=%d received=%d, want 0 and 0", claimed, len(srv.Messages()))
	}

	// Dynamic DeliveryModeOf per scope: site-ro is held, site-live sends immediately.
	var mu sync.Mutex
	modes := map[string]outbox.DeliveryMode{
		"site-ro":   outbox.DeliveryModeHold,
		"site-live": outbox.DeliveryModeLive,
	}
	dyn, _ := newOutbox(t, outbox.Config{
		Pool:             pool,
		Schema:           schema,
		ProcessAllScopes: true,
		Email:            sender,
		DeliveryModeOf: func(_ context.Context, scope string) (outbox.DeliveryMode, error) {
			mu.Lock()
			defer mu.Unlock()
			return modes[scope], nil
		},
	})
	roScope, err := dyn.ForScope("site-ro")
	must(t, err)
	liveScope, err := dyn.ForScope("site-live")
	must(t, err)

	must(t, roScope.Email().Send(ctx, receipt("dyn_ro_1")))
	must(t, liveScope.Email().Send(ctx, receipt("dyn_live_1")))

	claimed, err = dyn.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 1 {
		t.Fatalf("dynamic Process: claimed=%d received=%d, want 1 and 1", claimed, len(srv.Messages()))
	}
	roHeld, err := roScope.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(roHeld.Items) != 1 || roHeld.Items[0].MessageID != "dyn_ro_1" {
		t.Fatalf("site-ro held rows = %+v, want dyn_ro_1", roHeld.Items)
	}

	// Flip site-ro to live dynamically; new sends are queued and delivered while old held row stays held.
	mu.Lock()
	modes["site-ro"] = outbox.DeliveryModeLive
	mu.Unlock()
	must(t, roScope.Email().Send(ctx, receipt("dyn_ro_2")))
	claimed, err = dyn.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 2 {
		t.Fatalf("after flip Process: claimed=%d received=%d, want 1 and 2", claimed, len(srv.Messages()))
	}
}

func TestReleaseReleaseAllDiscardAndScopeIsolation(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})

	o, _ := newOutbox(t, outbox.Config{
		Pool:         pool,
		Schema:       schema,
		Scope:        "site-a",
		Email:        sender,
		DeliveryMode: outbox.DeliveryModeHold,
	})
	otherScope, err := o.ForScope("site-b")
	must(t, err)

	m1 := receipt("rel_1")
	m1.Category = "openrails.receipt"
	m2 := receipt("rel_2")
	m2.Category = "openrails.renewal"
	m3 := receipt("rel_3")
	m3.Category = "openrails.renewal"
	m4 := receipt("rel_4")
	m4.Category = "openrails.receipt"

	must(t, o.Email().Send(ctx, m1))
	must(t, o.Email().Send(ctx, m2))
	must(t, o.Email().Send(ctx, m3))
	must(t, o.Email().Send(ctx, m4))
	must(t, otherScope.Email().Send(ctx, receipt("other_scope_1")))

	heldPage, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(heldPage.Items) != 4 {
		t.Fatalf("held count = %d, want 4", len(heldPage.Items))
	}
	idByMsg := map[string]string{}
	for _, item := range heldPage.Items {
		idByMsg[item.MessageID] = item.ID
	}

	otherHeld, err := otherScope.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(otherHeld.Items) != 1 {
		t.Fatalf("site-b held count = %d, want 1", len(otherHeld.Items))
	}

	// Cross-scope Release/Discard must affect 0 rows.
	n, err := o.Release(ctx, "site-a", []string{otherHeld.Items[0].ID})
	must(t, err)
	if n != 0 {
		t.Fatalf("cross-scope Release = %d, want 0", n)
	}
	n, err = o.Discard(ctx, "site-a", []string{otherHeld.Items[0].ID}, "wrong scope")
	must(t, err)
	if n != 0 {
		t.Fatalf("cross-scope Discard = %d, want 0", n)
	}

	// Release explicit ID (rel_1) and deliver it.
	n, err = o.Release(ctx, "site-a", []string{idByMsg["rel_1"]})
	must(t, err)
	if n != 1 {
		t.Fatalf("Release(rel_1) = %d, want 1", n)
	}
	claimed, err := o.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 1 {
		t.Fatalf("after Release(rel_1): claimed=%d received=%d, want 1 and 1", claimed, len(srv.Messages()))
	}

	// Discard rel_4 (held) with reason.
	n, err = o.Discard(ctx, "site-a", []string{idByMsg["rel_4"]}, "operator dry-run discard")
	must(t, err)
	if n != 1 {
		t.Fatalf("Discard(rel_4) = %d, want 1", n)
	}
	discPage, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusDiscarded})
	must(t, err)
	if len(discPage.Items) != 1 || discPage.Items[0].ID != idByMsg["rel_4"] || discPage.Items[0].Error != "operator dry-run discard" {
		t.Fatalf("discarded page = %+v", discPage.Items)
	}

	// ReleaseAll filtered by category="openrails.renewal" with Limit=1 releases 1, then remaining 1.
	n, err = o.ReleaseAll(ctx, "site-a", outbox.ReleaseFilter{Category: "openrails.renewal", Limit: 1})
	must(t, err)
	if n != 1 {
		t.Fatalf("ReleaseAll(limit=1) = %d, want 1", n)
	}
	n, err = o.ReleaseAll(ctx, "site-a", outbox.ReleaseFilter{Category: "openrails.renewal"})
	must(t, err)
	if n != 1 {
		t.Fatalf("ReleaseAll(remaining) = %d, want 1", n)
	}

	// Discard a queued row before Process runs -> only 1 of the 2 released rows sends.
	queuedPage, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusQueued})
	must(t, err)
	if len(queuedPage.Items) != 2 {
		t.Fatalf("queued count = %d, want 2", len(queuedPage.Items))
	}
	n, err = o.Discard(ctx, "site-a", []string{queuedPage.Items[0].ID}, "canceled before send")
	must(t, err)
	if n != 1 {
		t.Fatalf("Discard(queued) = %d, want 1", n)
	}

	claimed, err = o.Process(ctx)
	must(t, err)
	if claimed != 1 || len(srv.Messages()) != 2 {
		t.Fatalf("after filtered ReleaseAll + Discard: claimed=%d received=%d, want 1 and 2", claimed, len(srv.Messages()))
	}

	// site-b held row is still untouched.
	otherHeld, err = otherScope.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(otherHeld.Items) != 1 {
		t.Fatalf("site-b held count after site-a ops = %d, want 1", len(otherHeld.Items))
	}
}

func TestCancelTxCancelsHeldRowsAndRetentionNeverExpiresHeld(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	_, sender := mail(t, smtptest.Options{})

	o, clk := newOutbox(t, outbox.Config{
		Pool:         pool,
		Schema:       schema,
		Scope:        "site",
		Email:        sender,
		DeliveryMode: outbox.DeliveryModeHold,
		Retain:       24 * time.Hour,
		Poll:         20 * time.Millisecond,
	})

	must(t, o.Email().Send(ctx, receipt("notice:1:1")))
	must(t, o.Email().Send(ctx, receipt("notice:2:1")))
	must(t, o.Email().Send(ctx, receipt("notice:3:1")))

	// CancelTx cancels held rows matching prefix.
	must(t, pgx.BeginFunc(ctx, pool, func(tx pgx.Tx) error {
		return o.CancelTx(ctx, tx, ana, "notice:1:")
	}))

	held, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 2 {
		t.Fatalf("after CancelTx held count = %d, want 2", len(held.Items))
	}
	var discID string
	for _, r := range held.Items {
		if r.MessageID == "notice:3:1" {
			discID = r.ID
		}
	}
	_, err = o.Discard(ctx, "site", []string{discID}, "old discard")
	must(t, err)

	// Advance clock well past Retain and run worker retention pass.
	clk.Add(48 * time.Hour)
	runCtx, cancel := context.WithTimeout(ctx, 120*time.Millisecond)
	defer cancel()
	_ = o.Run(runCtx)

	// Held row (notice:2:1) MUST still exist; discarded row (notice:3:1) MUST be expired.
	held, err = o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 1 || held.Items[0].MessageID != "notice:2:1" {
		t.Fatalf("held rows after retention = %+v, want notice:2:1 preserved", held.Items)
	}
	disc, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusDiscarded})
	must(t, err)
	if len(disc.Items) != 0 {
		t.Fatalf("discarded rows after retention = %+v, want 0 (expired)", disc.Items)
	}
}

func TestTransactionalRateCapSnoozesAndDeliversAfterWindow(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})

	o, clk := newOutbox(t, outbox.Config{
		Pool:   pool,
		Schema: schema,
		Scope:  "site",
		Email:  sender,
		TransactionalRateCap: &outbox.FrequencyCap{
			MaxSends: 2,
			Window:   time.Hour,
		},
	})

	// Enqueue 4 transactional emails for ana in a burst.
	for i := range 4 {
		m := receipt("burst_" + string(rune('a'+i)))
		must(t, o.Email().Send(ctx, m))
	}

	// First Process: 2 send immediately, 2 are snoozed past the 1h window (not failed/dropped).
	claimed, err := o.Process(ctx)
	must(t, err)
	if claimed != 4 {
		t.Fatalf("first Process claimed = %d, want 4", claimed)
	}
	if got := len(srv.Messages()); got != 2 {
		t.Fatalf("first Process sent = %d, want 2", got)
	}

	queued, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusQueued})
	must(t, err)
	if len(queued.Items) != 2 {
		t.Fatalf("snoozed queued count = %d, want 2", len(queued.Items))
	}
	for _, r := range queued.Items {
		if r.Attempts != 0 {
			t.Fatalf("snoozed row %s burned attempts = %d, want 0", r.MessageID, r.Attempts)
		}
	}

	// 30 minutes later: still snoozed, nothing claimed.
	clk.Add(30 * time.Minute)
	claimed, err = o.Process(ctx)
	must(t, err)
	if claimed != 0 || len(srv.Messages()) != 2 {
		t.Fatalf("mid-window Process: claimed=%d sent=%d, want 0 and 2", claimed, len(srv.Messages()))
	}

	// Advance past the 1h window: remaining 2 send cleanly!
	clk.Add(31 * time.Minute)
	claimed, err = o.Process(ctx)
	must(t, err)
	if claimed != 2 || len(srv.Messages()) != 4 {
		t.Fatalf("post-window Process: claimed=%d sent=%d, want 2 and 4", claimed, len(srv.Messages()))
	}
}

func TestMaxQueueAgeDropsStaleQueuedButNotJustReleasedHeld(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})

	var mode = outbox.DeliveryModeLive
	o, clk := newOutbox(t, outbox.Config{
		Pool:        pool,
		Schema:      schema,
		Scope:       "site",
		Email:       sender,
		MaxQueueAge: time.Hour,
		DeliveryModeOf: func(context.Context, string) (outbox.DeliveryMode, error) {
			return mode, nil
		},
	})

	// 1. Live queued row sits un-processed for 2h (> MaxQueueAge) -> aborted.
	must(t, o.Email().Send(ctx, receipt("stale_live")))

	// 2. Held row created at same time, sits held for 2h, then released just before Process -> MUST deliver.
	mode = outbox.DeliveryModeHold
	must(t, o.Email().Send(ctx, receipt("long_held")))

	clk.Add(2 * time.Hour)

	held, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusHeld})
	must(t, err)
	if len(held.Items) != 1 {
		t.Fatalf("held count = %d, want 1", len(held.Items))
	}
	n, err := o.Release(ctx, "site", []string{held.Items[0].ID})
	must(t, err)
	if n != 1 {
		t.Fatalf("Release = %d, want 1", n)
	}

	claimed, err := o.Process(ctx)
	must(t, err)
	if claimed != 2 {
		t.Fatalf("claimed = %d, want 2", claimed)
	}
	if got := len(srv.Messages()); got != 1 {
		t.Fatalf("sent = %d, want 1 (only long_held after release)", got)
	}

	aborted, err := o.ListDeliveries(ctx, outbox.ListDeliveriesOptions{Status: outbox.StatusAborted})
	must(t, err)
	if len(aborted.Items) != 1 || aborted.Items[0].MessageID != "stale_live" || !strings.Contains(aborted.Items[0].Error, "max_queue_age") {
		t.Fatalf("aborted = %+v, want stale_live with max_queue_age", aborted.Items)
	}
}

func TestOperatorHTTPHoldReleaseDiscard(t *testing.T) {
	ctx := t.Context()
	pool, schema := database(t)
	srv, sender := mail(t, smtptest.Options{})

	o, _ := newOutbox(t, outbox.Config{
		Pool:         pool,
		Schema:       schema,
		Scope:        "site",
		Email:        sender,
		DeliveryMode: outbox.DeliveryModeHold,
	})

	must(t, o.Email().Send(ctx, receipt("http_1")))
	must(t, o.Email().Send(ctx, receipt("http_2")))
	must(t, o.Email().Send(ctx, receipt("http_3")))

	identify := func(r *http.Request) (outbox.Operator, error) {
		switch r.Header.Get("Authorization") {
		case "Bearer op-token":
			return outbox.Operator{Scope: "site"}, nil
		case "Bearer forbidden-token":
			return outbox.Operator{}, outbox.ErrForbidden
		default:
			return outbox.Operator{}, outbox.ErrUnauthenticated
		}
	}
	ts := httptest.NewServer(o.AnalyticsHandler(identify))
	t.Cleanup(ts.Close)

	doJSON := func(method, path, token string, body any) *http.Response {
		t.Helper()
		var buf bytes.Buffer
		if body != nil {
			must(t, json.NewEncoder(&buf).Encode(body))
		}
		req, err := http.NewRequestWithContext(ctx, method, ts.URL+path, &buf)
		must(t, err)
		if token != "" {
			req.Header.Set("Authorization", "Bearer "+token)
		}
		if body != nil {
			req.Header.Set("Content-Type", "application/json")
		}
		resp, err := http.DefaultClient.Do(req)
		must(t, err)
		return resp
	}

	// Auth checks.
	resp := doJSON(http.MethodPost, "/deliveries/release", "", map[string]any{"all": true})
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("unauth release = %d, want 401", resp.StatusCode)
	}
	resp = doJSON(http.MethodPost, "/deliveries/discard", "forbidden-token", map[string]any{"ids": []string{"00000000-0000-0000-0000-000000000000"}})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("forbidden discard = %d, want 403", resp.StatusCode)
	}

	// GET /deliveries?status=held
	resp = doJSON(http.MethodGet, "/deliveries?status=held", "op-token", nil)
	var page outbox.DeliveryPage
	must(t, json.NewDecoder(resp.Body).Decode(&page))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(page.Items) != 3 {
		t.Fatalf("GET /deliveries?status=held: status=%d len=%d", resp.StatusCode, len(page.Items))
	}

	// Validation error: both ids and all.
	resp = doJSON(http.MethodPost, "/deliveries/release", "op-token", map[string]any{
		"ids": []string{page.Items[0].ID},
		"all": true,
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusBadRequest {
		t.Fatalf("both ids and all = %d, want 400", resp.StatusCode)
	}

	// POST /deliveries/release by ID.
	resp = doJSON(http.MethodPost, "/deliveries/release", "op-token", map[string]any{
		"ids": []string{page.Items[0].ID},
	})
	var relOut struct {
		Released int64 `json:"released"`
	}
	must(t, json.NewDecoder(resp.Body).Decode(&relOut))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || relOut.Released != 1 {
		t.Fatalf("release by id: status=%d released=%d", resp.StatusCode, relOut.Released)
	}

	// POST /deliveries/discard by ID.
	resp = doJSON(http.MethodPost, "/deliveries/discard", "op-token", map[string]any{
		"ids":    []string{page.Items[1].ID},
		"reason": "operator_discarded",
	})
	var discOut struct {
		Discarded int64 `json:"discarded"`
	}
	must(t, json.NewDecoder(resp.Body).Decode(&discOut))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || discOut.Discarded != 1 {
		t.Fatalf("discard by id: status=%d discarded=%d", resp.StatusCode, discOut.Discarded)
	}

	// POST /deliveries/release with all=true releases the remaining 1 held item.
	resp = doJSON(http.MethodPost, "/deliveries/release", "op-token", map[string]any{
		"all":     true,
		"channel": outbox.ChannelEmail,
	})
	relOut.Released = 0
	must(t, json.NewDecoder(resp.Body).Decode(&relOut))
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || relOut.Released != 1 {
		t.Fatalf("release all: status=%d released=%d", resp.StatusCode, relOut.Released)
	}

	// Process sends the 2 released emails and never sends the discarded one.
	claimed, err := o.Process(ctx)
	must(t, err)
	if claimed != 2 || len(srv.Messages()) != 2 {
		t.Fatalf("Process after HTTP release/discard: claimed=%d sent=%d, want 2 and 2", claimed, len(srv.Messages()))
	}
}
