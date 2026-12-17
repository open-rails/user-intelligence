package authkit

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/netip"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgxpool"
	ak "github.com/open-rails/authkit"
	"github.com/open-rails/authkit/iam"
	"github.com/open-rails/authkit/verify"
	"github.com/open-rails/user-intelligence/behavior"
	"github.com/open-rails/user-intelligence/inbox"
	"github.com/open-rails/user-intelligence/journey"
	"github.com/open-rails/user-intelligence/notify"
	"github.com/open-rails/user-intelligence/polls"
)

type stubUserDirectory struct {
	users map[string]iam.User
	err   error
	calls int
	ids   []string
}

func (s *stubUserDirectory) GetMany(_ context.Context, ids []string) (map[string]iam.User, error) {
	s.calls++
	s.ids = append([]string(nil), ids...)
	if s.err != nil {
		return nil, s.err
	}
	out := make(map[string]iam.User, len(ids))
	for _, id := range ids {
		if u, ok := s.users[id]; ok {
			out[id] = u
		}
	}
	return out, nil
}

func TestDirectory(t *testing.T) {
	now := time.Now().UTC()
	activeID := uuid.NewString()
	deletedID := uuid.NewString()
	missingID := uuid.NewString()

	stub := &stubUserDirectory{
		users: map[string]iam.User{
			activeID:  {ID: activeID},
			deletedID: {ID: deletedID, DeletedAt: &now},
		},
	}

	dir := Directory(stub)

	// Empty recipient slice skips the upstream directory call.
	empty, err := dir(context.Background(), nil, nil)
	if err != nil {
		t.Fatalf("Directory(empty) error = %v", err)
	}
	if len(empty) != 0 || stub.calls != 0 {
		t.Fatalf("Directory(empty) = %v, calls = %d; want empty and 0 calls", empty, stub.calls)
	}

	recipients := []notify.Recipient{
		{ID: activeID},
		{ID: deletedID},
		{ID: missingID},
	}
	states, err := dir(context.Background(), nil, recipients)
	if err != nil {
		t.Fatalf("Directory error = %v", err)
	}
	if stub.calls != 1 {
		t.Fatalf("GetMany calls = %d, want 1", stub.calls)
	}
	if got := states[notify.Recipient{ID: activeID}]; got != notify.RecipientActive {
		t.Errorf("active state = %v, want RecipientActive", got)
	}
	if got := states[notify.Recipient{ID: deletedID}]; got != notify.RecipientDeleted {
		t.Errorf("deleted state = %v, want RecipientDeleted", got)
	}
	if _, ok := states[notify.Recipient{ID: missingID}]; ok {
		t.Errorf("missing user should be absent from directory result")
	}

	wantErr := errors.New("directory unavailable")
	stub.err = wantErr
	if _, err := dir(context.Background(), nil, recipients); !errors.Is(err, wantErr) {
		t.Fatalf("Directory error propagation = %v, want %v", err, wantErr)
	}

	// Nil and typed-nil directories fail explicitly.
	if _, err := Directory(nil)(context.Background(), nil, recipients); err == nil {
		t.Fatal("Directory(nil) succeeded, want error")
	}
	var nilUsers *ak.UsersClient
	if _, err := Directory(nilUsers)(context.Background(), nil, recipients); err == nil {
		t.Fatal("Directory(typed-nil *UsersClient) succeeded, want error")
	}
}

func TestInboxIdentify(t *testing.T) {
	const scope = "tenant-scope"
	const userID = "19b55f14-408f-4cc3-bc72-a4028825ff19"
	identify := InboxIdentify(scope)

	// Missing claims -> ErrUnauthenticated.
	req := httptest.NewRequest(http.MethodGet, "/me/notifications", nil)
	if _, err := identify(req); !errors.Is(err, inbox.ErrUnauthenticated) {
		t.Fatalf("unauthenticated error = %v, want ErrUnauthenticated", err)
	}

	// Non-user credentials (API key / PAT / OAuth client) -> ErrUnauthenticated.
	for _, kind := range []verify.TokenKind{verify.TokenAPIKey, verify.TokenPersonalAccessToken, verify.TokenOAuthClient} {
		req := httptest.NewRequest(http.MethodGet, "/me/notifications", nil)
		req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: kind, UserID: userID}))
		if _, err := identify(req); !errors.Is(err, inbox.ErrUnauthenticated) {
			t.Errorf("kind %v error = %v, want ErrUnauthenticated", kind, err)
		}
	}

	// User token without user ID -> ErrUnauthenticated.
	req = httptest.NewRequest(http.MethodGet, "/me/notifications", nil)
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenUser}))
	if _, err := identify(req); !errors.Is(err, inbox.ErrUnauthenticated) {
		t.Fatalf("empty user ID error = %v, want ErrUnauthenticated", err)
	}

	// Signed-in user session succeeds.
	req = httptest.NewRequest(http.MethodGet, "/me/notifications", nil)
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenUser, UserID: userID}))
	viewer, err := identify(req)
	if err != nil {
		t.Fatalf("authenticated identify error = %v", err)
	}
	if viewer.Scope != scope || viewer.UserID != userID {
		t.Fatalf("viewer = %+v, want {Scope:%q UserID:%q}", viewer, scope, userID)
	}
}

func TestParseTrustedProxies(t *testing.T) {
	prefixes, err := ParseTrustedProxies([]string{" 10.244.0.0/16 ", "", "127.0.0.1", "::ffff:192.0.2.10", "2001:db8::/32"})
	if err != nil {
		t.Fatalf("ParseTrustedProxies error = %v", err)
	}
	if len(prefixes) != 4 {
		t.Fatalf("len(prefixes) = %d, want 4", len(prefixes))
	}
	if !isTrustedPeer("10.244.1.25:43210", prefixes) {
		t.Error("expected 10.244.1.25 to be trusted")
	}
	if !isTrustedPeer("[::ffff:192.0.2.10]:8443", prefixes) {
		t.Error("expected IPv4-mapped IPv6 address to be trusted")
	}
	if !isTrustedPeer("[2001:db8::1]:443", prefixes) {
		t.Error("expected IPv6 CIDR member to be trusted")
	}
	if isTrustedPeer("203.0.113.5:54321", prefixes) {
		t.Error("expected untrusted peer to be rejected")
	}

	if _, err := ParseTrustedProxies([]string{"not-an-ip"}); err == nil {
		t.Fatal("ParseTrustedProxies(invalid) succeeded, want error")
	}
}

func TestCountryFromRequest(t *testing.T) {
	trusted, err := ParseTrustedProxies([]string{"10.244.0.0/16", "127.0.0.1"})
	if err != nil {
		t.Fatalf("ParseTrustedProxies error = %v", err)
	}

	cases := []struct {
		name       string
		remoteAddr string
		proxies    []netip.Prefix
		cfHeader   string
		xccHeader  string
		want       string
	}{
		{name: "trusted cidr valid CF", remoteAddr: "10.244.1.25:43210", proxies: trusted, cfHeader: "US", want: "US"},
		{name: "trusted bare ip lowercase CF", remoteAddr: "127.0.0.1:8080", proxies: trusted, cfHeader: " jp ", want: "JP"},
		{name: "trusted unknown XX", remoteAddr: "10.244.1.25:43210", proxies: trusted, cfHeader: "XX", want: ""},
		{name: "trusted tor T1", remoteAddr: "10.244.1.25:43210", proxies: trusted, cfHeader: "T1", want: ""},
		{name: "CF XX does not fall back to spoofed X-Country-Code", remoteAddr: "10.244.1.25:43210", proxies: trusted, cfHeader: "XX", xccHeader: "US", want: ""},
		{name: "trusted X-Country-Code when CF absent", remoteAddr: "10.244.1.25:43210", proxies: trusted, xccHeader: "de", want: "DE"},
		{name: "trusted invalid 3-letter", remoteAddr: "10.244.1.25:43210", proxies: trusted, cfHeader: "USA", want: ""},
		{name: "trusted empty", remoteAddr: "10.244.1.25:43210", proxies: trusted, want: ""},
		{name: "untrusted peer ignored", remoteAddr: "203.0.113.5:54321", proxies: trusted, cfHeader: "US", want: ""},
		{name: "no trusted proxies ignored", remoteAddr: "10.244.1.25:43210", proxies: nil, cfHeader: "US", want: ""},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/events", nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.cfHeader != "" {
				req.Header.Set("CF-IPCountry", tc.cfHeader)
			}
			if tc.xccHeader != "" {
				req.Header.Set("X-Country-Code", tc.xccHeader)
			}
			if got := CountryFromRequest(req, tc.proxies); got != tc.want {
				t.Errorf("CountryFromRequest() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestDeviceClassFromUA(t *testing.T) {
	cases := []struct {
		ua   string
		want journey.DeviceClass
	}{
		{"", journey.DeviceUnknown},
		{"   ", journey.DeviceUnknown},
		{"Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X)", journey.DeviceMobile},
		{"Mozilla/5.0 (Linux; Android 14; Pixel 8) Mobile", journey.DeviceMobile},
		{"Mozilla/5.0 (compatible; MSIE 10.0; Windows Phone 8.0)", journey.DeviceMobile},
		{"Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36", journey.DeviceDesktop},
	}
	for _, tc := range cases {
		if got := DeviceClassFromUA(tc.ua); got != tc.want {
			t.Errorf("DeviceClassFromUA(%q) = %q, want %q", tc.ua, got, tc.want)
		}
	}
}

type stubBehaviorRecorder struct {
	lastEvent   behavior.EventInput
	lastScope   string
	lastVisitor string
	lastUserID  string
}

func (s *stubBehaviorRecorder) Record(_ context.Context, in behavior.EventInput) (behavior.Event, error) {
	s.lastEvent = in
	return behavior.Event{ID: "evt-1", OccurredAt: time.Unix(1700000000, 0).UTC()}, nil
}

func (s *stubBehaviorRecorder) Identify(_ context.Context, scope, userID, visitorToken string) (int64, error) {
	s.lastScope = scope
	s.lastVisitor = visitorToken
	s.lastUserID = userID
	return 1, nil
}

func TestBehaviorIdentifyWithHandler(t *testing.T) {
	recStore := &stubBehaviorRecorder{}
	const scope = "tenant-scope"
	const userID = "19b55f14-408f-4cc3-bc72-a4028825ff19"
	trusted, err := ParseTrustedProxies([]string{"10.244.0.0/16"})
	if err != nil {
		t.Fatalf("ParseTrustedProxies error = %v", err)
	}
	h := behavior.Handler(recStore, BehaviorIdentify(scope, trusted))

	// Anonymous event from trusted proxy records anonymous_id, country, and mobile device class.
	req := httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{"event":"page_viewed","anonymous_id":"visitor-token-0001","path":"/en/subscribe"}`))
	req.RemoteAddr = "10.244.0.10:55555"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("CF-IPCountry", "jp")
	req.Header.Set("User-Agent", "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0)")
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("anonymous POST /events status = %d, want 202: %s", w.Code, w.Body.String())
	}
	if recStore.lastEvent.Scope != scope || recStore.lastEvent.UserID != "" || recStore.lastEvent.Country != "JP" || recStore.lastEvent.DeviceClass != behavior.DeviceMobile {
		t.Fatalf("unexpected recorded event: %+v", recStore.lastEvent)
	}

	// Spoofed CF-IPCountry from untrusted peer is dropped.
	req = httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{"event":"page_viewed","anonymous_id":"visitor-token-0001","path":"/en/subscribe"}`))
	req.RemoteAddr = "198.51.100.7:55555"
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("CF-IPCountry", "jp")
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("untrusted POST /events status = %d, want 202: %s", w.Code, w.Body.String())
	}
	if recStore.lastEvent.Country != "" {
		t.Fatalf("untrusted peer country = %q, want empty", recStore.lastEvent.Country)
	}

	// Non-user credential (API key) never attributes event to a user.
	req = httptest.NewRequest(http.MethodPost, "/events", strings.NewReader(`{"event":"page_viewed","anonymous_id":"visitor-token-0001","path":"/en/subscribe"}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenAPIKey, UserID: userID}))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusAccepted {
		t.Fatalf("api-key POST /events status = %d, want 202: %s", w.Code, w.Body.String())
	}
	if recStore.lastEvent.UserID != "" {
		t.Fatalf("api-key user ID = %q, want empty", recStore.lastEvent.UserID)
	}

	// Authenticated identify stitches visitor to user.
	req = httptest.NewRequest(http.MethodPost, "/identify", strings.NewReader(`{"anonymous_id":"visitor-token-0001"}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenUser, UserID: userID}))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusNoContent {
		t.Fatalf("authenticated POST /identify status = %d, want 204: %s", w.Code, w.Body.String())
	}
	if recStore.lastScope != scope || recStore.lastVisitor != "visitor-token-0001" || recStore.lastUserID != userID {
		t.Fatalf("unexpected identify args: scope=%q visitor=%q user=%q", recStore.lastScope, recStore.lastVisitor, recStore.lastUserID)
	}
}

type stubPollsStore struct {
	lastList polls.ListQuestionsOptions
	lastVote polls.VoteInput
}

func (s *stubPollsStore) ListQuestions(_ context.Context, opts polls.ListQuestionsOptions) (polls.QuestionPage, error) {
	s.lastList = opts
	return polls.QuestionPage{Items: []polls.Question{}}, nil
}

func (s *stubPollsStore) GetQuestion(_ context.Context, scope, questionID string, _ polls.ViewerRef) (polls.Question, error) {
	return polls.Question{ID: questionID, Scope: scope}, nil
}

func (s *stubPollsStore) Vote(_ context.Context, in polls.VoteInput) (polls.Question, error) {
	s.lastVote = in
	return polls.Question{ID: in.QuestionID, Scope: in.Scope}, nil
}

func TestPollsIdentifyWithHandler(t *testing.T) {
	store := &stubPollsStore{}
	const scope = "tenant-scope"
	const userID = "19b55f14-408f-4cc3-bc72-a4028825ff19"
	h := polls.Handler(store, PollsIdentify(scope))

	// Anonymous list passes anonymous_id query param.
	req := httptest.NewRequest(http.MethodGet, "/questions?anonymous_id=vis-99&language=en", nil)
	w := httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("GET /questions status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if store.lastList.Scope != scope || store.lastList.Viewer.AnonymousID != "vis-99" || store.lastList.Language != "en" {
		t.Fatalf("unexpected list opts: %+v", store.lastList)
	}

	// Non-user credential does not attribute vote to user ID.
	req = httptest.NewRequest(http.MethodPost, "/questions/poll-1/vote", strings.NewReader(`{"option_ids":["opt-1"],"anonymous_id":"vis-99"}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenPersonalAccessToken, UserID: userID}))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("PAT POST /vote status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if store.lastVote.UserID != "" || store.lastVote.AnonymousID != "vis-99" {
		t.Fatalf("PAT vote = %+v, want anonymous visitor vote", store.lastVote)
	}

	// Authenticated multi-select vote attributes to user ID.
	req = httptest.NewRequest(http.MethodPost, "/questions/poll-1/vote", strings.NewReader(`{"option_ids":["opt-1","opt-2"]}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenUser, UserID: userID}))
	w = httptest.NewRecorder()
	h.ServeHTTP(w, req)
	if w.Code != http.StatusOK {
		t.Fatalf("POST /questions/poll-1/vote status = %d, want 200: %s", w.Code, w.Body.String())
	}
	if store.lastVote.UserID != userID || len(store.lastVote.OptionIDs) != 2 {
		t.Fatalf("unexpected vote input: %+v", store.lastVote)
	}

	// PollsIdentifyForApp stamps AppID on both anonymous and authenticated requests.
	const appID = "https://site-a.example"
	hApp := polls.Handler(store, PollsIdentifyForApp(scope, appID))
	req = httptest.NewRequest(http.MethodGet, "/questions?anonymous_id=vis-app", nil)
	w = httptest.NewRecorder()
	hApp.ServeHTTP(w, req)
	if w.Code != http.StatusOK || store.lastList.Scope != scope || store.lastList.AppID != appID || store.lastList.Viewer.AppID != appID {
		t.Fatalf("PollsIdentifyForApp GET = status %d opts=%+v", w.Code, store.lastList)
	}

	req = httptest.NewRequest(http.MethodPost, "/questions/poll-1/vote", strings.NewReader(`{"option_ids":["opt-1"]}`))
	req.Header.Set("Content-Type", "application/json")
	req = req.WithContext(verify.SetClaims(req.Context(), verify.Claims{Kind: verify.TokenUser, UserID: userID}))
	w = httptest.NewRecorder()
	hApp.ServeHTTP(w, req)
	if w.Code != http.StatusOK || store.lastVote.Scope != scope || store.lastVote.AppID != appID || store.lastVote.UserID != userID {
		t.Fatalf("PollsIdentifyForApp POST vote = status %d vote=%+v", w.Code, store.lastVote)
	}
}

func TestClientIPFromRequest(t *testing.T) {
	trusted, err := ParseTrustedProxies([]string{"10.244.0.0/16", "127.0.0.1"})
	if err != nil {
		t.Fatalf("ParseTrustedProxies: %v", err)
	}

	cases := []struct {
		name       string
		remoteAddr string
		proxies    []netip.Prefix
		cfIP       string
		xff        string
		xri        string
		want       string
	}{
		{name: "untrusted peer ignores proxy headers", remoteAddr: "203.0.113.5:54321", proxies: trusted, cfIP: "198.51.100.1", xff: "198.51.100.2", want: "203.0.113.5"},
		{name: "no trusted proxies returns direct peer", remoteAddr: "10.244.1.25:43210", proxies: nil, cfIP: "198.51.100.1", want: "10.244.1.25"},
		{name: "trusted proxy uses CF-Connecting-IP", remoteAddr: "10.244.1.25:43210", proxies: trusted, cfIP: "198.51.100.9", xff: "203.0.113.99", want: "198.51.100.9"},
		{name: "trusted proxy walks XFF right-to-left resisting spoofed prefix", remoteAddr: "10.244.1.25:43210", proxies: trusted, xff: "1.2.3.4, 198.51.100.42, 10.244.0.5", want: "198.51.100.42"},
		{name: "trusted proxy uses X-Real-IP when CF and XFF absent", remoteAddr: "127.0.0.1:8080", proxies: trusted, xri: "::ffff:198.51.100.77", want: "198.51.100.77"},
		{name: "trusted proxy falls back to peer when headers absent", remoteAddr: "10.244.1.25:43210", proxies: trusted, want: "10.244.1.25"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			req := httptest.NewRequest(http.MethodPost, "/vote", nil)
			req.RemoteAddr = tc.remoteAddr
			if tc.cfIP != "" {
				req.Header.Set("CF-Connecting-IP", tc.cfIP)
			}
			if tc.xff != "" {
				req.Header.Set("X-Forwarded-For", tc.xff)
			}
			if tc.xri != "" {
				req.Header.Set("X-Real-IP", tc.xri)
			}
			if got := ClientIPFromRequest(req, tc.proxies); got != tc.want {
				t.Errorf("ClientIPFromRequest() = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestConfigValidation(t *testing.T) {
	stub := &stubUserDirectory{}
	dummyPool := &pgxpool.Pool{}

	if _, err := New(Config{Scope: "tenant", Users: stub}); err == nil {
		t.Error("New without Pool succeeded, want error")
	}
	if _, err := New(Config{Pool: dummyPool, Scope: "tenant"}); err == nil {
		t.Error("New without Users succeeded, want error")
	}
	var nilUsers *ak.UsersClient
	if _, err := New(Config{Pool: dummyPool, Scope: "tenant", Users: nilUsers}); err == nil {
		t.Error("New with typed-nil *UsersClient succeeded, want error")
	}
	if _, err := New(Config{Pool: dummyPool, Users: stub}); err == nil {
		t.Error("New without Scope succeeded, want error")
	}
	if _, err := New(Config{Pool: dummyPool, Scope: "tenant", Users: stub, TrustedProxies: []string{"bad-cidr"}}); err == nil {
		t.Error("New with invalid TrustedProxies succeeded, want error")
	}
	if _, err := New(Config{Pool: dummyPool, Scope: "tenant", Users: stub, PollAnonymousCookieSecret: []byte("too-short")}); err == nil {
		t.Error("New with short PollAnonymousCookieSecret succeeded, want error")
	}

	// DirectPeerIP disables proxy trust even when TrustedProxies is populated.
	surface, err := New(Config{
		Pool:                      dummyPool,
		Scope:                     "tenant-1",
		AppID:                     "https://site.example",
		PollAnonymousCookieSecret: []byte("0123456789abcdef0123456789abcdef"),
		Users:                     stub,
		TrustedProxies:            []string{"10.244.0.0/16"},
		DirectPeerIP:              true,
		Producers: []inbox.Producer{
			{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant"}, Visibility: notify.VisibilityTenant},
			{Name: "content", Origin: notify.OriginScope{System: "contentkit", Scope: "site"}, Visibility: notify.VisibilityApp},
		},
	})
	if err != nil {
		t.Fatalf("New with DirectPeerIP failed: %v", err)
	}
	if len(surface.trustedProxies) != 0 {
		t.Fatalf("DirectPeerIP should leave trustedProxies empty, got %v", surface.trustedProxies)
	}
	if surface.Scope() != "tenant-1" || surface.AppID() != "https://site.example" {
		t.Fatalf("Scope/AppID = (%q, %q), want (tenant-1, https://site.example)", surface.Scope(), surface.AppID())
	}
	if _, err := surface.Publisher("billing"); err != nil {
		t.Fatalf("Publisher(billing): %v", err)
	}
	if _, err := surface.Publisher("content"); err != nil {
		t.Fatalf("Publisher(content): %v", err)
	}
	if _, err := surface.Publisher("unknown"); err == nil {
		t.Fatal("Publisher(unknown) succeeded, want error")
	}
	if surface.Handler() == nil || surface.BehaviorHandler() == nil || surface.PollsHandler() == nil {
		t.Fatal("expected non-nil HTTP handlers")
	}
	adminH := surface.PollsAdminHandler(func(_ *http.Request) (polls.Viewer, error) {
		return polls.Viewer{}, polls.ErrForbidden
	})
	wAdmin := httptest.NewRecorder()
	adminH.ServeHTTP(wAdmin, httptest.NewRequest(http.MethodGet, "/questions", nil))
	if wAdmin.Code != http.StatusForbidden {
		t.Fatalf("forbidden PollsAdminHandler() status = %d, want 403", wAdmin.Code)
	}

	// Unauthenticated request to CRM.Handler() returns 401.
	w := httptest.NewRecorder()
	surface.Handler().ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/me/notifications", nil))
	if w.Code != http.StatusUnauthorized {
		t.Fatalf("unauthenticated Handler() status = %d, want 401", w.Code)
	}

	if err := Migrate(context.Background(), nil, ""); err == nil {
		t.Error("Migrate(nil pool) succeeded, want error")
	}
	if err := Validate(context.Background(), nil, ""); err == nil {
		t.Error("Validate(nil pool) succeeded, want error")
	}
	if err := EraseUser(context.Background(), PurgeConfig{Scope: "tenant"}, uuid.NewString()); err == nil {
		t.Error("EraseUser(nil pool) succeeded, want error")
	}
	if err := EraseUser(context.Background(), PurgeConfig{Pool: dummyPool}, uuid.NewString()); err == nil {
		t.Error("EraseUser(empty scope) succeeded, want error")
	}
	hook := OnPurge(PurgeConfig{})
	if err := hook(context.Background(), iam.UserDeletion{UserID: uuid.NewString()}); err == nil {
		t.Error("OnPurge without scope or TenantID succeeded, want error")
	}
}

func TestPostgresLifecycle(t *testing.T) {
	dsn := os.Getenv("USER_INTELLIGENCE_TEST_URL")
	if dsn == "" {
		t.Skip("set USER_INTELLIGENCE_TEST_URL for PostgreSQL adapter tests")
	}
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, dsn)
	if err != nil {
		t.Fatalf("pgxpool.New: %v", err)
	}
	defer pool.Close()

	schema := "crm_ak_" + strings.ReplaceAll(uuid.NewString(), "-", "")[:12]
	t.Cleanup(func() {
		_, _ = pool.Exec(context.Background(), "DROP SCHEMA IF EXISTS "+schema+" CASCADE")
	})

	if err := Migrate(ctx, pool, schema); err != nil {
		t.Fatalf("Migrate: %v", err)
	}
	if err := Validate(ctx, pool, schema); err != nil {
		t.Fatalf("Validate: %v", err)
	}

	tenantID := iam.NewTenantID()
	userID := uuid.NewString()
	users := &stubUserDirectory{
		users: map[string]iam.User{
			userID: {ID: userID},
		},
	}

	surface, err := New(Config{
		Pool:           pool,
		Schema:         schema,
		Scope:          tenantID.String(),
		AppID:          "https://site.example",
		Users:          users,
		TrustedProxies: []string{"10.0.0.0/8"},
		Producers: []inbox.Producer{
			{Name: "billing", Origin: notify.OriginScope{System: "openrails", Scope: "merchant"}, Visibility: notify.VisibilityTenant},
			{Name: "content", Origin: notify.OriginScope{System: "contentkit", Scope: "site"}, Visibility: notify.VisibilityApp},
		},
	})
	if err != nil {
		t.Fatalf("New: %v", err)
	}
	if surface.Scope() != tenantID.String() {
		t.Fatalf("Scope() = %q, want %q", surface.Scope(), tenantID.String())
	}
	if _, err := surface.Publisher("billing"); err != nil {
		t.Fatalf("Publisher(billing): %v", err)
	}
	if _, err := surface.Publisher("content"); err != nil {
		t.Fatalf("Publisher(content): %v", err)
	}
	if surface.Behavior() == nil || surface.Journey() == nil || surface.Polls() == nil || surface.Inbox() == nil {
		t.Fatal("expected non-nil Behavior, Journey, Polls, and Inbox accessors")
	}

	// Verify OnPurge with TenantID fallback erases atomically and is idempotent.
	purge := OnPurge(PurgeConfig{Pool: pool, Schema: schema})
	if err := purge(ctx, iam.UserDeletion{TenantID: tenantID, UserID: userID}); err != nil {
		t.Fatalf("OnPurge first call: %v", err)
	}
	if err := purge(ctx, iam.UserDeletion{TenantID: tenantID, UserID: userID}); err != nil {
		t.Fatalf("OnPurge second call (idempotent): %v", err)
	}
}
