package authkit

import (
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/open-rails/authkit"
	"github.com/open-rails/authkit/iam"
	"github.com/open-rails/user-intelligence/client"
	"github.com/open-rails/user-intelligence/profiles"
)

// Standard Webhooks header names and defaults used by NewWebhookHandler.
const (
	HeaderWebhookID        = "webhook-id"
	HeaderWebhookTimestamp = "webhook-timestamp"
	HeaderWebhookSignature = "webhook-signature"
	HeaderScope            = "X-UI-Scope"

	WebhookSecretPrefix        = "whsec_"
	DefaultWebhookMaxSkew      = 5 * time.Minute
	DefaultWebhookMaxBodyBytes = 1 << 20 // 1 MiB

	DefaultTailerInterval          = 30 * time.Second
	DefaultTailerBatchSize         = 100
	MaxTailerBatchSize             = 500
	DefaultTailerMaxBatchesPerPass = 10
)

// Forward-compatible AuthKit account event kinds in addition to iam.EventKind constants.
const (
	eventUserUpdated       iam.EventKind = "user.updated"
	eventUserEmailVerified iam.EventKind = "user.email_verified"
	eventUserPhoneVerified iam.EventKind = "user.phone_verified"
	eventUserLocaleChanged iam.EventKind = "user.locale_changed"
)

var (
	// ErrInvalidSyncConfig indicates a missing or invalid sync/tailer/webhook configuration.
	ErrInvalidSyncConfig = errors.New("user-intelligence/authkit: invalid sync config")
	// ErrInvalidWebhookSecret indicates a webhook signing secret does not match whsec_<base64(24-64 bytes)>.
	ErrInvalidWebhookSecret = errors.New("user-intelligence/authkit: webhook secret must be whsec_ followed by base64 of 24-64 bytes")
	// ErrInvalidWebhookSignature indicates missing, malformed, or non-matching webhook signature headers.
	ErrInvalidWebhookSignature = errors.New("user-intelligence/authkit: invalid webhook signature")
	// ErrStaleWebhookTimestamp indicates the webhook timestamp is outside the allowed replay window.
	ErrStaleWebhookTimestamp = errors.New("user-intelligence/authkit: webhook timestamp outside tolerance")
	// ErrInvalidWebhookEvent indicates a malformed webhook payload or missing user_id on a user event.
	ErrInvalidWebhookEvent = errors.New("user-intelligence/authkit: invalid webhook event")
)

// ProfileSyncSink receives AuthKit profile updates and GDPR erasure requests.
// *client.Client satisfies ProfileSyncSink directly.
type ProfileSyncSink interface {
	UpsertProfile(ctx context.Context, profile client.ProfileUpsert) (profiles.Profile, error)
	EraseUser(ctx context.Context, userID string, opts ...client.EraseOption) error
}

var _ ProfileSyncSink = (*client.Client)(nil)

// EventSource reads pages of committed AuthKit account events.
// *authkit.EventsClient satisfies EventSource directly (obtained from
// (*authkit.Client).Events() or (*authkit.TenantClient).Events()).
type EventSource interface {
	List(ctx context.Context, q iam.EventQuery) (iam.EventPage, error)
}

var _ EventSource = (*authkit.EventsClient)(nil)

// SyncAction describes what SyncAccountEvent or HandleWebhookEvent performed.
type SyncAction string

const (
	SyncActionIgnored        SyncAction = "ignored"
	SyncActionProfileUpdated SyncAction = "profile_updated"
	SyncActionErased         SyncAction = "erased"
)

// SyncResult reports the outcome of syncing one AuthKit account event.
type SyncResult struct {
	Action SyncAction    `json:"action"`
	Type   iam.EventKind `json:"type,omitempty"`
	UserID string        `json:"user_id,omitempty"`
}

// UserProfileTraits extracts bounded, non-PII User Intelligence profile traits
// from an AuthKit iam.User snapshot. Raw email addresses and phone numbers are
// never included in traits (only boolean presence and verification flags).
func UserProfileTraits(u iam.User) map[string]any {
	status := "active"
	switch {
	case u.DeletedAt != nil:
		status = "deleted"
	case u.Ban != nil:
		status = "banned"
	}

	traits := map[string]any{
		"account_status": status,
		"email_verified": u.EmailVerified,
		"phone_verified": u.PhoneVerified,
		"has_email":      u.Email != nil && strings.TrimSpace(*u.Email) != "",
		"has_phone":      u.Phone != nil && strings.TrimSpace(*u.Phone) != "",
		"banned":         u.Ban != nil,
		"deleted":        u.DeletedAt != nil,
		"mfa_required":   u.MFARequired,
	}

	if username := strings.TrimSpace(u.Username); username != "" {
		traits["username"] = username
	} else {
		traits["username"] = nil
	}

	if u.PreferredLanguage != nil && strings.TrimSpace(*u.PreferredLanguage) != "" {
		traits["locale"] = strings.TrimSpace(*u.PreferredLanguage)
	} else {
		traits["locale"] = nil
	}

	if u.CreatedAt != nil && !u.CreatedAt.IsZero() {
		traits["account_created_at"] = u.CreatedAt.UTC().Format(time.RFC3339)
	}
	if !u.UpdatedAt.IsZero() {
		traits["auth_updated_at"] = u.UpdatedAt.UTC().Format(time.RFC3339)
	}

	return traits
}

// SyncAccountEvent translates one AuthKit iam.Event into a User Intelligence
// profile upsert or GDPR erasure call on sink.
//
// When users is non-nil, profile sync events look up the authoritative account
// snapshot via users.GetMany; if the account was already purged (absent from
// AuthKit), the event is ignored cleanly. When users is nil, non-PII traits are
// derived directly from evt.
//
// Unrecognized or non-profile event kinds are ignored cleanly without error.
func SyncAccountEvent(ctx context.Context, users UserDirectory, sink ProfileSyncSink, evt iam.Event) (SyncResult, error) {
	if isNilProfileSyncSink(sink) {
		return SyncResult{}, fmt.Errorf("%w: sink is required", ErrInvalidSyncConfig)
	}
	return syncEvent(ctx, users, sink, evt, nil)
}

func syncEvent(ctx context.Context, users UserDirectory, sink ProfileSyncSink, evt iam.Event, extraTraits map[string]any) (SyncResult, error) {
	kind := iam.EventKind(strings.ToLower(strings.TrimSpace(string(evt.Type))))
	switch kind {
	case iam.EventUserPurged:
		userID, err := profiles.ValidateUserID(evt.UserID)
		if err != nil {
			return SyncResult{}, fmt.Errorf("%w: %v", ErrInvalidWebhookEvent, err)
		}
		if err := sink.EraseUser(ctx, userID); err != nil {
			return SyncResult{}, fmt.Errorf("user-intelligence/authkit: erase user %s: %w", userID, err)
		}
		return SyncResult{
			Action: SyncActionErased,
			Type:   kind,
			UserID: userID,
		}, nil

	case iam.EventUserRegistered,
		iam.EventUserEmailChanged,
		iam.EventUserPhoneChanged,
		iam.EventUserUsernameChanged,
		iam.EventUserBanned,
		iam.EventUserUnbanned,
		iam.EventUserDeleted,
		iam.EventUserRestored,
		iam.EventUserAgreementAccepted,
		eventUserUpdated,
		eventUserEmailVerified,
		eventUserPhoneVerified,
		eventUserLocaleChanged:
		userID, err := profiles.ValidateUserID(evt.UserID)
		if err != nil {
			return SyncResult{}, fmt.Errorf("%w: %v", ErrInvalidWebhookEvent, err)
		}

		var traits map[string]any
		if !isNilUserDirectory(users) {
			found, err := users.GetMany(ctx, []string{userID})
			if err != nil {
				return SyncResult{}, fmt.Errorf("user-intelligence/authkit: lookup user %s: %w", userID, err)
			}
			u, ok := found[userID]
			if !ok {
				// Account was already purged before this lagged event was processed.
				return SyncResult{
					Action: SyncActionIgnored,
					Type:   kind,
					UserID: userID,
				}, nil
			}
			traits = UserProfileTraits(u)
		} else {
			traits = traitsFromEvent(kind, evt, extraTraits)
		}

		if len(traits) == 0 {
			return SyncResult{
				Action: SyncActionIgnored,
				Type:   kind,
				UserID: userID,
			}, nil
		}

		if _, err := sink.UpsertProfile(ctx, client.ProfileUpsert{
			UserID: userID,
			Traits: traits,
		}); err != nil {
			if errors.Is(err, profiles.ErrErased) {
				return SyncResult{
					Action: SyncActionIgnored,
					Type:   kind,
					UserID: userID,
				}, nil
			}
			return SyncResult{}, fmt.Errorf("user-intelligence/authkit: upsert profile %s: %w", userID, err)
		}
		return SyncResult{
			Action: SyncActionProfileUpdated,
			Type:   kind,
			UserID: userID,
		}, nil

	default:
		return SyncResult{
			Action: SyncActionIgnored,
			Type:   kind,
		}, nil
	}
}

func traitsFromEvent(kind iam.EventKind, evt iam.Event, extra map[string]any) map[string]any {
	traits := map[string]any{}
	switch kind {
	case iam.EventUserRegistered:
		traits["account_status"] = "active"
		traits["banned"] = false
		traits["deleted"] = false
	case iam.EventUserUsernameChanged:
		if u := strings.TrimSpace(evt.Current); u != "" {
			traits["username"] = u
		} else {
			traits["username"] = nil
		}
	case iam.EventUserEmailChanged:
		traits["has_email"] = strings.TrimSpace(evt.Current) != ""
		if strings.TrimSpace(evt.Current) == "" {
			traits["email_verified"] = false
		}
	case iam.EventUserPhoneChanged:
		traits["has_phone"] = strings.TrimSpace(evt.Current) != ""
		if strings.TrimSpace(evt.Current) == "" {
			traits["phone_verified"] = false
		}
	case eventUserEmailVerified:
		traits["email_verified"] = true
		traits["has_email"] = true
	case eventUserPhoneVerified:
		traits["phone_verified"] = true
		traits["has_phone"] = true
	case eventUserLocaleChanged:
		if loc := strings.TrimSpace(evt.Current); loc != "" {
			traits["locale"] = loc
		} else {
			traits["locale"] = nil
		}
	case iam.EventUserBanned:
		traits["account_status"] = "banned"
		traits["banned"] = true
	case iam.EventUserUnbanned:
		traits["account_status"] = "active"
		traits["banned"] = false
	case iam.EventUserDeleted:
		traits["account_status"] = "deleted"
		traits["deleted"] = true
	case iam.EventUserRestored:
		traits["account_status"] = "active"
		traits["deleted"] = false
	case iam.EventUserAgreementAccepted:
		if ag := strings.TrimSpace(evt.Agreement); ag != "" {
			traits["last_agreement"] = ag
			if ver := strings.TrimSpace(evt.Current); ver != "" {
				traits["last_agreement_version"] = ver
			}
		}
	}

	for k, v := range extra {
		traits[k] = v
	}

	if !evt.OccurredAt.IsZero() {
		traits["auth_updated_at"] = evt.OccurredAt.UTC().Format(time.RFC3339)
	}
	return traits
}

// AccountEventHandler returns a Handle callback suitable for AuthKit's
// Client.StartAccountEvents(ctx, authkit.AccountEventOptions{Handle: ..., Sync: ...}).
func AccountEventHandler(users UserDirectory, sink ProfileSyncSink) func(context.Context, iam.Event) error {
	return func(ctx context.Context, evt iam.Event) error {
		_, err := SyncAccountEvent(ctx, users, sink, evt)
		return err
	}
}

// AccountSyncFunc returns a Sync callback suitable for AuthKit's
// Client.StartAccountEvents(ctx, authkit.AccountEventOptions{Handle: ..., Sync: ...}).
// It looks up the user's current AuthKit record and upserts their profile, or
// erases the profile if the account has been purged from AuthKit.
func AccountSyncFunc(users UserDirectory, sink ProfileSyncSink) func(context.Context, string) error {
	return func(ctx context.Context, userID string) error {
		if isNilUserDirectory(users) {
			return fmt.Errorf("%w: users directory is required", ErrInvalidSyncConfig)
		}
		if isNilProfileSyncSink(sink) {
			return fmt.Errorf("%w: sink is required", ErrInvalidSyncConfig)
		}
		uid, err := profiles.ValidateUserID(userID)
		if err != nil {
			return err
		}
		found, err := users.GetMany(ctx, []string{uid})
		if err != nil {
			return fmt.Errorf("user-intelligence/authkit: lookup user %s: %w", uid, err)
		}
		u, ok := found[uid]
		if !ok {
			return sink.EraseUser(ctx, uid)
		}
		_, err = sink.UpsertProfile(ctx, client.ProfileUpsert{
			UserID: uid,
			Traits: UserProfileTraits(u),
		})
		if errors.Is(err, profiles.ErrErased) {
			return nil
		}
		return err
	}
}

// AccountEventTailerConfig configures NewAccountEventTailer.
type AccountEventTailerConfig struct {
	// Events reads pages of committed AuthKit account events. Pass
	// akClient.Events() or tenantClient.Events(). Required.
	Events EventSource
	// Users optionally looks up authoritative iam.User records for profile
	// sync events. Pass akClient.Users() or tenantClient.Users(). Optional;
	// when nil, traits are derived directly from event fields.
	Users UserDirectory
	// Sink receives profile updates and GDPR erasures. *client.Client satisfies
	// ProfileSyncSink directly. Required.
	Sink ProfileSyncSink
	// LoadCursor loads the persisted continuation cursor before polling.
	// Optional; when nil, the tailer tracks its cursor in memory.
	LoadCursor func(ctx context.Context) (string, error)
	// SaveCursor persists the new continuation cursor after every event in a
	// page has been synced successfully. Optional.
	SaveCursor func(ctx context.Context, cursor string) error
	// Interval is the poll cadence used by Run. <= 0 defaults to 30s.
	Interval time.Duration
	// BatchSize is the per-page limit passed to Events.List (1..500).
	// <= 0 defaults to 100; values above 500 are clamped to 500.
	BatchSize int
	// MaxBatchesPerPass bounds how many pages PollOnce drains in a single pass.
	// <= 0 defaults to 10.
	MaxBatchesPerPass int
	// Authority selects AuthKit's authority-wide event stream when true.
	Authority bool
	// Types optionally filters AuthKit event kinds returned by Events.List.
	Types []string
	// Logger records poll errors during Run; nil uses slog.Default().
	Logger *slog.Logger
}

// PollResult summarizes one PollOnce pass of AccountEventTailer.
type PollResult struct {
	EventsProcessed int
	ProfilesUpdated int
	UsersErased     int
	EventsIgnored   int
	Cursor          string
	HasMore         bool
}

// AccountEventTailer continuously tails AuthKit's cursor-based event log and
// synchronizes profile changes and account erasures into User Intelligence.
type AccountEventTailer struct {
	events            EventSource
	users             UserDirectory
	sink              ProfileSyncSink
	loadCursor        func(ctx context.Context) (string, error)
	saveCursor        func(ctx context.Context, cursor string) error
	interval          time.Duration
	batchSize         int
	maxBatchesPerPass int
	authority         bool
	types             []string
	log               *slog.Logger

	mu     sync.Mutex
	cursor string
}

// NewAccountEventTailer validates cfg and creates a cursor-based AuthKit account
// event tailer.
func NewAccountEventTailer(cfg AccountEventTailerConfig) (*AccountEventTailer, error) {
	if isNilEventSource(cfg.Events) {
		return nil, fmt.Errorf("%w: Events source is required", ErrInvalidSyncConfig)
	}
	if isNilProfileSyncSink(cfg.Sink) {
		return nil, fmt.Errorf("%w: Sink is required", ErrInvalidSyncConfig)
	}
	interval := cfg.Interval
	if interval <= 0 {
		interval = DefaultTailerInterval
	}
	batchSize := cfg.BatchSize
	if batchSize <= 0 {
		batchSize = DefaultTailerBatchSize
	}
	if batchSize > MaxTailerBatchSize {
		batchSize = MaxTailerBatchSize
	}
	maxBatches := cfg.MaxBatchesPerPass
	if maxBatches <= 0 {
		maxBatches = DefaultTailerMaxBatchesPerPass
	}
	log := cfg.Logger
	if log == nil {
		log = slog.Default()
	}
	var types []string
	if len(cfg.Types) > 0 {
		types = append([]string(nil), cfg.Types...)
	}

	return &AccountEventTailer{
		events:            cfg.Events,
		users:             cfg.Users,
		sink:              cfg.Sink,
		loadCursor:        cfg.LoadCursor,
		saveCursor:        cfg.SaveCursor,
		interval:          interval,
		batchSize:         batchSize,
		maxBatchesPerPass: maxBatches,
		authority:         cfg.Authority,
		types:             types,
		log:               log,
	}, nil
}

// Cursor returns the tailer's latest committed in-memory cursor.
func (t *AccountEventTailer) Cursor() string {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.cursor
}

// PollOnce reads up to MaxBatchesPerPass pages from AuthKit starting after the
// saved cursor and syncs every event to Sink. The cursor is advanced and saved
// only after every event on a page succeeds; if any event fails, PollOnce
// returns the error without advancing the cursor.
func (t *AccountEventTailer) PollOnce(ctx context.Context) (PollResult, error) {
	t.mu.Lock()
	cursor := t.cursor
	t.mu.Unlock()

	if t.loadCursor != nil {
		loaded, err := t.loadCursor(ctx)
		if err != nil {
			return PollResult{}, fmt.Errorf("user-intelligence/authkit: load cursor: %w", err)
		}
		cursor = loaded
		t.mu.Lock()
		t.cursor = cursor
		t.mu.Unlock()
	}

	var out PollResult
	out.Cursor = cursor

	for batch := 0; batch < t.maxBatchesPerPass; batch++ {
		page, err := t.events.List(ctx, iam.EventQuery{
			After:     cursor,
			Limit:     t.batchSize,
			Types:     t.types,
			Authority: t.authority,
		})
		if err != nil {
			return out, fmt.Errorf("user-intelligence/authkit: list events: %w", err)
		}
		if page.NextCursor == "" && len(page.Events) > 0 {
			return out, errors.New("user-intelligence/authkit: event source omitted continuation cursor")
		}

		for _, evt := range page.Events {
			res, err := SyncAccountEvent(ctx, t.users, t.sink, evt)
			if err != nil {
				return out, err
			}
			out.EventsProcessed++
			switch res.Action {
			case SyncActionProfileUpdated:
				out.ProfilesUpdated++
			case SyncActionErased:
				out.UsersErased++
			default:
				out.EventsIgnored++
			}
		}

		if page.NextCursor != "" && page.NextCursor != cursor {
			if t.saveCursor != nil {
				if err := t.saveCursor(ctx, page.NextCursor); err != nil {
					return out, fmt.Errorf("user-intelligence/authkit: save cursor: %w", err)
				}
			}
			cursor = page.NextCursor
			t.mu.Lock()
			t.cursor = cursor
			t.mu.Unlock()
		}

		out.Cursor = cursor
		out.HasMore = page.HasMore
		if !page.HasMore {
			break
		}
	}

	return out, nil
}

// Run polls immediately and then repeats on Interval until ctx is canceled.
// Poll errors are logged and retried on the next tick without advancing the
// failed cursor. Run returns ctx.Err() when ctx finishes.
func (t *AccountEventTailer) Run(ctx context.Context) error {
	ticker := time.NewTicker(t.interval)
	defer ticker.Stop()

	for {
		if _, err := t.PollOnce(ctx); err != nil && ctx.Err() == nil {
			t.log.WarnContext(ctx, "user-intelligence/authkit: account event poll failed; cursor retained for retry", "error", err)
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-ticker.C:
		}
	}
}

// WebhookEvent is the JSON payload accepted by HandleWebhookEvent and
// NewWebhookHandler. It embeds iam.Event and accepts optional non-PII profile
// fields for zero-round-trip webhook syncing when no live UserDirectory is wired.
type WebhookEvent struct {
	iam.Event
	Scope             string  `json:"scope,omitempty"`
	Username          *string `json:"username,omitempty"`
	EmailVerified     *bool   `json:"email_verified,omitempty"`
	PhoneVerified     *bool   `json:"phone_verified,omitempty"`
	HasEmail          *bool   `json:"has_email,omitempty"`
	HasPhone          *bool   `json:"has_phone,omitempty"`
	PreferredLanguage *string `json:"preferred_language,omitempty"`
	Locale            *string `json:"locale,omitempty"`
	MFARequired       *bool   `json:"mfa_required,omitempty"`
}

// HandleWebhookEvent decodes one AuthKit JSON event payload and syncs it to sink.
func HandleWebhookEvent(ctx context.Context, users UserDirectory, sink ProfileSyncSink, body []byte) (SyncResult, error) {
	if isNilProfileSyncSink(sink) {
		return SyncResult{}, fmt.Errorf("%w: sink is required", ErrInvalidSyncConfig)
	}
	var we WebhookEvent
	if err := json.Unmarshal(body, &we); err != nil {
		return SyncResult{}, fmt.Errorf("%w: decode JSON: %w", ErrInvalidWebhookEvent, err)
	}
	return syncWebhookEvent(ctx, users, sink, we)
}

func syncWebhookEvent(ctx context.Context, users UserDirectory, sink ProfileSyncSink, we WebhookEvent) (SyncResult, error) {
	extra := map[string]any{}
	if we.Username != nil {
		if u := strings.TrimSpace(*we.Username); u != "" {
			extra["username"] = u
		} else {
			extra["username"] = nil
		}
	}
	if we.EmailVerified != nil {
		extra["email_verified"] = *we.EmailVerified
	}
	if we.PhoneVerified != nil {
		extra["phone_verified"] = *we.PhoneVerified
	}
	if we.HasEmail != nil {
		extra["has_email"] = *we.HasEmail
	}
	if we.HasPhone != nil {
		extra["has_phone"] = *we.HasPhone
	}
	if we.Locale != nil {
		if loc := strings.TrimSpace(*we.Locale); loc != "" {
			extra["locale"] = loc
		} else {
			extra["locale"] = nil
		}
	} else if we.PreferredLanguage != nil {
		if loc := strings.TrimSpace(*we.PreferredLanguage); loc != "" {
			extra["locale"] = loc
		} else {
			extra["locale"] = nil
		}
	}
	if we.MFARequired != nil {
		extra["mfa_required"] = *we.MFARequired
	}
	return syncEvent(ctx, users, sink, we.Event, extra)
}

// ParseWebhookSecret validates and decodes a Standard Webhooks signing secret
// ("whsec_<base64(24-64 bytes)>").
func ParseWebhookSecret(secret string) ([]byte, error) {
	trimmed := strings.TrimSpace(secret)
	if !strings.HasPrefix(trimmed, WebhookSecretPrefix) {
		return nil, ErrInvalidWebhookSecret
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(trimmed, WebhookSecretPrefix))
	if err != nil || len(key) < 24 || len(key) > 64 {
		return nil, ErrInvalidWebhookSecret
	}
	return key, nil
}

// SignWebhook produces a Standard Webhooks webhook-signature header value
// ("v1,<base64(HMAC-SHA256)>") over "<msgID>.<unix_ts>.<body>".
func SignWebhook(msgID string, ts time.Time, body []byte, secrets ...string) string {
	prefix := msgID + "." + strconv.FormatInt(ts.Unix(), 10) + "."
	signed := make([]byte, 0, len(prefix)+len(body))
	signed = append(signed, prefix...)
	signed = append(signed, body...)

	sigs := make([]string, 0, len(secrets))
	for _, raw := range secrets {
		key, err := ParseWebhookSecret(raw)
		if err != nil {
			continue
		}
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write(signed)
		sigs = append(sigs, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return strings.Join(sigs, " ")
}

// VerifyWebhook verifies Standard Webhooks headers and HMAC-SHA256 signature
// against secret within maxSkew of time.Now() (default 5m when <= 0).
func VerifyWebhook(header http.Header, body []byte, secret string, maxSkew time.Duration) error {
	return VerifyWebhookAt(header, body, []string{secret}, time.Now(), maxSkew)
}

// VerifyWebhookAt verifies Standard Webhooks headers and HMAC-SHA256 signatures
// against one or more secrets at now within maxSkew (default 5m when <= 0).
func VerifyWebhookAt(header http.Header, body []byte, secrets []string, now time.Time, maxSkew time.Duration) error {
	keys, err := parseWebhookSecrets(secrets)
	if err != nil {
		return err
	}
	return verifyWebhookWithKeys(header, body, keys, now, maxSkew)
}

func parseWebhookSecrets(secrets []string) ([][]byte, error) {
	keys := make([][]byte, 0, len(secrets))
	for _, raw := range secrets {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		key, err := ParseWebhookSecret(raw)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if len(keys) == 0 {
		return nil, ErrInvalidWebhookSecret
	}
	return keys, nil
}

func verifyWebhookWithKeys(header http.Header, body []byte, keys [][]byte, now time.Time, maxSkew time.Duration) error {
	if maxSkew <= 0 {
		maxSkew = DefaultWebhookMaxSkew
	}
	id := header.Get(HeaderWebhookID)
	ts, err := strconv.ParseInt(header.Get(HeaderWebhookTimestamp), 10, 64)
	if err != nil || !validWebhookID(id) {
		return ErrInvalidWebhookSignature
	}
	var signatures [][]byte
	for _, entry := range strings.Fields(header.Get(HeaderWebhookSignature)) {
		if version, sig, ok := strings.Cut(entry, ","); ok && version == "v1" {
			if got, err := base64.StdEncoding.DecodeString(sig); err == nil && len(got) == sha256.Size {
				signatures = append(signatures, got)
			}
		}
	}
	if len(signatures) == 0 {
		return ErrInvalidWebhookSignature
	}
	if d := now.Sub(time.Unix(ts, 0)); d > maxSkew || d < -maxSkew {
		return fmt.Errorf("%w: %s from receiver clock", ErrStaleWebhookTimestamp, d.Round(time.Second))
	}
	prefix := []byte(id + "." + strconv.FormatInt(ts, 10) + ".")
	for _, key := range keys {
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write(prefix)
		_, _ = mac.Write(body)
		expected := mac.Sum(nil)
		for _, got := range signatures {
			if subtle.ConstantTimeCompare(got, expected) == 1 {
				return nil
			}
		}
	}
	return ErrInvalidWebhookSignature
}

func validWebhookID(id string) bool {
	if id == "" || len(id) > 256 {
		return false
	}
	for i := 0; i < len(id); i++ {
		if id[i] <= ' ' || id[i] > '~' {
			return false
		}
	}
	return true
}

// WebhookConfig configures NewWebhookHandler for signed AuthKit account-event
// webhook ingestion (e.g. POST /v1/webhooks/authkit).
type WebhookConfig struct {
	// Secret is the primary Standard Webhooks signing secret ("whsec_<base64>").
	Secret string
	// Secrets lists additional valid signing secrets during key rotation.
	Secrets []string
	// Users optionally resolves authoritative AuthKit user snapshots.
	Users UserDirectory
	// Sink receives profile updates and erasures in single-tenant mode.
	Sink ProfileSyncSink
	// SinkForScope resolves a tenant-scoped ProfileSyncSink in multi-tenant mode.
	// Takes precedence over Sink when non-nil.
	SinkForScope func(ctx context.Context, scope string) (ProfileSyncSink, error)
	// ScopeFromRequest derives the tenant scope for SinkForScope. When nil,
	// defaults to we.Scope, we.TenantID, or the X-UI-Scope header.
	ScopeFromRequest func(r *http.Request, we WebhookEvent) string
	// MaxSkew bounds timestamp replay tolerance; <= 0 uses DefaultWebhookMaxSkew (5m).
	MaxSkew time.Duration
	// MaxBodyBytes bounds request bodies; <= 0 uses DefaultWebhookMaxBodyBytes (1 MiB).
	MaxBodyBytes int64
	// Now overrides the clock for timestamp verification; nil uses time.Now.
	Now func() time.Time
}

// NewWebhookHandler builds a signed HTTP handler that verifies Standard Webhooks
// headers and dispatches AuthKit account events into Sink (or SinkForScope).
func NewWebhookHandler(cfg WebhookConfig) (http.Handler, error) {
	allSecrets := make([]string, 0, 1+len(cfg.Secrets))
	if strings.TrimSpace(cfg.Secret) != "" {
		allSecrets = append(allSecrets, cfg.Secret)
	}
	allSecrets = append(allSecrets, cfg.Secrets...)
	keys, err := parseWebhookSecrets(allSecrets)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidSyncConfig, err)
	}
	if isNilProfileSyncSink(cfg.Sink) && cfg.SinkForScope == nil {
		return nil, fmt.Errorf("%w: Sink or SinkForScope is required", ErrInvalidSyncConfig)
	}
	maxSkew := cfg.MaxSkew
	if maxSkew <= 0 {
		maxSkew = DefaultWebhookMaxSkew
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultWebhookMaxBodyBytes
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeWebhookError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST is required")
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if err != nil {
			writeWebhookError(w, http.StatusBadRequest, "invalid_request", "failed to read request body")
			return
		}
		if int64(len(body)) > maxBody {
			writeWebhookError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds maximum size")
			return
		}
		if err := verifyWebhookWithKeys(r.Header, body, keys, nowFn(), maxSkew); err != nil {
			writeWebhookError(w, http.StatusUnauthorized, "unauthenticated", err.Error())
			return
		}

		var we WebhookEvent
		if err := json.Unmarshal(body, &we); err != nil {
			writeWebhookError(w, http.StatusBadRequest, "invalid_request", "invalid JSON payload")
			return
		}

		sink := cfg.Sink
		if cfg.SinkForScope != nil {
			var scope string
			if cfg.ScopeFromRequest != nil {
				scope = strings.TrimSpace(cfg.ScopeFromRequest(r, we))
			} else {
				scope = strings.TrimSpace(we.Scope)
				if scope == "" && !we.TenantID.IsZero() {
					scope = we.TenantID.String()
				}
				if scope == "" {
					scope = strings.TrimSpace(r.Header.Get(HeaderScope))
				}
			}
			sink, err = cfg.SinkForScope(r.Context(), scope)
			if err != nil || isNilProfileSyncSink(sink) {
				writeWebhookError(w, http.StatusInternalServerError, "internal_error", "failed to resolve sync sink")
				return
			}
		}

		res, err := syncWebhookEvent(r.Context(), cfg.Users, sink, we)
		if err != nil {
			if errors.Is(err, ErrInvalidWebhookEvent) {
				writeWebhookError(w, http.StatusBadRequest, "invalid_request", err.Error())
				return
			}
			writeWebhookError(w, http.StatusInternalServerError, "internal_error", "failed to sync authkit event")
			return
		}
		if res.Action == SyncActionIgnored {
			writeWebhookJSON(w, http.StatusOK, map[string]any{"ignored": true})
			return
		}
		writeWebhookJSON(w, http.StatusOK, res)
	}), nil
}

func isNilProfileSyncSink(s ProfileSyncSink) bool {
	if s == nil {
		return true
	}
	if c, ok := s.(*client.Client); ok && c == nil {
		return true
	}
	return false
}

func isNilEventSource(e EventSource) bool {
	if e == nil {
		return true
	}
	if c, ok := e.(*authkit.EventsClient); ok && c == nil {
		return true
	}
	return false
}

func writeWebhookJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeWebhookError(w http.ResponseWriter, status int, code, message string) {
	writeWebhookJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": message,
		},
	})
}
