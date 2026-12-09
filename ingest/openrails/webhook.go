package openrails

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
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Standard Webhooks header names, secret prefix, and handler defaults matching
// OpenRails' webhook signing format.
const (
	HeaderWebhookID        = "webhook-id"
	HeaderWebhookTimestamp = "webhook-timestamp"
	HeaderWebhookSignature = "webhook-signature"
	HeaderScope            = "X-UI-Scope"

	SecretPrefix        = "whsec_"
	DefaultMaxSkew      = 5 * time.Minute
	DefaultMaxBodyBytes = 1 << 20 // 1 MiB
)

var (
	// ErrInvalidSecret indicates a webhook signing secret does not match OpenRails' whsec_ format.
	ErrInvalidSecret = errors.New("openrails: webhook secret must be whsec_ followed by base64 of 24-64 bytes")
	// ErrInvalidSignature indicates missing, malformed, or non-matching webhook signature headers.
	ErrInvalidSignature = errors.New("openrails: invalid webhook signature")
	// ErrStaleTimestamp indicates the webhook timestamp is outside the allowed replay window.
	ErrStaleTimestamp = errors.New("openrails: webhook timestamp outside tolerance")
)

// ParseWebhookSecret validates and decodes an OpenRails Standard Webhooks
// signing secret ("whsec_<base64(24-64 bytes)>").
func ParseWebhookSecret(secret string) ([]byte, error) {
	trimmed := strings.TrimSpace(secret)
	if !strings.HasPrefix(trimmed, SecretPrefix) {
		return nil, ErrInvalidSecret
	}
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(trimmed, SecretPrefix))
	if err != nil || len(key) < 24 || len(key) > 64 {
		return nil, ErrInvalidSecret
	}
	return key, nil
}

// SignWebhook produces a Standard Webhooks webhook-signature header value
// ("v1,<base64(HMAC-SHA256)>") over "<msgID>.<unix_ts>.<body>", matching
// OpenRails' billing.SignStandardWebhook. Multiple secrets produce space-joined
// signatures for rotation windows.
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

// VerifyWebhook checks OpenRails Standard Webhooks headers and HMAC-SHA256
// signature against secret within maxSkew of time.Now() (default 5m when <= 0).
func VerifyWebhook(header http.Header, body []byte, secret string, maxSkew time.Duration) error {
	return VerifyWebhookAt(header, body, []string{secret}, time.Now(), maxSkew)
}

// VerifyWebhookAt checks OpenRails Standard Webhooks headers and HMAC-SHA256
// signatures against one or more secrets at now within maxSkew (default 5m when <= 0).
func VerifyWebhookAt(header http.Header, body []byte, secrets []string, now time.Time, maxSkew time.Duration) error {
	keys, err := parseSecrets(secrets)
	if err != nil {
		return err
	}
	return verifyWithKeys(header, body, keys, now, maxSkew)
}

func parseSecrets(secrets []string) ([][]byte, error) {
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
		return nil, ErrInvalidSecret
	}
	return keys, nil
}

func verifyWithKeys(header http.Header, body []byte, keys [][]byte, now time.Time, maxSkew time.Duration) error {
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	id := header.Get(HeaderWebhookID)
	tsRaw := header.Get(HeaderWebhookTimestamp)
	ts, err := strconv.ParseInt(tsRaw, 10, 64)
	if err != nil || !validWebhookID(id) {
		return ErrInvalidSignature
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
		return ErrInvalidSignature
	}

	if d := now.Sub(time.Unix(ts, 0)); d > maxSkew || d < -maxSkew {
		return fmt.Errorf("%w: %s from receiver clock", ErrStaleTimestamp, d.Round(time.Second))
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
	return ErrInvalidSignature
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

// WebhookConfig configures NewWebhookHandler.
type WebhookConfig struct {
	// Secret is the primary OpenRails webhook signing secret ("whsec_<base64>").
	Secret string
	// Secrets lists additional valid signing secrets (e.g. during secret rotation).
	Secrets []string

	// Sink receives mapped events in single-tenant mode. At least one of Sink
	// or SinkForScope must be configured.
	Sink Sink

	// SinkForScope resolves a tenant-scoped Sink for multi-tenant servers.
	// Takes precedence over Sink when non-nil.
	SinkForScope func(ctx context.Context, scope string) (Sink, error)

	// ScopeFromRequest derives the tenant scope passed to SinkForScope. When
	// nil, defaults to evt.Scope, evt.MerchantID, or the X-UI-Scope header.
	ScopeFromRequest func(r *http.Request, evt Event) string

	// ResolveUserID optionally resolves a User Intelligence UUID from an Event
	// before falling back to evt.UserID / evt.CustomerID.
	ResolveUserID func(ctx context.Context, evt Event) (string, error)

	// MaxSkew bounds webhook timestamp replay tolerance; <= 0 uses DefaultMaxSkew (5m).
	MaxSkew time.Duration

	// MaxBodyBytes bounds webhook request bodies; <= 0 uses DefaultMaxBodyBytes (1 MiB).
	MaxBodyBytes int64

	// Now overrides the clock for timestamp verification; nil uses time.Now.
	Now func() time.Time
}

// NewWebhookHandler builds an http.Handler that verifies OpenRails Standard
// Webhooks signatures, enforces body and replay bounds, and ingests mapped
// commerce events into Sink (or SinkForScope).
func NewWebhookHandler(cfg WebhookConfig) (http.Handler, error) {
	allSecrets := make([]string, 0, 1+len(cfg.Secrets))
	if strings.TrimSpace(cfg.Secret) != "" {
		allSecrets = append(allSecrets, cfg.Secret)
	}
	allSecrets = append(allSecrets, cfg.Secrets...)
	keys, err := parseSecrets(allSecrets)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrInvalidConfig, err)
	}
	if cfg.Sink == nil && cfg.SinkForScope == nil {
		return nil, fmt.Errorf("%w: Sink or SinkForScope is required", ErrInvalidConfig)
	}
	maxSkew := cfg.MaxSkew
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	maxBody := cfg.MaxBodyBytes
	if maxBody <= 0 {
		maxBody = DefaultMaxBodyBytes
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.Header().Set("Allow", http.MethodPost)
			writeError(w, http.StatusMethodNotAllowed, "method_not_allowed", "POST is required")
			return
		}

		body, err := io.ReadAll(io.LimitReader(r.Body, maxBody+1))
		if err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "failed to read request body")
			return
		}
		if int64(len(body)) > maxBody {
			writeError(w, http.StatusRequestEntityTooLarge, "payload_too_large", "request body exceeds maximum size")
			return
		}

		if err := verifyWithKeys(r.Header, body, keys, nowFn(), maxSkew); err != nil {
			writeError(w, http.StatusUnauthorized, "unauthenticated", err.Error())
			return
		}

		var evt Event
		if err := json.Unmarshal(body, &evt); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request", "invalid JSON payload")
			return
		}

		if !IsRecognizedEventType(evt.Type) {
			writeJSON(w, http.StatusOK, map[string]any{"ignored": true})
			return
		}

		sink := cfg.Sink
		if cfg.SinkForScope != nil {
			var scope string
			if cfg.ScopeFromRequest != nil {
				scope = strings.TrimSpace(cfg.ScopeFromRequest(r, evt))
			} else {
				scope = firstNonEmpty(evt.Scope, evt.MerchantID, r.Header.Get(HeaderScope))
			}
			sink, err = cfg.SinkForScope(r.Context(), scope)
			if err != nil || sink == nil {
				writeError(w, http.StatusInternalServerError, "internal_error", "failed to resolve ingestion sink")
				return
			}
		}

		var opts []IngestOption
		if cfg.ResolveUserID != nil {
			opts = append(opts, WithUserResolver(cfg.ResolveUserID))
		}

		res, err := IngestEvent(r.Context(), sink, evt, opts...)
		if err != nil {
			if errors.Is(err, ErrInvalidEvent) || errors.Is(err, ErrMissingUserID) {
				writeError(w, http.StatusBadRequest, "invalid_request", err.Error())
				return
			}
			writeError(w, http.StatusInternalServerError, "internal_error", "failed to ingest openrails event")
			return
		}

		if res.Ignored {
			writeJSON(w, http.StatusOK, map[string]any{"ignored": true})
			return
		}
		writeJSON(w, http.StatusOK, map[string]any{
			"ingested":          true,
			"event_kind":        res.EventKind,
			"user_id":           res.UserID,
			"behavior_recorded": res.BehaviorRecorded,
			"profile_updated":   res.ProfileUpdated,
		})
	}), nil
}

func writeJSON(w http.ResponseWriter, status int, payload any) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	writeJSON(w, status, map[string]any{
		"error": map[string]string{
			"code":    code,
			"message": message,
		},
	})
}
