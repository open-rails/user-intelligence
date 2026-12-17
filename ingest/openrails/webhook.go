package openrails

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"strings"
	"time"

	"github.com/open-rails/user-intelligence/internal/httpx"
	"github.com/open-rails/user-intelligence/webhook"
)

// Standard Webhooks header names, secret prefix, and handler defaults matching
// OpenRails' webhook signing format.
const (
	HeaderWebhookID        = webhook.HeaderStandardID
	HeaderWebhookTimestamp = webhook.HeaderStandardTimestamp
	HeaderWebhookSignature = webhook.HeaderStandardSignature
	HeaderScope            = "X-UI-Scope"

	SecretPrefix        = webhook.SecretPrefix
	DefaultMaxSkew      = webhook.DefaultMaxSkew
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
	key, err := webhook.ParseStandardSecret(secret)
	if err != nil {
		return nil, ErrInvalidSecret
	}
	return key, nil
}

// SignWebhook produces a Standard Webhooks webhook-signature header value
// ("v1,<base64(HMAC-SHA256)>") over "<msgID>.<unix_ts>.<body>", matching
// OpenRails' billing.SignStandardWebhook. Multiple secrets produce space-joined
// signatures for rotation windows.
func SignWebhook(msgID string, ts time.Time, body []byte, secrets ...string) string {
	return webhook.SignStandard(msgID, ts, body, secrets...)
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
	keys, err := webhook.ParseStandardSecrets(secrets)
	if err != nil {
		return nil, ErrInvalidSecret
	}
	return keys, nil
}

func verifyWithKeys(header http.Header, body []byte, keys [][]byte, now time.Time, maxSkew time.Duration) error {
	err := webhook.VerifyStandardKeys(header, body, keys, now, maxSkew)
	switch {
	case err == nil:
		return nil
	case errors.Is(err, webhook.ErrStaleTimestamp):
		return fmt.Errorf("%w: %v", ErrStaleTimestamp, err)
	default:
		return ErrInvalidSignature
	}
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
	httpx.WriteJSON(w, status, payload)
}

func writeError(w http.ResponseWriter, status int, code, message string) {
	httpx.WriteError(w, status, code, message)
}
