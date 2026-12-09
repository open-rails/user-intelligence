package inbox

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"encoding/binary"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"github.com/open-rails/user-intelligence/outbox"
	"github.com/open-rails/user-intelligence/profiles"
)

const unsubscribeTokenV2 byte = 2

// Unsubscribe is where marketing email's one-click unsubscribe links point
// and the keys that sign them. A link is {BaseURL}/unsubscribe/{token}: the
// handler's route, which clears the person's marketing flag on a POST (a
// mail client's List-Unsubscribe-Post, or the form a GET shows a person).
type Unsubscribe struct {
	// BaseURL is the https URL where the host serves Handler, such as
	// "https://shop.example/api/inbox".
	BaseURL string
	// Secrets are the signing keys, in webhook.NewSecret's form ("whsec_..."):
	// the first signs, any verifies. List the new first while rotating, and
	// keep the old while its links are in mailboxes.
	Secrets []string
	// MaxAge optionally bounds how long an unsubscribe token remains valid.
	// Zero disables expiry (default for RFC 8058 mailbox links). When > 0,
	// tokens older than MaxAge (and legacy tokens without an issued-at
	// timestamp) are rejected.
	MaxAge time.Duration
	// IgnoreStaleAfterOptIn, when true, ignores unsubscribe POST requests whose
	// token was issued before the user's latest marketing_set_at opt-in
	// timestamp so old forwarded emails cannot override a newer re-opt-in.
	IgnoreStaleAfterOptIn bool
}

type unsubscriber struct {
	base                  string
	keys                  [][]byte
	maxAge                time.Duration
	ignoreStaleAfterOptIn bool
	now                   func() time.Time
}

func newUnsubscriber(u Unsubscribe) (*unsubscriber, error) {
	base := strings.TrimRight(u.BaseURL, "/")
	p, err := url.Parse(base)
	if err != nil || p.Scheme != "https" || p.Host == "" || p.User != nil || p.RawQuery != "" || p.Fragment != "" {
		return nil, fmt.Errorf("unsubscribe base URL %q must be an https URL", u.BaseURL)
	}
	if len(u.Secrets) == 0 {
		return nil, errors.New("unsubscribe links need a signing secret")
	}
	if u.MaxAge < 0 {
		return nil, errors.New("unsubscribe MaxAge must not be negative")
	}
	out := &unsubscriber{
		base:                  base,
		maxAge:                u.MaxAge,
		ignoreStaleAfterOptIn: u.IgnoreStaleAfterOptIn,
		now:                   time.Now,
	}
	for _, s := range u.Secrets {
		raw, ok := strings.CutPrefix(s, "whsec_")
		if !ok {
			return nil, errors.New("an unsubscribe secret is whsec_ and the base64 of 24-64 bytes")
		}
		key, err := base64.StdEncoding.DecodeString(raw)
		if err != nil || len(key) < 24 || len(key) > 64 {
			return nil, errors.New("an unsubscribe secret is whsec_ and the base64 of 24-64 bytes")
		}
		out.keys = append(out.keys, key)
	}
	return out, nil
}

// link is a user's signed unsubscribe URL in scope, embedding the UTC microsecond
// issued-at timestamp for optional TTL and re-opt-in epoch checks.
func (u *unsubscriber) link(scope, userID string) string {
	id := uuid.MustParse(userID)
	payload := make([]byte, 0, 1+8+16+len(scope))
	payload = append(payload, unsubscribeTokenV2)
	payload = binary.BigEndian.AppendUint64(payload, uint64(u.now().UTC().UnixMicro()))
	payload = append(payload, id[:]...)
	payload = append(payload, scope...)
	return u.base + "/unsubscribe/" + base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(macV2(u.keys[0], payload))
}

// verify returns the scope, user, and optional issued-at timestamp a token
// names, if a key signed it and (when MaxAge > 0) it has not expired. Legacy
// v1 tokens without an issued-at timestamp remain valid when MaxAge == 0.
func (u *unsubscriber) verify(token string) (scope, userID string, issuedAt time.Time, ok bool) {
	p, s, found := strings.Cut(token, ".")
	payload, err := base64.RawURLEncoding.DecodeString(p)
	sig, serr := base64.RawURLEncoding.DecodeString(s)
	if !found || err != nil || serr != nil || len(sig) != 16 {
		return "", "", time.Time{}, false
	}
	// Try versioned v2 payload: [version=2][8-byte unixMicro][16-byte uuid][scope].
	if len(payload) > 1+8+16 && len(payload) <= 1+8+16+512 && payload[0] == unsubscribeTokenV2 {
		for _, key := range u.keys {
			if hmac.Equal(sig, macV2(key, payload)) {
				ts := time.UnixMicro(int64(binary.BigEndian.Uint64(payload[1:9]))).UTC()
				if u.maxAge > 0 && u.now().UTC().Sub(ts) > u.maxAge {
					return "", "", time.Time{}, false
				}
				return string(payload[25:]), uuid.UUID(payload[9:25]).String(), ts, true
			}
		}
	}
	// Backwards-compatible legacy v1 payload: [16-byte uuid][scope].
	if len(payload) > 16 && len(payload) <= 16+512 {
		for _, key := range u.keys {
			if hmac.Equal(sig, mac(key, payload)) {
				if u.maxAge > 0 {
					return "", "", time.Time{}, false
				}
				return string(payload[16:]), uuid.UUID(payload[:16]).String(), time.Time{}, true
			}
		}
	}
	return "", "", time.Time{}, false
}

func mac(key, payload []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte("user-intelligence unsubscribe\x00"))
	h.Write(payload)
	return h.Sum(nil)[:16]
}

func macV2(key, payload []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte("user-intelligence unsubscribe v2\x00"))
	h.Write(payload)
	return h.Sum(nil)[:16]
}

// unsubscribe clears the marketing flag a link names in a single PostgreSQL
// transaction: checking stale-after-opt-in against GREATEST(marketing_set_at,
// profiles.consented_at), clearing notification_recipients.marketing, revoking
// profiles email consent, recording an unsubscribe suppression, and cancelling
// queued marketing/outreach email rows in the outbox.
func (h *handler) unsubscribe(w http.ResponseWriter, r *http.Request) {
	scope, user, issuedAt, ok := h.inbox.unsubscribe.verify(r.PathValue("token"))
	if !ok {
		page(w, http.StatusBadRequest, "This unsubscribe link is not valid.", false)
		return
	}
	store, err := h.inbox.Store(scope)
	if err == nil {
		err = pgx.BeginFunc(r.Context(), h.inbox.cfg.Pool, func(tx pgx.Tx) error {
			if h.inbox.unsubscribe.ignoreStaleAfterOptIn && !issuedAt.IsZero() {
				consent, cerr := store.MarketingTx(r.Context(), tx, user)
				if cerr != nil {
					return cerr
				}
				optedIn := consent.OptedIn
				var latestOptIn *time.Time
				if consent.OptedIn && consent.SetAt != nil {
					t := consent.SetAt.UTC()
					latestOptIn = &t
				}
				if h.inbox.cfg.Profiles != nil {
					prof, perr := h.inbox.cfg.Profiles.GetTx(r.Context(), tx, scope, user)
					if perr != nil && !errors.Is(perr, profiles.ErrNotFound) {
						return perr
					}
					if perr == nil && prof.ErasedAt == nil && prof.Consent.EmailMarketing {
						optedIn = true
						if prof.Consent.ConsentedAt != nil {
							t := prof.Consent.ConsentedAt.UTC()
							if latestOptIn == nil || t.After(*latestOptIn) {
								latestOptIn = &t
							}
						}
					}
				}
				if optedIn && latestOptIn != nil && issuedAt.Before(*latestOptIn) {
					return nil
				}
			}
			if err := store.SetMarketingTx(r.Context(), tx, user, false); err != nil {
				return err
			}
			if h.inbox.cfg.Profiles != nil {
				if err := h.inbox.cfg.Profiles.RevokeChannelConsentTx(r.Context(), tx, scope, user, outbox.ChannelEmail, "one_click_unsubscribe"); err != nil {
					return err
				}
			}
			if h.inbox.cfg.Outbox != nil {
				if err := h.inbox.cfg.Outbox.SuppressTx(r.Context(), tx, scope, outbox.ChannelEmail, user, "", outbox.ReasonUnsubscribe, "one_click_unsubscribe"); err != nil {
					return err
				}
				if _, err := h.inbox.cfg.Outbox.CancelQueuedTx(r.Context(), tx, scope, outbox.ChannelEmail, user, "", []string{outbox.ClassificationMarketing, outbox.ClassificationOutreach}, outbox.ReasonUnsubscribe); err != nil {
					return err
				}
			}
			return nil
		})
	}
	if err != nil {
		h.inbox.log.ErrorContext(r.Context(), "inbox request failed", "op", "unsubscribe", "error", err)
		page(w, http.StatusInternalServerError, "Something went wrong. Please try again later.", false)
		return
	}
	page(w, http.StatusOK, "You are unsubscribed and will receive no more marketing email.", false)
}

// unsubscribeForm asks before unsubscribing: a link scanner's GET must not.
func (h *handler) unsubscribeForm(w http.ResponseWriter, r *http.Request) {
	if _, _, _, ok := h.inbox.unsubscribe.verify(r.PathValue("token")); !ok {
		page(w, http.StatusBadRequest, "This unsubscribe link is not valid.", false)
		return
	}
	page(w, http.StatusOK, "Unsubscribe from marketing email?", true)
}

func page(w http.ResponseWriter, status int, text string, form bool) {
	w.Header().Set("Content-Type", "text/html; charset=utf-8")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	// The token is in the URL.
	w.Header().Set("Referrer-Policy", "no-referrer")
	w.Header().Set("Content-Security-Policy", "default-src 'none'; style-src 'unsafe-inline'; form-action 'self'; frame-ancestors 'none'")
	w.WriteHeader(status)
	body := `<p>` + text + `</p>`
	if form {
		body += `<form method="post"><input type="hidden" name="List-Unsubscribe" value="One-Click"><button type="submit">Unsubscribe</button></form>`
	}
	fmt.Fprintf(w, `<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1"><title>Unsubscribe</title></head><body style="font-family:sans-serif;max-width:32rem;margin:3rem auto;padding:0 1rem">%s</body></html>`, body)
}
