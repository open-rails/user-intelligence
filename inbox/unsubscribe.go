package inbox

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strings"

	"github.com/google/uuid"
)

// Unsubscribe is where marketing email's one-click unsubscribe links point
// and the keys that sign them. A link is {BaseURL}/unsubscribe/{token}: the
// handler's route, which clears the person's marketing flag on a POST (a
// mail client's List-Unsubscribe-Post, or the form a GET shows a person).
type Unsubscribe struct {
	// BaseURL is the https URL where the host serves Handler, such as
	// "https://shop.example/api/inbox".
	BaseURL string
	// Secrets are the signing keys, in webhook.NewSecret's form: the first
	// signs, any verifies. List the new first while rotating, and keep the old
	// while its links are in mailboxes.
	Secrets []string
}

type unsubscriber struct {
	base string
	keys [][]byte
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
	out := &unsubscriber{base: base}
	for _, s := range u.Secrets {
		key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, "whsec_"))
		if err != nil || len(key) < 24 || len(key) > 64 {
			return nil, errors.New("an unsubscribe secret is whsec_ and the base64 of 24-64 bytes")
		}
		out.keys = append(out.keys, key)
	}
	return out, nil
}

// link is a user's unsubscribe URL in scope; it never expires.
func (u *unsubscriber) link(scope, userID string) string {
	id := uuid.MustParse(userID)
	payload := append(id[:], scope...)
	return u.base + "/unsubscribe/" + base64.RawURLEncoding.EncodeToString(payload) + "." + base64.RawURLEncoding.EncodeToString(mac(u.keys[0], payload))
}

// verify returns the scope and user a token names, if a key signed it.
func (u *unsubscriber) verify(token string) (scope, userID string, ok bool) {
	p, s, found := strings.Cut(token, ".")
	payload, err := base64.RawURLEncoding.DecodeString(p)
	sig, serr := base64.RawURLEncoding.DecodeString(s)
	if !found || err != nil || serr != nil || len(payload) <= 16 || len(payload) > 16+512 {
		return "", "", false
	}
	for _, key := range u.keys {
		if hmac.Equal(sig, mac(key, payload)) {
			return string(payload[16:]), uuid.UUID(payload[:16]).String(), true
		}
	}
	return "", "", false
}

func mac(key, payload []byte) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte("user-intelligence unsubscribe\x00"))
	h.Write(payload)
	return h.Sum(nil)[:16]
}

// unsubscribe clears the marketing flag a link names: a mail client's
// one-click POST (RFC 8058) or the form unsubscribeForm shows.
func (h *handler) unsubscribe(w http.ResponseWriter, r *http.Request) {
	scope, user, ok := h.inbox.unsubscribe.verify(r.PathValue("token"))
	if !ok {
		page(w, http.StatusBadRequest, "This unsubscribe link is not valid.", false)
		return
	}
	store, err := h.inbox.Store(scope)
	if err == nil {
		err = store.SetMarketing(r.Context(), user, false)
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
	if _, _, ok := h.inbox.unsubscribe.verify(r.PathValue("token")); !ok {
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
