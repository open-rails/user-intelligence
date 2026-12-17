package polls

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"net"
	"net/http"
	"net/netip"
	"strings"
	"time"
)

const (
	// DefaultAnonymousCookieName is the default HttpOnly cookie carrying a
	// server-signed anonymous poll voter token.
	DefaultAnonymousCookieName = "or_poll_vid"
	// DefaultAnonymousCookieMaxAge is the default lifetime of the signed
	// anonymous voter cookie (1 year).
	DefaultAnonymousCookieMaxAge = 365 * 24 * time.Hour
	// MinAnonymousCookieSecretBytes is the minimum key length required for
	// HMAC-SHA256 anonymous voter cookie signing.
	MinAnonymousCookieSecretBytes = 16

	anonCookieVersion   = "v1"
	anonCookieMACPrefix = "or-poll-vid:v1\x00"
	anonIPMACPrefix     = "or-poll-ip:v1\x00"
	anonRandomIDBytes   = 16
)

func mintRandomVisitorID() (string, error) {
	var raw [anonRandomIDBytes]byte
	if _, err := rand.Read(raw[:]); err != nil {
		return "", fmt.Errorf("polls: generate anonymous voter ID: %w", err)
	}
	return base64.RawURLEncoding.EncodeToString(raw[:]), nil
}

func computeAnonymousCookieMAC(secret []byte, scope, appID, vid string) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(anonCookieMACPrefix))
	_, _ = mac.Write([]byte(scope))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write([]byte(appID))
	_, _ = mac.Write([]byte{0})
	_, _ = mac.Write([]byte(vid))
	return mac.Sum(nil)
}

func signAnonymousCookieValue(secret []byte, scope, appID, vid string) string {
	sig := computeAnonymousCookieMAC(secret, scope, appID, vid)
	return anonCookieVersion + "." + vid + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func verifyAnonymousCookieValue(secret []byte, scope, appID, raw string) (string, bool) {
	if len(secret) == 0 {
		return "", false
	}
	rest, ok := strings.CutPrefix(raw, anonCookieVersion+".")
	if !ok {
		return "", false
	}
	dot := strings.LastIndexByte(rest, '.')
	if dot <= 0 || dot == len(rest)-1 {
		return "", false
	}
	vid := rest[:dot]
	sigEncoded := rest[dot+1:]
	if len(vid) == 0 || len(vid) > MaxVisitorTokenBytes || !isSafeCookieToken(vid) {
		return "", false
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(sigEncoded)
	if err != nil || len(gotSig) != sha256.Size {
		return "", false
	}
	expected := computeAnonymousCookieMAC(secret, scope, appID, vid)
	if !hmac.Equal(gotSig, expected) {
		return "", false
	}
	return vid, true
}

func isSafeCookieToken(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_' || c == ':' {
			continue
		}
		return false
	}
	return true
}

func readAnonymousCookie(r *http.Request, name, scope, appID string, secret []byte) (string, bool) {
	if r == nil || name == "" || len(secret) == 0 {
		return "", false
	}
	c, err := r.Cookie(name)
	if err != nil || c == nil {
		return "", false
	}
	return verifyAnonymousCookieValue(secret, scope, appID, strings.TrimSpace(c.Value))
}

func writeAnonymousCookie(w http.ResponseWriter, r *http.Request, name, scope, appID, vid string, secret []byte, secureOverride *bool) {
	if w == nil || name == "" || len(secret) == 0 || vid == "" {
		return
	}
	secure := isHTTPSRequest(r)
	if secureOverride != nil {
		secure = *secureOverride
	}
	http.SetCookie(w, &http.Cookie{
		Name:     name,
		Value:    signAnonymousCookieValue(secret, scope, appID, vid),
		Path:     "/",
		MaxAge:   int(DefaultAnonymousCookieMaxAge / time.Second),
		HttpOnly: true,
		Secure:   secure,
		SameSite: http.SameSiteLaxMode,
	})
}

func isHTTPSRequest(r *http.Request) bool {
	if r == nil {
		return false
	}
	if r.TLS != nil {
		return true
	}
	if xfp := strings.TrimSpace(r.Header.Get("X-Forwarded-Proto")); xfp != "" {
		if first, _, _ := strings.Cut(xfp, ","); strings.EqualFold(strings.TrimSpace(first), "https") {
			return true
		}
	}
	return false
}

// deriveIPVisitorID computes a deterministic, opaque visitor token bound to
// (scope, appID, normalizedIP). Raw IP addresses are never stored or echoed.
func deriveIPVisitorID(secret []byte, scope, appID, rawIP string) string {
	normIP := normalizeClientIP(rawIP)
	if normIP == "" {
		return ""
	}
	var sum []byte
	if len(secret) > 0 {
		mac := hmac.New(sha256.New, secret)
		_, _ = mac.Write([]byte(anonIPMACPrefix))
		_, _ = mac.Write([]byte(scope))
		_, _ = mac.Write([]byte{0})
		_, _ = mac.Write([]byte(appID))
		_, _ = mac.Write([]byte{0})
		_, _ = mac.Write([]byte(normIP))
		sum = mac.Sum(nil)
	} else {
		h := sha256.New()
		_, _ = h.Write([]byte(anonIPMACPrefix))
		_, _ = h.Write([]byte(scope))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(appID))
		_, _ = h.Write([]byte{0})
		_, _ = h.Write([]byte(normIP))
		sum = h.Sum(nil)
	}
	return "ip:" + base64.RawURLEncoding.EncodeToString(sum[:16])
}

func normalizeClientIP(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		s = strings.TrimSpace(host)
	}
	if addr, err := netip.ParseAddr(s); err == nil {
		return addr.Unmap().String()
	}
	return s
}

func remoteAddrIP(remoteAddr string) string {
	host := strings.TrimSpace(remoteAddr)
	if host == "" {
		return ""
	}
	if h, _, err := net.SplitHostPort(host); err == nil {
		host = h
	}
	addr, err := netip.ParseAddr(host)
	if err != nil {
		return ""
	}
	return addr.Unmap().String()
}

func validCookieName(name string) bool {
	if name == "" || len(name) > 64 {
		return false
	}
	for i := 0; i < len(name); i++ {
		c := name[i]
		if (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '_' || c == '-' {
			continue
		}
		return false
	}
	return true
}
