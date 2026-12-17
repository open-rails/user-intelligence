package webhook

import (
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Standard Webhooks header names used by OpenRails, AuthKit, and inbox/outbox
// whsec_ secrets.
const (
	HeaderStandardID        = "webhook-id"
	HeaderStandardTimestamp = "webhook-timestamp"
	HeaderStandardSignature = "webhook-signature"
)

// ErrInvalidStandardSecret indicates a signing secret does not match the
// Standard Webhooks "whsec_<base64(24-64 bytes)>" format.
var ErrInvalidStandardSecret = errors.New("webhook: secret must be whsec_ followed by base64 of 24-64 bytes")

// ParseStandardSecret validates and decodes a Standard Webhooks signing secret
// ("whsec_<base64(24-64 bytes)>").
func ParseStandardSecret(secret string) ([]byte, error) {
	trimmed := strings.TrimSpace(secret)
	raw, ok := strings.CutPrefix(trimmed, SecretPrefix)
	if !ok {
		return nil, ErrInvalidStandardSecret
	}
	key, err := base64.StdEncoding.DecodeString(raw)
	if err != nil || len(key) < 24 || len(key) > 64 {
		return nil, ErrInvalidStandardSecret
	}
	return key, nil
}

// ParseStandardSecrets validates and decodes one or more non-empty Standard
// Webhooks signing secrets. Returns ErrInvalidStandardSecret if none are given
// or any secret is malformed.
func ParseStandardSecrets(secrets []string) ([][]byte, error) {
	keys := make([][]byte, 0, len(secrets))
	for _, raw := range secrets {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		key, err := ParseStandardSecret(raw)
		if err != nil {
			return nil, err
		}
		keys = append(keys, key)
	}
	if len(keys) == 0 {
		return nil, ErrInvalidStandardSecret
	}
	return keys, nil
}

// SignStandard produces a Standard Webhooks webhook-signature header value
// ("v1,<base64(HMAC-SHA256)>") over "<msgID>.<unix_ts>.<body>". Multiple
// secrets produce space-joined signatures for rotation windows.
func SignStandard(msgID string, ts time.Time, body []byte, secrets ...string) string {
	prefix := msgID + "." + strconv.FormatInt(ts.Unix(), 10) + "."
	signed := make([]byte, 0, len(prefix)+len(body))
	signed = append(signed, prefix...)
	signed = append(signed, body...)

	sigs := make([]string, 0, len(secrets))
	for _, raw := range secrets {
		key, err := ParseStandardSecret(raw)
		if err != nil {
			continue
		}
		mac := hmac.New(sha256.New, key)
		_, _ = mac.Write(signed)
		sigs = append(sigs, "v1,"+base64.StdEncoding.EncodeToString(mac.Sum(nil)))
	}
	return strings.Join(sigs, " ")
}

// VerifyStandardAt checks Standard Webhooks headers and HMAC-SHA256 signatures
// against one or more whsec_ secrets at now within maxSkew (default 5m).
func VerifyStandardAt(header http.Header, body []byte, secrets []string, now time.Time, maxSkew time.Duration) error {
	keys, err := ParseStandardSecrets(secrets)
	if err != nil {
		return err
	}
	return VerifyStandardKeys(header, body, keys, now, maxSkew)
}

// VerifyStandardKeys checks Standard Webhooks headers and HMAC-SHA256
// signatures against pre-decoded secret keys at now within maxSkew (default 5m).
func VerifyStandardKeys(header http.Header, body []byte, keys [][]byte, now time.Time, maxSkew time.Duration) error {
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	id := header.Get(HeaderStandardID)
	ts, err := strconv.ParseInt(header.Get(HeaderStandardTimestamp), 10, 64)
	if err != nil || !validStandardWebhookID(id) {
		return ErrInvalidSignature
	}

	var signatures [][]byte
	for _, entry := range strings.Fields(header.Get(HeaderStandardSignature)) {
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

func validStandardWebhookID(id string) bool {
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
