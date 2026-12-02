// Package webhook carries inbox batches over HTTP, signed per Standard
// Webhooks (standardwebhooks.com): a producer's Publisher posts each batch to
// the receiving inbox's producer route (inbox.Inbox.Handler), which verifies
// it with Verify. Delivery is at least once; the producer retries from its own
// job queue, and the inbox ignores a change at or below the notice's sequence,
// so a redelivery changes nothing.
package webhook

import (
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// The Standard Webhooks headers.
const (
	HeaderID        = "webhook-id"
	HeaderTimestamp = "webhook-timestamp"
	HeaderSignature = "webhook-signature"
)

// Tolerance bounds how far a delivery's timestamp may be from the receiver's
// clock, either way. Each attempt is signed anew, so a retry is never stale.
const Tolerance = 5 * time.Minute

var (
	// ErrSignature is a delivery no secret signed, or one missing its headers.
	ErrSignature = errors.New("webhook: no valid signature")
	// ErrTimestamp is a signed delivery outside Tolerance.
	ErrTimestamp = errors.New("webhook: timestamp outside tolerance")
)

const secretPrefix = "whsec_"

// Secret is a symmetric signing key, shared by one producer and its inbox.
type Secret struct{ key []byte }

// ParseSecret reads a secret: "whsec_" and the standard base64 of 24-64 random
// bytes. The prefix may be omitted.
func ParseSecret(s string) (Secret, error) {
	key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, secretPrefix))
	if err != nil || len(key) < 24 || len(key) > 64 {
		return Secret{}, errors.New("webhook: a secret is whsec_ and the base64 of 24-64 bytes")
	}
	return Secret{key: key}, nil
}

// NewSecret returns a fresh 32-byte secret in ParseSecret's form.
func NewSecret() string {
	key := make([]byte, 32)
	_, _ = rand.Read(key)
	return secretPrefix + base64.StdEncoding.EncodeToString(key)
}

// Signature returns the "v1,<base64>" signature of id.timestamp.body.
func (s Secret) Signature(id string, timestamp int64, body []byte) string {
	return "v1," + base64.StdEncoding.EncodeToString(s.mac(id, timestamp, body))
}

func (s Secret) mac(id string, timestamp int64, body []byte) []byte {
	m := hmac.New(sha256.New, s.key)
	m.Write([]byte(id + "." + strconv.FormatInt(timestamp, 10) + "."))
	m.Write(body)
	return m.Sum(nil)
}

// Sign sets the Standard Webhooks headers on h for body.
func Sign(h http.Header, s Secret, id string, at time.Time, body []byte) {
	ts := at.Unix()
	h.Set(HeaderID, id)
	h.Set(HeaderTimestamp, strconv.FormatInt(ts, 10))
	h.Set(HeaderSignature, s.Signature(id, ts, body))
}

// CheckHeaders is what Verify checks before the body: an id, a timestamp
// within Tolerance of now and at least one well-formed v1 signature. A
// receiver calls it before reading a body it may then refuse.
func CheckHeaders(h http.Header, now time.Time) error {
	_, _, _, err := headers(h, now)
	return err
}

// Verify checks h (CheckHeaders), then that one of secrets signed body under
// its id and timestamp: any of the header's space-separated signatures. It
// returns the delivery's id.
func Verify(h http.Header, body []byte, now time.Time, secrets ...Secret) (string, error) {
	id, ts, signatures, err := headers(h, now)
	if err != nil {
		return "", err
	}
	if !signed(id, ts, body, signatures, secrets) {
		return "", ErrSignature
	}
	return id, nil
}

func headers(h http.Header, now time.Time) (id string, ts int64, signatures []string, err error) {
	id, raw := h.Get(HeaderID), h.Get(HeaderTimestamp)
	ts, err = strconv.ParseInt(raw, 10, 64)
	if err != nil || !validID(id) {
		return "", 0, nil, ErrSignature
	}
	for _, entry := range strings.Fields(h.Get(HeaderSignature)) {
		if version, sig, ok := strings.Cut(entry, ","); ok && version == "v1" {
			if got, err := base64.StdEncoding.DecodeString(sig); err == nil && len(got) == sha256.Size {
				signatures = append(signatures, sig)
			}
		}
	}
	if len(signatures) == 0 {
		return "", 0, nil, ErrSignature
	}
	if d := now.Sub(time.Unix(ts, 0)); d > Tolerance || d < -Tolerance {
		return "", 0, nil, fmt.Errorf("%w: %s from the receiver's clock", ErrTimestamp, d.Round(time.Second))
	}
	return id, ts, signatures, nil
}

func signed(id string, ts int64, body []byte, signatures []string, secrets []Secret) bool {
	for _, sig := range signatures {
		got, err := base64.StdEncoding.DecodeString(sig)
		if err != nil {
			continue
		}
		for _, s := range secrets {
			if len(s.key) > 0 && hmac.Equal(got, s.mac(id, ts, body)) {
				return true
			}
		}
	}
	return false
}

// validID admits 1-256 printable ASCII characters without spaces.
func validID(id string) bool {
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
