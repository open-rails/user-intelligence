package webhook

import (
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"
)

// The Standard Webhooks reference libraries' vector.
const (
	vectorSecret = "whsec_MfKQ9r8GKYqrTwjUPD8ILPZIo2LaLaSw"
	vectorID     = "msg_p5jXN8AQM9LWM0D4loKWxJek"
	vectorTS     = 1614265330
	vectorBody   = `{"test": 2432232314}`
	vectorSig    = "v1,g0hM9SsE+OTPJTGt/tmIKtSyZlE3uFJELVlNIOLJ1OE="
)

func TestSignatureMatchesTheReferenceVector(t *testing.T) {
	s, err := ParseSecret(vectorSecret)
	if err != nil {
		t.Fatal(err)
	}
	if got := s.Signature(vectorID, vectorTS, []byte(vectorBody)); got != vectorSig {
		t.Fatalf("signature %s, want %s", got, vectorSig)
	}
	at := time.Unix(vectorTS, 0)
	h := http.Header{}
	h.Set(HeaderID, vectorID)
	h.Set(HeaderTimestamp, "1614265330")
	// Rotation: the header lists the old key's signature beside the new.
	h.Set(HeaderSignature, "v1,"+strings.Repeat("A", 44)+" v1a,ignored "+vectorSig)
	if id, err := Verify(h, []byte(vectorBody), at.Add(Tolerance), s); err != nil || id != vectorID {
		t.Fatalf("verify: %q %v", id, err)
	}
	other, err := ParseSecret(NewSecret())
	if err != nil {
		t.Fatal(err)
	}
	if _, err := Verify(h, []byte(vectorBody), at, other, s); err != nil {
		t.Fatalf("a listed secret did not verify: %v", err)
	}
	for name, c := range map[string]struct {
		header func(http.Header)
		body   string
		now    time.Time
		want   error
	}{
		"other body":   {func(http.Header) {}, `{"test": 2432232315}`, at, ErrSignature},
		"other id":     {func(h http.Header) { h.Set(HeaderID, "msg_other") }, vectorBody, at, ErrSignature},
		"other time":   {func(h http.Header) { h.Set(HeaderTimestamp, "1614265331") }, vectorBody, at, ErrSignature},
		"no signature": {func(h http.Header) { h.Del(HeaderSignature) }, vectorBody, at, ErrSignature},
		"no id":        {func(h http.Header) { h.Del(HeaderID) }, vectorBody, at, ErrSignature},
		"stale":        {func(http.Header) {}, vectorBody, at.Add(Tolerance + time.Second), ErrTimestamp},
		"future":       {func(http.Header) {}, vectorBody, at.Add(-Tolerance - time.Second), ErrTimestamp},
	} {
		t.Run(name, func(t *testing.T) {
			h := h.Clone()
			c.header(h)
			if _, err := Verify(h, []byte(c.body), c.now, s); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
	if _, err := Verify(h, []byte(vectorBody), at, other); !errors.Is(err, ErrSignature) {
		t.Fatalf("another producer's secret verified: %v", err)
	}
}

// The headers alone are checked before a body is read.
func TestCheckHeadersNeedsNoBody(t *testing.T) {
	at := time.Unix(vectorTS, 0)
	h := http.Header{}
	h.Set(HeaderID, vectorID)
	h.Set(HeaderTimestamp, "1614265330")
	h.Set(HeaderSignature, vectorSig)
	if err := CheckHeaders(h, at); err != nil {
		t.Fatalf("well-formed headers: %v", err)
	}
	for name, c := range map[string]struct {
		header func(http.Header)
		now    time.Time
		want   error
	}{
		"no id":             {func(h http.Header) { h.Del(HeaderID) }, at, ErrSignature},
		"no timestamp":      {func(h http.Header) { h.Del(HeaderTimestamp) }, at, ErrSignature},
		"no signature":      {func(h http.Header) { h.Del(HeaderSignature) }, at, ErrSignature},
		"not base64":        {func(h http.Header) { h.Set(HeaderSignature, "v1,not-base64!") }, at, ErrSignature},
		"not a SHA-256 MAC": {func(h http.Header) { h.Set(HeaderSignature, "v1,AAAA") }, at, ErrSignature},
		"other version":     {func(h http.Header) { h.Set(HeaderSignature, "v1a,"+strings.TrimPrefix(vectorSig, "v1,")) }, at, ErrSignature},
		"stale":             {func(http.Header) {}, at.Add(Tolerance + time.Second), ErrTimestamp},
	} {
		t.Run(name, func(t *testing.T) {
			h := h.Clone()
			c.header(h)
			if err := CheckHeaders(h, c.now); !errors.Is(err, c.want) {
				t.Fatalf("got %v, want %v", err, c.want)
			}
		})
	}
}

func TestSecretsAreTwentyFourToSixtyFourBytes(t *testing.T) {
	for _, bad := range []string{"", "whsec_", "whsec_not base64", "whsec_" + strings.Repeat("A", 28), "whsec_" + strings.Repeat("A", 88)} {
		if _, err := ParseSecret(bad); err == nil {
			t.Errorf("accepted %q", bad)
		}
	}
	if _, err := ParseSecret(strings.TrimPrefix(vectorSecret, "whsec_")); err != nil {
		t.Errorf("a secret without its prefix: %v", err)
	}
}
