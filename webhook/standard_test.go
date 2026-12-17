package webhook

import (
	"encoding/base64"
	"errors"
	"net/http"
	"strconv"
	"testing"
	"time"
)

func TestStandardSecretAndVerify(t *testing.T) {
	sec1 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("0123456789abcdef0123456789abcdef"))
	sec2 := "whsec_" + base64.StdEncoding.EncodeToString([]byte("fedcba9876543210fedcba9876543210"))

	if _, err := ParseStandardSecret("not-a-secret"); !errors.Is(err, ErrInvalidStandardSecret) {
		t.Fatalf("bad prefix err = %v, want ErrInvalidStandardSecret", err)
	}
	if _, err := ParseStandardSecret("whsec_" + base64.StdEncoding.EncodeToString([]byte("short"))); !errors.Is(err, ErrInvalidStandardSecret) {
		t.Fatalf("short key err = %v, want ErrInvalidStandardSecret", err)
	}
	keys, err := ParseStandardSecrets([]string{"", sec1, sec2})
	if err != nil || len(keys) != 2 {
		t.Fatalf("ParseStandardSecrets = (%d keys, %v)", len(keys), err)
	}

	now := time.Date(2026, 12, 16, 12, 0, 0, 0, time.UTC)
	body := []byte(`{"type":"payment.succeeded"}`)
	hdr := http.Header{}
	hdr.Set(HeaderStandardID, "msg_123")
	hdr.Set(HeaderStandardTimestamp, strconv.FormatInt(now.Unix(), 10))
	hdr.Set(HeaderStandardSignature, SignStandard("msg_123", now, body, sec2))

	if err := VerifyStandardAt(hdr, body, []string{sec1, sec2}, now, 0); err != nil {
		t.Fatalf("VerifyStandardAt valid rotation: %v", err)
	}
	if err := VerifyStandardKeys(hdr, body, keys[:1], now, 0); !errors.Is(err, ErrInvalidSignature) {
		t.Fatalf("wrong key err = %v, want ErrInvalidSignature", err)
	}
	if err := VerifyStandardKeys(hdr, body, keys, now.Add(10*time.Minute), 5*time.Minute); !errors.Is(err, ErrStaleTimestamp) {
		t.Fatalf("stale timestamp err = %v, want ErrStaleTimestamp", err)
	}
}
