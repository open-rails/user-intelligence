package cursor

import (
	"errors"
	"strings"
	"testing"
	"time"
)

func TestRoundTripAndValidation(t *testing.T) {
	at := time.Date(2026, 12, 16, 12, 34, 56, 789000, time.UTC)
	id := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	fp := Fingerprint("en", true, 42)
	if len(fp) != 64 {
		t.Fatalf("Fingerprint length = %d, want 64", len(fp))
	}
	if fp == Fingerprint("ja", true, 42) {
		t.Fatal("distinct filter parts produced identical fingerprint")
	}

	raw := Encode("tenant-a", fp, at, id)
	got, err := Decode(raw, "tenant-a", fp, 0, true)
	if err != nil {
		t.Fatalf("Decode valid cursor: %v", err)
	}
	if got.Scope != "tenant-a" || got.Filter != fp || !got.At.Equal(at) || got.ID != id {
		t.Fatalf("Decode = %+v, want scope=tenant-a filter=%s at=%v id=%s", got, fp, at, id)
	}

	// Scope mismatch rejected.
	if _, err := Decode(raw, "tenant-b", fp, 0, true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("scope mismatch err = %v, want ErrInvalid", err)
	}
	// Filter mismatch rejected.
	if _, err := Decode(raw, "tenant-a", Fingerprint("other"), 0, true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("filter mismatch err = %v, want ErrInvalid", err)
	}
	// Oversized cursor rejected.
	if _, err := Decode(strings.Repeat("a", DefaultMaxLen+1), "tenant-a", fp, 0, true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("oversized cursor err = %v, want ErrInvalid", err)
	}
	// Non-UUID ID rejected when requireUUID=true, accepted when requireUUID=false.
	nonUUID := Encode("tenant-a", fp, at, "notif-123")
	if _, err := Decode(nonUUID, "tenant-a", fp, 0, true); !errors.Is(err, ErrInvalid) {
		t.Fatalf("non-UUID with requireUUID=true err = %v, want ErrInvalid", err)
	}
	gotNonUUID, err := Decode(nonUUID, "tenant-a", fp, 0, false)
	if err != nil || gotNonUUID.ID != "notif-123" {
		t.Fatalf("non-UUID with requireUUID=false = (%+v, %v)", gotNonUUID, err)
	}
}
