package outbox

import (
	"strings"
	"testing"
	"unicode/utf8"
)

// Untrusted mail text is cut and made storable without splitting characters or
// losing what later lookups need.
func TestCleanUntrustedMail(t *testing.T) {
	for _, n := range []int{0, 1, 2, 3, 4, 5} {
		if got := truncate("a\u20acb", n); !utf8.ValidString(got) || len(got) > n {
			t.Errorf("truncate to %d = %q", n, got)
		}
	}
	if got := cleanBody("a\x00b\xffc", 100); got != "ab\uFFFDc" {
		t.Errorf("cleanBody = %q", got)
	}
	if got := cleanBody(strings.Repeat("\xff", 10), 10); !utf8.ValidString(got) || len(got) > 10 {
		t.Errorf("cleanBody of invalid bytes = %q", got)
	}
	if got := cleanHeader(" Re:\r\n\tfolded \x00 subject ", 100); got != "Re: folded subject" {
		t.Errorf("cleanHeader = %q", got)
	}
	if got := cleanAddress(strings.Repeat("Ana ", 500) + "<ana@example.com>"); got != "ana@example.com" {
		t.Errorf("cleanAddress = %q", got)
	}
	ids := messageIDs("<parent@x>", "<root@x> <middle@x>")
	if strings.Join(ids, " ") != "parent@x middle@x root@x" {
		t.Errorf("messageIDs = %q", ids)
	}
	if a, b := externalID(strings.Repeat("e", 600)), externalID(strings.Repeat("e", 601)); a == b || len(a) > maxExternalIDBytes {
		t.Errorf("long external IDs %q and %q", a, b)
	}

	const secret = "test-reply-to-secret-0123456789"
	thread := "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	addr, err := MintReplyToAddress(secret, "reply.shop.example", "", "site", thread)
	if err != nil {
		t.Fatal(err)
	}
	header := strings.Repeat("Someone <someone@example.com>,\r\n ", 200) + "\"broken <, Shop <" + addr + ">, \xff\x00"
	keys := [][]byte{[]byte(secret)}
	claims, carried, err := verifyReplyToTokenWithKeys(keys, "site", header)
	if err != nil || claims.ThreadID != thread || carried != addr {
		t.Errorf("token in a raw header: %+v %q %v", claims, carried, err)
	}
	if _, _, err := verifyReplyToTokenWithKeys(keys, "other", header); err != ErrInvalidReplyToToken {
		t.Errorf("another scope's token err = %v", err)
	}
}
