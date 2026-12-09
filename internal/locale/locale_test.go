package locale

import (
	"errors"
	"testing"
)

func TestParse(t *testing.T) {
	valid := []struct {
		in   string
		want string
	}{
		{"", ""},
		{"   ", ""},
		{"en", "en"},
		{"EN", "en"},
		{"ja", "ja"},
		{"es", "es"},
		{"en-us", "en-US"},
		{"en_US", "en-US"},
		{"pt-br", "pt-BR"},
		{"zh-hans", "zh-Hans"},
		{"es-419", "es-419"},
		{"  de-DE  ", "de-DE"},
	}
	for _, tc := range valid {
		got, err := Parse(tc.in)
		if err != nil {
			t.Errorf("Parse(%q) unexpected error: %v", tc.in, err)
			continue
		}
		if got != tc.want {
			t.Errorf("Parse(%q) = %q, want %q", tc.in, got, tc.want)
		}
	}

	invalid := []string{
		"und",
		"123",
		"en US",
		"en\r\n",
		"en\x00",
		"not a locale!",
		"en-US-too-long-subtag-exceeding-limit-value",
		"日本語",
	}
	for _, bad := range invalid {
		got, err := Parse(bad)
		if !errors.Is(err, ErrInvalid) {
			t.Errorf("Parse(%q) = (%q, %v), want ErrInvalid", bad, got, err)
		}
	}
}

func TestResolve(t *testing.T) {
	if got := Resolve("", "invalid!", "ja-jp", "es"); got != "ja-JP" {
		t.Fatalf("Resolve = %q, want ja-JP", got)
	}
	if got := Resolve("", "und", "   "); got != Default {
		t.Fatalf("Resolve fallback = %q, want %q", got, Default)
	}
}
