// Package locale parses, normalizes, and resolves BCP-47 language tags.
package locale

import (
	"errors"
	"fmt"
	"strings"

	"golang.org/x/text/language"
)

// Default is the fallback language tag when no recipient, notice, brand, or
// host locale is set.
const Default = "en"

const maxTagBytes = 35

// ErrInvalid indicates a malformed or unsupported BCP-47 language tag.
var ErrInvalid = errors.New("locale: invalid BCP-47 language tag")

// Parse validates and normalizes a BCP-47 language tag (such as "en", "ja",
// "es", "pt-BR", or "zh-Hans"). An empty or whitespace-only input returns "", nil.
func Parse(raw string) (string, error) {
	if strings.ContainsAny(raw, "\r\n\x00") {
		return "", fmt.Errorf("%w: %q", ErrInvalid, raw)
	}
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", nil
	}
	if len(s) > maxTagBytes {
		return "", fmt.Errorf("%w: %q", ErrInvalid, raw)
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9') || c == '-' || c == '_') {
			return "", fmt.Errorf("%w: %q", ErrInvalid, raw)
		}
	}
	tag, err := language.Parse(s)
	if err != nil || tag == language.Und {
		return "", fmt.Errorf("%w: %q", ErrInvalid, raw)
	}
	canonical := tag.String()
	if canonical == "" || canonical == "und" || len(canonical) > maxTagBytes {
		return "", fmt.Errorf("%w: %q", ErrInvalid, raw)
	}
	return canonical, nil
}

// Resolve returns the first candidate that parses as a valid non-empty BCP-47
// language tag, falling back to Default ("en").
func Resolve(candidates ...string) string {
	for _, c := range candidates {
		if tag, err := Parse(c); err == nil && tag != "" {
			return tag
		}
	}
	return Default
}
