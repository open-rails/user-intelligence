// Package httpx provides shared JSON, error, body-decoding, auth-error, and
// time-window parsing helpers across User Intelligence HTTP handlers.
package httpx

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"mime"
	"net/http"
	"strconv"
	"strings"
	"time"
)

// Standard wire error codes: {"error":{"code":…,"message":…}}.
const (
	CodeUnauthenticated = "unauthenticated"
	CodeForbidden       = "forbidden"
	CodeNotFound        = "not_found"
	CodeInvalidRequest  = "invalid_request"
	CodeTooLarge        = "payload_too_large"
	CodeUnsupported     = "unsupported_media_type"
	CodeInternal        = "internal_error"
)

type errorEnvelope struct {
	Error errorBody `json:"error"`
}

type errorBody struct {
	Code    string `json:"code"`
	Message string `json:"message"`
}

// WriteJSON writes v as JSON with no-store/nosniff security headers and
// SetEscapeHTML(false).
func WriteJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	w.Header().Set("X-Content-Type-Options", "nosniff")
	w.WriteHeader(status)
	enc := json.NewEncoder(w)
	enc.SetEscapeHTML(false)
	_ = enc.Encode(v)
}

// WriteError writes a standard {"error":{"code":…,"message":…}} JSON response.
func WriteError(w http.ResponseWriter, status int, code, message string) {
	WriteJSON(w, status, errorEnvelope{Error: errorBody{Code: code, Message: message}})
}

// WriteInternalError logs err via log and replies with 500 internal_error.
func WriteInternalError(w http.ResponseWriter, r *http.Request, log *slog.Logger, logMsg, op, publicMsg string, err error) {
	if log != nil {
		log.ErrorContext(r.Context(), logMsg, "op", op, "method", r.Method, "path", r.URL.Path, "error", err)
	}
	WriteError(w, http.StatusInternalServerError, CodeInternal, publicMsg)
}

// RequireJSON verifies that r carries Content-Type: application/json, replying
// 415 unsupported_media_type otherwise.
func RequireJSON(w http.ResponseWriter, r *http.Request) bool {
	if t, _, _ := mime.ParseMediaType(r.Header.Get("Content-Type")); t != "application/json" {
		WriteError(w, http.StatusUnsupportedMediaType, CodeUnsupported, "send application/json")
		return false
	}
	return true
}

// ReadBody reads up to limit bytes from r.Body using http.MaxBytesReader.
// Oversized bodies receive 413 payload_too_large; other read failures invoke
// onInternal("read body", err).
func ReadBody(w http.ResponseWriter, r *http.Request, limit int64, tooLargeMsg string, onInternal func(op string, err error)) ([]byte, bool) {
	raw, err := io.ReadAll(http.MaxBytesReader(w, r.Body, limit))
	if tooLarge := new(http.MaxBytesError); errors.As(err, &tooLarge) {
		WriteError(w, http.StatusRequestEntityTooLarge, CodeTooLarge, tooLargeMsg)
		return nil, false
	} else if err != nil {
		onInternal("read body", err)
		return nil, false
	}
	return raw, true
}

// DecodeStrictJSON decodes a single strict JSON object (disallowing unknown
// fields and trailing tokens) into dst, replying 400 invalid_request on error.
func DecodeStrictJSON(w http.ResponseWriter, raw []byte, dst any) bool {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		WriteError(w, http.StatusBadRequest, CodeInvalidRequest, "malformed JSON request body")
		return false
	}
	return true
}

// HandleAuthError maps identify errors to 401/403/500 responses. Returns true
// when err is nil.
func HandleAuthError(w http.ResponseWriter, err, errUnauth, errForbidden error, onInternal func(op string, err error)) bool {
	switch {
	case err == nil:
		return true
	case errUnauth != nil && errors.Is(err, errUnauth):
		WriteError(w, http.StatusUnauthorized, CodeUnauthenticated, "sign in first")
	case errForbidden != nil && errors.Is(err, errForbidden):
		WriteError(w, http.StatusForbidden, CodeForbidden, "operator access required")
	default:
		onInternal("identify", err)
	}
	return false
}

// ParseOptionalBool parses an optional boolean query parameter. Empty/whitespace
// returns (nil, nil).
func ParseOptionalBool(field, raw string) (*bool, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	v, err := strconv.ParseBool(raw)
	if err != nil {
		return nil, fmt.Errorf("%s must be true or false", field)
	}
	return &v, nil
}

// ParseOptionalBoundedInt parses an optional integer query parameter within
// [min, max]. Empty/whitespace returns (0, nil).
func ParseOptionalBoundedInt(field, raw string, min, max int) (int, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return 0, nil
	}
	v, err := strconv.Atoi(raw)
	if err != nil || v < min || v > max {
		return 0, fmt.Errorf("%s must be %d-%d", field, min, max)
	}
	return v, nil
}

// WindowSpec parameterizes relative/explicit time-window parsing across admin
// analytics endpoints.
type WindowSpec struct {
	StartParam        string
	EndParam          string
	DefaultRange      string
	DefaultEndToNow   bool
	AllowRangeWithEnd bool
	Allow24h          bool
	AllowAll          bool
	MaxRange          time.Duration
	MaxRangeMessage   string
	TimeLayout        string // defaults to time.RFC3339Nano
}

// ParseWindow parses range and explicit start/end timestamp query parameters.
func ParseWindow(rangeRaw, startRaw, endRaw string, now time.Time, spec WindowSpec) (start, end time.Time, resolvedRange string, err error) {
	now = now.UTC()
	rangeRaw = strings.ToLower(strings.TrimSpace(rangeRaw))
	startRaw = strings.TrimSpace(startRaw)
	endRaw = strings.TrimSpace(endRaw)
	layout := spec.TimeLayout
	if layout == "" {
		layout = time.RFC3339Nano
	}

	if rangeRaw != "" {
		if spec.AllowRangeWithEnd {
			if startRaw != "" {
				return time.Time{}, time.Time{}, "", fmt.Errorf("range and %s cannot both be set", spec.StartParam)
			}
		} else if startRaw != "" || endRaw != "" {
			return time.Time{}, time.Time{}, "", fmt.Errorf("range cannot be combined with %s or %s", spec.StartParam, spec.EndParam)
		}
	}

	if rangeRaw != "" || (startRaw == "" && endRaw == "" && spec.DefaultRange != "") {
		r := rangeRaw
		if r == "" {
			r = spec.DefaultRange
		}
		dur, derr := parseRangeDuration(r, spec)
		if derr != nil {
			return time.Time{}, time.Time{}, "", derr
		}
		start = now.Add(-dur)
		resolvedRange = r
		if !spec.AllowRangeWithEnd {
			if spec.DefaultEndToNow {
				end = now
			}
			return start, end, resolvedRange, nil
		}
	}

	if startRaw != "" {
		t, perr := time.Parse(layout, startRaw)
		if perr != nil {
			return time.Time{}, time.Time{}, "", fmt.Errorf("%s must be an RFC3339 timestamp", spec.StartParam)
		}
		start = t.UTC()
	}
	if endRaw != "" {
		t, perr := time.Parse(layout, endRaw)
		if perr != nil {
			return time.Time{}, time.Time{}, "", fmt.Errorf("%s must be an RFC3339 timestamp", spec.EndParam)
		}
		end = t.UTC()
	} else if spec.DefaultEndToNow && startRaw != "" {
		end = now
	}
	if !start.IsZero() && !end.IsZero() {
		if !start.Before(end) {
			return time.Time{}, time.Time{}, "", fmt.Errorf("%s must precede %s", spec.StartParam, spec.EndParam)
		}
		if spec.MaxRange > 0 && end.Sub(start) > spec.MaxRange {
			msg := spec.MaxRangeMessage
			if msg == "" {
				msg = fmt.Sprintf("time range must not exceed %d days", int(spec.MaxRange/(24*time.Hour)))
			}
			return time.Time{}, time.Time{}, "", errors.New(msg)
		}
	}
	return start, end, resolvedRange, nil
}

func parseRangeDuration(r string, spec WindowSpec) (time.Duration, error) {
	switch r {
	case "24h":
		if spec.Allow24h {
			return 24 * time.Hour, nil
		}
	case "7d":
		return 7 * 24 * time.Hour, nil
	case "30d":
		return 30 * 24 * time.Hour, nil
	case "90d":
		return 90 * 24 * time.Hour, nil
	case "all":
		if spec.AllowAll {
			return spec.MaxRange, nil
		}
	}
	var allowed []string
	if spec.Allow24h {
		allowed = append(allowed, "24h")
	}
	allowed = append(allowed, "7d", "30d", "90d")
	if spec.AllowAll {
		allowed = append(allowed, "all")
	}
	return 0, fmt.Errorf("range must be one of %s", strings.Join(allowed, ", "))
}
