package outbox

import (
	"context"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"html"
	"net"
	"net/url"
	"strings"

	"github.com/jackc/pgx/v5"
	"github.com/open-rails/helpers/message/email"
	"github.com/open-rails/helpers/smtp"
)

const (
	// FieldTrackingPixel is the message.FieldData key attached to tracked
	// non-sensitive emails when delivered. Custom message.Senders can read it
	// via m.Value(outbox.FieldTrackingPixel).
	FieldTrackingPixel = "open_tracking_pixel"

	trackingPurposeOpen  = "user-intelligence outbox open"
	trackingPurposeClick = "user-intelligence outbox click"
	rawTokenBytes        = 18
	trackingSigBytes     = 16
	maxTrackedURLBytes   = 2048
)

var (
	// ErrInvalidToken indicates a missing, malformed, or tampered tracking token.
	ErrInvalidToken = errors.New("outbox: invalid tracking token")
	// ErrNotFound indicates a valid tracking token whose outbox record or link
	// no longer exists (for example after user erasure or retention expiry).
	ErrNotFound = errors.New("outbox: tracking target not found")
	// ErrUnauthenticated indicates an operator analytics request without valid credentials.
	ErrUnauthenticated = errors.New("outbox: unauthenticated")
	// ErrForbidden indicates an authenticated caller who is not permitted to
	// access operator analytics.
	ErrForbidden = errors.New("outbox: forbidden")
	// ErrInvalid indicates invalid query parameters or analytics options.
	ErrInvalid = errors.New("outbox: invalid request")
)

// transparentGIF is a valid 43-byte 1x1 transparent GIF89a image.
var transparentGIF = []byte{
	0x47, 0x49, 0x46, 0x38, 0x39, 0x61, // GIF89a
	0x01, 0x00, 0x01, 0x00, // 1x1 logical screen
	0x80, 0x00, 0x00, // GCT flag, 2 colors
	0x00, 0x00, 0x00, // color 0: black (transparent)
	0xff, 0xff, 0xff, // color 1: white
	0x21, 0xf9, 0x04, 0x01, 0x00, 0x00, 0x00, 0x00, // GCE: transparent index 0
	0x2c, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x01, 0x00, 0x00, // Image Descriptor 1x1
	0x02, 0x02, 0x44, 0x01, 0x00, // LZW image data
	0x3b, // Trailer
}

type tracker struct {
	base string
	keys [][]byte
}

func newTracker(baseURL, secret string, previous []string) (*tracker, error) {
	baseURL = strings.TrimSpace(baseURL)
	if baseURL == "" && secret == "" && len(previous) == 0 {
		return nil, nil
	}
	if baseURL == "" {
		return nil, errors.New("outbox: TrackingBaseURL is required when TrackingSecret is set")
	}
	if secret == "" {
		return nil, errors.New("outbox: TrackingSecret is required when TrackingBaseURL is set")
	}
	base := strings.TrimRight(baseURL, "/")
	u, err := url.Parse(base)
	if err != nil || u.Host == "" || u.User != nil || u.RawQuery != "" || u.Fragment != "" {
		return nil, fmt.Errorf("outbox: TrackingBaseURL %q must be an absolute https URL", baseURL)
	}
	if u.Scheme != "https" && !(u.Scheme == "http" && isLoopbackHost(u.Hostname())) {
		return nil, fmt.Errorf("outbox: TrackingBaseURL %q must use https (http is allowed only for loopback)", baseURL)
	}
	primary, err := parseTrackingSecret(secret)
	if err != nil {
		return nil, fmt.Errorf("outbox: TrackingSecret: %w", err)
	}
	keys := [][]byte{primary}
	for i, prev := range previous {
		k, err := parseTrackingSecret(prev)
		if err != nil {
			return nil, fmt.Errorf("outbox: TrackingPreviousSecrets[%d]: %w", i, err)
		}
		keys = append(keys, k)
	}
	return &tracker{base: base, keys: keys}, nil
}

func isLoopbackHost(host string) bool {
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func parseTrackingSecret(s string) ([]byte, error) {
	if strings.HasPrefix(s, "whsec_") {
		key, err := base64.StdEncoding.DecodeString(strings.TrimPrefix(s, "whsec_"))
		if err != nil || len(key) < 24 || len(key) > 64 {
			return nil, errors.New("whsec_ secret must be base64 of 24-64 bytes")
		}
		return key, nil
	}
	if len(s) < 16 || len(s) > 256 || strings.ContainsAny(s, "\x00\r\n") {
		return nil, errors.New("secret must be 16-256 bytes (or whsec_ base64 of 24-64 bytes)")
	}
	return []byte(s), nil
}

func newRawTrackingToken() (string, error) {
	buf := make([]byte, rawTokenBytes)
	if _, err := rand.Read(buf); err != nil {
		return "", err
	}
	return base64.RawURLEncoding.EncodeToString(buf), nil
}

func trackingMAC(key []byte, purpose, rawToken string) []byte {
	h := hmac.New(sha256.New, key)
	h.Write([]byte(purpose))
	h.Write([]byte{0})
	h.Write([]byte(rawToken))
	return h.Sum(nil)[:trackingSigBytes]
}

func (t *tracker) sign(purpose, rawToken string) string {
	sig := trackingMAC(t.keys[0], purpose, rawToken)
	return rawToken + "." + base64.RawURLEncoding.EncodeToString(sig)
}

func (t *tracker) openURL(rawToken string) string {
	return t.base + "/t/o/" + t.sign(trackingPurposeOpen, rawToken) + ".gif"
}

func (t *tracker) clickURL(rawToken string) string {
	return t.base + "/t/c/" + t.sign(trackingPurposeClick, rawToken)
}

func (t *tracker) verify(purpose, signedToken string) (string, bool) {
	raw, sigEnc, ok := strings.Cut(signedToken, ".")
	if !ok || raw == "" || len(raw) > 128 || strings.ContainsRune(raw, '.') {
		return "", false
	}
	if _, err := base64.RawURLEncoding.DecodeString(raw); err != nil {
		return "", false
	}
	sig, err := base64.RawURLEncoding.DecodeString(sigEnc)
	if err != nil || len(sig) != trackingSigBytes {
		return "", false
	}
	for _, key := range t.keys {
		if hmac.Equal(sig, trackingMAC(key, purpose, raw)) {
			return raw, true
		}
	}
	return "", false
}

func isSafeRedirectURL(raw string) bool {
	if raw == "" || len(raw) > maxTrackedURLBytes || strings.ContainsAny(raw, "\x00\r\n") {
		return false
	}
	u, err := url.Parse(raw)
	if err != nil || u.Host == "" {
		return false
	}
	return u.Scheme == "https" || u.Scheme == "http"
}

type trackingPixelContextKey struct{}

func withTrackingPixel(ctx context.Context, pixelURL string) context.Context {
	return context.WithValue(ctx, trackingPixelContextKey{}, pixelURL)
}

// TrackingPixelFromContext returns the signed open-tracking pixel URL attached
// to ctx during delivery of a tracked non-sensitive email, or "" otherwise.
func TrackingPixelFromContext(ctx context.Context) string {
	if ctx == nil {
		return ""
	}
	v, _ := ctx.Value(trackingPixelContextKey{}).(string)
	return v
}

// InjectTrackingPixel embeds a 1x1 transparent open-tracking image tag into
// htmlBody right before </body> (or at the end when no closing body tag is
// present). It returns htmlBody unchanged when either argument is empty.
func InjectTrackingPixel(htmlBody, pixelURL string) string {
	if htmlBody == "" || pixelURL == "" {
		return htmlBody
	}
	tag := `<img src="` + html.EscapeString(pixelURL) + `" width="1" height="1" alt="" style="display:none;border:0;width:1px;height:1px">`
	lower := strings.ToLower(htmlBody)
	if idx := strings.LastIndex(lower, "</body>"); idx >= 0 {
		return htmlBody[:idx] + tag + htmlBody[idx:]
	}
	return htmlBody + tag
}

type trackingTransport struct {
	next email.Transport
}

// WrapSMTPTransport wraps an helpers/message/email Transport (such as
// *smtp.Sender) so HTML emails delivered through an Outbox with tracking
// configured automatically include the signed 1x1 open-tracking pixel.
// Plain-text parts and sensitive messages are never modified.
func WrapSMTPTransport(next email.Transport) email.Transport {
	if next == nil {
		return nil
	}
	return &trackingTransport{next: next}
}

func (t *trackingTransport) Send(ctx context.Context, msg smtp.Message) error {
	if pixelURL := TrackingPixelFromContext(ctx); pixelURL != "" && msg.HTML != "" {
		msg.HTML = InjectTrackingPixel(msg.HTML, pixelURL)
	}
	return t.next.Send(ctx, msg)
}

func (t *trackingTransport) CheckHealth(ctx context.Context) error {
	return t.next.CheckHealth(ctx)
}

// TrackingEnabled reports whether email open/click tracking is configured.
func (o *Outbox) TrackingEnabled() bool {
	return o.tracker != nil
}

// RecordOpen verifies a signed open-tracking token and records an open
// (setting opened_at on the first open and incrementing open_count) without
// modifying updated_at. Returns ErrInvalidToken when the token is malformed or
// has an invalid signature.
func (o *Outbox) RecordOpen(ctx context.Context, signedToken string) (bool, error) {
	if o.tracker == nil {
		return false, ErrInvalidToken
	}
	raw, ok := o.tracker.verify(trackingPurposeOpen, signedToken)
	if !ok {
		return false, ErrInvalidToken
	}
	now := o.cfg.Now().UTC()
	tag, err := o.cfg.Pool.Exec(ctx, `UPDATE `+o.table+`
SET opened_at = COALESCE(opened_at, $2), open_count = open_count + 1
WHERE tracking_token = $1 AND NOT sensitive AND channel = 'email'`, raw, now)
	if err != nil {
		return false, err
	}
	return tag.RowsAffected() > 0, nil
}

// RecordClick verifies a signed click-tracking token, records the click
// (setting clicked_at on the first click and incrementing click_count) without
// modifying updated_at, and returns the server-stored destination URL.
// Returns ErrInvalidToken on a bad signature or ErrNotFound if no matching
// tracked link exists.
func (o *Outbox) RecordClick(ctx context.Context, signedToken string) (string, error) {
	if o.tracker == nil {
		return "", ErrInvalidToken
	}
	raw, ok := o.tracker.verify(trackingPurposeClick, signedToken)
	if !ok {
		return "", ErrInvalidToken
	}
	now := o.cfg.Now().UTC()
	var dest string
	err := o.cfg.Pool.QueryRow(ctx, `UPDATE `+o.table+`
SET clicked_at = COALESCE(clicked_at, $2), click_count = click_count + 1
WHERE tracking_token = $1 AND NOT sensitive AND channel = 'email' AND tracked_url IS NOT NULL
RETURNING tracked_url`, raw, now).Scan(&dest)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	if !isSafeRedirectURL(dest) {
		return "", ErrNotFound
	}
	return dest, nil
}

// lookupClickDestination verifies a signed click token and reads tracked_url
// without incrementing click_count (used for HEAD requests).
func (o *Outbox) lookupClickDestination(ctx context.Context, signedToken string) (string, error) {
	if o.tracker == nil {
		return "", ErrInvalidToken
	}
	raw, ok := o.tracker.verify(trackingPurposeClick, signedToken)
	if !ok {
		return "", ErrInvalidToken
	}
	var dest string
	err := o.cfg.Pool.QueryRow(ctx, `SELECT tracked_url FROM `+o.table+`
WHERE tracking_token = $1 AND NOT sensitive AND channel = 'email' AND tracked_url IS NOT NULL`, raw).Scan(&dest)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", ErrNotFound
	}
	if err != nil {
		return "", err
	}
	if !isSafeRedirectURL(dest) {
		return "", ErrNotFound
	}
	return dest, nil
}
