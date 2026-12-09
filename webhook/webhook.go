// Package webhook implements HMAC-SHA256 signed outbound webhook delivery and
// verification for User Intelligence. It uses only the Go standard library and
// has zero PostgreSQL dependencies.
package webhook

import (
	"bytes"
	"context"
	"crypto/hmac"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"
)

// Outbound webhook HTTP headers.
const (
	HeaderTimestamp  = "X-UI-Timestamp"
	HeaderSignature  = "X-UI-Signature"
	HeaderEvent      = "X-UI-Event"
	HeaderDeliveryID = "X-UI-Delivery-Id"
	HeaderScope      = "X-UI-Scope"

	// SecretPrefix is required on webhook signing secrets.
	SecretPrefix = "whsec_"

	// SignatureVersionPrefix precedes the lowercase hex HMAC-SHA256 digest.
	SignatureVersionPrefix = "v1="

	// DefaultMaxSkew is the default replay protection window accepted by Verify.
	DefaultMaxSkew = 5 * time.Minute

	// DefaultTimeout is the default HTTP timeout for webhook deliveries.
	DefaultTimeout = 10 * time.Second

	maxErrorBodyBytes = 4 << 10
)

var (
	// ErrInvalidEndpoint indicates a malformed webhook URL or signing secret.
	ErrInvalidEndpoint = errors.New("webhook: invalid endpoint")
	// ErrInvalidEvent indicates a missing required field or invalid JSON payload.
	ErrInvalidEvent = errors.New("webhook: invalid event")
	// ErrMissingHeader indicates a required signature or timestamp header is absent.
	ErrMissingHeader = errors.New("webhook: missing signature header")
	// ErrStaleTimestamp indicates the webhook timestamp is malformed or outside maxSkew.
	ErrStaleTimestamp = errors.New("webhook: timestamp outside allowed skew")
	// ErrInvalidSignature indicates the HMAC-SHA256 signature did not verify.
	ErrInvalidSignature = errors.New("webhook: invalid signature")
	// ErrBlockedTarget indicates the target URL or resolved IP is disallowed by SSRF policy.
	ErrBlockedTarget = errors.New("webhook: target address blocked")
	// ErrDeliveryFailed indicates the remote receiver returned a non-2xx status or transport error.
	ErrDeliveryFailed = errors.New("webhook: delivery failed")
)

// Event is one outbound webhook notification sent from User Intelligence to a host.
type Event struct {
	ID         string          `json:"id"`
	Type       string          `json:"type"`
	Scope      string          `json:"scope"`
	OccurredAt time.Time       `json:"occurred_at"`
	Data       json.RawMessage `json:"data"`
}

// Endpoint configures one host webhook receiver and its signing secret.
type Endpoint struct {
	URL    string `json:"url"`
	Secret string `json:"secret"`
}

// DeliveryError wraps ErrDeliveryFailed with the HTTP status returned by the receiver.
type DeliveryError struct {
	StatusCode int
	Body       string
	Err        error
}

func (e *DeliveryError) Error() string {
	if e.Err != nil {
		return fmt.Sprintf("webhook: delivery failed: %v", e.Err)
	}
	if e.Body != "" {
		return fmt.Sprintf("webhook: delivery failed with status %d: %s", e.StatusCode, e.Body)
	}
	return fmt.Sprintf("webhook: delivery failed with status %d", e.StatusCode)
}

func (e *DeliveryError) Unwrap() error {
	if e.Err != nil {
		return errors.Join(ErrDeliveryFailed, e.Err)
	}
	return ErrDeliveryFailed
}

// ValidateSecret checks that secret starts with "whsec_" and contains a non-empty
// suffix free of whitespace and control characters.
func ValidateSecret(secret string) error {
	if !strings.HasPrefix(secret, SecretPrefix) || len(secret) <= len(SecretPrefix) {
		return fmt.Errorf("%w: secret must start with %q and be non-empty", ErrInvalidEndpoint, SecretPrefix)
	}
	if !utf8.ValidString(secret) {
		return fmt.Errorf("%w: secret must be valid UTF-8", ErrInvalidEndpoint)
	}
	for _, r := range secret {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return fmt.Errorf("%w: secret must not contain whitespace or control characters", ErrInvalidEndpoint)
		}
	}
	return nil
}

// Validate checks that ep has a valid http/https URL and a valid whsec_ secret.
func (ep Endpoint) Validate() error {
	u, err := url.Parse(strings.TrimSpace(ep.URL))
	if err != nil || u.Host == "" {
		return fmt.Errorf("%w: URL must be an absolute http or https URL", ErrInvalidEndpoint)
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "https" && scheme != "http" {
		return fmt.Errorf("%w: unsupported URL scheme %q", ErrInvalidEndpoint, u.Scheme)
	}
	if u.User != nil {
		return fmt.Errorf("%w: URL must not contain userinfo", ErrInvalidEndpoint)
	}
	return ValidateSecret(ep.Secret)
}

// Validate checks that ev has non-empty ID, Type, Scope, and valid JSON Data.
func (ev Event) Validate() error {
	if strings.TrimSpace(ev.ID) == "" {
		return fmt.Errorf("%w: id is required", ErrInvalidEvent)
	}
	if strings.TrimSpace(ev.Type) == "" {
		return fmt.Errorf("%w: type is required", ErrInvalidEvent)
	}
	if strings.TrimSpace(ev.Scope) == "" {
		return fmt.Errorf("%w: scope is required", ErrInvalidEvent)
	}
	if len(ev.Data) > 0 && !json.Valid(ev.Data) {
		return fmt.Errorf("%w: data must be valid JSON", ErrInvalidEvent)
	}
	return nil
}

// Sign computes the X-UI-Signature header value ("v1=<hmac-sha256-hex>") over
// "<timestamp>.<bodyBytes>".
func Sign(secret string, timestamp int64, body []byte) string {
	return signRaw(secret, strconv.FormatInt(timestamp, 10), body)
}

func signRaw(secret, timestamp string, body []byte) string {
	mac := hmac.New(sha256.New, []byte(secret))
	mac.Write([]byte(timestamp))
	mac.Write([]byte{'.'})
	mac.Write(body)
	return SignatureVersionPrefix + hex.EncodeToString(mac.Sum(nil))
}

// Verify validates the X-UI-Timestamp and X-UI-Signature headers against secret
// and body using a constant-time HMAC-SHA256 comparison and a replay window of
// maxSkew (defaulting to DefaultMaxSkew = 5m when <= 0).
func Verify(secret string, headers http.Header, body []byte, maxSkew time.Duration) error {
	return VerifyAt(secret, headers, body, maxSkew, time.Now())
}

// VerifyAt is Verify evaluated against an explicit reference clock now.
func VerifyAt(secret string, headers http.Header, body []byte, maxSkew time.Duration, now time.Time) error {
	if strings.TrimSpace(secret) == "" {
		return fmt.Errorf("%w: empty signing secret", ErrInvalidSignature)
	}
	if headers == nil {
		return fmt.Errorf("%w: headers required", ErrMissingHeader)
	}
	rawTS := strings.TrimSpace(headers.Get(HeaderTimestamp))
	if rawTS == "" {
		return fmt.Errorf("%w: %s is required", ErrMissingHeader, HeaderTimestamp)
	}
	rawSig := strings.TrimSpace(headers.Get(HeaderSignature))
	if rawSig == "" {
		return fmt.Errorf("%w: %s is required", ErrMissingHeader, HeaderSignature)
	}
	ts, err := strconv.ParseInt(rawTS, 10, 64)
	if err != nil {
		return fmt.Errorf("%w: invalid %s", ErrStaleTimestamp, HeaderTimestamp)
	}
	if maxSkew <= 0 {
		maxSkew = DefaultMaxSkew
	}
	if now.IsZero() {
		now = time.Now()
	}
	delta := now.UTC().Sub(time.Unix(ts, 0).UTC())
	if delta < -maxSkew || delta > maxSkew {
		return fmt.Errorf("%w: timestamp skew %s exceeds %s", ErrStaleTimestamp, delta, maxSkew)
	}

	expected := []byte(signRaw(secret, rawTS, body))
	matched := false
	for _, token := range splitSignatures(rawSig) {
		if !strings.HasPrefix(token, SignatureVersionPrefix) {
			continue
		}
		cand := []byte(token)
		if len(cand) == len(expected) && subtle.ConstantTimeCompare(cand, expected) == 1 {
			matched = true
		}
	}
	if !matched {
		return ErrInvalidSignature
	}
	return nil
}

func splitSignatures(raw string) []string {
	return strings.FieldsFunc(raw, func(r rune) bool {
		return r == ',' || unicode.IsSpace(r)
	})
}

// DispatcherConfig configures an outbound webhook Dispatcher.
type DispatcherConfig struct {
	// HTTPClient overrides the underlying HTTP client. A shallow copy is made
	// with CheckRedirect disabled so redirects are never followed.
	HTTPClient *http.Client
	// Timeout bounds each delivery attempt; defaults to DefaultTimeout (10s).
	Timeout time.Duration
	// AllowLoopback permits http:// and loopback/private targets (intended for tests
	// and local development). When false (default), only https:// URLs resolving to
	// public unicast IP addresses are allowed.
	AllowLoopback bool
	// Now overrides the clock used for X-UI-Timestamp and empty Event.OccurredAt.
	Now func() time.Time
}

// Dispatcher delivers signed webhook events over HTTP without following redirects.
type Dispatcher struct {
	client        *http.Client
	allowLoopback bool
	now           func() time.Time
}

// NewDispatcher creates a Dispatcher with SSRF protection (unless AllowLoopback
// is set) and strict no-redirect handling.
func NewDispatcher(cfg DispatcherConfig) *Dispatcher {
	timeout := cfg.Timeout
	if timeout <= 0 {
		timeout = DefaultTimeout
	}
	now := cfg.Now
	if now == nil {
		now = time.Now
	}

	var hc http.Client
	if cfg.HTTPClient != nil {
		hc = *cfg.HTTPClient
		if hc.Timeout <= 0 {
			hc.Timeout = timeout
		}
	} else {
		tr := http.DefaultTransport.(*http.Transport).Clone()
		if !cfg.AllowLoopback {
			dialer := &net.Dialer{Timeout: 5 * time.Second, KeepAlive: 30 * time.Second}
			tr.DialContext = safeDialContext(dialer)
		}
		hc = http.Client{
			Transport: tr,
			Timeout:   timeout,
		}
	}
	hc.CheckRedirect = func(*http.Request, []*http.Request) error {
		return http.ErrUseLastResponse
	}

	return &Dispatcher{
		client:        &hc,
		allowLoopback: cfg.AllowLoopback,
		now:           now,
	}
}

// Deliver signs and POSTs ev to ep. Any non-2xx response (including 3xx
// redirects, which are never followed) returns a *DeliveryError wrapping
// ErrDeliveryFailed.
func (d *Dispatcher) Deliver(ctx context.Context, ep Endpoint, ev Event) error {
	if err := ep.Validate(); err != nil {
		return err
	}
	if err := ev.Validate(); err != nil {
		return err
	}
	targetURL := strings.TrimSpace(ep.URL)
	u, err := url.Parse(targetURL)
	if err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidEndpoint, err)
	}
	if !d.allowLoopback {
		if !strings.EqualFold(u.Scheme, "https") {
			return fmt.Errorf("%w: https scheme is required", ErrBlockedTarget)
		}
		if host := u.Hostname(); host != "" {
			if ip, err := netip.ParseAddr(host); err == nil {
				if !isPublicAddr(ip) {
					return fmt.Errorf("%w: %s is not a public IP address", ErrBlockedTarget, ip)
				}
			} else if strings.EqualFold(host, "localhost") || strings.HasSuffix(strings.ToLower(host), ".localhost") {
				return fmt.Errorf("%w: localhost is disallowed", ErrBlockedTarget)
			}
		}
	}

	now := d.now().UTC()
	if ev.OccurredAt.IsZero() {
		ev.OccurredAt = now
	} else {
		ev.OccurredAt = ev.OccurredAt.UTC()
	}
	if len(ev.Data) == 0 {
		ev.Data = json.RawMessage(`{}`)
	}

	body, err := json.Marshal(ev)
	if err != nil {
		return fmt.Errorf("%w: marshal event: %v", ErrInvalidEvent, err)
	}

	ts := now.Unix()
	tsStr := strconv.FormatInt(ts, 10)
	sig := Sign(ep.Secret, ts, body)

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, targetURL, bytes.NewReader(body))
	if err != nil {
		return fmt.Errorf("%w: build request: %v", ErrInvalidEndpoint, err)
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set(HeaderTimestamp, tsStr)
	req.Header.Set(HeaderSignature, sig)
	req.Header.Set(HeaderEvent, ev.Type)
	req.Header.Set(HeaderDeliveryID, ev.ID)
	req.Header.Set(HeaderScope, ev.Scope)

	resp, err := d.client.Do(req)
	if err != nil {
		if errors.Is(err, ErrBlockedTarget) {
			return err
		}
		return &DeliveryError{Err: err}
	}
	defer resp.Body.Close()

	if resp.StatusCode >= 200 && resp.StatusCode < 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, maxErrorBodyBytes))
		return nil
	}
	snippet, _ := io.ReadAll(io.LimitReader(resp.Body, maxErrorBodyBytes))
	return &DeliveryError{
		StatusCode: resp.StatusCode,
		Body:       strings.TrimSpace(string(snippet)),
	}
}

func safeDialContext(dialer *net.Dialer) func(ctx context.Context, network, addr string) (net.Conn, error) {
	return func(ctx context.Context, network, addr string) (net.Conn, error) {
		host, port, err := net.SplitHostPort(addr)
		if err != nil {
			return nil, fmt.Errorf("%w: invalid host:port %q", ErrBlockedTarget, addr)
		}
		ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
		if err != nil {
			return nil, err
		}
		if len(ips) == 0 {
			return nil, fmt.Errorf("%w: no IP addresses resolved for %q", ErrBlockedTarget, host)
		}
		var allowed []netip.Addr
		for _, ipAddr := range ips {
			addrIP, ok := netip.AddrFromSlice(ipAddr.IP)
			if !ok {
				continue
			}
			addrIP = addrIP.Unmap()
			if !isPublicAddr(addrIP) {
				return nil, fmt.Errorf("%w: resolved non-public IP %s for %q", ErrBlockedTarget, addrIP, host)
			}
			allowed = append(allowed, addrIP)
		}
		if len(allowed) == 0 {
			return nil, fmt.Errorf("%w: no public IP addresses for %q", ErrBlockedTarget, host)
		}
		var lastErr error
		for _, ip := range allowed {
			conn, dialErr := dialer.DialContext(ctx, network, net.JoinHostPort(ip.String(), port))
			if dialErr == nil {
				return conn, nil
			}
			lastErr = dialErr
		}
		return nil, lastErr
	}
}

func isPublicAddr(ip netip.Addr) bool {
	ip = ip.Unmap()
	if !ip.IsValid() || ip.IsLoopback() || ip.IsPrivate() || ip.IsLinkLocalUnicast() ||
		ip.IsLinkLocalMulticast() || ip.IsMulticast() || ip.IsUnspecified() || !ip.IsGlobalUnicast() {
		return false
	}
	// Block CGNAT 100.64.0.0/10 and documentation/benchmark ranges.
	if ip.Is4() {
		b := ip.As4()
		if b[0] == 100 && b[1] >= 64 && b[1] <= 127 {
			return false
		}
		if b[0] == 0 || b[0] >= 240 {
			return false
		}
	}
	return true
}
