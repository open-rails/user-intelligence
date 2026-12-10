package querytoken

import (
	"bytes"
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net"
	"net/http"
	"net/netip"
	"net/url"
	"strings"
	"sync"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
)

const (
	defaultJWKSCacheTTL    = 5 * time.Minute
	jwksMinRefreshInterval = 10 * time.Second
	jwksFetchTimeout       = 5 * time.Second
	jwksMaxResponseBytes   = 1 << 20 // 1 MiB
	jwksMaxRedirects       = 3
)

var (
	cgnatPrefix     = netip.MustParsePrefix("100.64.0.0/10")
	mldsaParamTable = map[string]mldsa.Parameters{
		"ML-DSA-44": mldsa.MLDSA44(),
		"ML-DSA-65": mldsa.MLDSA65(),
		"ML-DSA-87": mldsa.MLDSA87(),
	}
)

// IssuerConfig registers one trusted asymmetric query token issuer bound to a
// single tenant scope. Exactly one key source must be configured: Provider
// (in-process live keys), InlineJWKS (static JWKS JSON), or JWKSURI (remote
// JWKS endpoint fetched with SSRF protection, TTL caching, and rate-limited
// kid-miss refresh).
type IssuerConfig struct {
	Scope                   string            `json:"scope"`
	Issuer                  string            `json:"issuer"`
	JWKSURI                 string            `json:"jwks_uri,omitempty"`
	InlineJWKS              json.RawMessage   `json:"jwks,omitempty"`
	Provider                PublicKeyProvider `json:"-"` // live in-process keys for embedded hosts
	AllowPrivateNetworkJWKS bool              `json:"allow_private_network_jwks,omitempty"`
	HTTPClient              *http.Client      `json:"-"`
	CacheTTL                time.Duration     `json:"-"` // default 5m
}

// ParseIssuersEnv parses UI_QUERY_TOKEN_ISSUERS from a JSON array of
// IssuerConfig entries. An empty or whitespace-only value returns (nil, nil).
func ParseIssuersEnv(raw string) ([]IssuerConfig, error) {
	raw = strings.TrimSpace(raw)
	if raw == "" {
		return nil, nil
	}
	dec := json.NewDecoder(strings.NewReader(raw))
	dec.DisallowUnknownFields()
	var parsed []IssuerConfig
	if err := dec.Decode(&parsed); err != nil || dec.Decode(&struct{}{}) != io.EOF {
		return nil, fmt.Errorf("%w: parse UI_QUERY_TOKEN_ISSUERS JSON: malformed array", ErrInvalidConfig)
	}
	if len(parsed) == 0 {
		return nil, fmt.Errorf("%w: UI_QUERY_TOKEN_ISSUERS contained no entries", ErrInvalidConfig)
	}
	seen := make(map[issuerKey]struct{}, len(parsed))
	for i := range parsed {
		ci, err := compileIssuer(parsed[i], time.Now)
		if err != nil {
			return nil, fmt.Errorf("issuer %d: %w", i, err)
		}
		k := issuerKey{scope: ci.scope, issuer: ci.issuer}
		if _, dup := seen[k]; dup {
			return nil, fmt.Errorf("%w: duplicate issuer %q for scope %q", ErrInvalidConfig, ci.issuer, ci.scope)
		}
		seen[k] = struct{}{}
		parsed[i].Scope = ci.scope
		parsed[i].Issuer = ci.issuer
		parsed[i].JWKSURI = strings.TrimSpace(parsed[i].JWKSURI)
	}
	return parsed, nil
}

type rawJWK struct {
	Kty string `json:"kty"`
	Use string `json:"use,omitempty"`
	Kid string `json:"kid,omitempty"`
	Alg string `json:"alg,omitempty"`
	Crv string `json:"crv,omitempty"`
	X   string `json:"x,omitempty"`
	Y   string `json:"y,omitempty"`
	N   string `json:"n,omitempty"`
	E   string `json:"e,omitempty"`
	Pub string `json:"pub,omitempty"`
}

type rawJWKS struct {
	Keys []rawJWK `json:"keys"`
}

// ParseJWKS parses a JSON Web Key Set (RFC 7517, RFC 8037, RFC 9964) into
// signature verification PublicKeys. Supports AKP (ML-DSA-44/65/87), OKP
// (Ed25519), EC (P-256/P-384/P-521), and RSA (>= 2048-bit). Non-signature,
// malformed, or unsupported keys are skipped; a set with no usable keys fails.
func ParseJWKS(data []byte) ([]PublicKey, error) {
	var ks rawJWKS
	if err := json.Unmarshal(data, &ks); err != nil {
		return nil, fmt.Errorf("querytoken: parse JWKS: %w", err)
	}
	out := make([]PublicKey, 0, len(ks.Keys))
	for _, j := range ks.Keys {
		pk, ok := parsePublicJWK(j)
		if !ok {
			continue
		}
		out = append(out, pk)
	}
	if len(out) == 0 {
		return nil, errors.New("querytoken: JWKS has no usable signature keys")
	}
	return out, nil
}

func parsePublicJWK(j rawJWK) (PublicKey, bool) {
	if use := strings.TrimSpace(j.Use); use != "" && use != "sig" {
		return PublicKey{}, false
	}
	kid := strings.TrimSpace(j.Kid)
	if kid == "" {
		return PublicKey{}, false
	}
	pub, err := parseJWKPublicKey(j)
	if err != nil {
		return PublicKey{}, false
	}
	alg := strings.TrimSpace(j.Alg)
	if alg != "" {
		a, ok := lookupJWSAlgorithm(alg)
		if !ok || !a.accepts(pub) {
			return PublicKey{}, false
		}
	}
	return PublicKey{
		KID:       kid,
		Algorithm: alg,
		Key:       pub,
	}, true
}

func parseJWKPublicKey(j rawJWK) (crypto.PublicKey, error) {
	switch strings.ToUpper(strings.TrimSpace(j.Kty)) {
	case "AKP":
		params, ok := mldsaParamTable[j.Alg]
		if !ok {
			return nil, fmt.Errorf("unsupported AKP alg %q", j.Alg)
		}
		raw, err := base64.RawURLEncoding.Strict().DecodeString(j.Pub)
		if err != nil {
			return nil, err
		}
		return mldsa.NewPublicKey(params, raw)

	case "OKP":
		if strings.ToUpper(strings.TrimSpace(j.Crv)) != "ED25519" {
			return nil, fmt.Errorf("unsupported OKP curve %q", j.Crv)
		}
		xBytes, err := base64.RawURLEncoding.Strict().DecodeString(j.X)
		if err != nil || len(xBytes) != ed25519.PublicKeySize {
			return nil, errors.New("invalid Ed25519 JWK x")
		}
		return ed25519.PublicKey(xBytes), nil

	case "EC":
		var curve elliptic.Curve
		switch strings.ToUpper(strings.TrimSpace(j.Crv)) {
		case "P-256":
			curve = elliptic.P256()
		case "P-384":
			curve = elliptic.P384()
		case "P-521":
			curve = elliptic.P521()
		default:
			return nil, fmt.Errorf("unsupported EC curve %q", j.Crv)
		}
		xBytes, err := base64.RawURLEncoding.Strict().DecodeString(j.X)
		if err != nil || len(xBytes) == 0 {
			return nil, errors.New("invalid EC JWK x")
		}
		yBytes, err := base64.RawURLEncoding.Strict().DecodeString(j.Y)
		if err != nil || len(yBytes) == 0 {
			return nil, errors.New("invalid EC JWK y")
		}
		size := (curve.Params().BitSize + 7) / 8
		if len(xBytes) > size || len(yBytes) > size {
			return nil, errors.New("EC JWK coordinate exceeds curve size")
		}
		point := make([]byte, 1+2*size)
		point[0] = 0x04
		copy(point[1+size-len(xBytes):1+size], xBytes)
		copy(point[1+2*size-len(yBytes):], yBytes)
		return ecdsa.ParseUncompressedPublicKey(curve, point)

	case "RSA":
		if j.N == "" || j.E == "" {
			return nil, errors.New("RSA JWK missing n or e")
		}
		nBytes, err := base64.RawURLEncoding.Strict().DecodeString(j.N)
		if err != nil || len(nBytes) == 0 {
			return nil, errors.New("invalid RSA JWK n")
		}
		eBytes, err := base64.RawURLEncoding.Strict().DecodeString(j.E)
		if err != nil || len(eBytes) == 0 {
			return nil, errors.New("invalid RSA JWK e")
		}
		eInt := new(big.Int).SetBytes(eBytes)
		if !eInt.IsInt64() || eInt.Int64() > (1<<31-1) {
			return nil, errors.New("invalid RSA exponent")
		}
		pub := &rsa.PublicKey{
			N: new(big.Int).SetBytes(nBytes),
			E: int(eInt.Int64()),
		}
		if !isValidRSAPublicKey(pub) {
			return nil, errors.New("RSA public key fails policy")
		}
		return pub, nil

	default:
		return nil, fmt.Errorf("unsupported JWK kty %q", j.Kty)
	}
}

type issuerKey struct {
	scope  string
	issuer string
}

type compiledIssuer struct {
	scope      string
	issuer     string
	provider   PublicKeyProvider
	inlineKeys map[string]PublicKey
	remote     *remoteJWKS
}

func compileIssuer(cfg IssuerConfig, nowFn func() time.Time) (*compiledIssuer, error) {
	scope, err := catalog.ValidateScope(cfg.Scope)
	if err != nil {
		return nil, fmt.Errorf("%w: %v", ErrInvalidConfig, err)
	}
	issuer, err := validateIssuerString(cfg.Issuer)
	if err != nil {
		return nil, err
	}

	jwksURI := strings.TrimSpace(cfg.JWKSURI)
	inline := bytes.TrimSpace(cfg.InlineJWKS)
	sources := 0
	if cfg.Provider != nil {
		sources++
	}
	if len(inline) > 0 {
		sources++
	}
	if jwksURI != "" {
		sources++
	}
	if sources != 1 {
		return nil, fmt.Errorf("%w: issuer %q must configure exactly one of Provider, InlineJWKS, or JWKSURI", ErrInvalidConfig, issuer)
	}

	ci := &compiledIssuer{
		scope:  scope,
		issuer: issuer,
	}

	switch {
	case cfg.Provider != nil:
		ci.provider = cfg.Provider

	case len(inline) > 0:
		parsed, err := ParseJWKS(inline)
		if err != nil {
			return nil, fmt.Errorf("%w: issuer %q inline JWKS: %v", ErrInvalidConfig, issuer, err)
		}
		ci.inlineKeys = indexPublicKeys(parsed)

	case jwksURI != "":
		if err := validateJWKSURL(jwksURI, cfg.AllowPrivateNetworkJWKS); err != nil {
			return nil, fmt.Errorf("%w: issuer %q jwks_uri: %v", ErrInvalidConfig, issuer, err)
		}
		ttl := cfg.CacheTTL
		if ttl <= 0 {
			ttl = defaultJWKSCacheTTL
		}
		httpClient := cfg.HTTPClient
		if httpClient == nil {
			httpClient = newJWKSHTTPClient(cfg.AllowPrivateNetworkJWKS)
		}
		ci.remote = &remoteJWKS{
			uri:         jwksURI,
			allowPriv:   cfg.AllowPrivateNetworkJWKS,
			client:      httpClient,
			ttl:         ttl,
			minRefresh:  jwksMinRefreshInterval,
			now:         nowFn,
		}
	}

	return ci, nil
}

func (c *compiledIssuer) setNow(now func() time.Time) {
	if c.remote != nil && now != nil {
		c.remote.mu.Lock()
		c.remote.now = now
		c.remote.mu.Unlock()
	}
}

func (c *compiledIssuer) lookupKey(ctx context.Context, kid string) (PublicKey, bool, error) {
	switch {
	case c.provider != nil:
		keys, err := c.provider.PublicKeys(ctx)
		if err != nil {
			return PublicKey{}, false, err
		}
		for _, pk := range keys {
			if pk.KID == kid {
				return pk, true, nil
			}
		}
		return PublicKey{}, false, nil

	case c.inlineKeys != nil:
		pk, ok := c.inlineKeys[kid]
		return pk, ok, nil

	case c.remote != nil:
		return c.remote.lookup(ctx, kid)

	default:
		return PublicKey{}, false, nil
	}
}

func indexPublicKeys(keys []PublicKey) map[string]PublicKey {
	m := make(map[string]PublicKey, len(keys))
	for _, k := range keys {
		m[k.KID] = k
	}
	return m
}

func validateJWKSURL(raw string, allowPrivate bool) error {
	u, err := url.Parse(raw)
	if err != nil {
		return fmt.Errorf("invalid URL: %w", err)
	}
	if u.User != nil {
		return errors.New("userinfo is not permitted in jwks_uri")
	}
	host := u.Hostname()
	if host == "" {
		return errors.New("host is required in jwks_uri")
	}
	scheme := strings.ToLower(u.Scheme)
	if allowPrivate {
		if scheme != "https" && scheme != "http" {
			return fmt.Errorf("scheme %q must be http or https", u.Scheme)
		}
		return nil
	}
	if scheme != "https" {
		return fmt.Errorf("scheme %q must be https (set allow_private_network_jwks for local/dev)", u.Scheme)
	}
	lowerHost := strings.ToLower(strings.TrimSuffix(host, "."))
	if lowerHost == "localhost" || strings.HasSuffix(lowerHost, ".localhost") {
		return fmt.Errorf("host %q is not permitted without allow_private_network_jwks", host)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		if isDisallowedJWKSIP(addr) {
			return fmt.Errorf("IP %s is not permitted without allow_private_network_jwks", addr)
		}
	}
	return nil
}

func isDisallowedJWKSIP(addr netip.Addr) bool {
	if !addr.IsValid() {
		return true
	}
	addr = addr.Unmap()
	if !addr.IsGlobalUnicast() {
		return true
	}
	if addr.IsPrivate() || addr.IsLoopback() || addr.IsLinkLocalUnicast() || addr.IsLinkLocalMulticast() || addr.IsMulticast() || addr.IsUnspecified() {
		return true
	}
	if cgnatPrefix.Contains(addr) {
		return true
	}
	return false
}

func newJWKSHTTPClient(allowPrivate bool) *http.Client {
	dialer := &net.Dialer{
		Timeout:   jwksFetchTimeout,
		KeepAlive: 30 * time.Second,
	}
	tr := http.DefaultTransport.(*http.Transport).Clone()
	if !allowPrivate {
		tr.DialContext = func(ctx context.Context, network, addr string) (net.Conn, error) {
			host, port, err := net.SplitHostPort(addr)
			if err != nil {
				return nil, err
			}
			ips, err := net.DefaultResolver.LookupIPAddr(ctx, host)
			if err != nil {
				return nil, err
			}
			if len(ips) == 0 {
				return nil, fmt.Errorf("querytoken: no IPs resolved for %q", host)
			}
			var safeIPs []netip.Addr
			for _, ipAddr := range ips {
				parsed, ok := netip.AddrFromSlice(ipAddr.IP)
				if !ok || isDisallowedJWKSIP(parsed) {
					return nil, fmt.Errorf("querytoken: JWKS host %q resolved to disallowed address %s", host, ipAddr.IP)
				}
				safeIPs = append(safeIPs, parsed.Unmap())
			}
			var lastErr error
			for _, safeIP := range safeIPs {
				conn, derr := dialer.DialContext(ctx, network, net.JoinHostPort(safeIP.String(), port))
				if derr == nil {
					return conn, nil
				}
				lastErr = derr
			}
			return nil, lastErr
		}
	}
	return &http.Client{
		Timeout:   jwksFetchTimeout,
		Transport: tr,
		CheckRedirect: func(req *http.Request, via []*http.Request) error {
			if len(via) >= jwksMaxRedirects {
				return errors.New("querytoken: too many JWKS redirects")
			}
			return validateJWKSURL(req.URL.String(), allowPrivate)
		},
	}
}

type jwksRefreshCall struct {
	done chan struct{}
	err  error
}

type remoteJWKS struct {
	uri        string
	allowPriv  bool
	client     *http.Client
	ttl        time.Duration
	minRefresh time.Duration

	mu          sync.Mutex
	now         func() time.Time
	keys        map[string]PublicKey
	lastAttempt time.Time
	expiresAt   time.Time
	inflight    *jwksRefreshCall
}

func (r *remoteJWKS) currentNow() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

func (r *remoteJWKS) lookup(ctx context.Context, kid string) (PublicKey, bool, error) {
	r.mu.Lock()
	now := r.currentNow()
	if r.keys != nil && now.Before(r.expiresAt) {
		if pk, ok := r.keys[kid]; ok {
			r.mu.Unlock()
			return pk, true, nil
		}
		// Unknown kid while cache is warm: allow one rate-limited refresh so
		// key rotation is picked up quickly without permitting unknown-kid DoS.
		if now.Sub(r.lastAttempt) < r.minRefresh {
			r.mu.Unlock()
			return PublicKey{}, false, nil
		}
	}
	r.mu.Unlock()

	if err := r.refresh(ctx); err != nil {
		return PublicKey{}, false, err
	}

	r.mu.Lock()
	pk, ok := r.keys[kid]
	r.mu.Unlock()
	return pk, ok, nil
}

func (r *remoteJWKS) refresh(ctx context.Context) error {
	r.mu.Lock()
	if call := r.inflight; call != nil {
		r.mu.Unlock()
		select {
		case <-call.done:
			return call.err
		case <-ctx.Done():
			return ctx.Err()
		}
	}
	call := &jwksRefreshCall{done: make(chan struct{})}
	r.inflight = call
	r.mu.Unlock()

	fetchCtx, cancel := context.WithTimeout(ctx, jwksFetchTimeout)
	keys, err := r.fetchOnce(fetchCtx)
	cancel()

	r.mu.Lock()
	now := r.currentNow()
	r.lastAttempt = now
	if err == nil {
		r.keys = indexPublicKeys(keys)
		r.expiresAt = now.Add(r.ttl)
	}
	call.err = err
	close(call.done)
	r.inflight = nil
	r.mu.Unlock()
	return err
}

func (r *remoteJWKS) fetchOnce(ctx context.Context) ([]PublicKey, error) {
	if err := validateJWKSURL(r.uri, r.allowPriv); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, r.uri, nil)
	if err != nil {
		return nil, fmt.Errorf("querytoken: build JWKS request: %w", err)
	}
	req.Header.Set("Accept", "application/jwk-set+json, application/json")

	resp, err := r.client.Do(req)
	if err != nil {
		return nil, fmt.Errorf("querytoken: fetch JWKS: %w", err)
	}
	defer resp.Body.Close()

	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("querytoken: fetch JWKS returned HTTP %d", resp.StatusCode)
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, jwksMaxResponseBytes+1))
	if err != nil {
		return nil, fmt.Errorf("querytoken: read JWKS body: %w", err)
	}
	if len(body) > jwksMaxResponseBytes {
		return nil, fmt.Errorf("querytoken: JWKS response exceeds %d bytes", jwksMaxResponseBytes)
	}
	return ParseJWKS(body)
}
