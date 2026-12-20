package querytoken_test

import (
	"context"
	"crypto"
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/hmac"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"crypto/sha256"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/querytoken"
)

type testProvider struct {
	mu      sync.RWMutex
	signing []querytoken.AsymmetricKey
	verify  []querytoken.PublicKey
}

func (p *testProvider) SigningKeys() []querytoken.AsymmetricKey {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]querytoken.AsymmetricKey, len(p.signing))
	copy(out, p.signing)
	return out
}

func (p *testProvider) PublicKeys(_ context.Context) ([]querytoken.PublicKey, error) {
	p.mu.RLock()
	defer p.mu.RUnlock()
	out := make([]querytoken.PublicKey, 0, len(p.signing)+len(p.verify))
	for _, k := range p.signing {
		out = append(out, querytoken.PublicKey{
			KID:       k.KID(),
			Algorithm: k.Algorithm(),
			Key:       k.Public(),
		})
	}
	out = append(out, p.verify...)
	return out, nil
}

func makeJWK(pub crypto.PublicKey, kid, alg string) map[string]any {
	switch k := pub.(type) {
	case *mldsa.PublicKey:
		if alg == "" {
			alg = k.Parameters().String()
		}
		return map[string]any{
			"kty": "AKP",
			"use": "sig",
			"kid": kid,
			"alg": alg,
			"pub": base64.RawURLEncoding.EncodeToString(k.Bytes()),
		}
	case ed25519.PublicKey:
		return map[string]any{
			"kty": "OKP",
			"use": "sig",
			"kid": kid,
			"alg": alg,
			"crv": "Ed25519",
			"x":   base64.RawURLEncoding.EncodeToString(k),
		}
	case *ecdsa.PublicKey:
		size := (k.Curve.Params().BitSize + 7) / 8
		ek, err := k.ECDH()
		if err != nil {
			panic(err)
		}
		raw := ek.Bytes()
		return map[string]any{
			"kty": "EC",
			"use": "sig",
			"kid": kid,
			"alg": alg,
			"crv": k.Curve.Params().Name,
			"x":   base64.RawURLEncoding.EncodeToString(raw[1 : 1+size]),
			"y":   base64.RawURLEncoding.EncodeToString(raw[1+size:]),
		}
	case *rsa.PublicKey:
		return map[string]any{
			"kty": "RSA",
			"use": "sig",
			"kid": kid,
			"alg": alg,
			"n":   base64.RawURLEncoding.EncodeToString(k.N.Bytes()),
			"e":   base64.RawURLEncoding.EncodeToString(big.NewInt(int64(k.E)).Bytes()),
		}
	default:
		panic("unsupported test public key")
	}
}

func marshalJWKS(t *testing.T, keys ...map[string]any) json.RawMessage {
	t.Helper()
	b, err := json.Marshal(map[string]any{"keys": keys})
	if err != nil {
		t.Fatalf("marshal JWKS: %v", err)
	}
	return b
}

func TestAsymmetricAllAlgorithmsRoundTripAndJWKS(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa.GenerateKey: %v", err)
	}
	ec256, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa P256: %v", err)
	}
	ec384, err := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa P384: %v", err)
	}
	ec521, err := ecdsa.GenerateKey(elliptic.P521(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa P521: %v", err)
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519: %v", err)
	}
	ml44, err := mldsa.GenerateKey(mldsa.MLDSA44())
	if err != nil {
		t.Fatalf("mldsa44: %v", err)
	}
	ml65, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa65: %v", err)
	}
	ml87, err := mldsa.GenerateKey(mldsa.MLDSA87())
	if err != nil {
		t.Fatalf("mldsa87: %v", err)
	}

	cases := []struct {
		alg string
		key crypto.Signer
	}{
		{"ML-DSA-44", ml44},
		{"ML-DSA-65", ml65},
		{"ML-DSA-87", ml87},
		{"EdDSA", edKey},
		{"ES256", ec256},
		{"ES384", ec384},
		{"ES512", ec521},
		{"RS256", rsaKey},
		{"RS384", rsaKey},
		{"RS512", rsaKey},
		{"PS256", rsaKey},
		{"PS384", rsaKey},
		{"PS512", rsaKey},
	}

	minPages := 12.0
	forced := &catalog.Filter{
		And: []*catalog.Filter{
			{FacetEq: &catalog.FacetEq{Key: "rating", Value: "All_Ages"}},
			{NumRange: &catalog.NumRange{Key: "pages", Min: &minPages}},
		},
	}

	for _, tc := range cases {
		t.Run(tc.alg, func(t *testing.T) {
			kid := "kid-" + strings.ToLower(tc.alg)
			ak, err := querytoken.NewAsymmetricKey(kid, tc.alg, tc.key)
			if err != nil {
				t.Fatalf("NewAsymmetricKey(%s): %v", tc.alg, err)
			}
			signer, err := querytoken.NewStaticAsymmetricSigner("site-main", "https://auth.example.com", ak)
			if err != nil {
				t.Fatalf("NewStaticAsymmetricSigner: %v", err)
			}
			signer.WithNow(func() time.Time { return now })

			tok, err := signer.Sign(t.Context(), querytoken.Claims{
				UserID:           strings.ToUpper(testUserID),
				AnonymousID:      testAnonID,
				ForcedFilters:    forced,
				AllowedEndpoints: []string{querytoken.EndpointSearch, querytoken.EndpointRecommend},
			})
			if err != nil {
				t.Fatalf("Sign(%s): %v", tc.alg, err)
			}
			if !querytoken.IsQueryToken(tok) {
				t.Fatalf("IsQueryToken(%s) = false, want true", tc.alg)
			}
			if strings.Count(tok, ".") != 2 {
				t.Fatalf("expected 3-part compact JWS, got %q", tok)
			}

			jwksJSON := marshalJWKS(t, makeJWK(ak.Public(), kid, tc.alg))
			verifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
				Issuers: []querytoken.IssuerConfig{{
					Scope:      "site-main",
					Issuer:     "https://auth.example.com",
					InlineJWKS: jwksJSON,
				}},
			})
			if err != nil {
				t.Fatalf("NewVerifierWithConfig(%s): %v", tc.alg, err)
			}
			verifier.WithNow(func() time.Time { return now })

			claims, err := verifier.VerifyContext(t.Context(), tok)
			if err != nil {
				t.Fatalf("VerifyContext(%s): %v", tc.alg, err)
			}
			if claims.Scope != "site-main" || claims.Issuer != "https://auth.example.com" {
				t.Fatalf("unexpected scope/issuer: %+v", claims)
			}
			if claims.UserID != testUserID || claims.AnonymousID != testAnonID {
				t.Fatalf("unexpected identity: %+v", claims)
			}
			if claims.ForcedFilters == nil || len(claims.ForcedFilters.And) != 2 || claims.ForcedFilters.And[0].FacetEq.Value != "all_ages" {
				t.Fatalf("forced_filters not normalized: %+v", claims.ForcedFilters)
			}
			if !claims.AllowsEndpoint(querytoken.EndpointSearch) || !claims.AllowsEndpoint(querytoken.EndpointRecommend) || claims.AllowsEndpoint(querytoken.EndpointRankings) {
				t.Fatalf("unexpected AllowedEndpoints: %+v", claims.AllowedEndpoints)
			}
		})
	}
}

func TestAsymmetricDynamicRotationAndMixedHMACVerifier(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	ml1, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	ml2, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	k1, err := querytoken.NewAsymmetricKey("mldsa-k1", "ML-DSA-65", ml1)
	if err != nil {
		t.Fatal(err)
	}
	k2, err := querytoken.NewAsymmetricKey("mldsa-k2", "ML-DSA-65", ml2)
	if err != nil {
		t.Fatal(err)
	}

	prov := &testProvider{signing: []querytoken.AsymmetricKey{k1}}
	asymSigner, err := querytoken.NewAsymmetricSigner("site-a", "https://auth.example.com", prov)
	if err != nil {
		t.Fatal(err)
	}
	asymSigner.WithNow(func() time.Time { return now })

	hmacKey := querytoken.SigningKey{Scope: "site-a", Secret: testSecret("mixed-hmac-")}
	hmacSigner, err := querytoken.NewSigner(hmacKey)
	if err != nil {
		t.Fatal(err)
	}
	hmacSigner.WithNow(func() time.Time { return now })

	verifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{{
			Scope:    "site-a",
			Issuer:   "https://auth.example.com",
			Provider: prov,
		}},
		HMACKeys: []querytoken.SigningKey{hmacKey},
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	tok1, err := asymSigner.Sign(t.Context(), querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	tokHMAC, err := hmacSigner.Sign(querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}

	if c, err := verifier.VerifyContext(t.Context(), tok1); err != nil || c.UserID != testUserID {
		t.Fatalf("Verify tok1: (%+v, %v)", c, err)
	}
	if c, err := verifier.VerifyContext(t.Context(), tokHMAC); err != nil || c.UserID != testUserID {
		t.Fatalf("Verify tokHMAC: (%+v, %v)", c, err)
	}

	// Rotate: promote k2 to signing[0], retain k1 in verify-only list.
	prov.mu.Lock()
	prov.signing = []querytoken.AsymmetricKey{k2}
	prov.verify = []querytoken.PublicKey{{KID: k1.KID(), Algorithm: k1.Algorithm(), Key: k1.Public()}}
	prov.mu.Unlock()

	tok2, err := asymSigner.Sign(t.Context(), querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	// Both tok1 (retired verify key) and tok2 (new active key) verify!
	if _, err := verifier.VerifyContext(t.Context(), tok1); err != nil {
		t.Fatalf("tok1 should verify during rotation overlap: %v", err)
	}
	if _, err := verifier.VerifyContext(t.Context(), tok2); err != nil {
		t.Fatalf("tok2 should verify after rotation: %v", err)
	}

	// Complete retirement: remove k1 from verify list.
	prov.mu.Lock()
	prov.verify = nil
	prov.mu.Unlock()

	if _, err := verifier.VerifyContext(t.Context(), tok1); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("retired k1 token should fail with ErrInvalidSignature, got %v", err)
	}
	if _, err := verifier.VerifyContext(t.Context(), tok2); err != nil {
		t.Fatalf("tok2 should still verify after k1 retirement: %v", err)
	}
}

func TestRemoteJWKSCachingRotationAndKidMissRateLimit(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	var mu sync.Mutex
	curNow := now
	getNow := func() time.Time {
		mu.Lock()
		defer mu.Unlock()
		return curNow
	}
	advance := func(d time.Duration) {
		mu.Lock()
		curNow = curNow.Add(d)
		mu.Unlock()
	}

	ml1, _ := mldsa.GenerateKey(mldsa.MLDSA65())
	ml2, _ := mldsa.GenerateKey(mldsa.MLDSA65())
	k1, _ := querytoken.NewAsymmetricKey("rot-1", "ML-DSA-65", ml1)
	k2, _ := querytoken.NewAsymmetricKey("rot-2", "ML-DSA-65", ml2)

	var fetches atomic.Int32
	var jwksMu sync.RWMutex
	activeJWKS := marshalJWKS(t, makeJWK(k1.Public(), k1.KID(), k1.Algorithm()))

	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		fetches.Add(1)
		jwksMu.RLock()
		body := activeJWKS
		jwksMu.RUnlock()
		w.Header().Set("Content-Type", "application/jwk-set+json")
		_, _ = w.Write(body)
	}))
	defer srv.Close()

	verifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{{
			Scope:                   "site-main",
			Issuer:                  "https://auth.example.com",
			JWKSURI:                 srv.URL + "/.well-known/jwks.json",
			AllowPrivateNetworkJWKS: true,
			CacheTTL:                5 * time.Minute,
		}},
	})
	if err != nil {
		t.Fatalf("NewVerifierWithConfig: %v", err)
	}
	verifier.WithNow(getNow)

	signer1, _ := querytoken.NewStaticAsymmetricSigner("site-main", "https://auth.example.com", k1)
	signer1.WithNow(getNow)
	signer2, _ := querytoken.NewStaticAsymmetricSigner("site-main", "https://auth.example.com", k2)
	signer2.WithNow(getNow)

	tok1, err := signer1.Sign(t.Context(), querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	// First verify fetches JWKS once.
	if _, err := verifier.VerifyContext(t.Context(), tok1); err != nil {
		t.Fatalf("first verify: %v", err)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetches = %d, want 1", got)
	}

	// Second verify hits warm cache (still 1 fetch).
	if _, err := verifier.VerifyContext(t.Context(), tok1); err != nil {
		t.Fatalf("cached verify: %v", err)
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("fetches = %d, want 1", got)
	}

	// Rotate server JWKS to include k2, and mint tok2 immediately (within 10s cooldown).
	jwksMu.Lock()
	activeJWKS = marshalJWKS(t,
		makeJWK(k1.Public(), k1.KID(), k1.Algorithm()),
		makeJWK(k2.Public(), k2.KID(), k2.Algorithm()),
	)
	jwksMu.Unlock()

	tok2, err := signer2.Sign(t.Context(), querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	// Within 10s cooldown since last fetch: unknown kid MUST NOT hammer remote server!
	advance(5 * time.Second)
	for range 5 {
		if _, err := verifier.VerifyContext(t.Context(), tok2); !errors.Is(err, querytoken.ErrInvalidSignature) {
			t.Fatalf("expected ErrInvalidSignature during cooldown, got %v", err)
		}
	}
	if got := fetches.Load(); got != 1 {
		t.Fatalf("unknown-kid flood during cooldown triggered fetches = %d, want 1", got)
	}

	// Past 10s cooldown: kid-miss refreshes once and verifies tok2 cleanly!
	advance(6 * time.Second)
	if _, err := verifier.VerifyContext(t.Context(), tok2); err != nil {
		t.Fatalf("verify after cooldown refresh: %v", err)
	}
	if got := fetches.Load(); got != 2 {
		t.Fatalf("fetches = %d, want 2", got)
	}

	// After CacheTTL (5m) elapses, next verify refreshes again.
	advance(5*time.Minute + time.Second)
	if _, err := verifier.VerifyContext(t.Context(), tok2); err != nil {
		t.Fatalf("verify after TTL refresh: %v", err)
	}
	if got := fetches.Load(); got != 3 {
		t.Fatalf("fetches = %d, want 3", got)
	}
}

func TestAsymmetricSecurityAttacksAndCrossScopeIsolation(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)

	_, edKeyA, _ := ed25519.GenerateKey(rand.Reader)
	_, edKeyB, _ := ed25519.GenerateKey(rand.Reader)
	ec256, _ := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	ec384, _ := ecdsa.GenerateKey(elliptic.P384(), rand.Reader)
	rsaKey, _ := rsa.GenerateKey(rand.Reader, 2048)

	akA, _ := querytoken.NewAsymmetricKey("ed-a", "EdDSA", edKeyA)
	akB, _ := querytoken.NewAsymmetricKey("ed-b", "EdDSA", edKeyB)
	akRSA, _ := querytoken.NewAsymmetricKey("rsa-1", "RS256", rsaKey)
	akEC256, _ := querytoken.NewAsymmetricKey("ec-256", "ES256", ec256)

	jwksA := marshalJWKS(t,
		makeJWK(akA.Public(), akA.KID(), "EdDSA"),
		makeJWK(akRSA.Public(), akRSA.KID(), "RS256"),
		makeJWK(akEC256.Public(), akEC256.KID(), "ES256"),
	)
	jwksB := marshalJWKS(t, makeJWK(akB.Public(), akB.KID(), "EdDSA"))

	verifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{
			{Scope: "scope-a", Issuer: "https://issuer-a.example.com", InlineJWKS: jwksA},
			{Scope: "scope-b", Issuer: "https://issuer-b.example.com", InlineJWKS: jwksB},
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	signRaw := func(hdr, pay map[string]any, signFn func([]byte) []byte) string {
		hb, _ := json.Marshal(hdr)
		pb, _ := json.Marshal(pay)
		input := base64.RawURLEncoding.EncodeToString(hb) + "." + base64.RawURLEncoding.EncodeToString(pb)
		sig := signFn([]byte(input))
		return input + "." + base64.RawURLEncoding.EncodeToString(sig)
	}

	basePayload := func(scope, iss string) map[string]any {
		return map[string]any{
			"iss":   iss,
			"aud":   querytoken.Audience,
			"scope": scope,
			"sub":   testUserID,
			"iat":   now.Unix(),
			"exp":   now.Add(5 * time.Minute).Unix(),
		}
	}

	// 1. Cross-scope isolation: scope-a issuer key signing claims for scope-b MUST fail!
	crossScope := signRaw(
		map[string]any{"alg": "EdDSA", "kid": "ed-a", "typ": querytoken.TokenType},
		basePayload("scope-b", "https://issuer-a.example.com"),
		func(in []byte) []byte { return ed25519.Sign(edKeyA, in) },
	)
	if _, err := verifier.VerifyContext(t.Context(), crossScope); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("cross-scope token must fail with ErrInvalidSignature, got %v", err)
	}

	// 2. Token confusion: AuthKit access token (typ: "at+jwt" or "JWT") signed by the SAME key MUST fail!
	for _, badTyp := range []string{"at+jwt", "JWT", ""} {
		confused := signRaw(
			map[string]any{"alg": "EdDSA", "kid": "ed-a", "typ": badTyp},
			basePayload("scope-a", "https://issuer-a.example.com"),
			func(in []byte) []byte { return ed25519.Sign(edKeyA, in) },
		)
		if querytoken.IsQueryToken(confused) {
			t.Fatalf("IsQueryToken(typ=%q) = true, want false", badTyp)
		}
		if _, err := verifier.VerifyContext(t.Context(), confused); !errors.Is(err, querytoken.ErrInvalidToken) {
			t.Fatalf("typ=%q must fail with ErrInvalidToken, got %v", badTyp, err)
		}
	}

	// 3. Wrong audience MUST fail!
	wrongAud := signRaw(
		map[string]any{"alg": "EdDSA", "kid": "ed-a", "typ": querytoken.TokenType},
		map[string]any{
			"iss": "https://issuer-a.example.com", "aud": "authkit:session",
			"scope": "scope-a", "iat": now.Unix(), "exp": now.Add(5 * time.Minute).Unix(),
		},
		func(in []byte) []byte { return ed25519.Sign(edKeyA, in) },
	)
	if _, err := verifier.VerifyContext(t.Context(), wrongAud); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("wrong aud must fail with ErrInvalidToken, got %v", err)
	}

	// 4. Algorithm confusion: alg=none and alg=HS256 MUST fail!
	algNone := signRaw(
		map[string]any{"alg": "none", "kid": "ed-a", "typ": querytoken.TokenType},
		basePayload("scope-a", "https://issuer-a.example.com"),
		func(_ []byte) []byte { return []byte("x") },
	)
	if _, err := verifier.VerifyContext(t.Context(), algNone); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("alg=none must fail with ErrInvalidToken, got %v", err)
	}

	algHS256 := signRaw(
		map[string]any{"alg": "HS256", "kid": "ed-a", "typ": querytoken.TokenType},
		basePayload("scope-a", "https://issuer-a.example.com"),
		func(in []byte) []byte {
			m := hmac.New(sha256.New, edKeyA.Public().(ed25519.PublicKey))
			m.Write(in)
			return m.Sum(nil)
		},
	)
	if _, err := verifier.VerifyContext(t.Context(), algHS256); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("alg=HS256 must fail with ErrInvalidToken, got %v", err)
	}

	// 5. Pinned JWK alg enforcement: RSA key pinned to RS256 MUST reject PS256 token!
	akPS256, _ := querytoken.NewAsymmetricKey("rsa-1", "PS256", rsaKey)
	psSigner, _ := querytoken.NewStaticAsymmetricSigner("scope-a", "https://issuer-a.example.com", akPS256)
	psSigner.WithNow(func() time.Time { return now })
	psTok, err := psSigner.Sign(t.Context(), querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyContext(t.Context(), psTok); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("PS256 token against RS256-pinned JWK must fail with ErrInvalidSignature, got %v", err)
	}

	// 6. Wrong EC curve: ES384 token claiming kid ec-256 (P-256) MUST fail!
	akEC384, _ := querytoken.NewAsymmetricKey("ec-256", "ES384", ec384)
	ec384Signer, _ := querytoken.NewStaticAsymmetricSigner("scope-a", "https://issuer-a.example.com", akEC384)
	ec384Signer.WithNow(func() time.Time { return now })
	ec384Tok, err := ec384Signer.Sign(t.Context(), querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyContext(t.Context(), ec384Tok); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("ES384 token against P-256 JWK must fail with ErrInvalidSignature, got %v", err)
	}

	// 7. Unknown header field (jwk injection) and unknown payload field MUST fail!
	unknownHdr := signRaw(
		map[string]any{"alg": "EdDSA", "kid": "ed-a", "typ": querytoken.TokenType, "jwk": map[string]any{"kty": "OKP"}},
		basePayload("scope-a", "https://issuer-a.example.com"),
		func(in []byte) []byte { return ed25519.Sign(edKeyA, in) },
	)
	if _, err := verifier.VerifyContext(t.Context(), unknownHdr); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("unknown header field must fail with ErrInvalidToken, got %v", err)
	}

	payWithExtra := basePayload("scope-a", "https://issuer-a.example.com")
	payWithExtra["admin"] = true
	unknownPay := signRaw(
		map[string]any{"alg": "EdDSA", "kid": "ed-a", "typ": querytoken.TokenType},
		payWithExtra,
		func(in []byte) []byte { return ed25519.Sign(edKeyA, in) },
	)
	if _, err := verifier.VerifyContext(t.Context(), unknownPay); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("unknown payload field must fail with ErrInvalidToken, got %v", err)
	}
}

func TestJWKSFetchSSRFGuardAndParseIssuersEnv(t *testing.T) {
	// SSRF guard blocks non-HTTPS, localhost, loopback, private, and link-local IPs by default.
	blockedURIs := []string{
		"http://auth.example.com/.well-known/jwks.json",
		"https://localhost/.well-known/jwks.json",
		"https://sub.localhost/.well-known/jwks.json",
		"https://127.0.0.1/.well-known/jwks.json",
		"https://[::1]/.well-known/jwks.json",
		"https://10.0.0.5/.well-known/jwks.json",
		"https://172.16.0.5/.well-known/jwks.json",
		"https://192.168.1.10/.well-known/jwks.json",
		"https://169.254.169.254/latest/meta-data/",
		"https://100.64.0.1/.well-known/jwks.json",
		"https://user:pass@auth.example.com/.well-known/jwks.json",
	}
	for _, uri := range blockedURIs {
		_, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
			Issuers: []querytoken.IssuerConfig{{
				Scope:   "site-a",
				Issuer:  "https://auth.example.com",
				JWKSURI: uri,
			}},
		})
		if !errors.Is(err, querytoken.ErrInvalidConfig) {
			t.Fatalf("JWKSURI %q should be rejected with ErrInvalidConfig, got %v", uri, err)
		}
	}

	// ParseIssuersEnv empty returns nil, nil.
	if got, err := querytoken.ParseIssuersEnv("   "); err != nil || got != nil {
		t.Fatalf("ParseIssuersEnv empty = (%v, %v), want (nil, nil)", got, err)
	}

	// ParseIssuersEnv valid JSON array (remote + inline JWKS).
	_, edKey, _ := ed25519.GenerateKey(rand.Reader)
	inline := marshalJWKS(t, makeJWK(edKey.Public(), "k-inline", "EdDSA"))
	envJSON := `[{"scope":"site-a","issuer":"https://auth.example.com","jwks_uri":"https://auth.example.com/.well-known/jwks.json"},{"scope":"site-b","issuer":"https://local.test","jwks":` + string(inline) + `}]`
	parsed, err := querytoken.ParseIssuersEnv(envJSON)
	if err != nil || len(parsed) != 2 || parsed[0].Scope != "site-a" || parsed[1].Scope != "site-b" {
		t.Fatalf("ParseIssuersEnv valid = (%+v, %v)", parsed, err)
	}

	// ParseIssuersEnv rejects empty array, unknown fields, duplicate (scope, issuer), and missing key source.
	for _, bad := range []string{
		"[]",
		`[{"scope":"site-a","issuer":"https://auth.example.com"}]`,
		`[{"scope":"site-a","issuer":"https://auth.example.com","jwks_uri":"https://auth.example.com/jwks","extra":true}]`,
		`[{"scope":"site-a","issuer":"https://auth.example.com","jwks_uri":"https://auth.example.com/jwks"},{"scope":"site-a","issuer":"https://auth.example.com","jwks_uri":"https://auth.example.com/jwks2"}]`,
		`[{"scope":"site-a","issuer":"https://auth.example.com","jwks_uri":"http://127.0.0.1/jwks"}]`,
	} {
		if _, err := querytoken.ParseIssuersEnv(bad); !errors.Is(err, querytoken.ErrInvalidConfig) {
			t.Fatalf("ParseIssuersEnv(%q) = %v, want ErrInvalidConfig", bad, err)
		}
	}
}

func TestAsymmetricSystemClaimEndpointSimilarAnd512IDMLDSA(t *testing.T) {
	now := time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)
	mlKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatal(err)
	}
	ak, err := querytoken.NewAsymmetricKey("mldsa-512", "ML-DSA-65", mlKey)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := querytoken.NewStaticAsymmetricSigner("site-main", "https://auth.example.com", ak)
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(func() time.Time { return now })

	jwksJSON := marshalJWKS(t, makeJWK(ak.Public(), ak.KID(), ak.Algorithm()))
	verifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{{
			Scope:      "site-main",
			Issuer:     "https://auth.example.com",
			InlineJWKS: jwksJSON,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	ids := make([]string, catalog.MaxFilterInValues)
	for i := range ids {
		ids[i] = fmt.Sprintf("01JMLDSA%018d", i)
	}
	tok, err := signer.Sign(t.Context(), querytoken.Claims{
		System:           "contentkit",
		UserID:           testUserID,
		ForcedFilters:    &catalog.Filter{IDIn: ids},
		AllowedEndpoints: []string{querytoken.EndpointSearch, querytoken.EndpointSimilar},
	})
	if err != nil {
		t.Fatalf("Sign ML-DSA-65 512-ID token: %v", err)
	}
	if len(tok) > querytoken.MaxTokenBytes {
		t.Fatalf("ML-DSA-65 512-ID token length %d exceeds MaxTokenBytes %d", len(tok), querytoken.MaxTokenBytes)
	}
	claims, err := verifier.VerifyContext(t.Context(), tok)
	if err != nil {
		t.Fatalf("VerifyContext: %v", err)
	}
	if claims.System != "contentkit" {
		t.Fatalf("System = %q, want contentkit", claims.System)
	}
	if !claims.AllowsEndpoint(querytoken.EndpointSimilar) || !claims.AllowsEndpoint(querytoken.EndpointSearch) || claims.AllowsEndpoint(querytoken.EndpointRankings) {
		t.Fatalf("unexpected AllowsEndpoint: %+v", claims.AllowedEndpoints)
	}
	if claims.ForcedFilters == nil || len(claims.ForcedFilters.IDIn) != catalog.MaxFilterInValues {
		t.Fatalf("expected %d IDIn values, got %+v", catalog.MaxFilterInValues, claims.ForcedFilters)
	}

	// Single-pass ParseToken + VerifyParsedContext returns identical claims without re-decoding header.
	parsed, ok := querytoken.ParseToken(tok)
	if !ok {
		t.Fatal("ParseToken(ML-DSA-65) = false, want true")
	}
	parsedClaims, err := verifier.VerifyParsedContext(t.Context(), parsed)
	if err != nil {
		t.Fatalf("VerifyParsedContext: %v", err)
	}
	if parsedClaims.UserID != claims.UserID || parsedClaims.Scope != claims.Scope || parsedClaims.System != claims.System {
		t.Fatalf("VerifyParsedContext mismatch: got %+v want %+v", parsedClaims, claims)
	}
}
