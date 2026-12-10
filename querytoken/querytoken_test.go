package querytoken_test

import (
	"crypto/hmac"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/querytoken"
)

const (
	testUserID = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
	testAnonID = "anon_visitor_token_0123456789abcdef"
)

func testSecret(seed string) []byte {
	return []byte(seed + strings.Repeat("x", querytoken.MinSecretBytes))
}

func TestSignVerifyRoundTripAndDefaults(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	sec := testSecret("primary-a-")
	key := querytoken.SigningKey{Scope: "site-a", Secret: sec, Name: "k1"}

	signer, err := querytoken.NewSigner(key)
	if err != nil {
		t.Fatalf("NewSigner: %v", err)
	}
	signer.WithNow(func() time.Time { return now })

	verifier, err := querytoken.NewVerifier(key)
	if err != nil {
		t.Fatalf("NewVerifier: %v", err)
	}
	verifier.WithNow(func() time.Time { return now })

	// Mutating caller's secret slice after construction must not affect Sign/Verify.
	for i := range sec {
		sec[i] = 0
	}

	minPages := 10.0
	forced := &catalog.Filter{
		And: []*catalog.Filter{
			{FacetEq: &catalog.FacetEq{Key: "rating", Value: "All_Ages"}},
			{NumRange: &catalog.NumRange{Key: "pages", Min: &minPages}},
		},
	}

	tok, err := signer.Sign(querytoken.Claims{
		UserID:        strings.ToUpper(testUserID),
		AnonymousID:   testAnonID,
		ForcedFilters: forced,
	})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}
	if !strings.HasPrefix(tok, querytoken.Prefix) {
		t.Fatalf("token %q missing prefix %q", tok, querytoken.Prefix)
	}

	got, err := verifier.Verify(tok)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if got.Scope != "site-a" {
		t.Fatalf("Scope = %q, want site-a", got.Scope)
	}
	if got.UserID != testUserID {
		t.Fatalf("UserID = %q, want canonical %q", got.UserID, testUserID)
	}
	if got.AnonymousID != testAnonID {
		t.Fatalf("AnonymousID = %q, want %q", got.AnonymousID, testAnonID)
	}
	if got.IssuedAt != now.Unix() {
		t.Fatalf("IssuedAt = %d, want %d", got.IssuedAt, now.Unix())
	}
	if got.ExpiresAt != now.Add(querytoken.DefaultTTL).Unix() {
		t.Fatalf("ExpiresAt = %d, want %d", got.ExpiresAt, now.Add(querytoken.DefaultTTL).Unix())
	}
	if got.ForcedFilters == nil || len(got.ForcedFilters.And) != 2 || got.ForcedFilters.And[0].FacetEq.Value != "all_ages" {
		t.Fatalf("ForcedFilters not normalized: %+v", got.ForcedFilters)
	}
	for _, ep := range []string{querytoken.EndpointSearch, querytoken.EndpointRecommend, querytoken.EndpointRankings} {
		if !got.AllowsEndpoint(ep) {
			t.Fatalf("empty AllowedEndpoints should allow %q", ep)
		}
	}
	if got.AllowsEndpoint("events") || got.AllowsEndpoint("") {
		t.Fatal("unknown endpoint must never be allowed")
	}
}

func TestCrossScopeIsolationAndMultiKeyRotation(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	keyA1 := querytoken.SigningKey{Scope: "scope-a", Secret: testSecret("a-old-"), Name: "a-old"}
	keyA2 := querytoken.SigningKey{Scope: "scope-a", Secret: testSecret("a-new-"), Name: "a-new"}
	keyB := querytoken.SigningKey{Scope: "scope-b", Secret: testSecret("b-key-"), Name: "b-1"}

	signerA1, err := querytoken.NewSigner(keyA1)
	if err != nil {
		t.Fatal(err)
	}
	signerA1.WithNow(func() time.Time { return now })

	signerA2, err := querytoken.NewSigner(keyA2)
	if err != nil {
		t.Fatal(err)
	}
	signerA2.WithNow(func() time.Time { return now })

	verifier, err := querytoken.NewVerifier(keyA1, keyA2, keyB)
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	// Dual-key rotation: both old and new keys for scope-a verify cleanly.
	tokOld, err := signerA1.Sign(querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	tokNew, err := signerA2.Sign(querytoken.Claims{UserID: testUserID})
	if err != nil {
		t.Fatal(err)
	}
	if c, err := verifier.Verify(tokOld); err != nil || c.Scope != "scope-a" {
		t.Fatalf("Verify(tokOld) = (%+v, %v)", c, err)
	}
	if c, err := verifier.Verify(tokNew); err != nil || c.Scope != "scope-a" {
		t.Fatalf("Verify(tokNew) = (%+v, %v)", c, err)
	}

	// Signer refuses to sign for a different scope.
	if _, err := signerA1.Sign(querytoken.Claims{Scope: "scope-b"}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken when signing mismatched scope, got %v", err)
	}

	// Forged token: scope-b claims signed with scope-a's secret MUST fail verification!
	forgedPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"scope":"scope-b","iat":1796896800,"exp":1796897700}`))
	mac := hmac.New(sha256.New, keyA1.Secret)
	mac.Write([]byte(querytoken.Prefix + "." + forgedPayload))
	forgedTok := querytoken.Prefix + forgedPayload + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if _, err := verifier.Verify(forgedTok); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("cross-scope secret reuse must fail with ErrInvalidSignature, got %v", err)
	}

	// Unknown scope fails with ErrInvalidSignature.
	unknownPayload := base64.RawURLEncoding.EncodeToString([]byte(`{"scope":"scope-unknown","iat":1796896800,"exp":1796897700}`))
	mac2 := hmac.New(sha256.New, keyA1.Secret)
	mac2.Write([]byte(querytoken.Prefix + "." + unknownPayload))
	unknownTok := querytoken.Prefix + unknownPayload + "." + base64.RawURLEncoding.EncodeToString(mac2.Sum(nil))
	if _, err := verifier.Verify(unknownTok); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("unknown scope must fail with ErrInvalidSignature, got %v", err)
	}
}

func TestExpiryClockSkewAndTamperRejection(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	key := querytoken.SigningKey{Scope: "site-a", Secret: testSecret("skew-")}
	signer, _ := querytoken.NewSigner(key)
	signer.WithNow(func() time.Time { return now })

	tok, err := signer.Sign(querytoken.Claims{
		IssuedAt:         now.Unix(),
		ExpiresAt:        now.Add(5 * time.Minute).Unix(),
		AllowedEndpoints: []string{"Search", "rankings"},
	})
	if err != nil {
		t.Fatal(err)
	}

	verifier, _ := querytoken.NewVerifier(key)

	// Within clock skew after exp (exp + 60s) -> still valid.
	verifier.WithNow(func() time.Time { return now.Add(5*time.Minute + querytoken.MaxClockSkew) })
	claims, err := verifier.Verify(tok)
	if err != nil {
		t.Fatalf("expected valid within clock skew, got %v", err)
	}
	if !claims.AllowsEndpoint(querytoken.EndpointSearch) || !claims.AllowsEndpoint(querytoken.EndpointRankings) || claims.AllowsEndpoint(querytoken.EndpointRecommend) {
		t.Fatalf("unexpected AllowsEndpoint behavior: %+v", claims.AllowedEndpoints)
	}

	// Past clock skew (exp + 61s) -> ErrExpired.
	verifier.WithNow(func() time.Time { return now.Add(5*time.Minute + querytoken.MaxClockSkew + time.Second) })
	if _, err := verifier.Verify(tok); !errors.Is(err, querytoken.ErrExpired) {
		t.Fatalf("expected ErrExpired, got %v", err)
	}

	// Token issued too far in the future -> ErrInvalidToken.
	verifier.WithNow(func() time.Time { return now.Add(-querytoken.MaxClockSkew - time.Second) })
	if _, err := verifier.Verify(tok); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for future iat, got %v", err)
	}

	// Tampering with a single byte of payload fails signature.
	verifier.WithNow(func() time.Time { return now })
	tampered := []byte(tok)
	idx := len(querytoken.Prefix) + 4
	if tampered[idx] == 'A' {
		tampered[idx] = 'B'
	} else {
		tampered[idx] = 'A'
	}
	if _, err := verifier.Verify(string(tampered)); err == nil {
		t.Fatal("expected error for tampered token")
	}

	// Unknown JSON fields rejected strictly.
	unknownJSON := base64.RawURLEncoding.EncodeToString([]byte(`{"scope":"site-a","iat":1796896800,"exp":1796897700,"admin":true}`))
	mac := hmac.New(sha256.New, key.Secret)
	mac.Write([]byte(querytoken.Prefix + "." + unknownJSON))
	tokUnknown := querytoken.Prefix + unknownJSON + "." + base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	if _, err := verifier.Verify(tokUnknown); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for unknown JSON field, got %v", err)
	}

	// Oversized token rejected.
	oversized := querytoken.Prefix + strings.Repeat("a", querytoken.MaxTokenBytes) + ".sig"
	if _, err := verifier.Verify(oversized); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for oversized token, got %v", err)
	}

	// Wrong prefix / malformed structure.
	for _, bad := range []string{"", "bearer_abc.def", "uiqt_onlyonepart", "uiqt_a.b.c", "uiqt_.sig", "uiqt_abc."} {
		if _, err := verifier.Verify(bad); !errors.Is(err, querytoken.ErrInvalidToken) {
			t.Fatalf("Verify(%q) = %v, want ErrInvalidToken", bad, err)
		}
	}
}

func TestValidationRejectionsAndParseEnv(t *testing.T) {
	// Short secret rejected.
	if _, err := querytoken.NewSigner(querytoken.SigningKey{Scope: "site-a", Secret: []byte("short")}); !errors.Is(err, querytoken.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for short secret, got %v", err)
	}
	if _, err := querytoken.NewVerifier(); !errors.Is(err, querytoken.ErrInvalidConfig) {
		t.Fatalf("expected ErrInvalidConfig for zero keys, got %v", err)
	}

	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	signer, _ := querytoken.NewSigner(querytoken.SigningKey{Scope: "site-a", Secret: testSecret("val-")})
	signer.WithNow(func() time.Time { return now })

	// TTL > MaxTTL rejected.
	if _, err := signer.Sign(querytoken.Claims{
		IssuedAt:  now.Unix(),
		ExpiresAt: now.Add(querytoken.MaxTTL + time.Second).Unix(),
	}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for TTL > MaxTTL, got %v", err)
	}
	// Invalid endpoint rejected.
	if _, err := signer.Sign(querytoken.Claims{AllowedEndpoints: []string{"catalog"}}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for invalid endpoint, got %v", err)
	}
	// Invalid user ID rejected.
	if _, err := signer.Sign(querytoken.Claims{UserID: "not-a-uuid"}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for invalid user_id, got %v", err)
	}
	// Invalid anonymous ID rejected.
	if _, err := signer.Sign(querytoken.Claims{AnonymousID: "short"}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for short anonymous_id, got %v", err)
	}
	// Invalid ForcedFilters rejected.
	if _, err := signer.Sign(querytoken.Claims{ForcedFilters: &catalog.Filter{}}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for empty ForcedFilters, got %v", err)
	}

	// ParseSigningKeysEnv: empty returns nil, nil.
	if keys, err := querytoken.ParseSigningKeysEnv("   "); err != nil || len(keys) != 0 {
		t.Fatalf("ParseSigningKeysEnv empty = (%v, %v), want (nil, nil)", keys, err)
	}

	// ParseSigningKeysEnv: JSON array.
	sec1 := string(testSecret("json-1-"))
	sec2 := string(testSecret("json-2-"))
	jsonKeys, err := querytoken.ParseSigningKeysEnv(`[{"scope":"site-a","secret":"` + sec1 + `","name":"v1"},{"scope":"site-b","secret":"` + sec2 + `"}]`)
	if err != nil || len(jsonKeys) != 2 || jsonKeys[0].Scope != "site-a" || jsonKeys[0].Name != "v1" || string(jsonKeys[1].Secret) != sec2 {
		t.Fatalf("ParseSigningKeysEnv JSON = (%+v, %v)", jsonKeys, err)
	}

	// ParseSigningKeysEnv: comma-separated scope:secret (including colons inside secret).
	secColon := "prefix:colon:" + string(testSecret("csv-"))
	csvKeys, err := querytoken.ParseSigningKeysEnv("site-a:" + secColon + ", site-b:" + sec2)
	if err != nil || len(csvKeys) != 2 || string(csvKeys[0].Secret) != secColon || csvKeys[1].Scope != "site-b" {
		t.Fatalf("ParseSigningKeysEnv CSV = (%+v, %v)", csvKeys, err)
	}

	// ParseSigningKeysEnv rejects malformed inputs.
	for _, bad := range []string{"[]", `[{"scope":"site-a","secret":"` + sec1 + `","extra":1}]`, "nocolon", "site-a:tooshort"} {
		if _, err := querytoken.ParseSigningKeysEnv(bad); !errors.Is(err, querytoken.ErrInvalidConfig) {
			t.Fatalf("ParseSigningKeysEnv(%q) = %v, want ErrInvalidConfig", bad, err)
		}
	}
}

func TestSystemClaimEndpointSimilarAnd512IDToken(t *testing.T) {
	now := time.Date(2026, 12, 10, 10, 0, 0, 0, time.UTC)
	key := querytoken.SigningKey{Scope: "site-a", Secret: testSecret("sys-512-")}
	signer, err := querytoken.NewSigner(key)
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(func() time.Time { return now })
	verifier, err := querytoken.NewVerifier(key)
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	// Invalid System rejected.
	if _, err := signer.Sign(querytoken.Claims{System: "BAD_SYSTEM"}); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("expected ErrInvalidToken for invalid system, got %v", err)
	}

	// Empty AllowedEndpoints allows all 4 including EndpointSimilar.
	tokAll, err := signer.Sign(querytoken.Claims{System: "contentkit"})
	if err != nil {
		t.Fatalf("Sign with System: %v", err)
	}
	claimsAll, err := verifier.Verify(tokAll)
	if err != nil {
		t.Fatalf("Verify: %v", err)
	}
	if claimsAll.System != "contentkit" {
		t.Fatalf("System = %q, want contentkit", claimsAll.System)
	}
	for _, ep := range []string{querytoken.EndpointSearch, querytoken.EndpointRecommend, querytoken.EndpointRankings, querytoken.EndpointSimilar} {
		if !claimsAll.AllowsEndpoint(ep) {
			t.Fatalf("expected empty AllowedEndpoints to allow %q", ep)
		}
	}

	// Explicit AllowedEndpoints=[similar] allows similar and denies search.
	tokSim, err := signer.Sign(querytoken.Claims{AllowedEndpoints: []string{querytoken.EndpointSimilar}})
	if err != nil {
		t.Fatalf("Sign similar-only: %v", err)
	}
	claimsSim, err := verifier.Verify(tokSim)
	if err != nil {
		t.Fatalf("Verify similar-only: %v", err)
	}
	if !claimsSim.AllowsEndpoint(querytoken.EndpointSimilar) || claimsSim.AllowsEndpoint(querytoken.EndpointSearch) {
		t.Fatalf("unexpected AllowsEndpoint for similar-only: %+v", claimsSim.AllowedEndpoints)
	}

	// 512-ID ForcedFilters fits cleanly under MaxTokenBytes = 65536.
	ids := make([]string, catalog.MaxFilterInValues)
	for i := range ids {
		ids[i] = "01JABCDEF0000000000000" + string(rune('A'+i%26)) + string(rune('a'+(i/26)%26)) + string(rune('0'+(i/676)%10))
	}
	tokBig, err := signer.Sign(querytoken.Claims{
		System:        "contentkit",
		ForcedFilters: &catalog.Filter{IDIn: ids},
	})
	if err != nil {
		t.Fatalf("Sign 512-ID HMAC token: %v", err)
	}
	if len(tokBig) > querytoken.MaxTokenBytes {
		t.Fatalf("512-ID token length %d exceeds MaxTokenBytes %d", len(tokBig), querytoken.MaxTokenBytes)
	}
	verifiedBig, err := verifier.Verify(tokBig)
	if err != nil {
		t.Fatalf("Verify 512-ID HMAC token: %v", err)
	}
	if verifiedBig.ForcedFilters == nil || len(verifiedBig.ForcedFilters.IDIn) != catalog.MaxFilterInValues {
		t.Fatalf("expected %d IDIn values, got %+v", catalog.MaxFilterInValues, verifiedBig.ForcedFilters)
	}
}
