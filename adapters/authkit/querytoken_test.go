package authkit_test

import (
	"crypto/ecdsa"
	"crypto/ed25519"
	"crypto/elliptic"
	"crypto/mldsa"
	"crypto/rand"
	"crypto/rsa"
	"encoding/base64"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	"github.com/open-rails/authkit/keys"
	authkitadapter "github.com/open-rails/user-intelligence/adapters/authkit"
	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/querytoken"
)

type rotatingSource struct {
	mu      sync.RWMutex
	signers []keys.Signer
	verify  map[string]keys.PublicKey
}

func (s *rotatingSource) Signers() []keys.Signer {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make([]keys.Signer, len(s.signers))
	copy(out, s.signers)
	return out
}

func (s *rotatingSource) VerifyKeys() map[string]keys.PublicKey {
	s.mu.RLock()
	defer s.mu.RUnlock()
	out := make(map[string]keys.PublicKey, len(s.verify))
	for k, v := range s.verify {
		out[k] = v
	}
	return out
}

func TestQueryTokenSignerVerifierAlgorithmsAndLiveRotation(t *testing.T) {
	now := time.Date(2026, 12, 10, 14, 0, 0, 0, time.UTC)
	const (
		scope   = "site-main"
		issuer  = "https://auth.example.com"
		userID  = "4f0c2a1e-7d3b-4c5a-9e8f-1a2b3c4d5e6f"
		anonID  = "anon_visitor_token_0123456789abcdef"
	)

	// Verify ML-DSA-65, EdDSA, and RS256 keys created via authkit/keys.SignerFromKey.
	mlKey1, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa65 #1: %v", err)
	}
	mlKey2, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa65 #2: %v", err)
	}
	_, edKey, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("ed25519: %v", err)
	}
	rsaKey, err := rsa.GenerateKey(rand.Reader, 2048)
	if err != nil {
		t.Fatalf("rsa: %v", err)
	}
	ecKey, err := ecdsa.GenerateKey(elliptic.P256(), rand.Reader)
	if err != nil {
		t.Fatalf("ecdsa: %v", err)
	}

	mlSigner1, err := keys.SignerFromKey("ak-mldsa-1", "ML-DSA-65", mlKey1)
	if err != nil {
		t.Fatalf("SignerFromKey ML-DSA-65 #1: %v", err)
	}
	mlSigner2, err := keys.SignerFromKey("ak-mldsa-2", "ML-DSA-65", mlKey2)
	if err != nil {
		t.Fatalf("SignerFromKey ML-DSA-65 #2: %v", err)
	}
	edSigner, err := keys.SignerFromKey("ak-ed-1", "EdDSA", edKey)
	if err != nil {
		t.Fatalf("SignerFromKey EdDSA: %v", err)
	}
	rsaSigner, err := keys.SignerFromKey("ak-rsa-1", "RS256", rsaKey)
	if err != nil {
		t.Fatalf("SignerFromKey RS256: %v", err)
	}
	ecSigner, err := keys.SignerFromKey("ak-ec-1", "ES256", ecKey)
	if err != nil {
		t.Fatalf("SignerFromKey ES256: %v", err)
	}

	// Nil source fails loudly.
	if _, err := authkitadapter.NewQueryTokenSigner(scope, issuer, nil); err == nil {
		t.Fatal("expected error for nil keys.Source in NewQueryTokenSigner")
	}
	if _, err := authkitadapter.NewQueryTokenVerifier(scope, issuer, nil); err == nil {
		t.Fatal("expected error for nil keys.Source in NewQueryTokenVerifier")
	}

	// Round-trip across ML-DSA-65, EdDSA, and RS256 via in-process keys.Source.
	for _, s := range []keys.Signer{mlSigner1, edSigner, rsaSigner} {
		t.Run(s.Algorithm(), func(t *testing.T) {
			src := keys.Static{Signing: []keys.Signer{s}}
			signer, err := authkitadapter.NewQueryTokenSigner(scope, issuer, src)
			if err != nil {
				t.Fatalf("NewQueryTokenSigner: %v", err)
			}
			signer.WithNow(func() time.Time { return now })

			verifier, err := authkitadapter.NewQueryTokenVerifier(scope, issuer, src)
			if err != nil {
				t.Fatalf("NewQueryTokenVerifier: %v", err)
			}
			verifier.WithNow(func() time.Time { return now })

			tok, err := signer.Sign(t.Context(), querytoken.Claims{
				UserID:      userID,
				AnonymousID: anonID,
				ForcedFilters: &catalog.Filter{
					FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"},
				},
			})
			if err != nil {
				t.Fatalf("Sign: %v", err)
			}
			claims, err := verifier.VerifyContext(t.Context(), tok)
			if err != nil {
				t.Fatalf("VerifyContext: %v", err)
			}
			if claims.Scope != scope || claims.Issuer != issuer || claims.UserID != userID || claims.AnonymousID != anonID {
				t.Fatalf("unexpected claims: %+v", claims)
			}
		})
	}

	// Live rotation on a mutable keys.Source (ML-DSA-65 -> ML-DSA-65).
	rot := &rotatingSource{signers: []keys.Signer{mlSigner1}}
	signer, err := authkitadapter.NewQueryTokenSigner(scope, issuer, rot)
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(func() time.Time { return now })

	verifier, err := authkitadapter.NewQueryTokenVerifier(scope, issuer, rot)
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	tok1, err := signer.Sign(t.Context(), querytoken.Claims{UserID: userID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyContext(t.Context(), tok1); err != nil {
		t.Fatalf("verify tok1 pre-rotation: %v", err)
	}

	// Rotate: mlSigner2 becomes active signer; mlSigner1 moves to verify-only.
	rot.mu.Lock()
	rot.signers = []keys.Signer{mlSigner2}
	rot.verify = map[string]keys.PublicKey{
		mlSigner1.KID(): {Key: mlSigner1.Public(), Alg: mlSigner1.Algorithm()},
	}
	rot.mu.Unlock()

	tok2, err := signer.Sign(t.Context(), querytoken.Claims{UserID: userID})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := verifier.VerifyContext(t.Context(), tok1); err != nil {
		t.Fatalf("old key token should still verify during overlap: %v", err)
	}
	if _, err := verifier.VerifyContext(t.Context(), tok2); err != nil {
		t.Fatalf("new key token should verify immediately: %v", err)
	}

	// Retire mlSigner1 completely.
	rot.mu.Lock()
	rot.verify = nil
	rot.mu.Unlock()

	if _, err := verifier.VerifyContext(t.Context(), tok1); !errors.Is(err, querytoken.ErrInvalidSignature) {
		t.Fatalf("removed key token must fail with ErrInvalidSignature, got %v", err)
	}
	if _, err := verifier.VerifyContext(t.Context(), tok2); err != nil {
		t.Fatalf("new key token must still verify after old key removal: %v", err)
	}

	// Remote JWKS interop: export keys.JWKS using authkit/keys.PublicJWK (including
	// RFC 9964 kty:"AKP" for ML-DSA-65, OKP for EdDSA, EC for ES256, RSA for RS256).
	jwksDoc := keys.JWKS{
		Keys: []keys.JWK{
			keys.PublicJWK(mlSigner2.Public(), mlSigner2.KID(), mlSigner2.Algorithm()),
			keys.PublicJWK(edSigner.Public(), edSigner.KID(), edSigner.Algorithm()),
			keys.PublicJWK(ecSigner.Public(), ecSigner.KID(), ecSigner.Algorithm()),
			keys.PublicJWK(rsaSigner.Public(), rsaSigner.KID(), rsaSigner.Algorithm()),
		},
	}
	jwksBytes, err := json.Marshal(jwksDoc)
	if err != nil {
		t.Fatalf("marshal authkit JWKS: %v", err)
	}
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/jwk-set+json")
		_, _ = w.Write(jwksBytes)
	}))
	defer srv.Close()

	remoteVerifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{{
			Scope:                   scope,
			Issuer:                  issuer,
			JWKSURI:                 srv.URL + "/.well-known/jwks.json",
			AllowPrivateNetworkJWKS: true,
		}},
	})
	if err != nil {
		t.Fatalf("NewVerifierWithConfig(remote JWKS): %v", err)
	}
	remoteVerifier.WithNow(func() time.Time { return now })

	if claims, err := remoteVerifier.VerifyContext(t.Context(), tok2); err != nil || claims.UserID != userID {
		t.Fatalf("remote JWKS verify ML-DSA-65 token = (%+v, %v)", claims, err)
	}

	// Token confusion protection: an AuthKit access token (typ: "at+jwt") signed by the
	// exact same ML-DSA-65 key MUST be rejected by querytoken.Verifier!
	hdrB64 := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"ML-DSA-65","kid":"ak-mldsa-2","typ":"at+jwt"}`))
	payB64 := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://auth.example.com","aud":"user-intelligence","scope":"site-main","sub":"` + userID + `","iat":1796911200,"exp":1796912100}`))
	sig, err := mlSigner2.Sign(t.Context(), []byte(hdrB64+"."+payB64))
	if err != nil {
		t.Fatalf("mlSigner2.Sign: %v", err)
	}
	accessTok := hdrB64 + "." + payB64 + "." + base64.RawURLEncoding.EncodeToString(sig)
	if querytoken.IsQueryToken(accessTok) {
		t.Fatal("IsQueryToken must return false for AuthKit access token (typ=at+jwt)")
	}
	if _, err := remoteVerifier.VerifyContext(t.Context(), accessTok); !errors.Is(err, querytoken.ErrInvalidToken) {
		t.Fatalf("AuthKit access token must fail with ErrInvalidToken, got %v", err)
	}
}
