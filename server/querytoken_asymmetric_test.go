package server

import (
	"crypto/mldsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
)

func TestServerAsymmetricQueryTokenJWKSAndRejectsAccessTokens(t *testing.T) {
	now := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)

	mlKeyA, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa65 A: %v", err)
	}
	akA, err := querytoken.NewAsymmetricKey("srv-mldsa-a", "ML-DSA-65", mlKeyA)
	if err != nil {
		t.Fatal(err)
	}
	signerA, err := querytoken.NewStaticAsymmetricSigner(testScopeA, "https://auth-a.example.com", akA)
	if err != nil {
		t.Fatal(err)
	}
	signerA.WithNow(func() time.Time { return now })

	jwksBody, err := json.Marshal(map[string]any{
		"keys": []map[string]any{{
			"kty": "AKP",
			"use": "sig",
			"kid": akA.KID(),
			"alg": akA.Algorithm(),
			"pub": base64.RawURLEncoding.EncodeToString(mlKeyA.PublicKey().Bytes()),
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	jwksSrv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/jwk-set+json")
		_, _ = w.Write(jwksBody)
	}))
	defer jwksSrv.Close()

	cat := newMemCatalogStore()
	beh := newMemBehaviorStore()
	srv, err := New(Config{
		Keys: []APIKey{
			{Scope: testScopeA, Secret: testSvcKey, Role: RoleService},
			{Scope: testScopeA, Secret: testIngestKey, Role: RoleIngest},
		},
		Catalog:  cat,
		Behavior: beh,
		QueryTokenIssuers: []querytoken.IssuerConfig{{
			Scope:                   testScopeA,
			Issuer:                  "https://auth-a.example.com",
			JWKSURI:                 jwksSrv.URL + "/.well-known/jwks.json",
			AllowPrivateNetworkJWKS: true,
		}},
		Now: func() time.Time { return now },
	})
	if err != nil {
		t.Fatalf("server.New: %v", err)
	}
	ts := httptest.NewServer(srv)
	defer ts.Close()

	if err := cat.Upsert(t.Context(), testScopeA,
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_safe",
			Title: "Starlight Safe", Facets: map[string][]string{"rating": {"all_ages"}},
			Card: map[string]any{"badge": "safe"}, Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "g_r18",
			Title: "Starlight Mature", Facets: map[string][]string{"rating": {"r18"}},
			Card: map[string]any{"badge": "r18"}, Active: true,
		},
	); err != nil {
		t.Fatal(err)
	}

	tok, err := signerA.Sign(t.Context(), querytoken.Claims{
		UserID: testUserAlice,
		ForcedFilters: &catalog.Filter{
			FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"},
		},
		AllowedEndpoints: []string{querytoken.EndpointSearch, querytoken.EndpointRankings},
	})
	if err != nil {
		t.Fatalf("Sign: %v", err)
	}

	// 1. Valid ML-DSA-65 discovery+jwt succeeds on /v1/search and enforces forced_filters.
	resp := doReq(t, http.MethodPost, ts.URL+"/v1/search", tok, map[string]string{HeaderExpectedScope: testScopeA}, map[string]any{
		"query": "Starlight",
		"filter": map[string]any{
			"or": []map[string]any{
				{"facet_eq": map[string]any{"key": "rating", "value": "r18"}},
				{"facet_eq": map[string]any{"key": "rating", "value": "all_ages"}},
			},
		},
	})
	var searchRes recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&searchRes)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("POST /v1/search with discovery+jwt = %d, want 200", resp.StatusCode)
	}
	if resp.Header.Get(HeaderBoundScope) != testScopeA {
		t.Fatalf("X-UI-Bound-Scope = %q, want %q", resp.Header.Get(HeaderBoundScope), testScopeA)
	}
	if len(searchRes.Items) != 1 || searchRes.Items[0].ID != "g_safe" {
		t.Fatalf("forced_filters bypassed or missing: %+v", searchRes.Items)
	}

	// 2. Disallowed endpoint returns 403.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/recommend", tok, nil, map[string]any{})
	resp.Body.Close()
	if resp.StatusCode != http.StatusForbidden {
		t.Fatalf("disallowed /v1/recommend = %d, want 403", resp.StatusCode)
	}

	// 3. Asymmetric query token is rejected on non-discovery write/event routes with 401.
	resp = doReq(t, http.MethodPost, ts.URL+"/v1/events", tok, nil, map[string]any{
		"event": "page_viewed",
	})
	resp.Body.Close()
	if resp.StatusCode != http.StatusUnauthorized {
		t.Fatalf("discovery+jwt on /v1/events = %d, want 401", resp.StatusCode)
	}

	// 4. AuthKit access tokens (typ: "at+jwt" and "JWT") signed by the exact same
	// ML-DSA-65 key MUST be rejected with 401 on /v1/search!
	for _, accessTyp := range []string{"at+jwt", "JWT"} {
		hdrB64 := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"ML-DSA-65","kid":"srv-mldsa-a","typ":"` + accessTyp + `"}`))
		payB64 := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://auth-a.example.com","aud":"user-intelligence","scope":"` + testScopeA + `","sub":"` + testUserAlice + `","iat":1796914800,"exp":1796915700}`))
		sig, err := akA.Sign(t.Context(), []byte(hdrB64+"."+payB64))
		if err != nil {
			t.Fatal(err)
		}
		accessTok := hdrB64 + "." + payB64 + "." + base64.RawURLEncoding.EncodeToString(sig)

		resp = doReq(t, http.MethodPost, ts.URL+"/v1/search", accessTok, nil, map[string]any{"query": "Starlight"})
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("AuthKit access token (typ=%q) on /v1/search = %d, want 401", accessTyp, resp.StatusCode)
		}
	}
}
