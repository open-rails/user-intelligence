package embedded_test

import (
	"bytes"
	"context"
	"crypto/mldsa"
	"encoding/base64"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/catalog"
	"github.com/open-rails/user-intelligence/embedded"
	"github.com/open-rails/user-intelligence/querytoken"
	"github.com/open-rails/user-intelligence/recommend"
)

type staticPubProvider struct {
	keys []querytoken.PublicKey
}

func (p staticPubProvider) PublicKeys(_ context.Context) ([]querytoken.PublicKey, error) {
	return p.keys, nil
}

func TestEmbeddedDiscoveryHandlerAsymmetricJWSAndRejectsAccessTokens(t *testing.T) {
	now := time.Date(2026, 12, 10, 15, 0, 0, 0, time.UTC)

	mlKey, err := mldsa.GenerateKey(mldsa.MLDSA65())
	if err != nil {
		t.Fatalf("mldsa65: %v", err)
	}
	ak, err := querytoken.NewAsymmetricKey("emb-mldsa-1", "ML-DSA-65", mlKey)
	if err != nil {
		t.Fatal(err)
	}
	signer, err := querytoken.NewStaticAsymmetricSigner(parityScope, "https://auth.example.com", ak)
	if err != nil {
		t.Fatal(err)
	}
	signer.WithNow(func() time.Time { return now })

	verifier, err := querytoken.NewVerifierWithConfig(querytoken.VerifierConfig{
		Issuers: []querytoken.IssuerConfig{{
			Scope:  parityScope,
			Issuer: "https://auth.example.com",
			Provider: staticPubProvider{keys: []querytoken.PublicKey{{
				KID:       ak.KID(),
				Algorithm: ak.Algorithm(),
				Key:       ak.Public(),
			}}},
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	verifier.WithNow(func() time.Time { return now })

	nowFn := func() time.Time { return now }
	store := newParityMemoryStore(nowFn)
	eng, err := embedded.NewWithStores(embedded.Stores{
		Profiles: store,
		Behavior: store,
		Catalog:  parityCatalog{m: store},
	}, embedded.WithNow(nowFn))
	if err != nil {
		t.Fatal(err)
	}

	ui := eng.Scope(parityScope)
	if _, err := ui.UpsertCatalogItems(t.Context(),
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "e_safe",
			Title: "Starlight Safe", Facets: map[string][]string{"rating": {"all_ages"}},
			Active: true,
		},
		catalog.Item{
			System: "contentkit", Type: "gallery", ID: "e_r18",
			Title: "Starlight Mature", Facets: map[string][]string{"rating": {"r18"}},
			Active: true,
		},
	); err != nil {
		t.Fatal(err)
	}

	mux := http.NewServeMux()
	mux.Handle("/api/v1/intelligence/", http.StripPrefix("/api/v1/intelligence", eng.DiscoveryHandler(verifier)))
	ts := httptest.NewServer(mux)
	defer ts.Close()

	post := func(path, bearer string, body any) *http.Response {
		t.Helper()
		b, _ := json.Marshal(body)
		req, err := http.NewRequestWithContext(t.Context(), http.MethodPost, ts.URL+path, bytes.NewReader(b))
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("Authorization", "Bearer "+bearer)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		return resp
	}

	tok, err := signer.Sign(t.Context(), querytoken.Claims{
		UserID: parityAliceID,
		ForcedFilters: &catalog.Filter{
			FacetEq: &catalog.FacetEq{Key: "rating", Value: "all_ages"},
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	// 1. Valid ML-DSA-65 discovery+jwt succeeds on /search and enforces forced_filters.
	resp := post("/api/v1/intelligence/v1/search", tok, map[string]any{
		"query": "Starlight",
		"filter": map[string]any{
			"facet_in": map[string]any{"key": "rating", "values": []string{"all_ages", "r18"}},
		},
	})
	var res recommend.SearchResult
	_ = json.NewDecoder(resp.Body).Decode(&res)
	resp.Body.Close()
	if resp.StatusCode != http.StatusOK || len(res.Items) != 1 || res.Items[0].ID != "e_safe" {
		t.Fatalf("POST /v1/search with discovery+jwt = %d items=%+v, want 200 [e_safe]", resp.StatusCode, res.Items)
	}

	// 2. AuthKit access tokens (typ: "at+jwt" and "JWT") signed by the exact same
	// ML-DSA-65 key MUST be rejected with 401!
	for _, accessTyp := range []string{"at+jwt", "JWT"} {
		hdrB64 := base64.RawURLEncoding.EncodeToString([]byte(`{"alg":"ML-DSA-65","kid":"emb-mldsa-1","typ":"` + accessTyp + `"}`))
		payB64 := base64.RawURLEncoding.EncodeToString([]byte(`{"iss":"https://auth.example.com","aud":"user-intelligence","scope":"` + parityScope + `","sub":"` + parityAliceID + `","iat":1796914800,"exp":1796915700}`))
		sig, err := ak.Sign(t.Context(), []byte(hdrB64+"."+payB64))
		if err != nil {
			t.Fatal(err)
		}
		accessTok := hdrB64 + "." + payB64 + "." + base64.RawURLEncoding.EncodeToString(sig)

		resp = post("/api/v1/intelligence/v1/search", accessTok, map[string]any{"query": "Starlight"})
		resp.Body.Close()
		if resp.StatusCode != http.StatusUnauthorized {
			t.Fatalf("AuthKit access token (typ=%q) on embedded /v1/search = %d, want 401", accessTyp, resp.StatusCode)
		}
	}
}
