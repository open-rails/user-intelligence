package provider_test

import (
	"bytes"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/provider"
	"github.com/open-rails/user-intelligence/provider/providertest"
)

// update rewrites provider/providertest/testdata from the live endpoint.
var update = flag.Bool("update", false, "rewrite the recorded provider responses from the live provider")

// liveConfig reads the allow-listed live provider, or skips.
//
//	USER_INTELLIGENCE_LIVE_PROVIDERS=deepinfra \
//	USER_INTELLIGENCE_LIVE_BASE_URL=https://api.deepinfra.com/v1/openai \
//	USER_INTELLIGENCE_LIVE_API_KEY=... go test ./provider -run Live [-update]
func liveConfig(t *testing.T) provider.Config {
	t.Helper()
	name := strings.TrimSpace(os.Getenv("USER_INTELLIGENCE_LIVE_PROVIDER"))
	if name == "" {
		name = "deepinfra"
	}
	allow := os.Getenv("USER_INTELLIGENCE_LIVE_PROVIDERS")
	if !slicesContains(strings.Split(allow, ","), name) {
		t.Skipf("live provider %q not in USER_INTELLIGENCE_LIVE_PROVIDERS=%q", name, allow)
	}
	key := os.Getenv("USER_INTELLIGENCE_LIVE_API_KEY")
	if key == "" {
		t.Skip("USER_INTELLIGENCE_LIVE_API_KEY not set")
	}
	base := os.Getenv("USER_INTELLIGENCE_LIVE_BASE_URL")
	if base == "" {
		base = "https://api.deepinfra.com/v1/openai"
	}
	return provider.Config{BaseURL: base, APIKey: key, Provider: name, Timeout: 90 * time.Second}
}

func slicesContains(list []string, want string) bool {
	for _, v := range list {
		if strings.TrimSpace(v) == want {
			return true
		}
	}
	return false
}

func liveModel(env, fallback string) string {
	if v := strings.TrimSpace(os.Getenv(env)); v != "" {
		return v
	}
	return fallback
}

// TestLiveEmbeddingContract asserts the same shape the offline recording
// carries, against the real endpoint.
func TestLiveEmbeddingContract(t *testing.T) {
	cfg := liveConfig(t)
	c, err := provider.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	model := liveModel("USER_INTELLIGENCE_LIVE_EMBED_MODEL", "qwen-3-embedding-4b")
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	resp, err := c.Embed(ctx, provider.EmbedRequest{Model: model, Input: []string{"hello world", "goodbye world"}, Dimensions: 32})
	if err != nil {
		t.Fatal(err)
	}
	if len(resp.Vectors) != 2 {
		t.Fatalf("vectors %d", len(resp.Vectors))
	}
	for i, v := range resp.Vectors {
		if len(v) != 32 {
			t.Fatalf("vector %d has %d dimensions", i, len(v))
		}
	}
	if resp.Usage.TotalTokens <= 0 {
		t.Fatalf("usage %+v", resp.Usage)
	}
	if *update {
		record(t, cfg, providertest.EmbeddingsRecording, "/embeddings", map[string]any{
			"model": provider.ProviderModel(cfg.Provider, model), "input": []string{"hello world"},
			"dimensions": 32, "encoding_format": "float",
		})
	}
}

// TestLiveChatSchemaContract asserts a strict json_schema reply parses.
func TestLiveChatSchemaContract(t *testing.T) {
	cfg := liveConfig(t)
	c, err := provider.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	model := liveModel("USER_INTELLIGENCE_LIVE_CHAT_MODEL", "qwen-3-next-80b-instruct")
	schema := json.RawMessage(`{"type":"object","additionalProperties":false,"required":["decision"],` +
		`"properties":{"decision":{"type":"string","enum":["approve","reject"]}}}`)
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	resp, err := c.Chat(ctx, provider.ChatRequest{
		Model: model, System: "Reply with JSON only.", User: "Classify the comment: hello there",
		Schema: &provider.Schema{Name: "verdict", Definition: schema}, MaxTokens: 64,
	})
	if err != nil {
		t.Fatal(err)
	}
	var out struct {
		Decision string `json:"decision"`
	}
	if err := json.Unmarshal([]byte(resp.Text), &out); err != nil {
		t.Fatalf("reply %q: %v", resp.Text, err)
	}
	if out.Decision != "approve" && out.Decision != "reject" {
		t.Fatalf("decision %q outside the schema enum", out.Decision)
	}
	if *update {
		record(t, cfg, providertest.ChatRecording, "/chat/completions", map[string]any{
			"model":       provider.ProviderModel(cfg.Provider, model),
			"messages":    []map[string]string{{"role": "system", "content": "Reply with JSON only."}, {"role": "user", "content": "Classify the comment: hello there"}},
			"temperature": 0, "max_tokens": 64,
			"response_format": map[string]any{"type": "json_schema", "json_schema": map[string]any{"name": "verdict", "strict": true, "schema": json.RawMessage(schema)}},
		})
	}
}

// rawPost sends one request outside the client so the recording is the
// provider's verbatim body, including fields the client ignores.
func rawPost(cfg provider.Config, path string, body map[string]any) ([]byte, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequest(http.MethodPost, strings.TrimRight(cfg.BaseURL, "/")+path, bytes.NewReader(raw))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+cfg.APIKey)
	resp, err := (&http.Client{Timeout: cfg.Timeout}).Do(req)
	if err != nil {
		return nil, err
	}
	defer resp.Body.Close()
	out, err := io.ReadAll(resp.Body)
	if err != nil {
		return nil, err
	}
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("recording %s: http %d: %s", path, resp.StatusCode, out)
	}
	return out, nil
}

// record replays one raw request and stores the verbatim provider body as the
// offline recording the contract server serves.
func record(t *testing.T, cfg provider.Config, name, path string, body map[string]any) {
	t.Helper()
	raw, err := rawPost(cfg, path, body)
	if err != nil {
		t.Fatal(err)
	}
	var pretty any
	if err := json.Unmarshal(raw, &pretty); err != nil {
		t.Fatal(err)
	}
	out, err := json.MarshalIndent(pretty, "", "  ")
	if err != nil {
		t.Fatal(err)
	}
	dst := filepath.Join("providertest", "testdata", name)
	if err := os.WriteFile(dst, append(out, '\n'), 0o644); err != nil {
		t.Fatal(err)
	}
	t.Logf("recorded %s", dst)
}
