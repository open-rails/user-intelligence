package provider_test

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/open-rails/user-intelligence/provider"
	"github.com/open-rails/user-intelligence/provider/providertest"
)

func client(t *testing.T, base, key string) *provider.OpenAI {
	t.Helper()
	c, err := provider.New(provider.Config{BaseURL: base, APIKey: key, Provider: "deepinfra", Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	return c
}

// The recorded response is the real DeepInfra body; parsing it here is the
// contract check that the client reads what the vendor actually sends.
func TestEmbedParsesRecordedProviderResponse(t *testing.T) {
	raw, err := providertest.Recording(providertest.EmbeddingsRecording)
	if err != nil {
		t.Fatal(err)
	}
	var recorded struct {
		Model string `json:"model"`
		Data  []struct {
			Embedding []float32 `json:"embedding"`
		} `json:"data"`
		Usage struct {
			TotalTokens int `json:"total_tokens"`
		} `json:"usage"`
	}
	if err := json.Unmarshal(raw, &recorded); err != nil {
		t.Fatal(err)
	}
	srv := providertest.Start(t, providertest.Options{
		APIKey: "k",
		Embed:  func(providertest.EmbedCall) providertest.Reply { return providertest.Reply{Status: 200, Body: raw} },
	})
	got, err := client(t, srv.BaseURL, "k").Embed(context.Background(), provider.EmbedRequest{
		Model: "qwen-3-embedding-4b", Input: []string{"hello world"}, Dimensions: 32,
	})
	if err != nil {
		t.Fatal(err)
	}
	if len(got.Vectors) != 1 || len(got.Vectors[0]) != len(recorded.Data[0].Embedding) {
		t.Fatalf("vectors %d x %d", len(got.Vectors), len(got.Vectors[0]))
	}
	if got.Vectors[0][0] != recorded.Data[0].Embedding[0] {
		t.Fatalf("first component %v != recorded %v", got.Vectors[0][0], recorded.Data[0].Embedding[0])
	}
	if got.Usage.TotalTokens != recorded.Usage.TotalTokens {
		t.Fatalf("usage %d != recorded %d", got.Usage.TotalTokens, recorded.Usage.TotalTokens)
	}
	calls := srv.Embeds()
	if len(calls) != 1 {
		t.Fatalf("calls %d", len(calls))
	}
	// The canonical name is mapped to the vendor id on the wire, never stored.
	if calls[0].Model != "Qwen/Qwen3-Embedding-4B" {
		t.Fatalf("wire model %q", calls[0].Model)
	}
	if calls[0].Dimensions != 32 || calls[0].EncodingFormat != "float" {
		t.Fatalf("wire request %+v", calls[0])
	}
}

func TestChatSendsStrictSchemaAndReadsJSON(t *testing.T) {
	type verdict struct {
		Decision   string  `json:"decision"`
		Reason     string  `json:"reason"`
		Confidence float64 `json:"confidence"`
	}
	srv := providertest.Start(t, providertest.Options{
		APIKey: "k",
		Chat: func(c providertest.ChatCall) providertest.Reply {
			if c.SchemaName() != "verdict" || !c.ResponseFormat.JSONSchema.Strict {
				t.Errorf("schema not strict: %+v", c.ResponseFormat)
			}
			if c.Messages[0].Role != "system" || c.User() != "comment: hi" {
				t.Errorf("messages %+v", c.Messages)
			}
			return providertest.JSONCompletion("Qwen/Qwen3-Next-80B-A3B-Instruct",
				verdict{Decision: "approve", Reason: "", Confidence: 0.9})
		},
	})
	schema := json.RawMessage(`{"type":"object","additionalProperties":false,"required":["decision","reason","confidence"],` +
		`"properties":{"decision":{"type":"string"},"reason":{"type":"string"},"confidence":{"type":"number"}}}`)
	resp, err := client(t, srv.BaseURL, "k").Chat(context.Background(), provider.ChatRequest{
		Model:  "qwen-3-next-80b-instruct",
		System: "policy",
		User:   "comment: hi",
		Schema: &provider.Schema{Name: "verdict", Definition: schema},
	})
	if err != nil {
		t.Fatal(err)
	}
	var out verdict
	if err := json.Unmarshal([]byte(resp.Text), &out); err != nil {
		t.Fatal(err)
	}
	if out.Decision != "approve" || out.Confidence != 0.9 {
		t.Fatalf("verdict %+v", out)
	}
}

// A strict schema without additionalProperties:false is refused by the vendor;
// the contract server refuses it too, so the module tests cannot pass a schema
// the real endpoint would reject.
func TestChatSchemaMustForbidAdditionalProperties(t *testing.T) {
	srv := providertest.Start(t, providertest.Options{
		APIKey: "k",
		Chat:   func(providertest.ChatCall) providertest.Reply { return providertest.Completion("m", "{}") },
	})
	_, err := client(t, srv.BaseURL, "k").Chat(context.Background(), provider.ChatRequest{
		Model: "m", User: "x",
		Schema: &provider.Schema{Name: "v", Definition: json.RawMessage(`{"type":"object"}`)},
	})
	var perr *provider.Error
	if !errors.As(err, &perr) || perr.Status != http.StatusBadRequest {
		t.Fatalf("err %v", err)
	}
}

func TestRetriesRateLimitThenSucceeds(t *testing.T) {
	var n int
	srv := providertest.Start(t, providertest.Options{
		APIKey: "k",
		Embed: func(providertest.EmbedCall) providertest.Reply {
			n++
			if n == 1 {
				return providertest.RateLimited("0")
			}
			return providertest.Embedding("m", [][]float32{{1, 0}})
		},
	})
	c, err := provider.New(provider.Config{BaseURL: srv.BaseURL, APIKey: "k", MaxAttempts: 3, Timeout: 5 * time.Second})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Embed(context.Background(), provider.EmbedRequest{Model: "m", Input: []string{"a"}}); err != nil {
		t.Fatal(err)
	}
	if n != 2 {
		t.Fatalf("attempts %d", n)
	}
	if got := c.Stats(); got.Retries != 1 || got.EmbedCalls != 1 {
		t.Fatalf("stats %+v", got)
	}
}

func TestBadKeyIsNotRetried(t *testing.T) {
	var n int
	srv := providertest.Start(t, providertest.Options{
		APIKey: "right",
		Embed: func(providertest.EmbedCall) providertest.Reply {
			n++
			return providertest.Embedding("m", [][]float32{{1}})
		},
	})
	c := client(t, srv.BaseURL, "wrong")
	_, err := c.Embed(context.Background(), provider.EmbedRequest{Model: "m", Input: []string{"a"}})
	var perr *provider.Error
	if !errors.As(err, &perr) || perr.Status != http.StatusUnauthorized || perr.Retryable {
		t.Fatalf("err %v", err)
	}
	if n != 0 {
		t.Fatalf("handler ran %d times", n)
	}
	if !strings.Contains(perr.Message, "API key") {
		t.Fatalf("message %q", perr.Message)
	}
}

func TestEmbedCountMismatchIsAnError(t *testing.T) {
	srv := providertest.Start(t, providertest.Options{
		APIKey: "k",
		Embed: func(providertest.EmbedCall) providertest.Reply {
			return providertest.Embedding("m", [][]float32{{1, 0}}) // one vector for two inputs
		},
	})
	_, err := client(t, srv.BaseURL, "k").Embed(context.Background(), provider.EmbedRequest{Model: "m", Input: []string{"a", "b"}})
	if err == nil || !strings.Contains(err.Error(), "asked for 2") {
		t.Fatalf("err %v", err)
	}
}

func TestProviderModelMapping(t *testing.T) {
	for _, tc := range []struct{ vendor, canonical, want string }{
		{"deepinfra", "qwen-3-embedding-4b", "Qwen/Qwen3-Embedding-4B"},
		{"dashscope", "qwen-3-embedding-4b", "text-embedding-v4"},
		{"openai", "text-embedding-3-small", "text-embedding-3-small"},
		{"deepinfra", "Qwen/Qwen3-Embedding-4B", "Qwen/Qwen3-Embedding-4B"},
	} {
		if got := provider.ProviderModel(tc.vendor, tc.canonical); got != tc.want {
			t.Errorf("%s/%s = %q, want %q", tc.vendor, tc.canonical, got, tc.want)
		}
	}
}
