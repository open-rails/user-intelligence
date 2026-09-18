// Package provider is the only place in this library that talks to an AI
// provider. Everything above it sees the two neutral calls below, so a module
// never learns which vendor answered or how the wire is shaped.
package provider

import (
	"context"
	"encoding/json"
	"fmt"
	"time"
)

// Usage is the provider-reported token usage of one call.
type Usage struct {
	PromptTokens     int
	CompletionTokens int
	TotalTokens      int
}

// EmbedRequest embeds a batch of texts with one model. Dimensions 0 keeps the
// model's native width.
type EmbedRequest struct {
	Model      string
	Input      []string
	Dimensions int
}

// EmbedResponse carries one vector per input, in input order. Vectors are
// returned exactly as the provider produced them; normalization belongs to the
// consumer that stores them.
type EmbedResponse struct {
	Model   string
	Vectors [][]float32
	Usage   Usage
}

// Schema is a strict JSON schema the model's reply must satisfy.
type Schema struct {
	Name       string
	Definition json.RawMessage
}

// ChatRequest is one bounded classification call: a system policy, one user
// message and (almost always) a schema. Free-form chat has no caller here.
type ChatRequest struct {
	Model       string
	System      string
	User        string
	Schema      *Schema
	Temperature float64
	MaxTokens   int
}

// ChatResponse is the assistant message; Text is raw JSON when Schema was set.
type ChatResponse struct {
	Model string
	Text  string
	Usage Usage
}

// Embedder produces vectors.
type Embedder interface {
	Embed(ctx context.Context, req EmbedRequest) (EmbedResponse, error)
}

// Chatter produces one schema-constrained completion.
type Chatter interface {
	Chat(ctx context.Context, req ChatRequest) (ChatResponse, error)
}

// Client is both halves; a host may register only the one it needs.
type Client interface {
	Embedder
	Chatter
}

// Error is a provider failure with its transport status. Retryable failures
// were already retried up to the configured attempt budget.
type Error struct {
	Status    int
	Code      string
	Message   string
	Retryable bool
	Attempts  int

	cause   error
	retryIn time.Duration // server's Retry-After, honored by the backoff
}

func (e *Error) Error() string {
	if e.Status == 0 {
		return fmt.Sprintf("provider: %s (attempts %d)", e.Message, e.Attempts)
	}
	if e.Code == "" {
		return fmt.Sprintf("provider: http %d: %s (attempts %d)", e.Status, e.Message, e.Attempts)
	}
	return fmt.Sprintf("provider: http %d %s: %s (attempts %d)", e.Status, e.Code, e.Message, e.Attempts)
}

// Unwrap exposes the transport error behind a network failure.
func (e *Error) Unwrap() error { return e.cause }
