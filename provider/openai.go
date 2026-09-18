package provider

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"math/rand/v2"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"time"
)

// Config configures the OpenAI-compatible client. BaseURL is the vendor's
// OpenAI-shaped root ("https://api.deepinfra.com/v1/openai",
// "https://dashscope-intl.aliyuncs.com/compatible-mode/v1"); the client appends
// /embeddings and /chat/completions.
type Config struct {
	BaseURL     string
	APIKey      string
	Provider    string // advisory: deepinfra | dashscope | openai
	Timeout     time.Duration
	MaxAttempts int // total attempts per call; 0 = 3
	MaxBodyRead int64
	HTTPClient  *http.Client

	sleep func(context.Context, time.Duration) error // tests
}

// OpenAI is the OpenAI-compatible client. It is safe for concurrent use.
type OpenAI struct {
	cfg   Config
	http  *http.Client
	mu    sync.Mutex
	stats Stats
}

// Stats are process-lifetime counters; hosts export them as metrics.
type Stats struct {
	EmbedCalls  int64
	ChatCalls   int64
	Retries     int64
	Failures    int64
	Tokens      int64
	LatencyMS   int64 // cumulative
	InputTexts  int64
	LastLatency time.Duration
}

const defaultMaxBody = 32 << 20

// New builds a client. An empty APIKey is allowed only for a local endpoint
// that needs none; the request still carries the header when one is set.
func New(cfg Config) (*OpenAI, error) {
	if strings.TrimSpace(cfg.BaseURL) == "" {
		return nil, fmt.Errorf("provider: base URL is required")
	}
	cfg.BaseURL = strings.TrimRight(strings.TrimSpace(cfg.BaseURL), "/")
	if cfg.Timeout <= 0 {
		cfg.Timeout = 60 * time.Second
	}
	if cfg.MaxAttempts <= 0 {
		cfg.MaxAttempts = 3
	}
	if cfg.MaxBodyRead <= 0 {
		cfg.MaxBodyRead = defaultMaxBody
	}
	if cfg.sleep == nil {
		cfg.sleep = sleepCtx
	}
	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: cfg.Timeout}
	}
	return &OpenAI{cfg: cfg, http: hc}, nil
}

// Stats returns a snapshot of the counters.
func (c *OpenAI) Stats() Stats {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.stats
}

// --- embeddings ---

type embedWire struct {
	Model          string   `json:"model"`
	Input          []string `json:"input"`
	Dimensions     int      `json:"dimensions,omitempty"`
	EncodingFormat string   `json:"encoding_format"`
}

type embedReply struct {
	Model string `json:"model"`
	Data  []struct {
		Index     int       `json:"index"`
		Embedding []float32 `json:"embedding"`
	} `json:"data"`
	Usage struct {
		PromptTokens int `json:"prompt_tokens"`
		TotalTokens  int `json:"total_tokens"`
	} `json:"usage"`
}

// Embed calls POST /embeddings.
func (c *OpenAI) Embed(ctx context.Context, req EmbedRequest) (EmbedResponse, error) {
	if strings.TrimSpace(req.Model) == "" {
		return EmbedResponse{}, fmt.Errorf("provider: model is required")
	}
	if len(req.Input) == 0 {
		return EmbedResponse{}, fmt.Errorf("provider: at least one input is required")
	}
	for i, in := range req.Input {
		if strings.TrimSpace(in) == "" {
			return EmbedResponse{}, fmt.Errorf("provider: input %d is empty", i)
		}
	}
	body := embedWire{
		Model:          ProviderModel(c.cfg.Provider, req.Model),
		Input:          req.Input,
		Dimensions:     req.Dimensions,
		EncodingFormat: "float",
	}
	var reply embedReply
	took, err := c.call(ctx, "/embeddings", body, &reply)
	c.record(func(s *Stats) {
		s.EmbedCalls++
		s.InputTexts += int64(len(req.Input))
		s.LatencyMS += took.Milliseconds()
		s.LastLatency = took
		if err != nil {
			s.Failures++
			return
		}
		s.Tokens += int64(reply.Usage.TotalTokens)
	})
	if err != nil {
		return EmbedResponse{}, err
	}
	if len(reply.Data) != len(req.Input) {
		return EmbedResponse{}, fmt.Errorf("provider: asked for %d embeddings, got %d", len(req.Input), len(reply.Data))
	}
	vectors := make([][]float32, len(reply.Data))
	for _, d := range reply.Data {
		if d.Index < 0 || d.Index >= len(vectors) {
			return EmbedResponse{}, fmt.Errorf("provider: embedding index %d out of range", d.Index)
		}
		if len(d.Embedding) == 0 {
			return EmbedResponse{}, fmt.Errorf("provider: embedding %d is empty", d.Index)
		}
		vectors[d.Index] = d.Embedding
	}
	for i, v := range vectors {
		if v == nil {
			return EmbedResponse{}, fmt.Errorf("provider: no embedding for input %d", i)
		}
		if len(v) != len(vectors[0]) {
			return EmbedResponse{}, fmt.Errorf("provider: embedding %d has %d dimensions, want %d", i, len(v), len(vectors[0]))
		}
	}
	model := reply.Model
	if model == "" {
		model = req.Model
	}
	return EmbedResponse{
		Model:   model,
		Vectors: vectors,
		Usage:   Usage{PromptTokens: reply.Usage.PromptTokens, TotalTokens: reply.Usage.TotalTokens},
	}, nil
}

// --- chat completions ---

type chatMessage struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

type jsonSchemaFormat struct {
	Type       string `json:"type"`
	JSONSchema struct {
		Name   string          `json:"name"`
		Strict bool            `json:"strict"`
		Schema json.RawMessage `json:"schema"`
	} `json:"json_schema"`
}

type chatWire struct {
	Model          string            `json:"model"`
	Messages       []chatMessage     `json:"messages"`
	Temperature    float64           `json:"temperature"`
	MaxTokens      int               `json:"max_tokens,omitempty"`
	ResponseFormat *jsonSchemaFormat `json:"response_format,omitempty"`
}

type chatReply struct {
	Model   string `json:"model"`
	Choices []struct {
		Index   int `json:"index"`
		Message struct {
			Role    string `json:"role"`
			Content string `json:"content"`
			Refusal string `json:"refusal"`
		} `json:"message"`
		FinishReason string `json:"finish_reason"`
	} `json:"choices"`
	Usage struct {
		PromptTokens     int `json:"prompt_tokens"`
		CompletionTokens int `json:"completion_tokens"`
		TotalTokens      int `json:"total_tokens"`
	} `json:"usage"`
}

// Chat calls POST /chat/completions.
func (c *OpenAI) Chat(ctx context.Context, req ChatRequest) (ChatResponse, error) {
	if strings.TrimSpace(req.Model) == "" {
		return ChatResponse{}, fmt.Errorf("provider: model is required")
	}
	if strings.TrimSpace(req.User) == "" {
		return ChatResponse{}, fmt.Errorf("provider: user message is required")
	}
	body := chatWire{
		Model:       ProviderModel(c.cfg.Provider, req.Model),
		Temperature: req.Temperature,
		MaxTokens:   req.MaxTokens,
	}
	if s := strings.TrimSpace(req.System); s != "" {
		body.Messages = append(body.Messages, chatMessage{Role: "system", Content: s})
	}
	body.Messages = append(body.Messages, chatMessage{Role: "user", Content: req.User})
	if req.Schema != nil {
		if strings.TrimSpace(req.Schema.Name) == "" || len(req.Schema.Definition) == 0 {
			return ChatResponse{}, fmt.Errorf("provider: schema needs a name and a definition")
		}
		f := &jsonSchemaFormat{Type: "json_schema"}
		f.JSONSchema.Name = req.Schema.Name
		f.JSONSchema.Strict = true
		f.JSONSchema.Schema = req.Schema.Definition
		body.ResponseFormat = f
	}
	var reply chatReply
	took, err := c.call(ctx, "/chat/completions", body, &reply)
	c.record(func(s *Stats) {
		s.ChatCalls++
		s.LatencyMS += took.Milliseconds()
		s.LastLatency = took
		if err != nil {
			s.Failures++
			return
		}
		s.Tokens += int64(reply.Usage.TotalTokens)
	})
	if err != nil {
		return ChatResponse{}, err
	}
	if len(reply.Choices) == 0 {
		return ChatResponse{}, fmt.Errorf("provider: no choices in reply")
	}
	ch := reply.Choices[0]
	if ch.Message.Refusal != "" {
		return ChatResponse{}, fmt.Errorf("provider: model refused: %s", ch.Message.Refusal)
	}
	if ch.FinishReason == "length" {
		return ChatResponse{}, fmt.Errorf("provider: reply truncated at the token limit")
	}
	if strings.TrimSpace(ch.Message.Content) == "" {
		return ChatResponse{}, fmt.Errorf("provider: empty reply content")
	}
	model := reply.Model
	if model == "" {
		model = req.Model
	}
	return ChatResponse{
		Model: model,
		Text:  ch.Message.Content,
		Usage: Usage{PromptTokens: reply.Usage.PromptTokens, CompletionTokens: reply.Usage.CompletionTokens, TotalTokens: reply.Usage.TotalTokens},
	}, nil
}

// --- transport ---

type errorEnvelope struct {
	Error struct {
		Message string `json:"message"`
		Type    string `json:"type"`
		Code    any    `json:"code"`
	} `json:"error"`
	Detail string `json:"detail"`
}

// call posts body to path and decodes out, retrying retryable statuses within
// the attempt budget. It returns the wall time spent across all attempts.
func (c *OpenAI) call(ctx context.Context, path string, body, out any) (time.Duration, error) {
	raw, err := json.Marshal(body)
	if err != nil {
		return 0, fmt.Errorf("provider: encode request: %w", err)
	}
	start := time.Now()
	var last *Error
	for attempt := 1; attempt <= c.cfg.MaxAttempts; attempt++ {
		if attempt > 1 {
			c.record(func(s *Stats) { s.Retries++ })
			if err := c.cfg.sleep(ctx, backoff(attempt, last)); err != nil {
				return time.Since(start), &Error{Message: err.Error(), Attempts: attempt - 1, cause: err}
			}
		}
		perr := c.attempt(ctx, path, raw, out)
		if perr == nil {
			return time.Since(start), nil
		}
		perr.Attempts = attempt
		last = perr
		if !perr.Retryable || ctx.Err() != nil {
			return time.Since(start), perr
		}
	}
	return time.Since(start), last
}

func (c *OpenAI) attempt(ctx context.Context, path string, raw []byte, out any) *Error {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.cfg.BaseURL+path, bytes.NewReader(raw))
	if err != nil {
		return &Error{Message: err.Error(), cause: err}
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Accept", "application/json")
	if c.cfg.APIKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.cfg.APIKey)
	}
	resp, err := c.http.Do(req)
	if err != nil {
		return &Error{Message: err.Error(), Retryable: ctx.Err() == nil, cause: err}
	}
	defer resp.Body.Close()
	payload, err := io.ReadAll(io.LimitReader(resp.Body, c.cfg.MaxBodyRead))
	if err != nil {
		return &Error{Status: resp.StatusCode, Message: err.Error(), Retryable: true, cause: err}
	}
	if resp.StatusCode != http.StatusOK {
		var env errorEnvelope
		_ = json.Unmarshal(payload, &env)
		msg := env.Error.Message
		if msg == "" {
			msg = env.Detail
		}
		if msg == "" {
			msg = strings.TrimSpace(string(payload))
		}
		if len(msg) > 500 {
			msg = msg[:500]
		}
		code := ""
		if env.Error.Code != nil {
			code = fmt.Sprint(env.Error.Code)
		}
		return &Error{
			Status:    resp.StatusCode,
			Code:      code,
			Message:   msg,
			Retryable: retryableStatus(resp.StatusCode),
			retryIn:   retryAfter(resp.Header),
		}
	}
	if err := json.Unmarshal(payload, out); err != nil {
		return &Error{Status: resp.StatusCode, Message: "decode reply: " + err.Error(), cause: err}
	}
	return nil
}

func retryableStatus(code int) bool {
	return code == http.StatusTooManyRequests || code == http.StatusRequestTimeout || code >= 500
}

func retryAfter(h http.Header) time.Duration {
	v := strings.TrimSpace(h.Get("Retry-After"))
	if v == "" {
		return 0
	}
	if secs, err := strconv.Atoi(v); err == nil && secs >= 0 {
		return time.Duration(secs) * time.Second
	}
	if t, err := http.ParseTime(v); err == nil {
		if d := time.Until(t); d > 0 {
			return d
		}
	}
	return 0
}

// backoff is exponential with jitter, floored by the server's Retry-After.
func backoff(attempt int, last *Error) time.Duration {
	base := time.Duration(200*(1<<(attempt-1))) * time.Millisecond
	if base > 5*time.Second {
		base = 5 * time.Second
	}
	d := base + time.Duration(rand.Int64N(int64(base/2+1)))
	if last != nil && last.retryIn > d {
		d = min(last.retryIn, 30*time.Second)
	}
	return d
}

func sleepCtx(ctx context.Context, d time.Duration) error {
	if d <= 0 {
		return ctx.Err()
	}
	t := time.NewTimer(d)
	defer t.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-t.C:
		return nil
	}
}

func (c *OpenAI) record(f func(*Stats)) {
	c.mu.Lock()
	defer c.mu.Unlock()
	f(&c.stats)
}
