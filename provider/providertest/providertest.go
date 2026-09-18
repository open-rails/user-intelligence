// Package providertest serves the OpenAI-compatible wire contract offline. It
// validates every request the way the vendors do — unknown fields, missing
// model, malformed response_format are refused with the vendor error envelope —
// and answers with the recorded response shapes in provider/testdata. The live
// provider test asserts the same contract against the real endpoint and
// refreshes those recordings, so this server cannot silently drift away from it.
package providertest

import (
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// Message is one chat message as it arrived on the wire.
type Message struct {
	Role    string `json:"role"`
	Content string `json:"content"`
}

// EmbedCall is a decoded POST /embeddings body.
type EmbedCall struct {
	Model          string   `json:"model"`
	Input          []string `json:"input"`
	Dimensions     int      `json:"dimensions,omitempty"`
	EncodingFormat string   `json:"encoding_format"`
}

// ChatCall is a decoded POST /chat/completions body.
type ChatCall struct {
	Model          string    `json:"model"`
	Messages       []Message `json:"messages"`
	Temperature    float64   `json:"temperature"`
	MaxTokens      int       `json:"max_tokens,omitempty"`
	ResponseFormat *struct {
		Type       string `json:"type"`
		JSONSchema struct {
			Name   string          `json:"name"`
			Strict bool            `json:"strict"`
			Schema json.RawMessage `json:"schema"`
		} `json:"json_schema"`
	} `json:"response_format,omitempty"`
}

// SchemaName is the strict schema the caller asked the model to satisfy.
func (c ChatCall) SchemaName() string {
	if c.ResponseFormat == nil {
		return ""
	}
	return c.ResponseFormat.JSONSchema.Name
}

// User is the last user message.
func (c ChatCall) User() string {
	for i := len(c.Messages) - 1; i >= 0; i-- {
		if c.Messages[i].Role == "user" {
			return c.Messages[i].Content
		}
	}
	return ""
}

// Reply is what the server answers with. Body is the raw provider payload.
type Reply struct {
	Status     int
	Body       json.RawMessage
	RetryAfter string
}

// Options wires the two endpoints. A nil handler answers 404 like a vendor
// that does not serve it.
type Options struct {
	APIKey string
	Embed  func(EmbedCall) Reply
	Chat   func(ChatCall) Reply
}

// Server is a running contract endpoint; BaseURL goes straight into
// provider.Config.
type Server struct {
	BaseURL string

	mu     sync.Mutex
	embeds []EmbedCall
	chats  []ChatCall
}

// Start runs the contract server for the test's lifetime.
func Start(t testing.TB, opts Options) *Server {
	t.Helper()
	s := &Server{}
	mux := http.NewServeMux()
	mux.HandleFunc("POST /embeddings", func(w http.ResponseWriter, r *http.Request) {
		var call EmbedCall
		if !decode(w, r, opts.APIKey, &call) {
			return
		}
		if err := call.validate(); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
			return
		}
		s.mu.Lock()
		s.embeds = append(s.embeds, call)
		s.mu.Unlock()
		if opts.Embed == nil {
			writeError(w, http.StatusNotFound, "not_found_error", "this model does not support embeddings")
			return
		}
		write(w, opts.Embed(call))
	})
	mux.HandleFunc("POST /chat/completions", func(w http.ResponseWriter, r *http.Request) {
		var call ChatCall
		if !decode(w, r, opts.APIKey, &call) {
			return
		}
		if err := call.validate(); err != nil {
			writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
			return
		}
		s.mu.Lock()
		s.chats = append(s.chats, call)
		s.mu.Unlock()
		if opts.Chat == nil {
			writeError(w, http.StatusNotFound, "not_found_error", "this model does not support chat completions")
			return
		}
		write(w, opts.Chat(call))
	})
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	s.BaseURL = srv.URL
	return s
}

// Embeds returns every embeddings request received, in order.
func (s *Server) Embeds() []EmbedCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]EmbedCall(nil), s.embeds...)
}

// Chats returns every chat request received, in order.
func (s *Server) Chats() []ChatCall {
	s.mu.Lock()
	defer s.mu.Unlock()
	return append([]ChatCall(nil), s.chats...)
}

func (c EmbedCall) validate() error {
	if strings.TrimSpace(c.Model) == "" {
		return fmt.Errorf("you must provide a model parameter")
	}
	if len(c.Input) == 0 {
		return fmt.Errorf("'input' is a required property")
	}
	for i, in := range c.Input {
		if strings.TrimSpace(in) == "" {
			return fmt.Errorf("'$.input[%d]' is empty", i)
		}
	}
	switch c.EncodingFormat {
	case "", "float", "base64":
	default:
		return fmt.Errorf("'%s' is not one of ['float', 'base64'] - 'encoding_format'", c.EncodingFormat)
	}
	if c.Dimensions < 0 {
		return fmt.Errorf("'dimensions' must be a positive integer")
	}
	return nil
}

func (c ChatCall) validate() error {
	if strings.TrimSpace(c.Model) == "" {
		return fmt.Errorf("you must provide a model parameter")
	}
	if len(c.Messages) == 0 {
		return fmt.Errorf("'messages' is a required property")
	}
	for i, m := range c.Messages {
		switch m.Role {
		case "system", "user", "assistant", "tool", "developer":
		default:
			return fmt.Errorf("'%s' is not one of ['system', 'user', 'assistant'] - 'messages.%d.role'", m.Role, i)
		}
		if strings.TrimSpace(m.Content) == "" {
			return fmt.Errorf("'messages.%d.content' is empty", i)
		}
	}
	if f := c.ResponseFormat; f != nil {
		if f.Type != "json_schema" && f.Type != "json_object" && f.Type != "text" {
			return fmt.Errorf("'%s' is not one of ['text', 'json_object', 'json_schema'] - 'response_format.type'", f.Type)
		}
		if f.Type == "json_schema" {
			if strings.TrimSpace(f.JSONSchema.Name) == "" {
				return fmt.Errorf("'response_format.json_schema.name' is a required property")
			}
			var schema map[string]any
			if err := json.Unmarshal(f.JSONSchema.Schema, &schema); err != nil {
				return fmt.Errorf("'response_format.json_schema.schema' must be an object")
			}
			if f.JSONSchema.Strict && schema["additionalProperties"] != false {
				return fmt.Errorf("'additionalProperties' must be false for a strict schema")
			}
		}
	}
	return nil
}

// decode enforces the transport-level contract every vendor applies before
// looking at the body: bearer auth, JSON content type, no unknown fields.
func decode(w http.ResponseWriter, r *http.Request, key string, out any) bool {
	if got := r.Header.Get("Authorization"); got != "Bearer "+key {
		writeError(w, http.StatusUnauthorized, "invalid_request_error", "Incorrect API key provided")
		return false
	}
	if ct := r.Header.Get("Content-Type"); !strings.HasPrefix(ct, "application/json") {
		writeError(w, http.StatusUnsupportedMediaType, "invalid_request_error", "Content-Type must be application/json")
		return false
	}
	dec := json.NewDecoder(r.Body)
	dec.DisallowUnknownFields()
	if err := dec.Decode(out); err != nil {
		writeError(w, http.StatusBadRequest, "invalid_request_error", err.Error())
		return false
	}
	return true
}

func write(w http.ResponseWriter, reply Reply) {
	if reply.RetryAfter != "" {
		w.Header().Set("Retry-After", reply.RetryAfter)
	}
	w.Header().Set("Content-Type", "application/json")
	status := reply.Status
	if status == 0 {
		status = http.StatusOK
	}
	w.WriteHeader(status)
	_, _ = w.Write(reply.Body)
}

func writeError(w http.ResponseWriter, status int, kind, msg string) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(map[string]any{
		"error": map[string]any{"message": msg, "type": kind, "param": nil, "code": nil},
	})
}
