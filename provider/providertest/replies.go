package providertest

import (
	"embed"
	"encoding/json"
	"fmt"
	"hash/fnv"
	"math"
	"strings"
	"sync"
)

//go:embed testdata/*.json
var recordings embed.FS

// Recording names. TestLiveProviderContract rewrites these files from the real
// endpoint with -update, so the offline shapes stay the vendor's shapes.
const (
	EmbeddingsRecording = "embeddings.response.json"
	ChatRecording       = "chat_completions.response.json"
)

var (
	recOnce sync.Once
	recData map[string]map[string]any
	recRaw  map[string][]byte
	recErr  error
)

func load() {
	recOnce.Do(func() {
		recData = map[string]map[string]any{}
		recRaw = map[string][]byte{}
		entries, err := recordings.ReadDir("testdata")
		if err != nil {
			recErr = err
			return
		}
		for _, e := range entries {
			raw, err := recordings.ReadFile("testdata/" + e.Name())
			if err != nil {
				recErr = err
				return
			}
			var doc map[string]any
			if err := json.Unmarshal(raw, &doc); err != nil {
				recErr = fmt.Errorf("providertest: %s: %w", e.Name(), err)
				return
			}
			recRaw[e.Name()] = raw
			recData[e.Name()] = doc
		}
	})
}

// Recording returns the raw recorded provider response.
func Recording(name string) ([]byte, error) {
	load()
	if recErr != nil {
		return nil, recErr
	}
	raw, ok := recRaw[name]
	if !ok {
		return nil, fmt.Errorf("providertest: no recording %q", name)
	}
	return raw, nil
}

func template(name string) map[string]any {
	load()
	if recErr != nil {
		panic(recErr)
	}
	doc, ok := recData[name]
	if !ok {
		panic(fmt.Sprintf("providertest: no recording %q", name))
	}
	out := map[string]any{}
	for k, v := range doc {
		out[k] = v
	}
	return out
}

// Embedding builds an embeddings reply in the recorded vendor shape.
func Embedding(model string, vectors [][]float32) Reply {
	doc := template(EmbeddingsRecording)
	data := make([]any, len(vectors))
	for i, v := range vectors {
		row := map[string]any{"object": "embedding", "index": i, "embedding": floats(v)}
		data[i] = row
	}
	doc["model"] = model
	doc["data"] = data
	doc["usage"] = map[string]any{"prompt_tokens": len(vectors) * 8, "total_tokens": len(vectors) * 8}
	return jsonReply(doc)
}

// Completion builds a chat reply in the recorded vendor shape, carrying content
// as the assistant message.
func Completion(model, content string) Reply {
	doc := template(ChatRecording)
	doc["model"] = model
	doc["choices"] = []any{map[string]any{
		"index":         0,
		"finish_reason": "stop",
		"message":       map[string]any{"role": "assistant", "content": content},
	}}
	doc["usage"] = map[string]any{
		"prompt_tokens":     len(content) / 4,
		"completion_tokens": len(content) / 4,
		"total_tokens":      len(content) / 2,
	}
	return jsonReply(doc)
}

// JSONCompletion marshals v and returns it as the assistant message, which is
// what a strict json_schema call produces.
func JSONCompletion(model string, v any) Reply {
	raw, err := json.Marshal(v)
	if err != nil {
		panic(err)
	}
	return Completion(model, string(raw))
}

// RateLimited is the vendor's 429 with a Retry-After header.
func RateLimited(retryAfter string) Reply {
	body, _ := json.Marshal(map[string]any{
		"error": map[string]any{"message": "Rate limit reached", "type": "rate_limit_error", "code": "rate_limit_exceeded"},
	})
	return Reply{Status: 429, Body: body, RetryAfter: retryAfter}
}

func jsonReply(doc map[string]any) Reply {
	raw, err := json.Marshal(doc)
	if err != nil {
		panic(err)
	}
	return Reply{Status: 200, Body: raw}
}

func floats(v []float32) []any {
	out := make([]any, len(v))
	for i, f := range v {
		out[i] = float64(f)
	}
	return out
}

// Vector is a deterministic unit vector for text: tests that need "similar
// text scores higher" build inputs out of shared tokens, and every token
// contributes the same fixed direction.
func Vector(dims int, text string) []float32 {
	v := make([]float32, dims)
	for _, tok := range strings.Fields(strings.ToLower(text)) {
		h := fnv.New32a()
		_, _ = h.Write([]byte(tok))
		seed := h.Sum32()
		for i := range v {
			// One stable pseudo-random direction per token, summed.
			x := float64((seed>>uint(i%16))&0xff) / 255.0
			v[i] += float32(math.Sin(float64(i+1)*0.37+x*6.28) * 0.5)
		}
	}
	if len(strings.Fields(text)) == 0 {
		v[0] = 1
	}
	var norm float64
	for _, f := range v {
		norm += float64(f) * float64(f)
	}
	norm = math.Sqrt(norm)
	if norm == 0 {
		v[0], norm = 1, 1
	}
	for i := range v {
		v[i] = float32(float64(v[i]) / norm)
	}
	return v
}
