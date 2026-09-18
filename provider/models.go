package provider

import "strings"

// canonical model name -> the id each vendor publishes it under. A host
// configures the canonical name once; the registry keeps vendor ids out of
// config, prompts and the database.
var registry = map[string]map[string]string{
	"qwen-3-embedding-4b": {
		"deepinfra": "Qwen/Qwen3-Embedding-4B",
		"dashscope": "text-embedding-v4",
	},
	"qwen-3-embedding-8b": {
		"deepinfra": "Qwen/Qwen3-Embedding-8B",
		"dashscope": "text-embedding-v4",
	},
	"qwen-3-next-80b-instruct": {
		"deepinfra": "Qwen/Qwen3-Next-80B-A3B-Instruct",
		"dashscope": "qwen3-next-80b-a3b-instruct",
	},
}

// ProviderModel maps a canonical model name to the vendor's id. An unknown
// name passes through, so a host can name a vendor model directly.
func ProviderModel(provider, canonical string) string {
	byVendor, ok := registry[strings.ToLower(strings.TrimSpace(canonical))]
	if !ok {
		return canonical
	}
	if id, ok := byVendor[strings.ToLower(strings.TrimSpace(provider))]; ok {
		return id
	}
	return canonical
}

// KnownModels lists the canonical names the registry maps, for diagnostics.
func KnownModels() []string {
	out := make([]string, 0, len(registry))
	for name := range registry {
		out = append(out, name)
	}
	return out
}
