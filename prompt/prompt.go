// Package prompt is the versioned prompt registry. Every model output records
// the prompt version that produced it, so a verdict stays explainable after
// the prompt changes. Editing a prompt without bumping its version is a test
// failure, not a silent behaviour change.
package prompt

import (
	"crypto/sha256"
	"embed"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"sort"
	"strings"
	"sync"
)

//go:embed files/*.md
var files embed.FS

//go:embed digests.json
var digestsRaw []byte

// Prompt is one registered prompt. Version is what a verdict records.
type Prompt struct {
	ID      string
	Version string
	Text    string
	Digest  string
}

// Ref is how a prompt version is written down: "moderate.comments@3".
func (p Prompt) Ref() string { return p.ID + "@" + p.Version }

var (
	once     sync.Once
	loaded   map[string]Prompt
	loadErr  error
	recorded map[string]string
)

func load() {
	once.Do(func() {
		loaded = map[string]Prompt{}
		if err := json.Unmarshal(digestsRaw, &recorded); err != nil {
			loadErr = fmt.Errorf("prompt: digests.json: %w", err)
			return
		}
		entries, err := files.ReadDir("files")
		if err != nil {
			loadErr = err
			return
		}
		for _, e := range entries {
			raw, err := files.ReadFile("files/" + e.Name())
			if err != nil {
				loadErr = err
				return
			}
			p, err := parse(e.Name(), string(raw))
			if err != nil {
				loadErr = err
				return
			}
			if _, dup := loaded[p.ID]; dup {
				loadErr = fmt.Errorf("prompt: %q is defined twice", p.ID)
				return
			}
			loaded[p.ID] = p
		}
	})
}

// parse reads the "id:"/"version:" header and the body below it.
func parse(name, raw string) (Prompt, error) {
	rest, ok := strings.CutPrefix(strings.TrimLeft(raw, "\ufeff"), "---\n")
	if !ok {
		return Prompt{}, fmt.Errorf("prompt: %s does not start with a --- header", name)
	}
	head, body, ok := strings.Cut(rest, "\n---\n")
	if !ok {
		return Prompt{}, fmt.Errorf("prompt: %s has no closing --- header", name)
	}
	p := Prompt{Text: strings.TrimSpace(body)}
	for _, line := range strings.Split(head, "\n") {
		key, value, ok := strings.Cut(line, ":")
		if !ok {
			continue
		}
		switch strings.TrimSpace(key) {
		case "id":
			p.ID = strings.TrimSpace(value)
		case "version":
			p.Version = strings.TrimSpace(value)
		}
	}
	if p.ID == "" || p.Version == "" || p.Text == "" {
		return Prompt{}, fmt.Errorf("prompt: %s needs id, version and a body", name)
	}
	sum := sha256.Sum256([]byte(p.Text))
	p.Digest = hex.EncodeToString(sum[:])
	return p, nil
}

// Get returns a registered prompt.
func Get(id string) (Prompt, error) {
	load()
	if loadErr != nil {
		return Prompt{}, loadErr
	}
	p, ok := loaded[id]
	if !ok {
		return Prompt{}, fmt.Errorf("prompt: %q is not registered", id)
	}
	return p, nil
}

// MustGet is Get for package-level constants.
func MustGet(id string) Prompt {
	p, err := Get(id)
	if err != nil {
		panic(err)
	}
	return p
}

// All returns every prompt, ordered by id.
func All() ([]Prompt, error) {
	load()
	if loadErr != nil {
		return nil, loadErr
	}
	out := make([]Prompt, 0, len(loaded))
	for _, p := range loaded {
		out = append(out, p)
	}
	sort.Slice(out, func(a, b int) bool { return out[a].ID < out[b].ID })
	return out, nil
}

// Verify reports prompts whose text no longer matches the digest recorded for
// their version. A prompt edit is only legitimate with a version bump and a
// new digests.json entry.
func Verify() error {
	all, err := All()
	if err != nil {
		return err
	}
	var problems []string
	seen := map[string]bool{}
	for _, p := range all {
		seen[p.Ref()] = true
		want, ok := recorded[p.Ref()]
		if !ok {
			problems = append(problems, fmt.Sprintf("%s is not recorded in digests.json (add %q: %q)", p.Ref(), p.Ref(), p.Digest))
			continue
		}
		if want != p.Digest {
			problems = append(problems, fmt.Sprintf("%s changed without a version bump (recorded %s, got %s)", p.Ref(), want[:12], p.Digest[:12]))
		}
	}
	for ref := range recorded {
		if !seen[ref] {
			problems = append(problems, fmt.Sprintf("digests.json records %s, which no file provides", ref))
		}
	}
	if len(problems) > 0 {
		sort.Strings(problems)
		return fmt.Errorf("prompt: %s", strings.Join(problems, "; "))
	}
	return nil
}
