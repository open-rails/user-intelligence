package prompt_test

import (
	"testing"

	"github.com/open-rails/user-intelligence/prompt"
)

// The privacy gate: a prompt cannot change without bumping its version, or
// verdicts already recorded under the old version stop meaning what they said.
func TestPromptsMatchRecordedDigests(t *testing.T) {
	if err := prompt.Verify(); err != nil {
		t.Fatalf("%v\n\nBump the prompt's version and record the new digest in prompt/digests.json.", err)
	}
}

func TestEveryPromptIsAddressable(t *testing.T) {
	all, err := prompt.All()
	if err != nil {
		t.Fatal(err)
	}
	if len(all) < 4 {
		t.Fatalf("prompts: %d", len(all))
	}
	for _, p := range all {
		got, err := prompt.Get(p.ID)
		if err != nil {
			t.Fatal(err)
		}
		if got.Ref() != p.Ref() || got.Text == "" {
			t.Fatalf("%s: %+v", p.ID, got)
		}
	}
	if _, err := prompt.Get("nope"); err == nil {
		t.Fatal("unknown prompt did not error")
	}
}
