package privacy_test

import (
	"context"
	"errors"
	"testing"

	"github.com/open-rails/user-intelligence/privacy"
)

type module struct {
	deleted int64
	err     error
	seen    []string
}

func (m *module) EraseSubjects(_ context.Context, _ string, subjects []string) (int64, error) {
	m.seen = append(m.seen, subjects...)
	return m.deleted, m.err
}

func TestErasureReachesEveryModule(t *testing.T) {
	a, b := &module{deleted: 2}, &module{deleted: 1}
	e, err := privacy.New("doujins", map[string]privacy.Module{"moderate": a, "classify": b})
	if err != nil {
		t.Fatal(err)
	}
	report, err := e.Erase(context.Background(), "doujins", []string{"u1", " ", ""})
	if err != nil {
		t.Fatal(err)
	}
	if report.Total() != 3 || report.Deleted["moderate"] != 2 || report.Deleted["classify"] != 1 {
		t.Fatalf("report %+v", report)
	}
	// Blank subjects never reach a module.
	if len(a.seen) != 1 || a.seen[0] != "u1" {
		t.Fatalf("subjects %+v", a.seen)
	}
}

// A partial erasure is an error the caller retries; it never reports success.
func TestPartialErasureIsAnError(t *testing.T) {
	boom := errors.New("database down")
	e, err := privacy.New("doujins", map[string]privacy.Module{
		"classify": &module{deleted: 1},
		"moderate": &module{err: boom},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.EraseSubjects(context.Background(), "doujins", []string{"u1"}); !errors.Is(err, boom) {
		t.Fatalf("err %v", err)
	}
}

func TestErasureIsTenantScoped(t *testing.T) {
	e, err := privacy.New("doujins", map[string]privacy.Module{"moderate": &module{}})
	if err != nil {
		t.Fatal(err)
	}
	if err := e.EraseSubjects(context.Background(), "hentai0", []string{"u1"}); err == nil {
		t.Fatal("erased across tenants")
	}
}

// A host that builds its modules conditionally must not get a nil-pointer call.
func TestTypedNilModulesAreSkipped(t *testing.T) {
	var absent *module
	e, err := privacy.New("doujins", map[string]privacy.Module{"moderate": absent, "classify": &module{deleted: 1}})
	if err != nil {
		t.Fatal(err)
	}
	if got := e.Modules(); len(got) != 1 || got[0] != "classify" {
		t.Fatalf("modules %+v", got)
	}
	if _, err := e.Erase(context.Background(), "doujins", []string{"u1"}); err != nil {
		t.Fatal(err)
	}
}
