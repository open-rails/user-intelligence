// Package privacy is the erasure contract of the whole AI layer: one call
// deletes everything every module retains about a subject. It is also the
// place the PII rule is stated — a module hands the provider text and an
// opaque subject id, never a name, an address or a history.
package privacy

import (
	"context"
	"fmt"
	"reflect"
	"sort"
	"strings"
)

// Module is anything that retains per-subject data. Each returns the number of
// rows it deleted.
type Module interface {
	EraseSubjects(ctx context.Context, tenant string, subjects []string) (int64, error)
}

// Eraser fans an erasure out over the registered modules. It satisfies
// ContentKit's PrivateDataEraser, which a host must register whenever it
// registers a retaining moderator or classifier.
type Eraser struct {
	tenant  string
	modules map[string]Module
}

// New registers the modules by name; a nil module is skipped, so a host that
// runs only part of the layer erases only what exists.
func New(tenant string, modules map[string]Module) (*Eraser, error) {
	if strings.TrimSpace(tenant) == "" {
		return nil, fmt.Errorf("privacy: tenant is required")
	}
	e := &Eraser{tenant: tenant, modules: map[string]Module{}}
	for name, m := range modules {
		if m == nil || isNilPointer(m) {
			continue
		}
		e.modules[name] = m
	}
	return e, nil
}

// Report is what one erasure deleted, per module.
type Report struct {
	Deleted map[string]int64 `json:"deleted"`
}

// Total is every row deleted.
func (r Report) Total() int64 {
	var n int64
	for _, v := range r.Deleted {
		n += v
	}
	return n
}

// Erase deletes the subjects from every module. It is all-or-report: the first
// failure is returned with what had already been deleted, and the caller
// retries — erasure is idempotent, so a retry is safe.
func (e *Eraser) Erase(ctx context.Context, tenant string, subjects []string) (Report, error) {
	report := Report{Deleted: map[string]int64{}}
	if tenant != e.tenant {
		return report, fmt.Errorf("privacy: erasure for tenant %q on a runtime bound to %q", tenant, e.tenant)
	}
	subjects = nonEmpty(subjects)
	if len(subjects) == 0 {
		return report, nil
	}
	names := make([]string, 0, len(e.modules))
	for name := range e.modules {
		names = append(names, name)
	}
	sort.Strings(names)
	for _, name := range names {
		n, err := e.modules[name].EraseSubjects(ctx, tenant, subjects)
		report.Deleted[name] = n
		if err != nil {
			return report, fmt.Errorf("privacy: erase %s: %w", name, err)
		}
	}
	return report, nil
}

// EraseSubjects is ContentKit's PrivateDataEraser contract.
func (e *Eraser) EraseSubjects(ctx context.Context, tenant string, actorIDs []string) error {
	_, err := e.Erase(ctx, tenant, actorIDs)
	return err
}

// Modules lists the registered module names.
func (e *Eraser) Modules() []string {
	out := make([]string, 0, len(e.modules))
	for name := range e.modules {
		out = append(out, name)
	}
	sort.Strings(out)
	return out
}

// isNilPointer catches a typed nil handed in as an interface: a host that
// builds its modules conditionally should not get a nil-pointer erasure.
func isNilPointer(m Module) bool {
	v := reflect.ValueOf(m)
	return v.Kind() == reflect.Ptr && v.IsNil()
}

func nonEmpty(in []string) []string {
	out := make([]string, 0, len(in))
	for _, v := range in {
		if v = strings.TrimSpace(v); v != "" {
			out = append(out, v)
		}
	}
	return out
}
