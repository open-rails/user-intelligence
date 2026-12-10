package catalog

import (
	"slices"
	"strings"
)

// ComputeFacetCounts computes top-MaxFacetCountBuckets facet value counts
// across items for each requested facet key, ordered by Count DESC then Value
// ASC. Supports built-in keys ("tags", "creators", "language", "kind") and
// generic Item.Facets keys. When len(requested) > 0, every requested key is
// guaranteed to be initialized to a non-nil slice (empty if 0 buckets).
func ComputeFacetCounts(items []Item, requested []string) map[string][]FacetCount {
	if len(requested) == 0 {
		return nil
	}
	counts := make(map[string]map[string]int, len(requested))
	for _, k := range requested {
		counts[k] = make(map[string]int)
	}
	for _, it := range items {
		for _, k := range requested {
			m := counts[k]
			switch k {
			case "tags":
				for _, v := range it.Tags {
					if v != "" {
						m[v]++
					}
				}
			case "creators":
				for _, v := range it.Creators {
					if v != "" {
						m[v]++
					}
				}
			case "language":
				if v := strings.TrimSpace(it.Language); v != "" {
					m[v]++
				}
			case "kind":
				if v := strings.TrimSpace(it.Type); v != "" {
					m[v]++
				}
			default:
				for _, v := range it.Facets[k] {
					if v != "" {
						m[v]++
					}
				}
			}
		}
	}
	out := make(map[string][]FacetCount, len(requested))
	for _, k := range requested {
		m := counts[k]
		buckets := make([]FacetCount, 0, len(m))
		for val, cnt := range m {
			buckets = append(buckets, FacetCount{Value: val, Count: cnt})
		}
		slices.SortFunc(buckets, func(a, b FacetCount) int {
			if a.Count != b.Count {
				if a.Count > b.Count {
					return -1
				}
				return 1
			}
			return strings.Compare(a.Value, b.Value)
		})
		if len(buckets) > MaxFacetCountBuckets {
			buckets = buckets[:MaxFacetCountBuckets]
		}
		out[k] = buckets
	}
	return out
}
