package provider

import (
	"embed"
	"fmt"
	"io/fs"
	"sort"

	"gopkg.in/yaml.v3"

	"github.com/pinakes/pinakes/connectors"
)

// specsFS embeds the canonical home of the 10 connector specs. They were
// relocated here from connectors/*.yaml (their former location, which no Go code
// loaded — Stage 1 tests build connectors.Spec literals) so the single static
// binary carries them and this package is their one loader.
//
//go:embed specs/*.yaml
var specsFS embed.FS

// LoadSpecs reads every embedded connector spec, unmarshals it into a
// connectors.Spec, validates it (fail closed — an invalid spec aborts startup),
// and returns the specs sorted by ID. The sort makes downstream construction
// (the governor source list, the catalog) order-stable regardless of glob order.
func LoadSpecs() ([]connectors.Spec, error) {
	paths, err := fs.Glob(specsFS, "specs/*.yaml")
	if err != nil {
		return nil, fmt.Errorf("provider: glob specs: %w", err)
	}
	sort.Strings(paths) // deterministic read order before the final ID sort
	out := make([]connectors.Spec, 0, len(paths))
	for _, p := range paths {
		b, err := specsFS.ReadFile(p)
		if err != nil {
			return nil, fmt.Errorf("provider: read %s: %w", p, err)
		}
		var s connectors.Spec
		if err := yaml.Unmarshal(b, &s); err != nil {
			return nil, fmt.Errorf("provider: parse %s: %w", p, err)
		}
		if err := s.Validate(); err != nil {
			return nil, fmt.Errorf("provider: validate %s: %w", p, err)
		}
		out = append(out, s)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].ID < out[j].ID })
	return out, nil
}
