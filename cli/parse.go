package cli

import (
	"flag"
	"fmt"
	"os"
	"strconv"
	"strings"

	"github.com/pinakes/pinakes/idl"
)

// This file is step 1 of the five-step pattern (idl/seam.go) for the CLI surface:
// PARSE. It turns the verb's generated flag table (gen_flags.go: flagSpecs keyed by
// CLIName) into a stdlib *flag.FlagSet, parses the argument tail against it, and
// populates the verb's hand-written idl request struct (idl/requests.go) from the
// bound flag values. No reflection and no cobra — each flag's stable Type token
// (gen_flags.go) selects a typed binder, and the per-verb field mapping is written
// out explicitly so it is auditable against the request docstrings.
//
// A parse failure (unknown flag, malformed filter, bad int) is a LOCAL error: it
// never reaches the engine. It is reported on stderr by Run and exits nonzero,
// exactly like a translated INVALID_FILTER, but it is caught here before core.

// stringSliceValue collects a repeated string flag (e.g. --ids A --ids B) into an
// ordered slice, mirroring the request structs' []string fields. It satisfies
// flag.Value so the stdlib flag package drives the repetition.
type stringSliceValue []string

func (s *stringSliceValue) String() string {
	if s == nil {
		return ""
	}
	return strings.Join(*s, ",")
}

func (s *stringSliceValue) Set(v string) error {
	*s = append(*s, v)
	return nil
}

// filterValue collects a repeated --filters flag into an ordered slice of
// idl.FilterInput triples. Each occurrence is "field:operator:value"; the value
// segment may itself contain colons (only the first two colons are separators), so
// a value like a URL or a compound predicate survives. The ordered slice mirrors
// idl.SearchRequest.Filters exactly (serializer-stable: no map).
type filterValue []idl.FilterInput

func (f *filterValue) String() string {
	if f == nil {
		return ""
	}
	parts := make([]string, 0, len(*f))
	for _, fi := range *f {
		parts = append(parts, fi.Field+":"+fi.Operator+":"+fi.Value)
	}
	return strings.Join(parts, ",")
}

func (f *filterValue) Set(v string) error {
	field, rest, ok := strings.Cut(v, ":")
	if !ok {
		return fmt.Errorf("filter %q must be field:operator:value", v)
	}
	op, value, ok := strings.Cut(rest, ":")
	if !ok {
		return fmt.Errorf("filter %q must be field:operator:value", v)
	}
	if field == "" || op == "" {
		return fmt.Errorf("filter %q has an empty field or operator", v)
	}
	*f = append(*f, idl.FilterInput{Field: field, Operator: op, Value: value})
	return nil
}

// bytesValue binds the verify verb's raw-JSON manifest flag. The literal value is
// taken as the manifest bytes; a leading "@" reads the manifest from the named file
// (the manifest is a sizable JSON document, so a path is the ergonomic form). The
// engine unmarshals these bytes to a *contract.Manifest, so a decode failure is a
// local validation error surfaced by core, not here.
type bytesValue struct{ b *[]byte }

// maxManifestBytes caps the @path manifest read. A manifest is a sizable JSON
// document but not an arbitrarily large one; the ceiling lets a fat-fingered path
// (a multi-GB file or a runaway log) fail fast with a clear message instead of being
// slurped fully into memory before core even unmarshals it. The value is generous —
// orders of magnitude above any real manifest — so it never refuses a legitimate one.
const maxManifestBytes = 256 << 20 // 256 MiB

func (v bytesValue) String() string {
	if v.b == nil {
		return ""
	}
	return string(*v.b)
}

func (v bytesValue) Set(s string) error {
	if strings.HasPrefix(s, "@") {
		path := s[1:]
		// Stat first so a directory or an oversized file is refused with a precise
		// message before any bytes are read, rather than surfacing a generic read
		// error (directory) or exhausting memory (huge file).
		info, err := os.Stat(path)
		if err != nil {
			return fmt.Errorf("read manifest file: %w", err)
		}
		if info.IsDir() {
			return fmt.Errorf("read manifest file: %q is a directory, want a JSON file", path)
		}
		if info.Size() > maxManifestBytes {
			return fmt.Errorf("read manifest file: %q is %d bytes, exceeds the %d-byte manifest limit", path, info.Size(), int64(maxManifestBytes))
		}
		data, err := os.ReadFile(path)
		if err != nil {
			return fmt.Errorf("read manifest file: %w", err)
		}
		*v.b = data
		return nil
	}
	*v.b = []byte(s)
	return nil
}

// boundFlags holds the typed destinations every flagSpec for a verb binds into,
// keyed by the flag's kebab Name. The verb's request builder reads from it. Storing
// pointers (rather than re-deriving by reflection) keeps request handling
// reflection-free, per the repo idiom.
type boundFlags struct {
	strings map[string]*string
	slices  map[string]*stringSliceValue
	bools   map[string]*bool
	ints    map[string]*int64
	filters map[string]*filterValue
	bytes   map[string]*[]byte
}

func newBoundFlags() *boundFlags {
	return &boundFlags{
		strings: map[string]*string{},
		slices:  map[string]*stringSliceValue{},
		bools:   map[string]*bool{},
		ints:    map[string]*int64{},
		filters: map[string]*filterValue{},
		bytes:   map[string]*[]byte{},
	}
}

// buildFlagSet constructs a *flag.FlagSet for verb from its generated flag table and
// returns the bound destinations alongside it. It is the single place the stable
// Type tokens (gen_flags.go) map to stdlib flag binders; an unrecognized token is a
// programming error in the generated table, so it is a hard failure, not a runtime
// parse error.
func buildFlagSet(verb string, specs []flagSpec) (*flag.FlagSet, *boundFlags, error) {
	fs := flag.NewFlagSet(verb, flag.ContinueOnError)
	bf := newBoundFlags()
	for _, spec := range specs {
		switch spec.Type {
		case "string":
			p := new(string)
			fs.StringVar(p, spec.Name, "", spec.Help)
			bf.strings[spec.Name] = p
		case "stringSlice":
			p := new(stringSliceValue)
			fs.Var(p, spec.Name, spec.Help)
			bf.slices[spec.Name] = p
		case "bool":
			p := new(bool)
			fs.BoolVar(p, spec.Name, false, spec.Help)
			bf.bools[spec.Name] = p
		case "int":
			p := new(int64)
			fs.Func(spec.Name, spec.Help, func(s string) error {
				n, err := strconv.ParseInt(s, 10, 64)
				if err != nil {
					return fmt.Errorf("flag --%s: %w", spec.Name, err)
				}
				*p = n
				return nil
			})
			bf.ints[spec.Name] = p
		case "filter":
			p := new(filterValue)
			fs.Var(p, spec.Name, spec.Help)
			bf.filters[spec.Name] = p
		case "bytes":
			p := new([]byte)
			fs.Var(bytesValue{b: p}, spec.Name, spec.Help)
			bf.bytes[spec.Name] = p
		default:
			return nil, nil, fmt.Errorf("cli: unknown generated flag type %q for flag %q", spec.Type, spec.Name)
		}
	}
	return fs, bf, nil
}

// str / strSlice / boolean / integer / flt / byteSlice read a bound flag's value by
// kebab Name, returning the zero value if the flag is absent from the verb's table.
// They let each request builder read flags positionally-by-name without nil checks.
func (bf *boundFlags) str(name string) string {
	if p, ok := bf.strings[name]; ok {
		return *p
	}
	return ""
}

func (bf *boundFlags) strSlice(name string) []string {
	if p, ok := bf.slices[name]; ok {
		return []string(*p)
	}
	return nil
}

func (bf *boundFlags) boolean(name string) bool {
	if p, ok := bf.bools[name]; ok {
		return *p
	}
	return false
}

func (bf *boundFlags) integer(name string) int64 {
	if p, ok := bf.ints[name]; ok {
		return *p
	}
	return 0
}

func (bf *boundFlags) flt(name string) []idl.FilterInput {
	if p, ok := bf.filters[name]; ok {
		return []idl.FilterInput(*p)
	}
	return nil
}

func (bf *boundFlags) byteSlice(name string) []byte {
	if p, ok := bf.bytes[name]; ok {
		return *p
	}
	return nil
}

// requiredMissing returns the names of required flags (per the generated table) that
// were not set on the command line. A required string/bytes flag is "set" when it is
// non-empty; a required slice/filter flag when it is non-empty. This enforces the
// contract's required fields (idl/requests.go: fields without omitempty) locally,
// before any engine call, with a precise message.
func requiredMissing(specs []flagSpec, bf *boundFlags) []string {
	var missing []string
	for _, spec := range specs {
		if !spec.Required {
			continue
		}
		switch spec.Type {
		case "string":
			if bf.str(spec.Name) == "" {
				missing = append(missing, spec.Name)
			}
		case "stringSlice":
			if len(bf.strSlice(spec.Name)) == 0 {
				missing = append(missing, spec.Name)
			}
		case "filter":
			if len(bf.flt(spec.Name)) == 0 {
				missing = append(missing, spec.Name)
			}
		case "bytes":
			if len(bf.byteSlice(spec.Name)) == 0 {
				missing = append(missing, spec.Name)
			}
		case "int":
			// no required int flag in the contract; an int default of 0 is a valid value.
		case "bool":
			// a required bool is satisfied by either value; nothing to check.
		}
	}
	return missing
}
