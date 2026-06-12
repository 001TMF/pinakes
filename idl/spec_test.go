package idl

import (
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
)

// allVerbs is the full set the registry must contain. Kept independent of the
// production const block so the test would catch an accidental deletion there.
var allVerbs = []Verb{
	VerbCatalog, VerbSearch, VerbGet, VerbResolve,
	VerbEstimate, VerbExport, VerbJobs, VerbVerify,
}

// TestVersionPinnedToManifest asserts the IDL version moves with the manifest
// schema version (CONTRACTS.md: they are frozen as a pair).
func TestVersionPinnedToManifest(t *testing.T) {
	if Version != contract.ManifestSchemaVersion {
		t.Fatalf("idl.Version = %q, want contract.ManifestSchemaVersion = %q",
			Version, contract.ManifestSchemaVersion)
	}
}

// TestRegistryComplete asserts the registry holds all eight verbs and each is the
// verb it is keyed under.
func TestRegistryComplete(t *testing.T) {
	reg := NewRegistry()
	verbs := reg.Verbs()

	if len(verbs) != verbCount {
		t.Fatalf("registry has %d verbs, want %d", len(verbs), verbCount)
	}
	if len(allVerbs) != verbCount {
		t.Fatalf("test allVerbs has %d entries, want %d", len(allVerbs), verbCount)
	}
	for _, v := range allVerbs {
		s := reg.Spec(v)
		if s == nil {
			t.Errorf("verb %s (%d) missing from registry", v, v)
			continue
		}
		if s.Verb != v {
			t.Errorf("verb %s keyed under spec for %s", v, s.Verb)
		}
		if s.Name != v.String() {
			t.Errorf("verb %s: Name=%q, want %q", v, s.Name, v.String())
		}
	}
}

// TestRegistrySpecsWellFormed asserts every VerbSpec has the required fields: a
// non-empty Doc, non-nil request and response types, and at least one error.
func TestRegistrySpecsWellFormed(t *testing.T) {
	reg := NewRegistry()
	for _, v := range allVerbs {
		s := reg.Spec(v)
		if s == nil {
			t.Fatalf("verb %s missing", v)
		}
		if s.Doc == "" {
			t.Errorf("verb %s: Doc is empty", v)
		}
		if s.RequestType == nil {
			t.Errorf("verb %s: RequestType is nil", v)
		}
		if s.ResponseType == nil {
			t.Errorf("verb %s: ResponseType is nil", v)
		}
		if len(s.Errors) == 0 {
			t.Errorf("verb %s: Errors is empty (every verb needs >=1)", v)
		}
		if s.CLIName == "" {
			t.Errorf("verb %s: CLIName is empty", v)
		}
		if s.MCPToolName == "" {
			t.Errorf("verb %s: MCPToolName is empty", v)
		}
		if s.RESTMethod == "" {
			t.Errorf("verb %s: RESTMethod is empty", v)
		}
		if s.RESTPath == "" {
			t.Errorf("verb %s: RESTPath is empty", v)
		}
	}
}

// TestRegistrySurfaceNamesUnique asserts the per-surface identifiers are unique
// across verbs: a duplicate CLIName, MCPToolName, or RESTPath would make two verbs
// indistinguishable on a surface.
func TestRegistrySurfaceNamesUnique(t *testing.T) {
	reg := NewRegistry()

	cli := map[string]Verb{}
	mcp := map[string]Verb{}
	// REST routes are (method, path); only the path must be unique here because all
	// verbs use a distinct path, but we key on path to catch any collision.
	rest := map[string]Verb{}
	names := map[string]Verb{}

	for _, v := range allVerbs {
		s := reg.Spec(v)
		if prev, dup := cli[s.CLIName]; dup {
			t.Errorf("duplicate CLIName %q on %s and %s", s.CLIName, prev, v)
		}
		cli[s.CLIName] = v

		if prev, dup := mcp[s.MCPToolName]; dup {
			t.Errorf("duplicate MCPToolName %q on %s and %s", s.MCPToolName, prev, v)
		}
		mcp[s.MCPToolName] = v

		if prev, dup := rest[s.RESTPath]; dup {
			t.Errorf("duplicate RESTPath %q on %s and %s", s.RESTPath, prev, v)
		}
		rest[s.RESTPath] = v

		if prev, dup := names[s.Name]; dup {
			t.Errorf("duplicate Name %q on %s and %s", s.Name, prev, v)
		}
		names[s.Name] = v
	}
}

// TestRegistryErrorsAreKnownCodes asserts every error listed on every verb is a
// recognized IDL Code (no typo'd or invented codes leak into the contract).
func TestRegistryErrorsAreKnownCodes(t *testing.T) {
	known := knownCodes()
	reg := NewRegistry()
	for _, v := range allVerbs {
		s := reg.Spec(v)
		for _, c := range s.Errors {
			if !known[c] {
				t.Errorf("verb %s lists unknown error code %q", v, c)
			}
		}
	}
}

// TestEveryCodeIsEmittableBySomeVerb is the REVERSE-direction guard: every defined
// IDL Code (except the CodeInternal catch-all, which every verb carries implicitly)
// must be declared in at least one verb's Errors set. Without this, a code can be
// added to errors.go and emitted at runtime (via idl.Translate) while no verb's
// published contract — the generated OpenAPI per-verb code enum — declares it, so an
// agent reading the contract never learns the code exists. That is exactly how
// UNSATISFIABLE_QUERY was initially missed; this test makes the gap mechanical.
func TestEveryCodeIsEmittableBySomeVerb(t *testing.T) {
	reg := NewRegistry()
	declared := map[Code]bool{}
	for _, v := range allVerbs {
		for _, c := range reg.Spec(v).Errors {
			declared[c] = true
		}
	}
	for c := range knownCodes() {
		if c == CodeInternal {
			continue // the universal fallback; not tied to a single verb
		}
		if !declared[c] {
			t.Errorf("code %q is defined in errors.go but no verb declares it in Errors — "+
				"a runtime-emittable code missing from the published per-verb contract", c)
		}
	}
}

// TestVerbsCopyIsDefensive asserts Verbs() returns a copy: mutating it does not
// affect the registry (the registry is immutable from the outside).
func TestVerbsCopyIsDefensive(t *testing.T) {
	reg := NewRegistry()
	m := reg.Verbs()
	delete(m, VerbSearch)
	if reg.Spec(VerbSearch) == nil {
		t.Fatal("mutating the Verbs() copy mutated the registry")
	}
	if len(reg.Verbs()) != verbCount {
		t.Fatal("registry size changed after mutating a Verbs() copy")
	}
}

// TestSpecUnknownVerbNil asserts Spec returns nil for an out-of-range verb.
func TestSpecUnknownVerbNil(t *testing.T) {
	reg := NewRegistry()
	if s := reg.Spec(Verb(250)); s != nil {
		t.Fatalf("Spec(250) = %+v, want nil", s)
	}
}

// knownCodes returns the set of every defined IDL Code, used to validate that the
// registry references only real codes. It must list every const in errors.go.
func knownCodes() map[Code]bool {
	codes := []Code{
		CodeBadEnum, CodeUnknownField, CodeInvalidFilter, CodeUnsatisfiableQuery,
		CodeUnknownSource, CodeSnapshotNotFound, CodeManifestNil, CodeNotReproducible,
		CodeNoSources, CodeMultiSourceUnsupported, CodeImmatureSource, CodeUnpinnedSource,
		CodeEngineMismatch, CodeSpecDrift, CodeFilterDrift, CodeSerializerDrift,
		CodeSchemaDrift, CodeGraphDrift, CodeProvenanceDrift, CodeManifestSchemaDrift,
		CodeQuerySnapshotMismatch, CodeCompletenessDrift, CodeServedFromDrift,
		CodeLicenseDrift, CodeManifestDrift, CodeHashMismatch, CodeInternal,
	}
	m := make(map[Code]bool, len(codes))
	for _, c := range codes {
		m[c] = true
	}
	return m
}
