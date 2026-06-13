package provider

import (
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"sort"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/governor"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/engine/snapshot"
	"github.com/pinakes/pinakes/idl"
)

// Engine is the concrete idl.ResolverProvider for the in-process binary. It builds
// the *resolver.Resolver ONCE in NewEngine and caches both the resolver and a
// pre-sorted source catalog, so every surface handler and every concurrent request
// shares one resolver (the resolver never mutates its own state after
// construction, and the store serializes its own writes).
type Engine struct {
	resolver *resolver.Resolver
	sources  []idl.SourceCatalogEntry // sorted by SourceID; returned as a defensive copy
}

// compile-time proof Engine satisfies the seam.
var _ idl.ResolverProvider = (*Engine)(nil)

// Config configures NewEngine. Use DefaultConfig for sensible in-process defaults.
type Config struct {
	// Tenant is the single tenant the in-process binary binds the governor to.
	Tenant string

	// Tier and Priority classify that tenant's work in the governor. The in-process
	// binary runs as a free, interactive tenant.
	Tier     governor.Tier
	Priority governor.Priority

	// ReserveFraction is the deployment-wide paid-tier reserve fraction handed to
	// governor.NewFromSpecs (PRD 9.5). 0 means no reserve, which is correct for a
	// single-tenant local binary.
	ReserveFraction float64

	// StateRoot is the snapshot store root. Defaults (via DefaultConfig) to
	// <os.UserCacheDir>/pinakes.
	StateRoot string

	// HTTPClient is the client every connector makes upstream calls through. nil
	// uses http.DefaultClient.
	HTTPClient *http.Client

	// APIKeys is the highest-precedence (explicit) per-source/alias api_key map,
	// keyed by source id ("ncbi-protein") or shared alias ("ncbi"). It is what a
	// CLI flag or programmatic caller sets; it overrides the PINAKES_*_API_KEY env
	// vars and the on-disk config.yaml. Empty/nil means "resolve from env + file".
	//
	// HASH PURITY: a key here NEVER reaches a connector, a URL builder, RawRecord,
	// the logical hash, the manifest, or a snapshot. It is attached ONLY to the
	// outbound *http.Request inside the credential RoundTripper (credentials.go),
	// and it raises ONLY the in-memory governor rps ceiling — both strictly off the
	// hash path. See engine/contract/doc.go invariant 1.
	APIKeys map[string]string
}

// DefaultConfig returns the default in-process configuration: a single default
// tenant, Free tier, Interactive priority, no paid reserve, and a snapshot store
// under the user cache dir.
func DefaultConfig() Config {
	root := "pinakes-state"
	if cache, err := os.UserCacheDir(); err == nil {
		root = filepath.Join(cache, "pinakes")
	}
	return Config{
		Tenant:          "default",
		Tier:            governor.Free,
		Priority:        governor.Interactive,
		ReserveFraction: 0,
		StateRoot:       root,
		HTTPClient:      http.DefaultClient,
	}
}

// NewEngine loads the connector specs, builds every connector, and assembles the
// five resolver.NewResolver inputs ONCE: the source map (one resolver.Source per
// spec, keyed by spec.ID), the governor (NewFromSpecs(...).Bind(...)), the
// snapshot store, a nil identifier graph (record-level idgraph resolution is
// deferred), and the pinned EngineVersion. The resulting resolver and a sorted
// source catalog are cached on the returned Engine.
func NewEngine(cfg Config) (*Engine, error) {
	if cfg.StateRoot == "" {
		cfg.StateRoot = DefaultConfig().StateRoot
	}
	if cfg.HTTPClient == nil {
		cfg.HTTPClient = http.DefaultClient
	}

	specs, err := LoadSpecs()
	if err != nil {
		return nil, err
	}

	// Resolve the optional per-source api_keys (explicit > env > config.yaml) and
	// apply them OFF the hash path: (a) wrap the shared HTTP client's transport in
	// the source-aware credential RoundTripper so a keyed source's outbound request
	// carries the key (and nothing else does); (b) raise the in-memory governor rps
	// ceiling for each keyed source. Connectors and their URL builders NEVER see the
	// key, so RawRecord.Raw / the logical hash / the manifest / snapshots are
	// byte-identical with or without a key. Behavior is IDENTICAL when no key is
	// present (newCredentialRoundTripper returns the base transport unwrapped and
	// applyKeyedRPS leaves the specs untouched).
	keys := resolveEngineKeys(cfg.APIKeys, specs)
	cfg.HTTPClient = wrapClientWithCredentials(cfg.HTTPClient, specs, keys)
	specs = applyKeyedRPS(specs, keys)

	sources, err := buildSources(specs, cfg.HTTPClient)
	if err != nil {
		return nil, err
	}

	g, err := governor.NewFromSpecs(specs, cfg.ReserveFraction)
	if err != nil {
		return nil, fmt.Errorf("provider: build governor: %w", err)
	}
	gov := g.Bind(cfg.Tenant, cfg.Tier, cfg.Priority)

	store, err := snapshot.NewStore(cfg.StateRoot)
	if err != nil {
		return nil, fmt.Errorf("provider: open snapshot store %q: %w", cfg.StateRoot, err)
	}

	r := resolver.NewResolver(sources, gov, store, nil, EngineVersion)
	return &Engine{
		resolver: r,
		sources:  catalogFromSources(sources),
	}, nil
}

// keyedRPSCeiling is the per-source sustained rps ceiling that applies ONLY when
// a valid api_key is loaded for that source. These mirror NCBI's published keyed
// limits: E-utilities and Datasets v2 both lift to 10 rps with an account key
// (vs the unauthenticated 3 and 5 respectively in the specs). A source absent here
// keeps its spec rps even with a key. This bump lives off the hash path — it only
// loosens the governor's token bucket; it never changes a URL, a RawRecord, or a
// manifest.
var keyedRPSCeiling = map[string]int{
	"ncbi-protein": 10,
	"ncbi-virus":   10,
}

// resolveEngineKeys resolves the per-source api_key map for the engine from the
// explicit Config.APIKeys, the PINAKES_*_API_KEY env vars, and the on-disk
// config.yaml — in that precedence order. A loose-permission or unreadable config
// file is skipped (its warning is dropped here; the CLI surfaces permission
// problems on write). It returns a possibly-empty map keyed by concrete source id.
func resolveEngineKeys(explicit map[string]string, specs []connectors.Spec) map[string]string {
	fileKeys := map[string]string{}
	if path, err := configPath(); err == nil {
		if fk, _, err := loadFileKeys(path); err == nil {
			fileKeys = fk
		}
	}
	return resolveKeys(specs, explicit, fileKeys, os.Getenv)
}

// wrapClientWithCredentials returns a *http.Client whose transport attaches the
// resolved per-source api_key to outbound requests via the credential
// RoundTripper. It constructs a FRESH *http.Client (cloning the caller's fields)
// rather than mutating a shared client in place — never mutate http.DefaultClient.
// When no keyed source has a key the input client is returned unchanged, so the
// no-key path is byte-identical to before this feature existed.
func wrapClientWithCredentials(hc *http.Client, specs []connectors.Spec, keys map[string]string) *http.Client {
	if hc == nil {
		hc = http.DefaultClient
	}
	rt, wrapped := newCredentialRoundTripper(hc.Transport, specs, keys)
	if !wrapped {
		return hc
	}
	// Fresh client carrying the caller's policy fields, with the wrapped transport.
	return &http.Client{
		Transport:     rt,
		CheckRedirect: hc.CheckRedirect,
		Jar:           hc.Jar,
		Timeout:       hc.Timeout,
	}
}

// applyKeyedRPS returns a copy of specs in which each keyed source whose key is
// loaded has its in-memory UpstreamLimit.RPS (and Burst, kept == RPS to match the
// hard NCBI window) raised to keyedRPSCeiling — but only UPWARD (never lowering a
// spec that already permits more). The returned slice is a fresh copy; the input
// specs and the embedded yaml are untouched. This rps lives only in the governor.
func applyKeyedRPS(specs []connectors.Spec, keys map[string]string) []connectors.Spec {
	out := make([]connectors.Spec, len(specs))
	copy(out, specs)
	for i := range out {
		s := &out[i]
		if s.Auth != "api_key" || keys[s.ID] == "" {
			continue
		}
		ceiling, ok := keyedRPSCeiling[s.ID]
		if !ok || ceiling <= s.UpstreamLimit.RPS {
			continue
		}
		s.UpstreamLimit.RPS = ceiling
		if s.UpstreamLimit.Burst < ceiling {
			s.UpstreamLimit.Burst = ceiling
		}
	}
	return out
}

// buildSources turns the validated specs into the resolver source map keyed by
// spec.ID. Each source pairs the typed connector (built via the registry factory)
// with the per-source metadata the contract.Connector interface does not carry:
// maturity, license, and the pinned connector-spec version.
func buildSources(specs []connectors.Spec, hc *http.Client) (map[string]resolver.Source, error) {
	out := make(map[string]resolver.Source, len(specs))
	for _, s := range specs {
		ent, ok := registry[s.ID]
		if !ok {
			return nil, fmt.Errorf("provider: no connector factory registered for source %q", s.ID)
		}
		conn, err := ent.build(s, hc)
		if err != nil {
			return nil, fmt.Errorf("provider: build connector %q: %w", s.ID, err)
		}
		// Validate already proved Maturity parses, so the ok result is discarded.
		maturity, _ := contract.ParseMaturityLevel(s.Maturity)
		out[s.ID] = resolver.Source{
			ID:                   s.ID,
			Connector:            conn,
			Maturity:             maturity,
			License:              s.ContractLicense(),
			ConnectorSpecVersion: ent.specVersion,
		}
	}
	return out, nil
}

// catalogFromSources projects the resolver sources into the seam's read-only
// SourceCatalogEntry view, sorted by SourceID once at construction. Maturity and
// license come from the resolver.Source the provider built; the filter Semantics
// come from the Connector (FilterSemantics()).
func catalogFromSources(sources map[string]resolver.Source) []idl.SourceCatalogEntry {
	out := make([]idl.SourceCatalogEntry, 0, len(sources))
	for _, src := range sources {
		out = append(out, idl.SourceCatalogEntry{
			SourceID:  src.ID,
			Maturity:  src.Maturity,
			License:   src.License,
			Semantics: src.Connector.FilterSemantics(),
		})
	}
	sort.Slice(out, func(i, j int) bool { return out[i].SourceID < out[j].SourceID })
	return out
}

// GetResolver returns the shared, pre-built resolver. It is request-independent;
// per-request cancellation flows through the ctx passed to Resolve/Verify.
func (e *Engine) GetResolver() *resolver.Resolver { return e.resolver }

// Sources returns the source catalog in SourceID order, as a defensive copy so a
// caller cannot mutate the Engine's cached slice.
func (e *Engine) Sources() []idl.SourceCatalogEntry {
	cp := make([]idl.SourceCatalogEntry, len(e.sources))
	copy(cp, e.sources)
	return cp
}
