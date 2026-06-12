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
