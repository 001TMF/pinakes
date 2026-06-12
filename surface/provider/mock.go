package provider

import (
	"testing"

	"github.com/pinakes/pinakes/engine/contract"
	"github.com/pinakes/pinakes/engine/resolver"
	"github.com/pinakes/pinakes/engine/snapshot"
)

// MockSource describes one in-memory source for NewMock: a source id plus the
// metadata the contract.Connector interface does not carry. The zero value (just
// an ID) yields an L2, host-serve, snapshot-permitted source backed by a
// MockConnector — the common case. A test overrides Maturity / License / Connector
// to exercise a specific path.
type MockSource struct {
	// ID is the source id stamped on the connector and used as the resolver
	// source-map key. Required.
	ID string

	// Maturity defaults to contract.L2Normalized (the lowest level at which
	// determinism is claimable, so a Resolve materializes a snapshot).
	Maturity contract.MaturityLevel

	// License defaults to a permissive CC0 / host-serve / snapshot-permitted
	// license so a mock Resolve may materialize.
	License contract.License

	// Connector defaults to NewMockConnector(ID). Override to inject a different
	// contract.Connector (e.g. a poisoned one).
	Connector contract.Connector

	// SpecVersion is the ConnectorSpecVersion pinned into the manifest. Defaults to
	// "mock/1.0.0".
	SpecVersion string
}

// NewMock builds an *Engine whose resolver is constructed via the SAME
// resolver.NewResolver call as NewEngine, but entirely in memory: MockConnectors
// (no real connectors, no yaml, no registry table, no network), a nil-hook
// governor that grants permits immediately (contract.NewGovernor("test", nil) —
// exactly what the connector e2e tests use), an FS-backed snapshot store rooted at
// t.TempDir() (a fresh dir per test keeps it -race clean), a nil identifier graph,
// and the pinned EngineVersion.
//
// With no sources, it defaults to a single "mock" source. Because prod NewEngine
// and NewMock converge on the identical resolver.NewResolver(...) call, the
// surfaces cannot drift in how the engine is constructed between test and prod.
func NewMock(t testing.TB, sources ...MockSource) *Engine {
	t.Helper()
	if len(sources) == 0 {
		sources = []MockSource{{ID: "mock"}}
	}

	srcMap := make(map[string]resolver.Source, len(sources))
	for _, ms := range sources {
		srcMap[ms.ID] = ms.toResolverSource()
	}

	store, err := snapshot.NewStore(t.TempDir())
	if err != nil {
		t.Fatalf("provider: mock snapshot store: %v", err)
	}
	gov := contract.NewGovernor("test", nil)
	r := resolver.NewResolver(srcMap, gov, store, nil, EngineVersion)

	return &Engine{
		resolver: r,
		sources:  catalogFromSources(srcMap),
	}
}

// toResolverSource fills MockSource defaults and projects it to a resolver.Source.
func (ms MockSource) toResolverSource() resolver.Source {
	conn := ms.Connector
	if conn == nil {
		conn = NewMockConnector(ms.ID)
	}
	maturity := ms.Maturity
	license := ms.License
	if maturity == 0 && license.SPDX == "" {
		maturity = contract.L2Normalized
		license = contract.License{
			SPDX:         "CC0-1.0",
			Posture:      contract.HostServe,
			Redistribute: true,
			Snapshot:     true,
		}
	}
	specVersion := ms.SpecVersion
	if specVersion == "" {
		specVersion = "mock/1.0.0"
	}
	return resolver.Source{
		ID:                   ms.ID,
		Connector:            conn,
		Maturity:             maturity,
		License:              license,
		ConnectorSpecVersion: specVersion,
	}
}
