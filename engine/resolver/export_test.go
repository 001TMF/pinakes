package resolver

import (
	"context"
	"os"
	"strings"
	"testing"

	"pinakes.sh/pinakes/engine/contract"
)

// exportingConn is a mockConnector that also advertises the optional
// contract.SequenceExporter capability, returning canned bytes (or an error) from
// ExportFASTA so MaterializeExport's materialization path is testable without a
// network.
type exportingConn struct {
	*mockConnector
	fasta []byte
	err   error
}

func (e *exportingConn) ExportFASTA(ctx context.Context, records []contract.NormalizedRecord, gov *contract.Governor) ([]byte, error) {
	return e.fasta, e.err
}

func exportSource(id string, c contract.Connector) Source {
	return Source{
		ID:        id,
		Connector: c,
		Maturity:  contract.L2Normalized,
		License: contract.License{
			SPDX: "CC0-1.0", Posture: contract.HostServe, Redistribute: true, Snapshot: true,
		},
		ConnectorSpecVersion: "mock/1.0.0",
	}
}

func TestMaterializeExport_NonSequenceFormatLegacyLocator(t *testing.T) {
	store, _ := newMemStore(t)
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)

	loc, err := r.MaterializeExport(context.Background(), "json", "abc123", &contract.NormalizedRecords{SourceID: "pdb"})
	if err != nil {
		t.Fatalf("MaterializeExport(json): %v", err)
	}
	if loc != "file://exports/abc123" {
		t.Fatalf("non-sequence format must return the legacy logical locator, got %q", loc)
	}
}

func TestMaterializeExport_FASTAWritesRealFile(t *testing.T) {
	store, _ := newMemStore(t)
	want := []byte(">KM1 synthetic\nACGTACGT\n>KM2 synthetic\nTTTTGGGG\n")
	conn := &exportingConn{mockConnector: newMockConnector("ncbi-virus", true), fasta: want}
	r := NewResolver(map[string]Source{"ncbi-virus": exportSource("ncbi-virus", conn)},
		testGovernor(), store, nil, testEngineVersion)

	loc, err := r.MaterializeExport(context.Background(), "fasta", "deadbeef", &contract.NormalizedRecords{
		SourceID: "ncbi-virus",
		Records:  []contract.NormalizedRecord{{SourceAccession: "KM1"}, {SourceAccession: "KM2"}},
	})
	if err != nil {
		t.Fatalf("MaterializeExport(fasta): %v", err)
	}
	if !strings.HasPrefix(loc, "file://") {
		t.Fatalf("fasta export must return a file:// locator, got %q", loc)
	}
	path := strings.TrimPrefix(loc, "file://")
	got, err := os.ReadFile(path)
	if err != nil {
		t.Fatalf("read materialized export %q: %v", path, err)
	}
	if string(got) != string(want) {
		t.Fatalf("materialized bytes mismatch:\n got %q\nwant %q", got, want)
	}
	if !strings.HasSuffix(path, "deadbeef.fasta") {
		t.Fatalf("export file must be keyed by the logical hash, got %q", path)
	}
}

func TestMaterializeExport_UnknownSource(t *testing.T) {
	store, _ := newMemStore(t)
	r := NewResolver(map[string]Source{}, testGovernor(), store, nil, testEngineVersion)
	_, err := r.MaterializeExport(context.Background(), "fasta", "h", &contract.NormalizedRecords{SourceID: "missing"})
	if err == nil {
		t.Fatal("fasta export for an unknown source must error")
	}
}

func TestMaterializeExport_ConnectorWithoutCapability(t *testing.T) {
	store, _ := newMemStore(t)
	// A plain mockConnector does NOT implement SequenceExporter.
	src := mockSource("pdb", contract.L2Normalized, true)
	r := NewResolver(map[string]Source{"pdb": src}, testGovernor(), store, nil, testEngineVersion)
	_, err := r.MaterializeExport(context.Background(), "fasta", "h", &contract.NormalizedRecords{SourceID: "pdb"})
	if err == nil || !strings.Contains(err.Error(), "does not support") {
		t.Fatalf("a connector without the capability must refuse fasta export, got: %v", err)
	}
}

func TestMaterializeExport_NilRecords(t *testing.T) {
	store, _ := newMemStore(t)
	conn := &exportingConn{mockConnector: newMockConnector("ncbi-virus", true)}
	r := NewResolver(map[string]Source{"ncbi-virus": exportSource("ncbi-virus", conn)},
		testGovernor(), store, nil, testEngineVersion)
	_, err := r.MaterializeExport(context.Background(), "fasta", "h", nil)
	if err == nil {
		t.Fatal("fasta export with nil records must error")
	}
}

func TestMaterializeExport_NoStore(t *testing.T) {
	conn := &exportingConn{mockConnector: newMockConnector("ncbi-virus", true), fasta: []byte(">x\nACGT\n")}
	r := NewResolver(map[string]Source{"ncbi-virus": exportSource("ncbi-virus", conn)},
		testGovernor(), nil /* no store */, nil, testEngineVersion)
	_, err := r.MaterializeExport(context.Background(), "fasta", "h", &contract.NormalizedRecords{
		SourceID: "ncbi-virus",
		Records:  []contract.NormalizedRecord{{SourceAccession: "x"}},
	})
	if err == nil || !strings.Contains(err.Error(), "snapshot store") {
		t.Fatalf("fasta export without a store must error, got: %v", err)
	}
}
