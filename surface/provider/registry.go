package provider

import (
	"net/http"

	"github.com/pinakes/pinakes/connectors"
	"github.com/pinakes/pinakes/connectors/alphafold"
	"github.com/pinakes/pinakes/connectors/cbioportal"
	"github.com/pinakes/pinakes/connectors/chembl"
	"github.com/pinakes/pinakes/connectors/clinicaltrials"
	"github.com/pinakes/pinakes/connectors/clinvar"
	"github.com/pinakes/pinakes/connectors/ensembl"
	"github.com/pinakes/pinakes/connectors/geneontology"
	"github.com/pinakes/pinakes/connectors/gnomad"
	"github.com/pinakes/pinakes/connectors/gtex"
	"github.com/pinakes/pinakes/connectors/hpo"
	"github.com/pinakes/pinakes/connectors/interpro"
	"github.com/pinakes/pinakes/connectors/jaspar"
	"github.com/pinakes/pinakes/connectors/monarch"
	"github.com/pinakes/pinakes/connectors/ncbidatasets"
	"github.com/pinakes/pinakes/connectors/ncbiprotein"
	"github.com/pinakes/pinakes/connectors/ncbivirus"
	"github.com/pinakes/pinakes/connectors/openfda"
	"github.com/pinakes/pinakes/connectors/opentargets"
	"github.com/pinakes/pinakes/connectors/pdb"
	"github.com/pinakes/pinakes/connectors/pubchem"
	"github.com/pinakes/pinakes/connectors/reactome"
	"github.com/pinakes/pinakes/connectors/uniprot"
	"github.com/pinakes/pinakes/engine/contract"
)

// buildFn adapts a typed connector constructor to the contract.Connector seam.
// Every connector's New takes a structural httpDoer { Do(*http.Request)
// (*http.Response, error) } that *http.Client satisfies, so a single *http.Client
// can be threaded through every entry.
type buildFn func(s connectors.Spec, hc *http.Client) (contract.Connector, error)

// entry is one registered connector: how to build it and the pinned spec version
// stamped into the manifest for that source.
type entry struct {
	build       buildFn
	specVersion string // ConnectorSpecVersion pinned into the manifest (e.g. "pdb/1.0.0")
}

// registry is the ONE place all 10 connector packages are imported and wired. It
// is keyed by the connector's id — the hyphenated yaml id, which equals the
// connector's internal const sourceID and the resolver source-map key (verified:
// ncbiprotein's id is "ncbi-protein", ncbivirus's id is "ncbi-virus"; the package
// names are ncbiprotein/ncbivirus but the MAP KEY is the hyphenated id).
//
// Iteration over this map is never emitted into any serialized output; the
// provider always iterates a sorted-by-id spec slice instead. A Foundation test
// asserts this key set equals the loaded yaml id set so a missing or extra factory
// is caught (factory drift).
var registry = map[string]entry{
	"alphafold":      {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return alphafold.New(s, hc) }, "alphafold/1.0.0"},
	"cbioportal":     {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return cbioportal.New(s, hc) }, "cbioportal/1.0.0"},
	"chembl":         {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return chembl.New(s, hc) }, "chembl/1.0.0"},
	"clinicaltrials": {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return clinicaltrials.New(s, hc) }, "clinicaltrials/1.0.0"},
	"clinvar":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return clinvar.New(s, hc) }, "clinvar/1.0.0"},
	"ensembl":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ensembl.New(s, hc) }, "ensembl/1.0.0"},
	"gene-ontology":  {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return geneontology.New(s, hc) }, "gene-ontology/1.0.0"},
	"gnomad":         {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gnomad.New(s, hc) }, "gnomad/1.0.0"},
	"gtex":           {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gtex.New(s, hc) }, "gtex/1.0.0"},
	"hpo":            {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return hpo.New(s, hc) }, "hpo/1.0.0"},
	"interpro":       {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return interpro.New(s, hc) }, "interpro/1.0.0"},
	"jaspar":         {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return jaspar.New(s, hc) }, "jaspar/1.0.0"},
	"monarch":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return monarch.New(s, hc) }, "monarch/1.0.0"},
	"ncbi-datasets":  {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbidatasets.New(s, hc) }, "ncbi-datasets/1.0.0"},
	"ncbi-protein":   {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbiprotein.New(s, hc) }, "ncbi-protein/1.0.0"},
	"ncbi-virus":     {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbivirus.New(s, hc) }, "ncbi-virus/1.0.0"},
	"openfda":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return openfda.New(s, hc) }, "openfda/1.0.0"},
	"opentargets":    {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return opentargets.New(s, hc) }, "opentargets/1.0.0"},
	"pdb":            {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return pdb.New(s, hc) }, "pdb/1.0.0"},
	"pubchem":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return pubchem.New(s, hc) }, "pubchem/1.0.0"},
	"reactome":       {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return reactome.New(s, hc) }, "reactome/1.0.0"},
	"uniprot":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return uniprot.New(s, hc) }, "uniprot/1.0.0"},
}
