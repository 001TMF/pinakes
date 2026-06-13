package provider

import (
	"net/http"

	"pinakes.sh/pinakes/connectors"
	"pinakes.sh/pinakes/connectors/alphafold"
	"pinakes.sh/pinakes/connectors/cbioportal"
	"pinakes.sh/pinakes/connectors/chembl"
	"pinakes.sh/pinakes/connectors/clinicaltrials"
	"pinakes.sh/pinakes/connectors/clinvar"
	"pinakes.sh/pinakes/connectors/complexportal"
	"pinakes.sh/pinakes/connectors/ensembl"
	"pinakes.sh/pinakes/connectors/geneontology"
	"pinakes.sh/pinakes/connectors/gnomad"
	"pinakes.sh/pinakes/connectors/gtex"
	"pinakes.sh/pinakes/connectors/gtopdb"
	"pinakes.sh/pinakes/connectors/gwascatalog"
	"pinakes.sh/pinakes/connectors/hpo"
	"pinakes.sh/pinakes/connectors/interpro"
	"pinakes.sh/pinakes/connectors/jaspar"
	"pinakes.sh/pinakes/connectors/monarch"
	"pinakes.sh/pinakes/connectors/ncbidatasets"
	"pinakes.sh/pinakes/connectors/ncbiprotein"
	"pinakes.sh/pinakes/connectors/ncbivirus"
	"pinakes.sh/pinakes/connectors/openfda"
	"pinakes.sh/pinakes/connectors/opentargets"
	"pinakes.sh/pinakes/connectors/pdb"
	"pinakes.sh/pinakes/connectors/pubchem"
	"pinakes.sh/pinakes/connectors/reactome"
	"pinakes.sh/pinakes/connectors/rhea"
	"pinakes.sh/pinakes/connectors/uniprot"
	"pinakes.sh/pinakes/engine/contract"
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
	"alphafold":             {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return alphafold.New(s, hc) }, "alphafold/1.0.0"},
	"cbioportal":            {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return cbioportal.New(s, hc) }, "cbioportal/1.0.0"},
	"chembl":                {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return chembl.New(s, hc) }, "chembl/1.0.0"},
	"clinicaltrials":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return clinicaltrials.New(s, hc) }, "clinicaltrials/1.0.0"},
	"clinvar":               {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return clinvar.New(s, hc) }, "clinvar/1.0.0"},
	"complex-portal":        {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return complexportal.New(s, hc) }, "complex-portal/1.0.0"},
	"ensembl":               {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ensembl.New(s, hc) }, "ensembl/1.0.0"},
	"gene-ontology":         {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return geneontology.New(s, hc) }, "gene-ontology/1.0.0"},
	"gnomad":                {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gnomad.New(s, hc) }, "gnomad/1.0.0"},
	"gtex":                  {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gtex.New(s, hc) }, "gtex/1.0.0"},
	"guide-to-pharmacology": {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gtopdb.New(s, hc) }, "guide-to-pharmacology/1.0.0"},
	"gwas-catalog":          {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return gwascatalog.New(s, hc) }, "gwas-catalog/1.0.0"},
	"hpo":                   {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return hpo.New(s, hc) }, "hpo/1.0.0"},
	"interpro":              {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return interpro.New(s, hc) }, "interpro/1.0.0"},
	"jaspar":                {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return jaspar.New(s, hc) }, "jaspar/1.0.0"},
	"monarch":               {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return monarch.New(s, hc) }, "monarch/1.0.0"},
	"ncbi-datasets":         {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbidatasets.New(s, hc) }, "ncbi-datasets/1.0.0"},
	"ncbi-protein":          {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbiprotein.New(s, hc) }, "ncbi-protein/1.0.0"},
	"ncbi-virus":            {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return ncbivirus.New(s, hc) }, "ncbi-virus/1.0.0"},
	"openfda":               {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return openfda.New(s, hc) }, "openfda/1.0.0"},
	"opentargets":           {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return opentargets.New(s, hc) }, "opentargets/1.0.0"},
	"pdb":                   {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return pdb.New(s, hc) }, "pdb/1.0.0"},
	"pubchem":               {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return pubchem.New(s, hc) }, "pubchem/1.0.0"},
	"reactome":              {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return reactome.New(s, hc) }, "reactome/1.0.0"},
	"rhea":                  {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return rhea.New(s, hc) }, "rhea/1.0.0"},
	"uniprot":               {func(s connectors.Spec, hc *http.Client) (contract.Connector, error) { return uniprot.New(s, hc) }, "uniprot/1.0.0"},
}
