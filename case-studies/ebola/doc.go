// Package ebola is the flagship reproducibility demo: a pinned, complete, and
// offline-verifiable retrieval of complete-genome RECORDS for Zaire ebolavirus
// from NCBI Virus (dataset_report metadata + accessions, not nucleotide sequences).
//
// The demo committed in this directory is a property of ONE pinned snapshot:
//
//   - query:            complete-genome records (taxid 186538), released since
//     2023-01-01, against NCBI Datasets v2.
//   - snapshot_version: sha256:b1983c09…  (the content-addressed pin)
//   - source_version:   NCBI datasets 18.30.1
//   - result:           32 records, Complete (32/32), logical_record_hash
//     sha256:01fffd0c…, reproducible.
//
// state/ is the committed content-addressed snapshot store; manifest.json is the
// re-runnable provenance record `pinakes verify` executes against;
// testdata/expected_hash.txt pins the logical-record hash. ebola_test.go proves —
// fully offline, with every upstream call denied — that the pinned result
// reproduces byte-for-byte, is Complete, verifies, and that a tampered manifest
// fails loudly. run.sh drives the same proof through the `pinakes` binary.
//
// What it proves: byte-identical reproducibility, imposed determinism (NCBI Virus
// has no stable order; the connector imposes one), complete-or-fail, and
// verify()-proven provenance re-derived from the pinned RAW snapshot offline.
//
// What it does NOT claim: it does not run phylogenetics or compute an outbreak
// date; it does not assert an eternal "true" count (the count is a property of
// this pin at this datasets version); NCBI is authoritative — the failure it
// fixes is naive CLIENT retrieval (no imposed order, no reconciliation).
package ebola
