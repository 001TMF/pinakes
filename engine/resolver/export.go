package resolver

// export.go materializes an export artifact for an already-resolved result. The
// surface Export verb resolves the query (Resolve → records + manifest), then
// calls MaterializeExport to turn the requested output format into a concrete
// local locator.
//
// For a sequence-bearing format (currently "fasta") the bytes are fetched through
// the source connector's OPTIONAL contract.SequenceExporter capability and written
// to a real file under the snapshot store, so `export --output-format fasta`
// produces sequences THROUGH the engine rather than a side fetch. For every other
// format the locator is the legacy content-addressed logical locator
// (file://exports/<logical-record-hash>) — bytes for those formats are not yet
// materialized, preserving prior behavior.

import (
	"context"
	"fmt"

	"pinakes.sh/pinakes/engine/contract"
)

// sequenceExportExt maps a sequence export format token to the on-disk extension
// the materialized artifact is written with. A format absent here is not a
// sequence format: MaterializeExport returns the legacy logical locator for it.
var sequenceExportExt = map[string]string{
	"fasta": ".fasta",
}

// MaterializeExport returns the local locator for an export of records in the
// given output format. logicalHash is the resolved manifest's reproducibility
// anchor; it both names the materialized artifact (so re-exporting the same
// verified set is idempotent) and is the legacy logical locator's content key.
//
// For a sequence format the source connector MUST implement
// contract.SequenceExporter and a snapshot store MUST be configured; the bytes are
// fetched (under ctx) in canonical record order and written atomically, and the
// returned locator is a file:// path to those bytes. For any other format the bytes
// are not materialized and the legacy file://exports/<hash> locator is returned
// unchanged.
func (r *Resolver) MaterializeExport(ctx context.Context, format, logicalHash string, records *contract.NormalizedRecords) (string, error) {
	ext, isSeq := sequenceExportExt[format]
	if !isSeq {
		// Unchanged Foundation behavior: a content-addressed logical locator with
		// no materialized bytes (the JSON/other-format export path is deferred).
		return "file://exports/" + logicalHash, nil
	}
	if records == nil {
		return "", fmt.Errorf("resolver: %q export has no resolved records", format)
	}
	src, ok := r.sources[records.SourceID]
	if !ok {
		return "", fmt.Errorf("%w: %q", ErrUnknownSource, records.SourceID)
	}
	exporter, ok := src.Connector.(contract.SequenceExporter)
	if !ok {
		return "", fmt.Errorf("resolver: source %q does not support %q export", records.SourceID, format)
	}
	if r.store == nil {
		return "", fmt.Errorf("resolver: %q export requires a configured snapshot store", format)
	}

	data, err := exporter.ExportFASTA(ctx, records.Records, r.gov)
	if err != nil {
		return "", fmt.Errorf("resolver: materialize %q export for %q: %w", format, records.SourceID, err)
	}
	path, err := r.store.WriteExport(logicalHash, ext, data)
	if err != nil {
		return "", fmt.Errorf("resolver: write %q export: %w", format, err)
	}
	return "file://" + path, nil
}
