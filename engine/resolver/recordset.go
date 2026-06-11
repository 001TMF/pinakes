package resolver

import (
	"encoding/json"

	"github.com/pinakes/pinakes/engine/contract"
)

// recordSetToJSON serializes a RAW, source-native RecordSet into the bytes that
// are content-addressed and stored as a snapshot. The encoding MUST be a stable,
// total function of the RecordSet value, because the snapshot version is the
// content hash of these bytes and Verify reloads them to re-derive the logical
// hash.
//
// Determinism: contract.RecordSet and contract.RawRecord contain NO Go maps, so
// encoding/json emits their fields in struct-declaration order with no
// map-iteration nondeterminism; []byte (RawRecord.Raw) encodes as base64. The
// same RecordSet therefore always yields byte-identical output. The resolver
// never hashes this output directly as the logical anchor — it normalizes the
// round-tripped RecordSet (jsonToRecordSet(recordSetToJSON(rs))) so Resolve and
// Verify normalize byte-identical inputs.
func recordSetToJSON(rs contract.RecordSet) ([]byte, error) {
	return json.Marshal(rs)
}

// jsonToRecordSet reconstructs a RecordSet from the canonical snapshot bytes
// produced by recordSetToJSON. The store preserves the payload byte-for-byte, so
// this is the exact inverse of what Resolve stored.
func jsonToRecordSet(data []byte) (contract.RecordSet, error) {
	var rs contract.RecordSet
	if err := json.Unmarshal(data, &rs); err != nil {
		return contract.RecordSet{}, err
	}
	return rs, nil
}
