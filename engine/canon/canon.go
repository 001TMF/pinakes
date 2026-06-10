// Package canon implements the canonical serializer and the logical-record
// hasher that are the byte-identity foundation of Provenir's reproducibility
// guarantee (PRD section 6.1; Build Handoff invariant 2). It is the
// authoritative implementation of the canonical-serialization digest spec
// frozen in CONTRACTS.md section B.
//
// The contract is total and strict: the same set of normalized logical records
// MUST always produce byte-identical canonical NDJSON and therefore an
// identical logical_record_hash, regardless of input record order, field/key
// insertion order, or Unicode composition; and ANY difference in the logical
// records MUST change the hash. Every source of non-determinism is controlled
// explicitly here:
//
//   - object key ordering is sorted by NFC-normalized UTF-8 bytes (never Go map
//     iteration order); the per-record top-level object uses the frozen 7-key
//     order from CONTRACTS.md B.2;
//   - record-set ordering is sorted by (logical_id, source_accession) as NFC
//     UTF-8 bytes; a duplicate pair is a hard error (B.8);
//   - all strings (keys and values) are normalized to Unicode NFC before
//     sorting and hashing (B.4);
//   - float64 values are formatted with strconv.FormatFloat(f, 'e', -1, 64)
//     (shortest round-tripping mantissa, scientific form), with the exponent
//     re-normalized to a sign and no leading zeros, and negative zero
//     canonicalized to positive zero (B.5.1);
//   - NaN and +/-Inf are forbidden and produce an error (B.5.1);
//   - integers are encoded as base-10 integers (no decimal point/exponent),
//     so a semantically-integer field never collides with a float (B.5.1);
//   - the four-way distinction missing / explicit-null / empty / integer-zero
//     is preserved exactly (B.6): missing keys are omitted, explicit nil is
//     literal null, "" / [] / {} are present values, 0 is a present value;
//   - SourceNative is excluded from the digest input (B.1).
package canon

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"sort"
	"strconv"

	"golang.org/x/text/unicode/norm"

	"github.com/provenir-bio/provenir/engine/contract"
)

// SerializerVersion is the version of THIS canonical serializer. Any change to
// the canonical-serialization spec (CONTRACTS.md section B) or to the byte
// stream this package emits is a breaking serializer change and MUST bump this
// value (CONTRACTS.md B.10). It is the value the engine stamps into
// contract.SerializerCodec.SerializerVersion. Old manifests continue to verify
// against the vendored, pinned older serializer (PRD section 6.1).
const SerializerVersion = "1.0.0"

// DigestPrefix is the prefix on every logical_record_hash. The full format is
// "sha256:" + 64 lowercase hex chars, matching the pattern in
// schema/manifest.schema.json (CONTRACTS.md B.9).
const DigestPrefix = "sha256:"

// Errors returned by the serializer. They surface a normalization bug loudly
// rather than producing a non-reproducible or wrong digest (complete-or-fail).
var (
	// ErrNonFiniteFloat is returned when a NaN or +/-Inf float is encountered.
	// Non-finite values are not representable in JSON and signal a normalization
	// bug; connectors must map them to a documented sentinel field (B.5.1).
	ErrNonFiniteFloat = errors.New("canon: non-finite float (NaN or Inf) is forbidden in normalized records")

	// ErrDuplicateRecord is returned when two records share the same
	// (logical_id, source_accession) pair, which must be unique within a
	// normalized record set (B.8).
	ErrDuplicateRecord = errors.New("canon: duplicate (logical_id, source_accession) in record set")

	// ErrUnsupportedType is returned when a field value is of a Go type the
	// canonical encoder does not know how to encode deterministically.
	ErrUnsupportedType = errors.New("canon: unsupported value type in normalized record fields")

	// ErrDuplicateKey is returned when two distinct source keys in the SAME
	// object normalize to the SAME NFC key. A canonical JSON object cannot carry
	// two identical keys; which value "wins" would depend on Go map-iteration
	// order, so this is a non-determinism hazard AND a normalization bug (two
	// logically distinct fields collided). It is surfaced loudly rather than
	// emitting a duplicate key in an order-dependent position (complete-or-fail).
	ErrDuplicateKey = errors.New("canon: two object keys normalize to the same NFC key (duplicate canonical key)")
)

// Marshal returns the canonical NDJSON byte stream for a set of normalized
// records, exactly per CONTRACTS.md section B. The returned bytes are the
// digest input: each canonical record object on its own line, in the sorted
// record-set order, with a single '\n' after every record including the last.
//
// Marshal is total and deterministic: given equal logical content it returns
// byte-identical output regardless of input record order, field/key order, or
// Unicode composition. It errors (rather than silently degrading) on a
// non-finite float, a duplicate (logical_id, source_accession) pair, or an
// unsupported field value type.
//
// Marshal operates only on the normalized logical view of each record
// (logical_id, source_accession, assembly, ontology_version, units,
// ambiguities, fields); SourceNative is excluded from the digest input (B.1).
func Marshal(recs contract.NormalizedRecords) ([]byte, error) {
	// Build the canonical sort key for every record once (NFC-normalized), so
	// both the duplicate check and the ordering use identical normalized bytes.
	type keyed struct {
		logicalID string // NFC-normalized
		accession string // NFC-normalized
		rec       contract.NormalizedRecord
	}
	keys := make([]keyed, len(recs.Records))
	for i, r := range recs.Records {
		keys[i] = keyed{
			logicalID: nfc(r.LogicalID),
			accession: nfc(r.SourceAccession),
			rec:       r,
		}
	}

	// Record-set ordering rule (B.8): sort by (logical_id, source_accession)
	// ascending as NFC UTF-8 byte sequences. A plain Go string comparison of the
	// NFC-normalized strings is exactly a byte (== code-point, for valid UTF-8)
	// comparison. sort.SliceStable is used so the algorithm is total even before
	// the duplicate check, but the duplicate check below guarantees the order is
	// in fact unique and thus stability is not load-bearing for the digest.
	sort.SliceStable(keys, func(i, j int) bool {
		if keys[i].logicalID != keys[j].logicalID {
			return keys[i].logicalID < keys[j].logicalID
		}
		return keys[i].accession < keys[j].accession
	})

	// Duplicate detection on the canonical (NFC) pair (B.8). Adjacent compare is
	// sufficient after the sort.
	for i := 1; i < len(keys); i++ {
		if keys[i].logicalID == keys[i-1].logicalID && keys[i].accession == keys[i-1].accession {
			return nil, fmt.Errorf("%w: logical_id=%q source_accession=%q",
				ErrDuplicateRecord, keys[i].rec.LogicalID, keys[i].rec.SourceAccession)
		}
	}

	var buf []byte
	for i := range keys {
		var err error
		buf, err = appendRecord(buf, keys[i].rec)
		if err != nil {
			return nil, err
		}
		buf = append(buf, '\n') // NDJSON terminator after EVERY record (B.8)
	}
	return buf, nil
}

// Hash returns the logical-record hash for a set of normalized records:
// "sha256:" + lowerhex(SHA-256(canonical_ndjson_bytes)), where the canonical
// NDJSON bytes are produced by Marshal (CONTRACTS.md B.9). It is the
// reproducibility anchor carried in contract.Manifest.LogicalRecordHash.
//
// An empty record set hashes the empty byte stream (SHA-256 of zero bytes),
// which is a well-defined, stable value.
func Hash(recs contract.NormalizedRecords) (string, error) {
	b, err := Marshal(recs)
	if err != nil {
		return "", err
	}
	return HashBytes(b), nil
}

// HashBytes returns the "sha256:"-prefixed lowercase-hex SHA-256 of arbitrary
// bytes. It is exposed so callers (and tests) can hash a captured canonical
// stream directly; Hash is Marshal followed by HashBytes.
func HashBytes(b []byte) string {
	sum := sha256.Sum256(b)
	return DigestPrefix + hex.EncodeToString(sum[:])
}

// appendRecord appends the canonical per-record object (CONTRACTS.md B.2) to
// dst. The seven top-level keys are emitted in the FROZEN fixed order; this is
// the one exception to the sort-keys rule (B.3). Each optional key is omitted
// per the missing-field rules (B.2 / B.6).
func appendRecord(dst []byte, r contract.NormalizedRecord) ([]byte, error) {
	var err error
	dst = append(dst, '{')
	first := true

	// 1. logical_id (always present)
	dst, first = appendKey(dst, first, "logical_id")
	dst = appendString(dst, r.LogicalID)

	// 2. source_accession (always present)
	dst, first = appendKey(dst, first, "source_accession")
	dst = appendString(dst, r.SourceAccession)

	// 3. assembly (omit if absent/empty)
	if r.Assembly != "" {
		dst, first = appendKey(dst, first, "assembly")
		dst = appendString(dst, r.Assembly)
	}

	// 4. ontology_version (omit if absent/empty)
	if r.OntologyVersion != "" {
		dst, first = appendKey(dst, first, "ontology_version")
		dst = appendString(dst, r.OntologyVersion)
	}

	// 5. units (omit if empty; otherwise an object with sorted keys)
	if len(r.Units) > 0 {
		dst, first = appendKey(dst, first, "units")
		dst, err = appendStringMap(dst, r.Units)
		if err != nil {
			return nil, err
		}
	}

	// 6. ambiguities (omit if empty; otherwise array of canonical objects)
	if len(r.Ambiguities) > 0 {
		dst, first = appendKey(dst, first, "ambiguities")
		dst, err = appendAmbiguities(dst, r.Ambiguities)
		if err != nil {
			return nil, err
		}
	}

	// 7. fields (object with sorted keys). Always present per the 7-key form;
	// an empty fields map is the present value {} (it is a top-level data field,
	// not an omittable convenience container like units/ambiguities).
	dst, _ = appendKey(dst, first, "fields")
	dst, err = appendValue(dst, map[string]any(r.Fields))
	if err != nil {
		return nil, err
	}

	dst = append(dst, '}')
	return dst, nil
}

// appendKey appends a comma separator (unless this is the first key), then the
// NFC-normalized, JSON-escaped key string followed by ':'. It returns the new
// dst and the updated "first" flag.
func appendKey(dst []byte, first bool, key string) ([]byte, bool) {
	if !first {
		dst = append(dst, ',')
	}
	dst = appendString(dst, key)
	dst = append(dst, ':')
	return dst, false
}

// appendStringMap appends a JSON object for a map[string]string with keys
// sorted ascending by NFC UTF-8 bytes (B.3). Both keys and values are NFC
// normalized and JSON-escaped.
//
// If two distinct source keys normalize to the same NFC key, that is a
// duplicate canonical key and a non-determinism hazard (the "winner" would be
// map-order dependent); it returns ErrDuplicateKey rather than emitting an
// order-dependent duplicate key.
func appendStringMap(dst []byte, m map[string]string) ([]byte, error) {
	type kv struct{ k, v string }
	kvs := make([]kv, 0, len(m))
	for k, v := range m {
		kvs = append(kvs, kv{k: nfc(k), v: v})
	}
	// Sort by NFC key. sort.Slice (unstable) is safe ONLY because we reject any
	// NFC-equal key pair below; without that rejection an unstable sort would
	// order colliding keys non-deterministically (map-order leak).
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].k < kvs[j].k })
	for i := 1; i < len(kvs); i++ {
		if kvs[i].k == kvs[i-1].k {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateKey, kvs[i].k)
		}
	}
	dst = append(dst, '{')
	for i, e := range kvs {
		if i > 0 {
			dst = append(dst, ',')
		}
		// e.k is already NFC; appendString re-NFCs idempotently, which is fine.
		dst = appendString(dst, e.k)
		dst = append(dst, ':')
		dst = appendString(dst, e.v)
	}
	dst = append(dst, '}')
	return dst, nil
}

// appendAmbiguities appends the canonical array form of a []Ambiguity (B.7).
// The array preserves the caller's ambiguity order (it is meaningful data per
// B.3), but each Ambiguity's candidates are sorted into their canonical order.
func appendAmbiguities(dst []byte, ambs []contract.Ambiguity) ([]byte, error) {
	dst = append(dst, '[')
	for i, a := range ambs {
		if i > 0 {
			dst = append(dst, ',')
		}
		var err error
		dst, err = appendAmbiguity(dst, a)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, ']')
	return dst, nil
}

// appendAmbiguity appends one canonical Ambiguity object with fixed key order
// field, candidates, resolved_by (omitted if empty) (B.7).
func appendAmbiguity(dst []byte, a contract.Ambiguity) ([]byte, error) {
	dst = append(dst, '{')

	// field
	dst = appendString(dst, "field")
	dst = append(dst, ':')
	dst = appendString(dst, a.Field)

	// candidates — sorted by (value, source, source_version) NFC UTF-8 bytes.
	dst = append(dst, ',')
	dst = appendString(dst, "candidates")
	dst = append(dst, ':')
	var err error
	dst, err = appendCandidates(dst, a.Candidates)
	if err != nil {
		return nil, err
	}

	// resolved_by — omitted if empty.
	if a.ResolvedBy != "" {
		dst = append(dst, ',')
		dst = appendString(dst, "resolved_by")
		dst = append(dst, ':')
		dst = appendString(dst, a.ResolvedBy)
	}

	dst = append(dst, '}')
	return dst, nil
}

// appendCandidates appends the candidate array, sorted into canonical order by
// the tuple (value, source, source_version) compared as NFC UTF-8 bytes (B.7).
//
// The spec's primary sort key is (value, source, source_version). That key is
// NOT total: two candidates can be equal on it yet differ on confidence /
// valid_from / valid_until. A stable sort on the primary key alone would then
// preserve the caller's DISCOVERY order on the tie — leaking retrieval order
// into the digest (same logical candidate set, different bytes). To keep the
// digest invariant to discovery order, the comparison is extended to a TOTAL
// order with the remaining fields as deterministic tie-breakers (confidence
// compared by its canonical float encoding, then valid_from, then valid_until).
// This is a strict refinement of B.7: it never reorders any pair that already
// differs on the primary tuple. Two candidates that are byte-identical on every
// field are true ties and serialize identically regardless of order, so a
// stable sort is no longer load-bearing — but it is retained for belt-and-
// braces.
func appendCandidates(dst []byte, cands []contract.AmbiguityCandidate) ([]byte, error) {
	// Sort a copy of indices using NFC-normalized sort keys, so the input slice
	// is not mutated and the ordering is over normalized bytes.
	type sortable struct {
		nValue, nSource, nVer string
		confKey               string // canonical confidence encoding (total tie-break)
		nFrom, nUntil         string
		c                     contract.AmbiguityCandidate
	}
	ss := make([]sortable, len(cands))
	for i, c := range cands {
		ss[i] = sortable{
			nValue:  nfc(c.Value),
			nSource: nfc(c.Source),
			nVer:    nfc(c.SourceVersion),
			confKey: confidenceSortKey(c.Confidence),
			nFrom:   nfc(c.ValidFrom),
			nUntil:  nfc(c.ValidUntil),
			c:       c,
		}
	}
	sort.SliceStable(ss, func(i, j int) bool {
		if ss[i].nValue != ss[j].nValue {
			return ss[i].nValue < ss[j].nValue
		}
		if ss[i].nSource != ss[j].nSource {
			return ss[i].nSource < ss[j].nSource
		}
		if ss[i].nVer != ss[j].nVer {
			return ss[i].nVer < ss[j].nVer
		}
		if ss[i].confKey != ss[j].confKey {
			return ss[i].confKey < ss[j].confKey
		}
		if ss[i].nFrom != ss[j].nFrom {
			return ss[i].nFrom < ss[j].nFrom
		}
		return ss[i].nUntil < ss[j].nUntil
	})

	dst = append(dst, '[')
	for i := range ss {
		if i > 0 {
			dst = append(dst, ',')
		}
		var err error
		dst, err = appendCandidate(dst, ss[i].c)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, ']')
	return dst, nil
}

// confidenceSortKey returns a deterministic, byte-comparable key for a
// candidate's confidence, used ONLY as a tie-break when (value, source,
// source_version) collide. It must be a total, run-independent function of the
// float64 bit pattern so candidate order never depends on discovery order.
//
// For finite values it uses the same canonical encoding the serializer emits
// (so equal-confidence candidates that are otherwise identical remain true ties
// and serialize identically). Non-finite confidences (NaN/+/-Inf) are forbidden
// and will be rejected loudly by appendCandidate; here we still return a stable
// key derived from the raw bits so the comparator stays total and does not
// panic before the loud error is produced. The sentinel prefixes keep the three
// non-finite classes from colliding with any finite key.
func confidenceSortKey(f float64) string {
	if math.IsNaN(f) {
		return "\x00nan"
	}
	if math.IsInf(f, 1) {
		return "\x00+inf"
	}
	if math.IsInf(f, -1) {
		return "\x00-inf"
	}
	if f == 0 {
		return "0e0" // unify -0.0 and +0.0, matching appendFloat
	}
	return normalizeExponent(strconv.FormatFloat(f, 'e', -1, 64))
}

// appendCandidate appends one candidate object with fixed key order value,
// source, source_version (omit if empty), confidence (float), valid_from (omit
// if empty), valid_until (omit if empty) (B.7).
func appendCandidate(dst []byte, c contract.AmbiguityCandidate) ([]byte, error) {
	dst = append(dst, '{')

	dst = appendString(dst, "value")
	dst = append(dst, ':')
	dst = appendString(dst, c.Value)

	dst = append(dst, ',')
	dst = appendString(dst, "source")
	dst = append(dst, ':')
	dst = appendString(dst, c.Source)

	if c.SourceVersion != "" {
		dst = append(dst, ',')
		dst = appendString(dst, "source_version")
		dst = append(dst, ':')
		dst = appendString(dst, c.SourceVersion)
	}

	// confidence is always present (a float64 zero value is a real value, 0e0).
	dst = append(dst, ',')
	dst = appendString(dst, "confidence")
	dst = append(dst, ':')
	var err error
	dst, err = appendFloat(dst, c.Confidence)
	if err != nil {
		return nil, err
	}

	if c.ValidFrom != "" {
		dst = append(dst, ',')
		dst = appendString(dst, "valid_from")
		dst = append(dst, ':')
		dst = appendString(dst, c.ValidFrom)
	}
	if c.ValidUntil != "" {
		dst = append(dst, ',')
		dst = appendString(dst, "valid_until")
		dst = append(dst, ':')
		dst = appendString(dst, c.ValidUntil)
	}

	dst = append(dst, '}')
	return dst, nil
}

// appendValue appends an arbitrary field value in canonical JSON (B.5/B.6).
// This is the heart of the encoder for the open-typed Fields map[string]any.
// It is total over the supported type set and errors on anything else, so a
// normalization bug cannot silently produce a wrong-but-stable digest.
//
// Supported types and their canonical encoding:
//
//   - nil                          -> literal null (explicit null, B.6)
//   - bool                         -> true / false
//   - string                       -> NFC, JSON-escaped string
//   - all signed/unsigned ints     -> base-10 integer, no decimal/exponent
//   - float32 / float64            -> strconv 'e' shortest form (B.5.1)
//   - map[string]any               -> object, keys sorted by NFC bytes
//   - map[string]string            -> object, keys sorted by NFC bytes
//   - []any                        -> array, order preserved
//   - []string                     -> array, order preserved
//
// json.Number is supported: an integer-looking Number encodes as an integer,
// otherwise it is parsed as a float and encoded per the float policy.
func appendValue(dst []byte, v any) ([]byte, error) {
	switch x := v.(type) {
	case nil:
		// Explicit null: a schema-nullable asserted "no value" (B.6). Missing is
		// handled by omitting the key upstream, never by reaching here with nil.
		return append(dst, 'n', 'u', 'l', 'l'), nil

	case bool:
		if x {
			return append(dst, 't', 'r', 'u', 'e'), nil
		}
		return append(dst, 'f', 'a', 'l', 's', 'e'), nil

	case string:
		return appendString(dst, x), nil

	// Signed integers.
	case int:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int8:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int16:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int32:
		return strconv.AppendInt(dst, int64(x), 10), nil
	case int64:
		return strconv.AppendInt(dst, x, 10), nil

	// Unsigned integers.
	case uint:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint8:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint16:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint32:
		return strconv.AppendUint(dst, uint64(x), 10), nil
	case uint64:
		return strconv.AppendUint(dst, x, 10), nil

	// Floats.
	case float32:
		// Widen to float64 via its own shortest decimal so the value is the one
		// the float32 actually represents, then format under the float64 policy.
		f, _ := strconv.ParseFloat(strconv.FormatFloat(float64(x), 'g', -1, 32), 64)
		return appendFloat(dst, f)
	case float64:
		return appendFloat(dst, x)

	case json.Number:
		return appendJSONNumber(dst, x)

	// Maps. map[string]any is the common nested-object case; map[string]string
	// is supported as a convenience (units-like nested maps).
	case map[string]any:
		return appendObject(dst, x)
	case map[string]string:
		return appendStringMap(dst, x)

	// Slices. Arrays preserve semantic order (B.3); they are NOT sorted.
	case []any:
		return appendArray(dst, x)
	case []string:
		dst = append(dst, '[')
		for i, s := range x {
			if i > 0 {
				dst = append(dst, ',')
			}
			dst = appendString(dst, s)
		}
		return append(dst, ']'), nil

	default:
		return nil, fmt.Errorf("%w: %T", ErrUnsupportedType, v)
	}
}

// appendObject appends a JSON object for a map[string]any with keys sorted
// ascending by NFC UTF-8 bytes (B.3). Go map iteration order is never relied
// upon. Each value is recursively canonicalized.
//
// Two distinct source keys that differ only by Unicode composition normalize to
// the SAME NFC key. A canonical JSON object cannot carry two identical keys, and
// which value would "win" is Go map-iteration-order dependent — a
// non-determinism hazard AND a normalization bug (two logically distinct fields
// collided). Such a collision returns ErrDuplicateKey rather than emitting a
// duplicate key in an order-dependent position (complete-or-fail).
func appendObject(dst []byte, m map[string]any) ([]byte, error) {
	type kv struct {
		nKey string // NFC-normalized key, used for sorting and emission
		val  any
	}
	kvs := make([]kv, 0, len(m))
	for k, v := range m {
		kvs = append(kvs, kv{nKey: nfc(k), val: v})
	}
	// Sort by NFC key. sort.Slice (unstable) is safe ONLY because we reject any
	// NFC-equal key pair below; without that rejection an unstable sort would
	// order colliding keys non-deterministically (map-order leak into the hash).
	sort.Slice(kvs, func(i, j int) bool { return kvs[i].nKey < kvs[j].nKey })
	for i := 1; i < len(kvs); i++ {
		if kvs[i].nKey == kvs[i-1].nKey {
			return nil, fmt.Errorf("%w: %q", ErrDuplicateKey, kvs[i].nKey)
		}
	}

	dst = append(dst, '{')
	for i, e := range kvs {
		if i > 0 {
			dst = append(dst, ',')
		}
		dst = appendString(dst, e.nKey)
		dst = append(dst, ':')
		var err error
		dst, err = appendValue(dst, e.val)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, '}')
	return dst, nil
}

// appendArray appends a JSON array for a []any, preserving element order (B.3).
func appendArray(dst []byte, a []any) ([]byte, error) {
	dst = append(dst, '[')
	for i, v := range a {
		if i > 0 {
			dst = append(dst, ',')
		}
		var err error
		dst, err = appendValue(dst, v)
		if err != nil {
			return nil, err
		}
	}
	dst = append(dst, ']')
	return dst, nil
}

// appendJSONNumber encodes a json.Number. If it parses as an integer it is
// emitted as an integer (B.5.1: a semantically-integer field is an integer,
// not a float); otherwise it is parsed as a float64 and emitted under the
// float policy. This lets a connector that decodes source JSON with
// json.Decoder.UseNumber preserve the integer-vs-float distinction.
func appendJSONNumber(dst []byte, n json.Number) ([]byte, error) {
	s := string(n)
	if iv, err := strconv.ParseInt(s, 10, 64); err == nil {
		return strconv.AppendInt(dst, iv, 10), nil
	}
	if uv, err := strconv.ParseUint(s, 10, 64); err == nil {
		return strconv.AppendUint(dst, uv, 10), nil
	}
	f, err := strconv.ParseFloat(s, 64)
	if err != nil {
		return nil, fmt.Errorf("%w: invalid json.Number %q", ErrUnsupportedType, s)
	}
	return appendFloat(dst, f)
}

// appendFloat appends a float64 under the strict float policy (B.5.1):
//
//   - NaN / +/-Inf are forbidden -> ErrNonFiniteFloat.
//   - negative zero is canonicalized to positive zero, emitted "0e0".
//   - otherwise strconv.FormatFloat(f, 'e', -1, 64) gives the shortest
//     round-tripping mantissa in scientific form; the exponent is then
//     re-normalized to a single sign and no leading zeros (e.g. "1.5e+02" ->
//     "1.5e2", "1e-07" -> "1e-7").
func appendFloat(dst []byte, f float64) ([]byte, error) {
	if math.IsNaN(f) || math.IsInf(f, 0) {
		return nil, ErrNonFiniteFloat
	}
	// Canonicalize -0.0 (and any zero) to "0e0". math.Signbit distinguishes -0.0
	// from +0.0; both must serialize identically.
	if f == 0 {
		return append(dst, '0', 'e', '0'), nil
	}
	s := strconv.FormatFloat(f, 'e', -1, 64)
	return append(dst, normalizeExponent(s)...), nil
}

// normalizeExponent rewrites a strconv 'e'-form float string so the exponent
// carries an explicit sign and no leading zeros (B.5.1). strconv emits e.g.
// "1.5e+02", "1e-07", "3e+00"; this yields "1.5e2", "1e-7", "3e0". The mantissa
// (everything up to and including 'e') is left untouched.
func normalizeExponent(s string) string {
	// Find the 'e'. strconv 'e' form always contains exactly one lowercase 'e'.
	ei := -1
	for i := 0; i < len(s); i++ {
		if s[i] == 'e' {
			ei = i
			break
		}
	}
	if ei < 0 {
		// Should not happen for 'e' form, but be total: return unchanged.
		return s
	}
	mantissa := s[:ei]
	exp := s[ei+1:]

	neg := false
	switch {
	case len(exp) > 0 && exp[0] == '+':
		exp = exp[1:]
	case len(exp) > 0 && exp[0] == '-':
		neg = true
		exp = exp[1:]
	}
	// Strip leading zeros from the exponent digits (but keep at least one).
	i := 0
	for i < len(exp)-1 && exp[i] == '0' {
		i++
	}
	exp = exp[i:]

	var b []byte
	b = append(b, mantissa...)
	b = append(b, 'e')
	if neg && exp != "0" { // "-0" exponent never arises (zero handled earlier)
		b = append(b, '-')
	}
	b = append(b, exp...)
	return string(b)
}

// nfc returns the Unicode NFC normalization of s (B.4). It is applied to every
// key and string value before sorting and hashing, so two inputs that differ
// only by Unicode composition (NFC vs NFD) produce identical canonical bytes.
// norm.NFC.String is idempotent: nfc(nfc(s)) == nfc(s).
func nfc(s string) string {
	return norm.NFC.String(s)
}

// appendString appends a string value as canonical JSON (B.4/B.5): the string
// is NFC-normalized, wrapped in double quotes, and escaped with EXACTLY the
// JSON-required set — '"' and '\' get their short escapes; the C0 controls
// U+0000..U+001F use short escapes where defined (\b \t \n \f \r) and lowercase
// \u00xx otherwise. '/' is NOT escaped. Non-ASCII is emitted as raw NFC UTF-8
// bytes (no \uXXXX escaping).
func appendString(dst []byte, s string) []byte {
	s = nfc(s)
	dst = append(dst, '"')
	// Iterate over bytes. UTF-8 multi-byte sequences are all >= 0x80, never in
	// the escaped C0 range or equal to '"'/'\', so copying them verbatim is
	// correct and emits raw NFC UTF-8 (no \u escaping of non-ASCII).
	for i := 0; i < len(s); i++ {
		c := s[i]
		switch {
		case c == '"':
			dst = append(dst, '\\', '"')
		case c == '\\':
			dst = append(dst, '\\', '\\')
		case c == '\b':
			dst = append(dst, '\\', 'b')
		case c == '\t':
			dst = append(dst, '\\', 't')
		case c == '\n':
			dst = append(dst, '\\', 'n')
		case c == '\f':
			dst = append(dst, '\\', 'f')
		case c == '\r':
			dst = append(dst, '\\', 'r')
		case c < 0x20:
			// Other C0 control characters -> \u00xx, lowercase hex.
			const hexdig = "0123456789abcdef"
			dst = append(dst, '\\', 'u', '0', '0', hexdig[c>>4], hexdig[c&0xf])
		default:
			dst = append(dst, c)
		}
	}
	dst = append(dst, '"')
	return dst
}
