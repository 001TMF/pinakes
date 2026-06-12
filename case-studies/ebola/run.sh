#!/usr/bin/env bash
# Flagship reproducibility demo — complete, deterministic, offline-verifiable
# retrieval of complete-genome RECORDS for Zaire ebolavirus from NCBI Virus
# (dataset_report metadata + accessions, not nucleotide sequences).
#
# Runs entirely against the committed, pinned snapshot in ./state — no network.
set -euo pipefail

cd "$(dirname "$0")/../.."                 # repo root
export PATH="$PATH:/opt/homebrew/bin"

# The content-addressed pin this demo is frozen at (NCBI datasets version 18.30.1).
PIN="sha256:b1983c09cd5c70137db4724494d2efaf263baa88c795b4ff1a457ba82fe72f90"
FILTERS=(--filters organism_taxon_id:eq:186538
         --filters complete_only:eq:true
         --filters released_since:gte:2023-01-01)

hash_of() { python3 -c "import json,sys;print(json.load(open(sys.argv[1]))['manifest']['logical_record_hash'])" "$1"; }

echo "» building pinakes"
go build -o ./pinakes ./cmd/pinakes
export PINAKES_STATE_ROOT="$PWD/case-studies/ebola/state"   # the committed, pinned snapshot

echo
echo "» 1. the source — CC0, L2, materializable (a pinned snapshot is byte-reproducible)"
./pinakes catalog | python3 -c "import json,sys
for s in json.load(sys.stdin)['sources']:
    if s['source_id']=='ncbi-virus': print('    ', s['source_id'],'| maturity', s['maturity'],'|', s['license']['spdx'])"

echo
echo "» 2. the pinned query → result A   (served from the snapshot; no network)"
./pinakes search --source-id ncbi-virus "${FILTERS[@]}" --snapshot-version "$PIN" > /tmp/ebola_a.json
python3 -c "import json;m=json.load(open('/tmp/ebola_a.json'))['manifest'];print('     completeness:', m['completeness'])"

echo
echo "» 3. the SAME pinned query → result B   (identical query, identical bytes)"
./pinakes search --source-id ncbi-virus "${FILTERS[@]}" --snapshot-version "$PIN" > /tmp/ebola_b.json
A=$(hash_of /tmp/ebola_a.json); B=$(hash_of /tmp/ebola_b.json)
echo "     A = $A"
echo "     B = $B"
if [ "$A" = "$B" ]; then echo "     ✓ byte-identical"; else echo "     ✗ DIVERGED"; exit 1; fi

echo
echo "» 4. verify offline — re-derives the manifest from the pinned RAW snapshot"
if ./pinakes verify --manifest @case-studies/ebola/manifest.json; then
  echo "     ✓ verified — the result is provably exactly what the manifest claims"
else
  echo "     ✗ verify failed"; exit 1
fi
