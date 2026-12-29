#!/usr/bin/env bash
# Run from the repository root with baseline and candidate local_cache binaries.
set -euo pipefail
baseline=$1
candidate=$2
output=$3
mkdir -p "$output"
sample() {
    local group=$1
    shift
    python3 -m benchmarks.cli run local-cache --recent-trim \
        --baseline-binary "$baseline" --probe-binary "$candidate" \
        --output "$output/$group.json" "$@"
}
model=refresh,2150,0,22
sample sync --case "$model" --repetitions 2 --trace-sync
sample refresh --case "$model" --repetitions 10
sample pressure --case "$model" --repetitions 4 --pressure
sample limits --repetitions 2 \
    --case refresh,100,0,1 --case refresh,100,0,2 --case refresh,100,0,3 \
    --case refresh,2150,0,31 --case refresh,2150,0,32 --case refresh,2150,0,33 \
    --case refresh,2150,4096,22
sample evaluator --case cache,2150,0,1536 --repetitions 6
sample writers --case processes,22,256,1 --case threads,22,256,1 --repetitions 8
sample repeat --case "$model" --case cache,2150,0,1536 --repetitions 10
sample allocations --case "$model" --repetitions 2 --allocations
python3 -m benchmarks.cli run local-cache --probe-binary "$candidate" --case sql,2048,768,1 \
    --repetitions 2 --output "$output/boundaries.json"
if [[ $# -ge 4 ]]; then
    # Compare only the checkpoint limit, holding the cache write path fixed.
    baseline=$candidate
    candidate=$4
    sample checkpoint-sync --case "$model" --case cache,2150,0,1536 --repetitions 2 --trace-sync
    sample checkpoint --case "$model" --case cache,2150,0,1536 --repetitions 6
    sample checkpoint-pressure --case "$model" --repetitions 4 --pressure
    sample checkpoint-held --case held,10000,0,256 --repetitions 2
fi
# Run separately when background CPU load is low on the same host.
baseline=$1
candidate=$2
sample lower-load --case "$model" --case cache,2150,0,1536 --repetitions 10
