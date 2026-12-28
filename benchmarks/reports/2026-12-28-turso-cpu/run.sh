#!/usr/bin/env bash
# From the repository root, pass the baseline binary, candidate binary and output directory.
set -euo pipefail
baseline=$1
candidate=$2
output=$3
mkdir -p "$output"
sample() {
    local group=$1
    shift
    python3 -m benchmarks.cli run local-cache --probe-binary "$candidate" \
        --output "$output/$group.json" "$@"
}
model=cache,2150,0,1536
sample lookup --case lookup,2048,768,1 --repetitions 10
compare() {
    local group=$1
    shift
    sample "$group" --baseline-binary "$baseline" --recent-trim --case "$model" "$@"
}
compare evaluator --repetitions 10
compare allocations --repetitions 2 --allocations
compare sync --repetitions 2 --trace-sync
compare pressure --repetitions 4 --pressure
# The follow-up group ran with less background CPU load on the original host.
compare repeat --repetitions 20
# Run this group separately when background CPU load is low.
compare quiet --repetitions 10
