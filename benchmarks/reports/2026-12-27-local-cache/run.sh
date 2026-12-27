#!/usr/bin/env bash
# From the repository root, pass the baseline binary, candidate binary and output directory.
set -eu
baseline=$1
candidate=$2
output=$3
mkdir -p "$output"
run_sample() {
    local group=$1
    shift
    echo "$(date -u) $group"
    python3 -m benchmarks.cli run local-cache --probe-binary "$candidate" --baseline-binary "$baseline" --output "$output/$group.json" "$@"
}
model=cache,2150,0,1536
python3 -m benchmarks.cli run local-cache --probe-binary "$candidate" --output "$output/sql.json" --case sql,2048,768,1 --repetitions 4
run_sample evaluator --case "$model" --repetitions 10
run_sample sync --case "$model" --trace-sync --repetitions 3
run_sample pressure --case "$model" --pressure --repetitions 4
run_sample pressure-sync --case "$model" --pressure --trace-sync --repetitions 2
run_sample concurrent --case threads,256,256,1 --case processes,256,256,1 --case transition,65,256,65 --repetitions 3
run_sample contention --case threads,256,256,1 --case processes,256,256,1 --repetitions 8
run_sample large-values --case cache,100,16384,1536 --repetitions 6
run_sample scale-sync --case cache,100000,256,1536 --trace-sync --repetitions 1
# Run the lower-cpu group when the machine is lightly loaded.
run_sample lower-cpu --case "$model" --trace-sync --repetitions 6
run_sample check-final --case "$model" --repetitions 4
run_sample check-processes --case processes,256,256,1 --recent-trim --repetitions 8
