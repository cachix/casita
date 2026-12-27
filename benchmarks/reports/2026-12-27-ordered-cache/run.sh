#!/usr/bin/env bash
# Run from the repository root with a release local_cache binary and a new output directory.
set -euo pipefail
binary=$1
output=$2
mkdir -p "$output"
sample() {
    local group=$1
    shift
    python3 -m benchmarks.cli run local-cache --probe-binary "$binary" \
        --output "$output/$group.json" --repetitions 1 "$@"
}
edges=()
for mode in planned planned-all; do
    for n in 2047 2048 2049; do
        edges+=(--case "$mode,$n,256,2048")
    done
    for n in 1015 1016 1017; do
        edges+=(--case "$mode,$n,4096,1536")
    done
done
sample boundaries "${edges[@]}"
for rows in 2150 10000 100000 2150-{2..5}; do
    case "$rows" in
        2150*) params=2150,0,1536 ;;
        *) params="$rows,256,1536" ;;
    esac
    sample "$rows-forward" --case "cache,$params" --case "planned,$params" \
        --case "planned-all,$params"
    sample "$rows-reverse" --case "planned-all,$params" --case "planned,$params" \
        --case "cache,$params"
done
