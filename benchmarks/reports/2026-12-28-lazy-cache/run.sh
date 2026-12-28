#!/usr/bin/env bash
# Run from the repository root with a release local_cache binary.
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
for n in 2047 2048 2049; do
    edges+=(--case "lazy,$n,256,2048")
done
for n in 1015 1016 1017; do
    edges+=(--case "lazy,$n,4096,1536")
done
sample boundaries "${edges[@]}"

for shape in 2150,0 10000,4096 100000,256 100000,1024; do
    eager="planned-all,$shape,1536"
    lazy="lazy,$shape,1536"
    pairs=1
    if [[ $shape == 2150,0 ]]; then
        pairs=3
    fi
    for ((i=1; i<=pairs; i++)); do
        sample "$shape-$i-forward" --case "$eager" --case "$lazy"
        sample "$shape-$i-reverse" --case "$lazy" --case "$eager"
    done
    sample "$shape-heap" --allocations --case "$eager" --case "$lazy"
done

# Compare commit writes against ordinary input-order publication.
sample order-forward --case cache,100000,256,1536 --case lazy,100000,256,1536
sample order-reverse --case lazy,100000,256,1536 --case cache,100000,256,1536

# Repeat the original large workload to check the timing spread.
for i in 2 3; do
    sample "100000,256-$i-forward" --case planned-all,100000,256,1536 --case lazy,100000,256,1536
    sample "100000,256-$i-reverse" --case lazy,100000,256,1536 --case planned-all,100000,256,1536
done
