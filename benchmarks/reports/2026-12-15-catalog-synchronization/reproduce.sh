#!/usr/bin/env bash
# Run from the repository root in the development environment.
set -euo pipefail
report="$PWD/benchmarks/reports/2026-12-15-catalog-synchronization"
work=$(mktemp -d)
echo "Binaries and samples in $work"
for variant in before after; do
    rev=c34cd105361392f5b32bf8cd43722e0ca721c6a9
    jobs=7
    if [[ $variant == after ]]; then
        rev=9c19705877c17e1eb4da185d1a6d8e64e2fd9f3d
        jobs=4
    fi
    mkdir "$work/$variant"
    git archive "$rev" | tar -xf - -C "$work/$variant"
    (
        cd "$work/$variant"
        if [[ $variant == before ]]; then
            gzip -dc "$report/baseline-tests.patch.gz" | git apply
        fi
        gzip -dc "$report/Cargo.lock.gz" > Cargo.lock
        CARGO_TARGET_DIR="$PWD/target" CARGO_PROFILE_RELEASE_CODEGEN_UNITS=256 cargo test --release --locked \
            -j "$jobs" --config 'profile.release.package.turso_core.opt-level=1' \
            -p casita --no-default-features --features native --lib --no-run
        cp "$(find target/release/deps -name 'casita-*' -type f -executable)" \
            "$work/probe-$variant"
    )
done

run_batch() {
    local suite=$1 batch=$2 pairs=$3 cpus=$4
    shift 4
    mkdir -p "$work/$batch"
    for ((pair=0; pair<=pairs; pair++)); do
        order=(before after)
        if (( pair % 2 == 0 )); then order=(after before); fi
        for variant in "${order[@]}"; do
            taskset -c "$cpus" python3 -m benchmarks.cli run "$suite" \
                --probe-binary "$work/probe-$variant" "$@" --repetitions 1 \
                --output "$work/$batch/$suite-$pair-$variant.json"
        done
    done
}

run_batch catalog-synchronization samples 8 2 --entries 65536 --iterations 100
run_batch concurrent-publication samples 8 2-5 --files 4 --depth 8
run_batch concurrent-publication confirm 24 2-5 --files 4 --depth 8
run_batch catalog-synchronization confirm 8 2 --entries 65536 --iterations 100
