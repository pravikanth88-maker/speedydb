#!/usr/bin/env bash
# Phase 2, S1 (docs/PLAN_PHASE2_STORAGE.md): our blocks against Vortex on ClickBench columns.
# Builds with the probe feature in the quick profile, runs its unit test, then the probe.
# Results: bench_results/v2/<computer>/probe_storage.txt and probe.json.
set -euo pipefail
export MSYS_NO_PATHCONV=1
OUT=bench_results/v2/$(hostname); mkdir -p "$OUT"
SRC="$(pwd -W 2>/dev/null || pwd)"
TABLE=${TABLE:-/work/hits_codes}
COLS=${COLS:-ResolutionWidth,AdvEngineID,RegionID,CounterID,UserID,EventTime,SearchEngineID,IsRefresh,WatchID,ClientIP}
D=(docker run --rm -v "$SRC":/src -v speedydb-target:/target -v speedydb-cargo:/usr/local/cargo/registry -v speedydb-bench:/work -w /src
   -e CARGO_TARGET_DIR=/target/probe -e CARGO_PROFILE_RELEASE_LTO=false -e CARGO_PROFILE_RELEASE_CODEGEN_UNITS=16)
"${D[@]}" speedydb-test:vortex cargo test --release --features probe --bin speedydb blocks_give_the_plain_answers
"${D[@]}" speedydb-test:vortex cargo build --release --features probe
"${D[@]}" speedydb-test:vortex bash -c "rm -rf /work/probe && /target/probe/release/speedydb probe-storage $TABLE /work/probe --cols $COLS ${PROBE_ARGS:-} && cp /work/probe/probe.json /src/$OUT/probe.json" | tee "$OUT/probe_storage.txt"
