#!/bin/bash
# Sets up a new machine to build, test and measure SpeedyDB V2. Safe to run again: finished
# steps are skipped. Needs: git, Docker (at least 12 GB of memory for it), 100 GB of free disk.
#   git clone https://github.com/pravikanth88-maker/speedydb && cd speedydb
#   bash scripts/v2/home_setup.sh          (Windows: in Git Bash)
set -euo pipefail
export MSYS_NO_PATHCONV=1
cd "$(dirname "$0")/../.."
SRC=$(pwd -W 2>/dev/null || pwd)
run() { docker run --rm -v "$SRC":/src -v speedydb-target:/target -v speedydb-cargo:/usr/local/cargo/registry -v speedydb-bench:/work -w /src "$@"; }
step() { echo; echo "== $1 ($(date +%T))"; }

step "1/6 test image"
docker image inspect speedydb-test:vortex >/dev/null 2>&1 || docker build -f docker/Dockerfile.test -t speedydb-test:vortex .
docker image inspect speedydb-test:dbg >/dev/null 2>&1 || printf 'FROM speedydb-test:vortex\nRUN apt-get update -q && apt-get install -y -q --no-install-recommends gdb && rm -rf /var/lib/apt/lists/*\n' | docker build -t speedydb-test:dbg -

step "2/6 V2 build"
run -e CARGO_TARGET_DIR=/target/live speedydb-test:vortex cargo build --release

step "3/6 V1 build (tag v1.0.0), to compare with"
run speedydb-test:vortex bash -c '
  [ -x /target/v1/speedydb ] && exit 0
  git config --global --add safe.directory "*"
  git -C /src rev-parse -q --verify v1.0.0 > /dev/null || { echo "no tag v1.0.0 here: skipped"; exit 0; }
  git config --global --add safe.directory "*"
  rm -rf /tmp/v1 && git clone -q /src /tmp/v1 && cd /tmp/v1 && git checkout -q v1.0.0
  CARGO_TARGET_DIR=/target/v1build cargo build --release && mkdir -p /target/v1 && cp /target/v1build/release/speedydb /target/v1/'

step "4/6 ClickBench data (14 GB download)"
run speedydb-test:vortex bash -c '
  mkdir -p /work/parquet && cd /work/parquet
  [ -f hits.parquet ] || { curl -fL -C - -o hits.part https://datasets.clickhouse.com/hits_compatible/hits.parquet && mv hits.part hits.parquet; }
  ls -l hits.parquet'

step "5/6 the same rows sorted, for DuckDB and SpeedyDB"
run speedydb-test:vortex python3 scripts/v2/prepare_hits.py

[ "${1:-}" = --no-tests ] && exit 0
step "6/6 tests"
bash scripts/v2/test_and_measure.sh tests
echo; echo "Ready. Measure with: bash scripts/v2/test_and_measure.sh measure"
