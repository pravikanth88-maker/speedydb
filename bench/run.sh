#!/bin/bash
# One command for builds, tests and benchmarks, in Docker: see bench/run.py for the commands.
#   bash bench/run.sh smoke
#   bash bench/run.sh ingest --var base: --var d80:SPEEDYDB_DELAY_FROM=0.8 --runs 3
#   bash bench/run.sh ab --rev HEAD~1 --runs 3
#   bash bench/run.sh dash
#   bash bench/run.sh crash
# Results and logs: /work/runs/<time>-<command>/ on the speedydb-bench volume (path printed).
set -e
cd "$(dirname "$0")/.."
if ! docker image inspect speedydb-test:dbg >/dev/null 2>&1; then
  docker build -q -t speedydb-test:dbg -f bench/docker/Dockerfile.dbg bench/docker >/dev/null
fi
MSYS_NO_PATHCONV=1 docker run --rm --init --cap-add=SYS_PTRACE \
  -v "$(pwd -W 2>/dev/null || pwd)":/src -v speedydb-target:/target -v speedydb-cargo:/usr/local/cargo/registry \
  -v speedydb-bench:/work -w /src -e PYTHONUNBUFFERED=1 $(env | grep -o "^SPEEDYDB_[A-Z_]*" | sed "s/^/-e /" | tr "\n" " ") speedydb-test:dbg python3 bench/run.py "$@" 2>&1 | grep -v XDG
