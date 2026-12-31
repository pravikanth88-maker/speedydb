#!/usr/bin/env bash
# Live dashboard launcher.
# Usage: bash demo/run_demo.sh /path/to/hits_M.spdb [port] [ingest rows/s]
# The server serves the dashboard itself at http://127.0.0.1:<port>/ (same origin, so no
# --allow-origin is needed). Paste the reader token from <file>.tokens into the page.
# With an ingest rate, the server appends simulated rows (copies of random rows with new
# timestamps) while the page is open. Live rows are kept in memory only.
set -euo pipefail
FILE="${1:?usage: run_demo.sh <file.spdb> [port] [ingest rows/s]}"
PORT="${2:-8080}"
RATE="${3:-}"
echo "Open http://127.0.0.1:${PORT}/ once the table has loaded."
echo "Reader token: the 'reader' line of ${FILE}.tokens (created mode 0600 on first run)."
EXTRA=()
if [ -n "$RATE" ]; then EXTRA=(--simulate-ingest "$RATE"); fi
exec ./target/release/speedydb serve "$FILE" --http "127.0.0.1:${PORT}" "${EXTRA[@]}"
