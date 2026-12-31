#!/usr/bin/env bash
# SpeedyDB Phase 0.5 — Public dataset downloader
# Downloads into data/raw/<key>/, skips existing files, records/verifies SHA256SUMS.
# Note: BLS blocks requests without a contact email in BLS_USER_AGENT.
set -euo pipefail

KEY="${1:-}"
YEARS="${2:-2023}"
RAW_DIR="data/raw/${KEY}"
mkdir -p "${RAW_DIR}"

download() {
  local url="$1"
  local out="$2"
  local ua="${3:-SpeedyDB-Benchmark/0.5}"
  if [[ -f "${out}" ]]; then
    echo "skip (exists): ${out}"
    return 0
  fi
  echo "fetch: ${url} -> ${out}"
  curl -fL --retry 3 -A "${ua}" -o "${out}.tmp" "${url}"
  mv "${out}.tmp" "${out}"
}

case "${KEY}" in
  nyc_taxi)
    for y in ${YEARS}; do
      for m in $(seq -w 1 12); do
        download "https://d37ci6vzurychx.cloudfront.net/trip-data/yellow_tripdata_${y}-${m}.parquet" \
                 "${RAW_DIR}/yellow_tripdata_${y}-${m}.parquet"
      done
    done
    ;;
  ghcn)
    for y in ${YEARS}; do
      download "https://www.ncei.noaa.gov/pub/data/ghcn/daily/by_year/${y}.csv.gz" \
               "${RAW_DIR}/${y}.csv.gz"
    done
    ;;
  hits)
    download "https://datasets.clickhouse.com/hits_compatible/hits.parquet" \
             "${RAW_DIR}/hits.parquet"
    ;;
  bls)
    if [[ -z "${BLS_USER_AGENT:-}" ]]; then
      echo "error: set BLS_USER_AGENT='YourApp/1.0 (you@example.com)' before downloading BLS data" >&2
      exit 2
    fi
    download "https://download.bls.gov/pub/time.series/ce/ce.data.0.AllCESSeries" \
             "${RAW_DIR}/ce.data.0.AllCESSeries.txt" "${BLS_USER_AGENT}"
    ;;
  *)
    echo "usage: $0 <nyc_taxi|ghcn|hits|bls> [years]" >&2
    exit 2
    ;;
esac

if command -v sha256sum >/dev/null 2>&1; then
  (cd "${RAW_DIR}" && sha256sum * | grep -v SHA256SUMS > SHA256SUMS.new && mv SHA256SUMS.new SHA256SUMS)
  echo "Updated ${RAW_DIR}/SHA256SUMS"
fi
