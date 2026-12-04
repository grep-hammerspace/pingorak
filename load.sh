#!/usr/bin/env bash
# Load test: N workers each loop curl as fast as possible for DURATION seconds.
# Every curl call sends BATCH POSTs over up to CONC reused connections
# (--parallel + a URL range), so process start-up cost is amortised.
#
# Usage: ./load.sh [duration_s] [workers] [conc_per_worker] [url]
#        BATCH=5000 ./load.sh 30 8 64

DURATION="${1:-30}"
WORKERS="${2:-4}"
CONC="${3:-50}"
URL="${4:-http://localhost:6188/hello}"
BATCH="${BATCH:-2000}"

out="$(mktemp -d)"
trap 'rm -rf "$out"' EXIT
trap 'kill $(jobs -p) 2>/dev/null; echo; echo "interrupted"; exit 130' INT TERM

echo "load: ${DURATION}s, ${WORKERS} workers x ${CONC} conns, batch ${BATCH} -> ${URL}"

worker() {
  local end=$((SECONDS + DURATION))
  while ((SECONDS < end)); do
    curl -s --out-null --parallel --parallel-immediate --parallel-max "$CONC" \
      -w '%{http_code}\n' \
      -H 'Content-Type: application/json' \
      -d '{"msg":"load test body"}' \
      "${URL}?n=[1-${BATCH}]"
  done >"$out/w$1"
}

start=$(date +%s.%N)
for i in $(seq 1 "$WORKERS"); do worker "$i" & done
wait
elapsed=$(awk -v s="$start" -v e="$(date +%s.%N)" 'BEGIN { print e - s }')

cat "$out"/w* | awk -v t="$elapsed" '
  { n++; c[$1]++ }
  END {
    printf "requests: %d in %.1fs = %.0f req/s\n", n, t, n / t
    for (k in c) printf "  status %s: %d\n", k, c[k]
  }'
