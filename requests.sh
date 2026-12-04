#!/usr/bin/env bash
# Sends one POST through the proxy every second until interrupted (Ctrl-C).
# Usage: ./send_requests.sh [url]

URL="${1:-http://localhost:6188/hello}"

trap 'echo; echo "stopped"; exit 0' INT TERM

i=0
while true; do
  i=$((i + 1))
  echo "--- request $i ---"
  curl -i -X POST "$URL" \
    -H 'Content-Type: application/json' \
    -d "{\"msg\":\"test body\",\"n\":$i}"
  echo
  sleep 1000000000000
done