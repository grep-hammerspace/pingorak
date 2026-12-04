#!/usr/bin/env bash
# Benchmarks the proxy with oha in three setups and prints a comparison:
#
#   direct       oha -> echo server            (baseline: the best possible)
#   proxy        oha -> proxy -> echo server   (Kafka running)
#   proxy-nokafka  same, with the Kafka container stopped
#
# Each setup runs once per body size. The script starts its own release-build
# echo server and proxy on spare ports (so it doesn't touch anything already
# running), pins them to separate CPU cores, and stops them when done.
#
# Usage: ./bench.sh [duration] [connections]
#   DURATION/CONNS can also be set as env vars. Other settings:
#   LOAD_HOST=user@host    run oha on another machine over ssh, using all its
#                          cores (needs oha installed there and key-based ssh)
#   TARGET_IP=192.168.1.x  this machine's address as the load host should reach
#                          it (default: detected over the ssh connection)
#   BODIES="0 1024 65536"  request body sizes in bytes (0 = GET, no body)
#   RATE=20000             fixed request rate per second (default: as fast as possible)
#   SETUPS="direct proxy proxy-nokafka"
#   PROXY_CPUS=0-3 OHA_CPUS=4-5 ECHO_CPUS=6-7  (with LOAD_HOST: PROXY_CPUS=0-5)
#   KAFKA_CONTAINER=kafka KAFKA_TOPIC=proxy.requests

set -euo pipefail
cd "$(dirname "$0")"

DURATION="${1:-${DURATION:-20s}}"
CONNS="${2:-${CONNS:-100}}"
BODIES="${BODIES:-0 1024 65536}"
RATE="${RATE:-}"
LOAD_HOST="${LOAD_HOST:-}"
SETUPS="${SETUPS:-direct proxy proxy-nokafka}"
# With a remote load generator, the cores oha used go to the proxy instead.
if [[ -n "$LOAD_HOST" ]]; then PROXY_CPUS="${PROXY_CPUS:-0-5}"; else PROXY_CPUS="${PROXY_CPUS:-0-3}"; fi
OHA_CPUS="${OHA_CPUS:-4-5}"
ECHO_CPUS="${ECHO_CPUS:-6-7}"
KAFKA_CONTAINER="${KAFKA_CONTAINER:-kafka}"
KAFKA_TOPIC="${KAFKA_TOPIC:-proxy.requests}"

ECHO_PORT=18080
PROXY_PORT=16188

local_tools=(jq taskset podman)
[[ -z "$LOAD_HOST" ]] && local_tools+=(oha)
for tool in "${local_tools[@]}"; do
  command -v "$tool" >/dev/null || { echo "missing: $tool" >&2; exit 1; }
done

out="bench-results/$(date +%Y%m%d-%H%M%S)"
mkdir -p "$out"

if [[ -n "$LOAD_HOST" ]]; then
  # One ssh connection, reused by every later ssh call.
  ssh_opts=(-o ControlMaster=auto -o ControlPersist=120
            -o "ControlPath=${XDG_RUNTIME_DIR:-/tmp}/bench-ssh-%C")
  rsh() { ssh "${ssh_opts[@]}" "$LOAD_HOST" "$@"; }

  rsh 'command -v oha >/dev/null' || {
    echo "oha not found on $LOAD_HOST (install: cargo install oha, or a release binary" \
      "from https://github.com/hatoo/oha/releases, somewhere on its PATH)" >&2
    exit 1
  }
  # The address the load host's ssh session came from is this machine's
  # address on the network they share.
  TARGET_IP="${TARGET_IP:-$(rsh 'echo ${SSH_CLIENT%% *}')}"
  if [[ "$TARGET_IP" == 100.* ]]; then
    echo "warning: $TARGET_IP looks like a Tailscale address; that adds VPN overhead." \
      "Set TARGET_IP to this machine's LAN address to bypass it." >&2
  fi
  rdir=$(rsh 'mktemp -d')
  BIND_IP=0.0.0.0
else
  TARGET_IP=127.0.0.1
  BIND_IP=127.0.0.1
fi
ECHO_ADDR="$TARGET_IP:$ECHO_PORT"
PROXY_ADDR="$TARGET_IP:$PROXY_PORT"

echo "building release binaries..."
cargo build --release --quiet
cargo build --release --quiet --example echo_server

pids=()
kafka_was_stopped=0
cleanup() {
  # SIGINT: Pingora treats SIGTERM as a graceful shutdown with a 300s grace
  # period, but SIGINT as a fast one. SIGKILL anything still left after 5s.
  for p in "${pids[@]}"; do kill -INT "$p" 2>/dev/null || true; done
  for _ in $(seq 50); do
    alive=0
    for p in "${pids[@]}"; do kill -0 "$p" 2>/dev/null && alive=1; done
    ((alive)) || break
    sleep 0.1
  done
  for p in "${pids[@]}"; do kill -KILL "$p" 2>/dev/null || true; done
  wait 2>/dev/null || true
  if [[ -n "$LOAD_HOST" ]]; then
    rsh "rm -rf '$rdir'" 2>/dev/null || true
    ssh "${ssh_opts[@]}" -O exit "$LOAD_HOST" 2>/dev/null || true
  fi
  if ((kafka_was_stopped)); then
    echo "restarting kafka..."
    podman start "$KAFKA_CONTAINER" >/dev/null
  fi
}
trap cleanup EXIT

wait_for_port() {
  for _ in $(seq 50); do
    (echo >"/dev/tcp/${1%:*}/${1#*:}") 2>/dev/null && return 0
    sleep 0.1
  done
  echo "nothing listening on $1" >&2
  exit 1
}

# Sum of the latest offsets across all partitions = messages in the topic.
topic_offset() {
  podman exec "$KAFKA_CONTAINER" /opt/kafka/bin/kafka-get-offsets.sh \
    --bootstrap-server localhost:9092 --topic "$KAFKA_TOPIC" 2>/dev/null |
    awk -F: '{ s += $3 } END { print s + 0 }'
}

taskset -c "$ECHO_CPUS" target/release/examples/echo_server "$BIND_IP:$ECHO_PORT" \
  >"$out/echo.log" 2>&1 &
pids+=($!)
wait_for_port "127.0.0.1:$ECHO_PORT"

# The proxy always reaches the echo server over loopback.
LISTEN_ADDR="$BIND_IP:$PROXY_PORT" UPSTREAM_HOST=127.0.0.1 UPSTREAM_PORT="$ECHO_PORT" \
  KAFKA_TOPIC="$KAFKA_TOPIC" RUST_LOG="${RUST_LOG:-info}" \
  taskset -c "$PROXY_CPUS" target/release/pingora-kafka-proxy >"$out/proxy.log" 2>&1 &
pids+=($!)
wait_for_port "127.0.0.1:$PROXY_PORT"

if [[ -n "$LOAD_HOST" ]]; then
  for port in "$ECHO_PORT" "$PROXY_PORT"; do
    rsh "timeout 3 bash -c 'echo > /dev/tcp/$TARGET_IP/$port'" 2>/dev/null || {
      echo "$LOAD_HOST can't reach $TARGET_IP:$port (firewall? wrong TARGET_IP?)" >&2
      exit 1
    }
  done
fi

echo "results -> $out"
echo "duration $DURATION, $CONNS connections${RATE:+, $RATE req/s}, proxy on cpus $PROXY_CPUS"
echo "load from ${LOAD_HOST:-this machine (oha on cpus $OHA_CPUS)} -> $TARGET_IP"
echo

fmt='%-14s %7s %9s %8s %8s %8s %9s %7s %10s\n'
printf "$fmt" setup body sent req/s p50_ms p99_ms p99.9_ms errors kafka_msgs | tee "$out/summary.txt"
for setup in $SETUPS; do
  case "$setup" in
    direct) url="http://$ECHO_ADDR/bench" ;;
    proxy)
      url="http://$PROXY_ADDR/bench"
      if ((kafka_was_stopped)); then podman start "$KAFKA_CONTAINER" >/dev/null; kafka_was_stopped=0; sleep 5; fi
      ;;
    proxy-nokafka)
      url="http://$PROXY_ADDR/bench"
      podman stop "$KAFKA_CONTAINER" >/dev/null
      kafka_was_stopped=1
      ;;
    *) echo "unknown setup: $setup" >&2; exit 1 ;;
  esac

  for body in $BODIES; do
    args=(-z "$DURATION" -c "$CONNS" --no-tui --output-format json)
    [[ -n "$RATE" ]] && args+=(-q "$RATE" --latency-correction)
    if ((body > 0)); then
      if [[ -n "$LOAD_HOST" ]]; then
        body_file="$rdir/body-$body"
        rsh "head -c $body /dev/zero | tr '\\0' x > '$body_file'"
      else
        body_file="$out/body-$body"
        head -c "$body" /dev/zero | tr '\0' 'x' >"$body_file"
      fi
      args+=(-m POST -H 'Content-Type: application/octet-stream' -D "$body_file")
    fi

    before=-
    [[ "$setup" == proxy ]] && before=$(topic_offset)

    json="$out/$setup-$body.json"
    if [[ -n "$LOAD_HOST" ]]; then
      rsh "ulimit -n 65535 2>/dev/null; oha $(printf '%q ' "${args[@]}" "$url")" >"$json"
    else
      taskset -c "$OHA_CPUS" oha "${args[@]}" "$url" >"$json"
    fi

    kafka=-
    if [[ "$setup" == proxy ]]; then
      sleep 2 # let the producer flush its last batches
      kafka=$(($(topic_offset) - before))
    fi

    jq -r --arg setup "$setup" --arg body "$body" --arg kafka "$kafka" '
      def ms: . * 1000 | . * 100 | round / 100;
      [ $setup, $body,
        (([.statusCodeDistribution[]] | add // 0) + (.errorDistribution["aborted due to deadline"] // 0)),
        (.summary.requestsPerSec | round),
        (.latencyPercentiles.p50 | ms),
        (.latencyPercentiles.p99 | ms),
        (.latencyPercentiles["p99.9"] | ms),
        ([.statusCodeDistribution | to_entries[] | select(.key | startswith("2") | not) | .value] | add // 0)
          + ([.errorDistribution | to_entries[]
             | select(.key != "aborted due to deadline") | .value] | add // 0),
        $kafka ] | @tsv' "$json" |
      awk -F'\t' -v fmt="$fmt" '{ printf fmt, $1, $2, $3, $4, $5, $6, $7, $8, $9 }' |
      tee -a "$out/summary.txt"
  done
done

echo
dropped=$(grep -o '[0-9]* dropped so far' "$out/proxy.log" | tail -1 || true)
echo "proxy kafka drops: ${dropped:-none logged}"
echo "full oha output per run: $out/*.json"
