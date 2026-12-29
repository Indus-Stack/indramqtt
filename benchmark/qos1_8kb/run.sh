#!/usr/bin/env bash
set -euo pipefail

HOST="127.0.0.1"
PORT="1883"
CLIENTS="500"
RATE="10"
PAYLOAD_BYTES="8192"
DURATION="45"
RAMP="20"
CASE_NAME=""
BROKER_PID=""
PROBE_BIN=""
SS_INTERVAL="5"
SS_OUT=""

usage() {
  cat <<'USAGE'
Usage: run.sh [options]
  --host HOST              Broker host (default: 127.0.0.1)
  --port PORT              Broker port (default: 1883)
  --clients N              Number of publisher/subscriber pairs (default: 500)
  --rate R                 Messages per second per pair (default: 10)
  --payload-bytes BYTES    Payload size in bytes (default: 8192)
  --duration SECS          Steady-state duration in seconds (default: 45)
  --ramp SECS              Ramp-up duration in seconds (default: 20)
  --case NAME              Case label for the BENCH output line
  --broker-pid PID         Optional broker PID for SIGUSR1 reset and SIGTERM dump
  --probe-bin PATH         Path to built latency-probe binary
  --ss-interval SECS       Interval for ss -ti capture (default: 5)
  --ss-out PATH            File path for periodic ss -ti output
USAGE
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --host) HOST="$2"; shift 2 ;;
    --port) PORT="$2"; shift 2 ;;
    --clients) CLIENTS="$2"; shift 2 ;;
    --rate) RATE="$2"; shift 2 ;;
    --payload-bytes) PAYLOAD_BYTES="$2"; shift 2 ;;
    --duration) DURATION="$2"; shift 2 ;;
    --ramp) RAMP="$2"; shift 2 ;;
    --case) CASE_NAME="$2"; shift 2 ;;
    --broker-pid) BROKER_PID="$2"; shift 2 ;;
    --probe-bin) PROBE_BIN="$2"; shift 2 ;;
    --ss-interval) SS_INTERVAL="$2"; shift 2 ;;
    --ss-out) SS_OUT="$2"; shift 2 ;;
    -h|--help) usage; exit 0 ;;
    *) echo "Unknown argument: $1" >&2; usage >&2; exit 2 ;;
  esac
done

if [[ -z "$CASE_NAME" ]]; then
  CASE_NAME="qos1_${PAYLOAD_BYTES}b_${CLIENTS}pairs"
fi

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROBE_MANIFEST="${SCRIPT_DIR}/../suite/probe/Cargo.toml"
DEFAULT_PROBE_BIN="${SCRIPT_DIR}/../suite/probe/target/release/latency-probe"

if [[ -z "$PROBE_BIN" ]]; then
  if [[ -x "$DEFAULT_PROBE_BIN" ]]; then
    PROBE_BIN="$DEFAULT_PROBE_BIN"
  elif command -v cargo >/dev/null 2>&1 && [[ -f "$PROBE_MANIFEST" ]]; then
    PROBE_CMD=(cargo run --release --manifest-path "$PROBE_MANIFEST" --)
  else
    echo "Error: latency-probe binary not found and cargo is unavailable." >&2
    exit 1
  fi
fi

if [[ -n "$PROBE_BIN" ]]; then
  if [[ ! -x "$PROBE_BIN" ]]; then
    echo "Error: probe binary is not executable: $PROBE_BIN" >&2
    exit 1
  fi
  PROBE_CMD=("$PROBE_BIN")
fi

SS_PID=""
RESET_PID=""

cleanup() {
  if [[ -n "$SS_PID" ]]; then
    kill "$SS_PID" >/dev/null 2>&1 || true
    wait "$SS_PID" >/dev/null 2>&1 || true
  fi
  if [[ -n "$RESET_PID" ]]; then
    kill "$RESET_PID" >/dev/null 2>&1 || true
    wait "$RESET_PID" >/dev/null 2>&1 || true
  fi
}
trap cleanup EXIT

if [[ -n "$SS_OUT" ]]; then
  if ! command -v ss >/dev/null 2>&1; then
    echo "Error: ss command not found for --ss-out capture." >&2
    exit 1
  fi
  mkdir -p "$(dirname "$SS_OUT")"
  : > "$SS_OUT"
  (
    while true; do
      {
        echo "--- $(date -u +%Y-%m-%dT%H:%M:%SZ) ---"
        ss -ti "( dport = :${PORT} or sport = :${PORT} )" || true
      } >> "$SS_OUT"
      sleep "$SS_INTERVAL"
    done
  ) &
  SS_PID="$!"
fi

TMP_OUT="$(mktemp)"
TMP_ERR="$(mktemp)"
trap 'rm -f "$TMP_OUT" "$TMP_ERR"; cleanup' EXIT

if [[ -n "$BROKER_PID" ]]; then
  (
    while true; do
      if [[ -f "$TMP_ERR" ]] && grep -q '^PROBE_READY$' "$TMP_ERR" 2>/dev/null; then
        sleep "$RAMP"
        if kill -0 "$BROKER_PID" >/dev/null 2>&1; then
          kill -USR1 "$BROKER_PID" >/dev/null 2>&1 || true
        fi
        exit 0
      fi
      sleep 0.2
    done
  ) &
  RESET_PID="$!"
fi

"${PROBE_CMD[@]}" \
  --host "$HOST" \
  --port "$PORT" \
  --clients "$CLIENTS" \
  --qos 1 \
  --rate "$RATE" \
  --payload-bytes "$PAYLOAD_BYTES" \
  --duration "$DURATION" \
  --ramp "$RAMP" > "$TMP_OUT" 2> >(tee "$TMP_ERR" >&2)

if [[ -n "$BROKER_PID" ]]; then
  if kill -0 "$BROKER_PID" >/dev/null 2>&1; then
    kill -TERM "$BROKER_PID" >/dev/null 2>&1 || true
  fi
fi

grep -v '^BENCH:' "$TMP_OUT" || true

BENCH_LINE="$(grep '^BENCH:' "$TMP_OUT" | tail -n 1 || true)"
if [[ -z "$BENCH_LINE" ]]; then
  echo "Error: probe did not emit a BENCH: summary line." >&2
  exit 1
fi

echo "$BENCH_LINE" | sed "s/case=[^ ]*/case=${CASE_NAME}/"
