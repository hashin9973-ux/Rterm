#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

TOKEN="/tmp/rterm-slow-viewer-$$.token"
LOG="/tmp/rterm-slow-viewer-$$.log"
AGENT_PID=""

cleanup() {
    if [[ -n "$AGENT_PID" ]]; then
        kill "$AGENT_PID" 2>/dev/null || true
        wait "$AGENT_PID" 2>/dev/null || true
    fi
    rm -f "$TOKEN"
}
trap cleanup EXIT

target/release/rterm-agent \
    --listen 127.0.0.1:18747 \
    --token-file "$TOKEN" \
    --max-output-bytes 67108864 \
    --max-total-output-bytes 67108864 \
    --max-sessions 1 \
    --max-connections 2 \
    --max-outbound-bytes-per-connection 16384 \
    --max-total-outbound-bytes 32768 \
    >"$LOG" 2>&1 &
AGENT_PID=$!

for attempt in $(seq 1 100); do
    if [[ -s "$TOKEN" ]]; then
        break
    fi
    if ! kill -0 "$AGENT_PID" 2>/dev/null; then
        cat "$LOG"
        echo "rterm-agent exited before creating its token file" >&2
        exit 1
    fi
    sleep 0.1
done

if [[ ! -s "$TOKEN" ]]; then
    cat "$LOG"
    echo "timed out waiting for rterm-agent startup" >&2
    exit 1
fi

python3 scripts/verify_slow_viewer.py \
    --endpoint ws://127.0.0.1:18747/ws \
    --token-file "$TOKEN" \
    --timeout 120

if ! grep -q "viewer output broadcast lagged; replaying from ring" "$LOG"; then
    cat "$LOG"
    echo "slow viewer did not trigger broadcast-lag recovery" >&2
    exit 1
fi
echo "PASS server logged broadcast lag and recovered from retained ring"
