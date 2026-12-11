#!/usr/bin/env bash
# Run the GSB gateway + node fleet directly on the host (no Docker needed).
# State lives under ${GSB_LOCAL_STATE:-/tmp/gsb-local-state}. PIDs are printed
# and also available from GET /diagnostics ("pids").
set -euo pipefail

ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
STATE="${GSB_LOCAL_STATE:-/tmp/gsb-local-state}"
mkdir -p "$STATE/volume" "$STATE/nodes" "$STATE/logs"

export PYTHONPATH="$ROOT${PYTHONPATH:+:$PYTHONPATH}"
export INTERNAL_TOKEN="${INTERNAL_TOKEN:-gsb-local-$(date +%s)-$$}"
export GATEWAY_HOST="${GATEWAY_HOST:-127.0.0.1}"
export GATEWAY_PORT="${GATEWAY_PORT:-18080}"
export NODES_HOST="${NODES_HOST:-127.0.0.1}"
export NODES_PORT="${NODES_PORT:-18081}"
export NODES_BASE_URL="http://${NODES_HOST}:${NODES_PORT}"
export GATEWAY_BASE_URL="http://${GATEWAY_HOST}:${GATEWAY_PORT}"
export VOLUME_DIR="$STATE/volume"
export NODES_STATE_DIR="$STATE/nodes"
export GW_DATA_TIMEOUT_MS="${GW_DATA_TIMEOUT_MS:-1200}"

cleanup() {
  echo "[run_local] stopping services..."
  kill "${GW_PID:-}" "${NODE_PID:-}" 2>/dev/null || true
}
trap cleanup EXIT INT TERM

python3 -m nodes.node_service >"$STATE/logs/nodes.log" 2>&1 &
NODE_PID=$!
python3 -m gateway.server >"$STATE/logs/gateway.log" 2>&1 &
GW_PID=$!

echo "[run_local] nodes pid=$NODE_PID on http://$NODES_HOST:$NODES_PORT (log $STATE/logs/nodes.log)"
echo "[run_local] gateway pid=$GW_PID on http://$GATEWAY_HOST:$GATEWAY_PORT (log $STATE/logs/gateway.log)"
echo "[run_local] token=$INTERNAL_TOKEN"
echo "[run_local] diagnostics: curl -s http://$GATEWAY_HOST:$GATEWAY_PORT/diagnostics | python3 -m json.tool"

wait -n "$GW_PID" "$NODE_PID"
