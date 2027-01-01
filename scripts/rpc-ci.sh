#!/usr/bin/env bash
# CI-only, uses independent processes and existing isolated CI infrastructure.
set -euo pipefail
[[ "${GITHUB_ACTIONS:-}" == true ]]
python3 - <<'PY'
import os
from urllib.parse import urlsplit
assert urlsplit(os.environ["TEST_DATABASE_URL"]).path.endswith("_test")
PY

temp=$(mktemp -d)
gateway_pid=""
message_pid=""
cleanup() {
  for pid in "$gateway_pid" "$message_pid"; do
    if [[ -n "$pid" ]]; then kill "$pid" 2>/dev/null || true; wait "$pid" 2>/dev/null || true; fi
  done
  rm -rf "$temp"
}
trap cleanup EXIT

go build -o "$temp/pulsemessage" ./cmd/pulsemessage
export DATABASE_URL="$TEST_DATABASE_URL"
export PULSE_AMQP_URL="$TEST_AMQP_URL"
export PULSE_MQ_QUEUE="pulseim.rpc.ci.${GITHUB_RUN_ID}.${GITHUB_RUN_ATTEMPT}"
export PULSE_MESSAGE_RPC_TOKEN
PULSE_MESSAGE_RPC_TOKEN=$(python3 -c 'import secrets; print(secrets.token_hex(32))')
# Both listeners choose actual ephemeral ports; no guessed reservation.
PULSE_MESSAGE_LISTEN=127.0.0.1:0 PULSE_METRICS_ADDR=127.0.0.1:0 "$temp/pulsemessage" > "$temp/message.log" 2>&1 &
message_pid=$!
get_addr() {
  local log=$1 marker=$2 pid=$3 addr
  for _ in {1..100}; do
    kill -0 "$pid" || return 1
    addr=$(grep -F "$marker" "$log" | grep -oE 'address=127\.0\.0\.1:[0-9]+' | tail -n1 | cut -d= -f2 || true)
    if [[ -n "$addr" ]]; then printf '%s' "$addr"; return 0; fi
    sleep 0.2
  done
  return 1
}
export PULSE_MESSAGE_RPC_ADDR
PULSE_MESSAGE_RPC_ADDR=$(get_addr "$temp/message.log" "message RPC listening" "$message_pid")
PULSE_ADDR=127.0.0.1:0 PULSE_RPC_DIAGNOSTICS=1 PULSE_METRICS_ADDR=127.0.0.1:0 ./pulseim > "$temp/gateway.log" 2>&1 &
gateway_pid=$!
gateway_addr=$(get_addr "$temp/gateway.log" "PulseIM listening" "$gateway_pid")
export PULSE_E2E_URL="http://$gateway_addr"
curl --fail --retry 20 --retry-connrefused --retry-delay 1 "$PULSE_E2E_URL/api/health"
(
  cd frontend
  npm run test:e2e -- chat.spec.ts
)
curl --fail --silent "$PULSE_E2E_URL/internal/rpc" | python3 -c 'import json,sys; s=json.load(sys.stdin); assert s["state"]=="closed" and s["succeeded"]>0 and s["admitted"]==s["completed"] and s["in_flight"]==0; print("RPC_DIAGNOSTICS_OK", s["succeeded"], "successful calls")'
echo "RPC_BROWSER_E2E_OK: separate gateway and message service, PostgreSQL outbox, RabbitMQ delivery"
