#!/usr/bin/env bash
set -euo pipefail

# Dedicated CI-only server process for each workload. No production DSN,
# external endpoint, or persistent background process. Exit codes are echoed
# alongside each JSON report so a saturated scenario is not called a pass.
scenario() (
  set -euo pipefail
  mode=$1 clients=$2 writers=$3 rooms=$4 messages=$5 label=$6
  local_dsn=""
  if [[ "$mode" == postgres ]]; then
    : "${TEST_DATABASE_URL:?dedicated PostgreSQL test DSN required}"
    local_dsn=$TEST_DATABASE_URL
  fi
  port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
  PULSE_BENCHMARK=1 DATABASE_URL="$local_dsn" PULSE_ADDR="127.0.0.1:$port" ./pulseim &
  server_pid=$!
  trap 'kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true' EXIT
  curl --silent --show-error --fail --retry 20 --retry-connrefused --retry-delay 1 "http://127.0.0.1:$port/api/health" >/dev/null
  kill -0 "$server_pid"
  echo "PULSE_BENCHMARK_BEGIN $label"
  rc=0
  ./pulsebench -url "http://127.0.0.1:$port" -clients "$clients" -writers "$writers" -rooms "$rooms" -messages "$messages" -timeout 180s || rc=$?
  echo "PULSE_BENCHMARK_END $label exit=$rc"
  if [[ "$label" == smoke ]]; then return "$rc"; fi
  # Baseline is observational: saturation may be real and must be retained.
  # CI regression smoke above remains a required correctness check.
)

go build -o pulsebench ./cmd/pulsebench
case "${1:-smoke}" in
  smoke) scenario postgres 6 3 2 24 smoke ;;
  baseline)
    echo "PULSE_BENCHMARK_ENV"
    uname -srmo
    go version
    nproc
    lscpu | grep -E '^(Model name|CPU\(s\):)' || true
    grep -E '^MemTotal:' /proc/meminfo || true
    scenario memory 100 16 1 500 memory-hot
    scenario postgres 100 16 1 500 pg-hot-1
    scenario postgres 100 16 8 500 pg-split-1
    scenario postgres 100 16 8 500 pg-split-2
    scenario postgres 100 16 1 500 pg-hot-2
    ;;
  *) echo "usage: bash scripts/benchmark-ci.sh smoke|baseline" >&2; exit 2 ;;
esac
