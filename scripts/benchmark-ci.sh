#!/usr/bin/env bash
set -euo pipefail

# Dedicated CI-only server process for each workload. No production DSN,
# external endpoint, or persistent background process. Exit codes are echoed
# alongside each JSON report so a saturated scenario is not called a pass.
scenario() (
  set -euo pipefail
  mode=$1 clients=$2 writers=$3 rooms=$4 messages=$5 label=$6
  local_dsn="" amqp_url="" mq_queue=""
  drain=${7:-5s} relays=${8:-4} consumers=${9:-4}
  if [[ "$mode" == postgres || "$mode" == postgres-mq ]]; then
    : "${TEST_DATABASE_URL:?dedicated PostgreSQL test DSN required}"
    local_dsn=$TEST_DATABASE_URL
  fi
  if [[ "$mode" == postgres-mq ]]; then
    : "${TEST_AMQP_URL:?dedicated RabbitMQ test URL required}"
    amqp_url=$TEST_AMQP_URL
    mq_queue="pulseim.bench.$(python3 -c 'import uuid; print(uuid.uuid4().hex)')"
  fi
  port=$(python3 -c 'import socket; s=socket.socket(); s.bind(("127.0.0.1",0)); print(s.getsockname()[1]); s.close()')
  PULSE_AMQP_URL="$amqp_url" PULSE_MQ_QUEUE="$mq_queue" PULSE_MQ_RELAY_WORKERS="$relays" PULSE_MQ_CONSUMER_WORKERS="$consumers" PULSE_BENCHMARK=1 DATABASE_URL="$local_dsn" PULSE_ADDR="127.0.0.1:$port" ./pulseim &
  server_pid=$!
  trap 'kill "$server_pid" 2>/dev/null || true; wait "$server_pid" 2>/dev/null || true' EXIT
  curl --silent --show-error --fail --retry 20 --retry-connrefused --retry-delay 1 "http://127.0.0.1:$port/api/health" >/dev/null
  kill -0 "$server_pid"
  echo "PULSE_BENCHMARK_BEGIN $label"
  rc=0
  ./pulsebench -url "http://127.0.0.1:$port" -clients "$clients" -writers "$writers" -rooms "$rooms" -messages "$messages" -drain "$drain" -timeout 180s || rc=$?
  echo "PULSE_BENCHMARK_END $label exit=$rc"
  if [[ "$label" == smoke || "$label" == mq-smoke ]]; then return "$rc"; fi
  # Baseline is observational: saturation may be real and must be retained.
  # CI regression smoke above remains a required correctness check.
)

# Each comparison gets a fresh test database and queue. Only the explicitly
# named CI service is used; no database is dropped or reused.
isolated_scenario() (
  set -euo pipefail
  [[ "${GITHUB_ACTIONS:-}" == true && "${PULSE_CI_PG_CONTAINER:-}" =~ ^[a-f0-9]{64}$ ]] || { echo "Dedicated CI PostgreSQL container required" >&2; exit 2; }
  [[ "$(docker inspect --format '{{.Config.Image}}' "$PULSE_CI_PG_CONTAINER")" == postgres:16-alpine ]] || exit 2
  db="pulseim_bench_$(python3 -c 'import uuid; print(uuid.uuid4().hex[:12])')_test"
  docker exec "$PULSE_CI_PG_CONTAINER" createdb -U pulseim "$db"
  TEST_DATABASE_URL=$(python3 -c 'import sys,urllib.parse as p; u=p.urlsplit(sys.argv[1]); print(p.urlunsplit(u._replace(path="/"+sys.argv[2])))' "$TEST_DATABASE_URL" "$db")
  export TEST_DATABASE_URL
  scenario "$@"
)

go build -o pulsebench ./cmd/pulsebench
case "${1:-smoke}" in
  smoke) scenario postgres 6 3 2 24 smoke ;;
  mq-smoke) isolated_scenario postgres-mq 6 3 2 24 mq-smoke 20s ;;
  mq-compare)
    echo "PULSE_BENCHMARK_ENV"
    uname -srmo
    go version
    nproc
    lscpu | grep -E '^(Model name|CPU\(s\):)' || true
    grep -E '^MemTotal:' /proc/meminfo || true
    isolated_scenario postgres 100 16 1 500 direct-hot-1 20s
    isolated_scenario postgres-mq 100 16 1 500 mq-hot-1 20s 1 1
    isolated_scenario postgres-mq 100 16 8 500 mq-split-1 20s 1 1
    isolated_scenario postgres 100 16 8 500 direct-split-1 20s
    isolated_scenario postgres 100 16 8 500 direct-split-2 20s
    isolated_scenario postgres-mq 100 16 8 500 mq-split-2 20s 1 1
    isolated_scenario postgres-mq 100 16 1 500 mq-hot-2 20s 1 1
    isolated_scenario postgres 100 16 1 500 direct-hot-2 20s
    ;;
  mq-parallel)
    echo "PULSE_BENCHMARK_ENV"
    uname -srmo
    go version
    nproc
    lscpu | grep -E '^(Model name|CPU\(s\):)' || true
    grep -E '^MemTotal:' /proc/meminfo || true
    isolated_scenario postgres-mq 100 16 1 500 serial-hot-1 20s 1 1
    isolated_scenario postgres-mq 100 16 1 500 relay4-hot-1 20s 4 1
    isolated_scenario postgres-mq 100 16 1 500 pool4-hot-1 20s 4 4
    isolated_scenario postgres-mq 100 16 8 500 serial-split-1 20s 1 1
    isolated_scenario postgres-mq 100 16 8 500 relay4-split-1 20s 4 1
    isolated_scenario postgres-mq 100 16 8 500 pool4-split-1 20s 4 4
    isolated_scenario postgres-mq 100 16 8 500 pool4-split-2 20s 4 4
    isolated_scenario postgres-mq 100 16 8 500 relay4-split-2 20s 4 1
    isolated_scenario postgres-mq 100 16 8 500 serial-split-2 20s 1 1
    isolated_scenario postgres-mq 100 16 1 500 pool4-hot-2 20s 4 4
    isolated_scenario postgres-mq 100 16 1 500 relay4-hot-2 20s 4 1
    isolated_scenario postgres-mq 100 16 1 500 serial-hot-2 20s 1 1
    ;;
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
  *) echo "usage: bash scripts/benchmark-ci.sh smoke|baseline|mq-smoke|mq-compare|mq-parallel" >&2; exit 2 ;;
esac
