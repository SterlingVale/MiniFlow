#!/usr/bin/env bash
# 在已启动的 docker compose 栈内运行压测工具（/app/bench）。
# 用法：
#   ./scripts/bench.sh                       # 默认 100 节点 × 10 实例，8 并发
#   BENCH_NODES=50 BENCH_INSTANCES=20 ./scripts/bench.sh
set -euo pipefail
cd "$(dirname "$0")/.."

NODES="${BENCH_NODES:-100}"
INSTANCES="${BENCH_INSTANCES:-10}"
CONCURRENCY="${BENCH_CONCURRENCY:-8}"
TIMEOUT="${BENCH_TIMEOUT_SEC:-300}"

echo ">> running bench inside compose network: nodes=${NODES} instances=${INSTANCES} concurrency=${CONCURRENCY}"
docker compose run --rm --no-deps \
  -e CONSOLE_URL=http://console:8080 \
  -e METRICS_URL=http://master1:8081/metrics \
  -e BENCH_NODES="${NODES}" \
  -e BENCH_INSTANCES="${INSTANCES}" \
  -e BENCH_CONCURRENCY="${CONCURRENCY}" \
  -e BENCH_TIMEOUT_SEC="${TIMEOUT}" \
  console /app/bench