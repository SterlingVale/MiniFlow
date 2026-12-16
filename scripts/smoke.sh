#!/usr/bin/env bash
# 端到端冒烟脚本：对已启动的 MiniFlow 栈（docker compose 或裸机进程）做一次快速验证。
#   ./scripts/smoke.sh [console_url]
# 验证内容：创建 DAG 任务 → 触发 → 等待 SUCCESS → 校验日志与 Worker 注册。
set -euo pipefail

CONSOLE="${1:-http://127.0.0.1:8080}"
JOB_NAME="smoke-$(date +%s)"

echo ">> console: ${CONSOLE}"

# 1. 健康检查
curl -fsS "${CONSOLE}/api/healthz" >/dev/null
echo "1) console healthy"

# 2. 创建 diamond DAG 任务
CREATE_BODY=$(cat <<'JSON'
{
  "name": "smoke-diamond",
  "cron_expr": "",
  "retry_limit": 0,
  "timeout_seconds": 30,
  "enabled": true,
  "dag_json": {
    "nodes": [
      {"name": "extract", "command": "/bin/sh", "args": ["-c", "echo extract-ok; sleep 0.3"]},
      {"name": "transform", "command": "/bin/sh", "args": ["-c", "echo transform-ok; sleep 0.3"]},
      {"name": "load", "command": "/bin/sh", "args": ["-c", "echo load-ok; sleep 0.3"]}
    ],
    "edges": [
      {"from": "extract", "to": "transform"},
      {"from": "transform", "to": "load"}
    ]
  }
}
JSON
)
CREATE_BODY="${CREATE_BODY/smoke-diamond/${JOB_NAME}}"
JOB_ID=$(curl -fsS -X POST "${CONSOLE}/api/jobs" -H 'Content-Type: application/json' -d "${CREATE_BODY}" \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["id"])')
echo "2) created job #${JOB_ID} (${JOB_NAME})"

# 3. 触发实例
INSTANCE_ID=$(curl -fsS -X POST "${CONSOLE}/api/jobs/${JOB_ID}/trigger" \
  | python3 -c 'import sys,json; print(json.load(sys.stdin)["instance_id"])')
echo "3) triggered instance #${INSTANCE_ID}"

# 4. 轮询直到 SUCCESS
STATUS="UNKNOWN"
for _ in $(seq 1 60); do
  STATUS=$(curl -fsS "${CONSOLE}/api/instances/${INSTANCE_ID}" \
    | python3 -c 'import sys,json; print(json.load(sys.stdin)["instance"]["status"])')
  if [ "${STATUS}" = "SUCCESS" ] || [ "${STATUS}" = "FAILED" ]; then break; fi
  sleep 0.5
done
if [ "${STATUS}" != "SUCCESS" ]; then
  echo "!! instance #${INSTANCE_ID} finished with status ${STATUS}"
  curl -fsS "${CONSOLE}/api/instances/${INSTANCE_ID}"
  exit 1
fi
echo "4) instance #${INSTANCE_ID} SUCCESS"

# 5. 校验日志落库
EXEC_ID=$(curl -fsS "${CONSOLE}/api/instances/${INSTANCE_ID}" \
  | python3 -c 'import sys,json; d=json.load(sys.stdin); print([t["execution_id"] for t in d["tasks"] if t["node_name"]=="extract"][0])')
LOGS=$(curl -fsS "${CONSOLE}/api/executions/${EXEC_ID}/logs")
echo "${LOGS}" | grep -q "extract-ok" || { echo "!! extract logs missing"; echo "${LOGS}"; exit 1; }
echo "5) logs persisted (extract-ok)"

# 6. Worker 在线
WORKERS=$(curl -fsS "${CONSOLE}/api/workers" | python3 -c 'import sys,json; print(sum(1 for w in json.load(sys.stdin)["workers"] if w["status"]=="ALIVE"))')
echo "6) alive workers: ${WORKERS}"
[ "${WORKERS}" -ge 1 ] || { echo "!! no alive workers"; exit 1; }

echo ">> SMOKE PASS (job #${JOB_ID}, instance #${INSTANCE_ID})"