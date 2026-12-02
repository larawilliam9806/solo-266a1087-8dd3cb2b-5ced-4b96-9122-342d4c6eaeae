#!/usr/bin/env bash
# End-to-end demo against a running mem-reservation service.
# Usage:
#   docker compose up -d --build
#   ./demo.sh
# Override the target with BASE_URL=http://host:port ./demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"

say() { printf '\n=== %s ===\n' "$1"; }
# Call an endpoint and print pretty JSON; non-2xx is expected for some steps,
# so the script keeps running and shows the error detail instead.
call() {
  local method="$1"; local path="$2"; local body="${3:-}"
  if [[ -n "$body" ]]; then
    curl -sS -X "$method" "${BASE_URL}${path}" \
      -H 'Content-Type: application/json' -d "$body" \
      | jq .
  else
    curl -sS -X "$method" "${BASE_URL}${path}" | jq .
  fi
}

say "1. 健康检查与两个内置命名空间 (team-a: 1024MiB/默认128, team-b: 512MiB/默认64)"
call GET /health
call GET /namespaces

say "2. 正常预留一批 Pod（含缺省请求、Mi 字符串、init 容器取最大值规则）"
RESERVE_RESP=$(curl -sS -X POST "${BASE_URL}/reservations" \
  -H 'Content-Type: application/json' -d '{
    "namespace": "team-a",
    "pods": [
      {"containers": [{"name": "web"}, {"name": "sidecar"}]},
      {
        "containers": [
          {"name": "app", "resources": {"requests": {"memory": 200}}},
          {"name": "log", "resources": {"requests": {"memory": "100Mi"}}}
        ],
        "initContainers": [
          {"name": "init-db", "resources": {"requests": {"memory": 400}}}
        ]
      }
    ]
  }')
echo "$RESERVE_RESP" | jq .
RID=$(echo "$RESERVE_RESP" | jq -r .reservation_id)
echo "拿到单号: ${RID}"

say "3. 超额批次必须整批拒绝（team-b 配额 512，本批需要 1000，占用量应保持不变）"
call POST /reservations '{
  "namespace": "team-b",
  "pods": [
    {"containers": [{"name": "ok", "resources": {"requests": {"memory": 100}}}]},
    {"containers": [{"name": "too-big", "resources": {"requests": {"memory": 900}}}]}
  ]
}'
call GET /namespaces/team-b

say "4. 在线调整 team-a 默认值为 256MiB（默认值版本号 +1）"
call PUT /namespaces/team-a/default-memory '{"defaultMemoryMiB": 256}'

say "5. 新批次按新版默认值计费：一个没填请求的容器现在占 256MiB"
call POST /reservations '{
  "namespace": "team-a",
  "pods": [{"containers": [{"name": "no-request"}]}]
}'

say "6. 按单号撤回，归还原占用量"
call POST "/reservations/${RID}/release"

say "7. 重复撤回只退一次（released_mib=0, already_released=true）"
call POST "/reservations/${RID}/release"

say "8. 撤回后的单号仍可查询"
call GET "/reservations/${RID}"

say "9. 并发演示：同时向 team-b 提交两个 300MiB 批次，只有一个成功"
for i in 1 2; do
  curl -sS -X POST "${BASE_URL}/reservations" \
    -H 'Content-Type: application/json' \
    -d '{"namespace":"team-b","pods":[{"containers":[{"name":"c","resources":{"requests":{"memory":300}}}]}]}' \
    | jq -c "{batch_${i}: .}" &
done
wait
call GET /namespaces/team-b

echo
echo "演示完成。交互式文档: ${BASE_URL}/docs"
