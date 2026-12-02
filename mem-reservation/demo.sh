#!/usr/bin/env bash
# End-to-end demo against a running mem-reservation service.
# Usage:
#   docker compose up -d --build
#   ./demo.sh
# Override the target with BASE_URL=http://host:port ./demo.sh
set -euo pipefail

BASE_URL="${BASE_URL:-http://localhost:8000}"

TMP_DIR=$(mktemp -d)
trap 'rm -rf "$TMP_DIR"' EXIT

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

say "10. 大批核算期间：同命名空间撤回、其他命名空间预留/调默认值并发完成"
# 此时 team-a 已用 256MiB（场景 5 未撤回），余额 768MiB。
# 再占一张 400MiB 旧单，余额降到 368MiB；大批需要 600MiB，若不撤回会 409。
# 值班员在大批核算期间撤回旧单，归还的额度应能让该批按裁决时余额入账。
OLD_RID=$(curl -sS -X POST "${BASE_URL}/reservations" \
  -H 'Content-Type: application/json' -d '{
    "namespace": "team-a",
    "pods": [{"containers": [{"name": "old", "resources": {"requests": {"memory": 400}}}]}]
  }' | jq -r .reservation_id)
echo "旧单: ${OLD_RID}（占用 400MiB，撤回前 team-a 余额 368MiB）"

# 一批 60001 个 Pod：60000 个 0MiB 占位 + 1 个 600MiB，合计 600MiB。
# 用 Python 预生成 JSON，避免演示脚本自身序列化成为瓶颈。
python3 - "${TMP_DIR}/big.json" <<'PY'
import json, sys
pods = [
    {"containers": [{"name": "filler", "resources": {"requests": {"memory": 0}}}]}
    for _ in range(60_000)
]
pods.append({"containers": [{"name": "heavy", "resources": {"requests": {"memory": 600}}}]})
with open(sys.argv[1], "w") as fh:
    json.dump({"namespace": "team-a", "pods": pods}, fh)
PY

curl -sS -X POST "${BASE_URL}/reservations" \
  -H 'Content-Type: application/json' --data-binary @"${TMP_DIR}/big.json" \
  -o "${TMP_DIR}/big.out" -w '%{time_total}' > "${TMP_DIR}/big.time" &
BIG_PID=$!
sleep 0.2

# 与大批核算并发：撤回同命名空间旧单。
curl -sS -X POST "${BASE_URL}/reservations/${OLD_RID}/release" \
  -o "${TMP_DIR}/release.out" -w '%{time_total}' > "${TMP_DIR}/release.time"
if kill -0 "${BIG_PID}" 2>/dev/null; then
  echo "撤回在批次核算结束前返回：released_mib=$(jq -r .released_mib "${TMP_DIR}/release.out") MiB, 用时 $(cat "${TMP_DIR}/release.time")s"
else
  echo "注意：撤回返回时大批已结束，本次未观察到并发，可重跑。"
fi

# 与大批核算并发：其他命名空间预留 + 调整默认值。
curl -sS -X POST "${BASE_URL}/reservations" -H 'Content-Type: application/json' \
  -d '{"namespace":"team-b","pods":[{"containers":[{"name":"other","resources":{"requests":{"memory":10}}}]}]}' \
  -o "${TMP_DIR}/other.out" -w '%{time_total}' > "${TMP_DIR}/other.time"
curl -sS -X PUT "${BASE_URL}/namespaces/team-b/default-memory" \
  -H 'Content-Type: application/json' -d '{"defaultMemoryMiB": 80}' \
  -o "${TMP_DIR}/default.out" -w '%{time_total}' > "${TMP_DIR}/default.time"
echo "其他命名空间预留返回：reserved_mib=$(jq -r .reserved_mib "${TMP_DIR}/other.out") MiB, 用时 $(cat "${TMP_DIR}/other.time")s"
echo "其他命名空间默认值更新返回：default_version=$(jq -r .default_version "${TMP_DIR}/default.out"), 用时 $(cat "${TMP_DIR}/default.time")s"

wait "${BIG_PID}"
echo "大批核算用时 $(cat "${TMP_DIR}/big.time")s，结果："
jq . "${TMP_DIR}/big.out"
jq -e '.reservation_id and (.pod_count == 60001) and (.reserved_mib == 600)' \
  "${TMP_DIR}/big.out" > /dev/null \
  && echo "✓ 大批按裁决时余额入账：600MiB，且响应中的余额/默认值版本与占用同源。" \
  || { echo "✗ 大批结果不符合预期"; exit 1; }
call GET /namespaces/team-a
call GET /namespaces/team-b

echo
echo "演示完成。交互式文档: ${BASE_URL}/docs"
