# 内存预留演练 API（Memory Reservation Rehearsal）

在 Kubernetes 批量发布 Pod **之前**演练内存配额：发布员提交一批 Pod 清单，服务按
整数 MiB 计算整批占用，配额够就整批预留、不够就整批拒绝，避免发布到一半才发现
ResourceQuota 不足。

## 计费规则

- 内存一律按**整数 MiB**填报：可写裸整数 `128`，也可写 Kubernetes 风格字符串
  `"128Mi"`；其他单位（如 `"8Gi"`）和负数直接校验失败（HTTP 422）。
- 容器没有填 `resources.requests.memory` 时，采用其所属命名空间的默认值。
- 每个 Pod 的用量：
  `max(应用容器请求之和, init 容器请求中的最大值)`；没有 init 容器时第二项按 0 处理。
- 一批 Pod 的占用量 = 各 Pod 用量之和。
- 默认值可在线调整（带版本号，每次调整 `default_version + 1`）。一次批量预留从
  计算到入账全程持有命名空间锁，**整批使用同一版默认值**，不会出现半批按旧值、
  半批按新值。
- 预留记录会保存当时使用的默认值与版本号，事后可查。
- 并发模型：每个命名空间一把独立异步锁。同命名空间的并发提交串行裁决，整批预留
  或整批拒绝；**不同命名空间互不阻塞**。
- 撤回按单号归还原占用量；重复撤回是幂等操作，只退一次（第二次返回
  `released_mib=0, already_released=true`）。

> 说明：当前把 `initContainers` 中的容器一律视为“普通 init 容器”参与取最大值，
> 未区分 K8s 1.29+ 的原生 sidecar（`restartPolicy: Always`）。本演练只解析内存
> 相关字段，其余字段忽略。

## 内置命名空间

| 命名空间 | 配额（MiB） | 默认容器请求（MiB） |
| --- | --- | --- |
| `team-a` | 1024 | 128 |
| `team-b` | 512 | 64 |

数据保存在进程内存中，重启即重置（演练用途）。

## 用 Docker Compose 启动

```bash
docker compose up -d --build
# 交互式文档
open http://localhost:8000/docs
```

健康检查：`GET http://localhost:8000/health`

## 接口一览

| 方法 | 路径 | 说明 |
| --- | --- | --- |
| GET | `/health` | 健康检查 |
| GET | `/namespaces` | 两个命名空间的配额、占用、默认值与版本 |
| GET | `/namespaces/{ns}` | 单个命名空间状态（不存在返回 404） |
| PUT | `/namespaces/{ns}/default-memory` | 在线调整默认值，body：`{"defaultMemoryMiB": 256}` |
| POST | `/reservations` | 提交一批 Pod，整批预留或整批拒绝（超额返回 409） |
| POST | `/reservations/{id}/release` | 按单号撤回，幂等 |
| GET | `/reservations/{id}` | 查询单号详情（含默认值版本、是否已撤回） |

### 请求示例

```bash
curl -sS -X POST http://localhost:8000/reservations \
  -H 'Content-Type: application/json' \
  -d '{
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
  }'
```

返回：

```json
{
  "reservation_id": "…",
  "namespace": "team-a",
  "pod_count": 2,
  "reserved_mib": 656,
  "quota_mib": 1024,
  "remaining_mib": 368,
  "default_memory_mib": 128,
  "default_version": 1
}
```

（第一个 Pod 两个容器都缺省 → 128+128=256；第二个 Pod 应用容器之和 300，
init 最大 400，取 400；合计 656 MiB。）

## 一键演示

服务启动后执行（脚本内包含正常预留、超额整批拒绝、默认值调整、撤回与重复撤回、
并发抢占共 9 个场景）：

```bash
./demo.sh
# 也可指向其他地址：BASE_URL=http://127.0.0.1:8000 ./demo.sh
```

## 本地开发与自测（不用 Docker）

```bash
python3 -m venv --without-pip .venv   # 系统缺 pip 时先引导 pip
.venv/bin/python -m pytest -q
```

## 目录结构

```
mem-reservation/
├── app/
│   ├── main.py        # FastAPI 路由与错误映射
│   ├── models.py      # 请求/响应模型、MiB 解析、Pod 计费规则
│   └── store.py       # 命名空间状态、每命名空间异步锁、预留/撤回逻辑
├── tests/test_api.py  # 11 个关键功能测试
├── demo.sh            # 可直接调用的端到端演示
├── Dockerfile
├── docker-compose.yml
└── requirements.txt
```
