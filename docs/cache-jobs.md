# 缓存任务 HTTP API

Master 把预热和释放请求持久化为 Job。HTTP、CLI 和 SDK 共用任务 ID、调度器、取消操作和 Raft 检查点。提交只解析挂载点，目录遍历交给后台任务。请求返回后客户端可以断开连接。

## 启用

默认不监听 HTTP。单机示例使用 9002，避开 gRPC 的 9000 和 Raft 的 9001。

```bash
open-store all-in-one --http-addr 127.0.0.1:9002
```

独立 Master 也支持 `--http-addr`，优先于配置文件中的地址。以下配置只公开名为 `ds` 的挂载点。

```toml
[master]
http_addr = "127.0.0.1:9002"
http_mounts = ["ds"]
```

- 在启动进程前通过环境变量 `OPEN_STORE_HTTP_TOKEN` 注入独立的 Bearer 令牌，也可以在 Master 配置中设置 `http_token`。环境变量优先。不要复用集群的 `internal_token`。
- 只有回环地址允许省略令牌。配置令牌后，所有请求均需携带 `Authorization: Bearer <token>`。HTTP 服务本身不终止 TLS，对外提供服务时在受信任的入口终止 TLS，并限制对 Master 内部端口的访问。
- `http_mounts` 为空或省略时允许所有挂载。它对 HTTP 的提交、详情、取消、列表都生效。集群各节点应使用相同配置。
- 请求发往 Master Leader。切主期间或访问 Follower 可能收到 503，切换至新 Leader 后按原 ID 查询。提交重试使用相同的幂等键。

## 提交预热和释放

| 方法和路径 | 操作 | 返回 |
|---|---|---|
| `POST /api/v1/load` | 预热指定文件或目录 | 202 和 Job |
| `POST /api/v1/free` | 释放当前槽位上各副本的缓存 | 202 和 Job |
| `GET /api/v1/jobs/{job_id}` | 查询任务状态 | 200 和 Job |
| `GET /api/v1/jobs` | 按 ID 从大到小列出任务 | 200 和分页结果 |
| `POST /api/v1/jobs/{job_id}/cancel` | 取消待调度或正在执行的任务 | 200 和 Job |

两个提交接口使用 `application/json`。请求体最大 64 KiB。任务数据量没有上限，也不执行目录预扫描。

| 字段 | 类型 | 约定 |
|---|---|---|
| `path` | string，必填 | OpenStorage 绝对路径，如 `/ds`、`/ds/train` 或 `/ds/train/a.bin`。拒绝全局根目录 `/`、空路径段、`.`、`..` 和 NUL。允许末尾一个斜杠 |
| `recursive` | boolean，可选 | 默认 true。false 时只处理该目录的直接子文件。单文件不受此参数影响 |
| `replicas` | integer，仅 Load | 默认 1，包含主副本，可选范围为 1 至 Master 的 `replication_factor`。Free 不接受该选项 |

下面的命令假定已挂载 `/ds`。未配置令牌的本机示例可以去掉 Authorization 请求头。

```bash
API=http://127.0.0.1:9002/api/v1
curl -i -X POST "$API/load" \
  -H "Authorization: Bearer $OPEN_STORE_HTTP_TOKEN" \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: training-run-42' \
  -d '{"path":"/ds/train","recursive":true,"replicas":1}'
```

新任务返回 `202 Accepted` 和 `Location: /api/v1/jobs/10001`。ID 使用十进制字符串，避免客户端丢失 64 位整数精度。

```json
{
  "job_id": "10001",
  "kind": "LOAD",
  "state": "PENDING",
  "path": "/ds/train",
  "recursive": true,
  "replicas": 1,
  "stats": {"completed_bytes": 0},
  "error": null,
  "status_url": "/api/v1/jobs/10001"
}
```

可选的 `Idempotency-Key` 为 1 至 128 个可见 ASCII 字符，不含空格。键在集群内共享，随任务记录保存。相同键和相同参数再次提交会返回原任务及其当前状态。改变参数或重新挂载后复用同一键返回 409。要重新执行已完成或已取消的任务，请使用新键。不要把密钥或用户隐私写入该字段。

同一挂载下，活动中的 Load 和 Free 若目标范围重叠则拒绝后提交的任务。该检查也适用于 CLI 和 SDK。按路径段匹配，`/ds/train` 和 `/ds/train2` 不冲突。非递归目录和直接子路径可能冲突，提交时不会先查询子路径的文件类型。

预热终止后可以释放同一目录。Free 只淘汰缓存，保留元数据和 UFS 对象。已无缓存的块可以重复释放，后续读请求可重新回源。

```bash
curl -i -X POST "$API/free" \
  -H "Authorization: Bearer $OPEN_STORE_HTTP_TOKEN" \
  -H 'Content-Type: application/json' -d '{"path":"/ds/train"}'
```

```json
{
  "job_id": "10002",
  "kind": "FREE",
  "state": "PENDING",
  "path": "/ds/train",
  "recursive": true,
  "error": null,
  "status_url": "/api/v1/jobs/10002"
}
```

## 查询、列举和取消

```bash
curl -H "Authorization: Bearer $OPEN_STORE_HTTP_TOKEN" "$API/jobs/10001"
curl -H "Authorization: Bearer $OPEN_STORE_HTTP_TOKEN" "$API/jobs?kind=LOAD&state=RUNNING&limit=10"
curl -X POST -H "Authorization: Bearer $OPEN_STORE_HTTP_TOKEN" "$API/jobs/10001/cancel"
```

查询和取消返回与提交相同的 Job 结构。状态以 `state` 为准。

| 状态 | 客户端行为 |
|---|---|
| `PENDING` | 等待调度，稍后再查 |
| `RUNNING` | 正在遍历、执行或等待可用的 Worker，稍后再查 |
| `SUCCEEDED` | 任务成功，停止轮询 |
| `FAILED` | 任务失败，读取 `error.code` 和 `error.message` |
| `CANCELLED` | 任务已取消，停止轮询 |

Load 的 `stats.completed_bytes` 表示已完成的逻辑数据量，单位为字节。每批块在所有要求的副本上成功后按实际长度累计，包含已命中的缓存块，副本和重试不重复计数。该值随分页检查点更新，大文件处理期间可能暂时不变。取消时只显示已提交的统计。它不能推算目录总量、实际回源流量或当前缓存占用。旧版本创建的任务如果没有统计记录，会省略 `stats`。旧快照中的挂载已删除且无法还原路径时，`path` 为 null。

列表支持可选的 `kind`（LOAD、FREE、IMPORT、REPLICATE）、`state`（上表五种状态）、`limit`（默认 50，范围 1 至 200）和 `before`（只取小于该 ID 的任务）。使用返回的 `next_before` 作为下一次查询的 `before`，保留其他筛选条件。null 表示没有更多结果。

```json
{
  "jobs": [
    {
      "job_id": "10001",
      "kind": "LOAD",
      "state": "RUNNING",
      "path": "/ds/train",
      "recursive": true,
      "replicas": 1,
      "stats": {"completed_bytes": 8388608},
      "error": null,
      "status_url": "/api/v1/jobs/10001"
    }
  ],
  "next_before": null
}
```

取消无需请求体。Master 停止后续调度并尽力取消在途任务，保留已经完成的缓存变更。重复取消返回已有的 CANCELLED 记录。取消成功或失败的终态任务返回 409。

## 错误处理

请求失败时按 HTTP 状态码和错误码处理。例如查询不存在的任务返回 HTTP 404。

```json
{"error":{"code":"JOB_NOT_FOUND","message":"Unknown job ID"}}
```

| HTTP | 错误码 | 处理方式 |
|---|---|---|
| 400 | `INVALID_ARGUMENT` | 检查 JSON、路径、任务 ID、参数类型、枚举值和副本数 |
| 401 | `UNAUTHENTICATED` | 检查 Bearer 令牌 |
| 403 | `PERMISSION_DENIED` | 确认挂载点在 HTTP 允许范围内 |
| 404 | `MOUNT_NOT_FOUND`、`JOB_NOT_FOUND`、`ROUTE_NOT_FOUND` | 核对挂载名、任务 ID 或接口路径 |
| 405 | `METHOD_NOT_ALLOWED` | 核对 HTTP 方法 |
| 409 | `JOB_CONFLICT`、`IDEMPOTENCY_KEY_CONFLICT` | 查询冲突任务或确认幂等键是否被复用 |
| 413、415 | `PAYLOAD_TOO_LARGE`、`UNSUPPORTED_MEDIA_TYPE` | 检查请求体大小和 Content-Type |
| 429 | `TOO_MANY_JOBS` | Master 无法分配任务资源，检查集群容量 |
| 500 | `INTERNAL_ERROR` | 查看 Master 日志 |
| 503 | `SERVICE_UNAVAILABLE` | 确认 Leader 可用，再重试 |

已受理任务执行失败时，查询仍返回 HTTP 200。挂载内的目标路径由后台任务检查，路径不存在时的示例如下。

```json
{
  "job_id": "10003",
  "kind": "LOAD",
  "state": "FAILED",
  "path": "/ds/missing",
  "recursive": true,
  "replicas": 1,
  "stats": {"completed_bytes": 0},
  "error": {"code": "PATH_NOT_FOUND", "message": "Target path or mount no longer exists"},
  "status_url": "/api/v1/jobs/10003"
}
```

其他执行错误包括 `PERMISSION_DENIED`（访问被拒绝）、`INVALID_METADATA`（文件属性或块范围无效）、`PRECONDITION_FAILED`（元数据或副本条件不满足）、`METADATA_FAILED`（目录遍历失败）、`CACHE_LOAD_FAILED`（读取或写入缓存失败）、`CACHE_FREE_FAILED`（淘汰失败）。旧任务缺少错误分类时返回 `JOB_FAILED`。HTTP 响应不直接暴露底层存储的错误字符串。
