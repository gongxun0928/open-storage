# open-store 生产运维手册

> **状态**：M3（可观测性与运维）  
> **纪律**：100% Clean-Room；**务实简洁、拒绝过度防御设计**。本文只写代码当前确实做到的事，命令与参数都与 `open-store --help` 对得上。  
> **脱敏**：文中地址均为示例（`10.0.0.x`），凭据一律占位；仓库内不得出现真实 IP、FQDN 或密钥。

---

节点重启后仍然失败时，参照[入口、连接与成员身份的排查对照](README.md)和[写入与恢复案例](lessons/recovery.md)判断故障发生在哪一步。

## 1. 部署拓扑与端口

```text
读者（S3 客户端 / POSIX 程序 / Rust SDK）
  └─ S3 Gateway / FUSE / open-client
       ├─ Master ×3       Mount 表、槽位表、Job 调度
       ├─ MetaStore ×3    目录树、file_version、ETag
       └─ Worker ×N       无状态；每盘一份本地缓存
            └─ S3 / S3 兼容对象存储（唯一数据源）
```

谁连谁、走哪个地址：

| 谁连谁 | 走哪个地址 | 做什么 |
| :--- | :--- | :--- |
| Gateway / FUSE / SDK → Master | `--master`，须指向 Leader（VIP/LB） | 取集群视图：槽位表、Worker、MetaStore 地址 |
| Gateway / FUSE / SDK → MetaStore | Master 下发的分片副本列表 `MetaRoute.replicas` | 路径解析、属性、目录列举 |
| Gateway / FUSE / SDK → Worker | 槽位表里该块主节点的 `data_addr` | `ReadBlock` |
| Worker → Master | `master_addr` | 注册、心跳（同步 Mount 表与槽位表）、领取任务 |
| Worker → 另一 Worker | 旧主的 `data_addr` | 槽位迁移期间单跳拉块（`prev_primary`） |
| Worker → S3 | Mount 的 `endpoint` | 使用打开时固定的大小，带 `If-Match` 发起 Range `GET` |
| MetaStore → Master | `master_addr` | 同步 Mount 表 |

默认端口（都能用配置文件或命令行改）：

| 角色 | 端口 | 协议 | 用途 |
| :--- | :--- | :--- | :--- |
| Master | 9000 | gRPC | Mount、集群视图、Job 服务的入口：Worker、MetaStore、客户端都连它 |
| Master | 9001 | TCP | Raft 复制（约定为 gRPC 端口 + 1，以 `raft.peers` 里的为准） |
| Master | 9002（示例） | HTTP | [缓存任务 API](cache-jobs.md)，由 `--http-addr` 或 `master.http_addr` 开启，默认关闭 |
| MetaStore | 9100 | gRPC | 元数据：`Lookup / GetAttr / ReadDir / Import / Refresh` |
| MetaStore | 9101 | TCP | Raft 复制 |
| Worker | 9200 | gRPC | 控制面：Master 下发 `SubmitTask`、取消 Job、查询状态 |
| Worker | 9201 | TCP 二进制帧 | 数据面：客户端与其它 Worker 的 `ReadBlock` |
| Worker | 9400 | HTTP | `/metrics` 与 `/healthz`，由 `--metrics-addr` 开启 |
| S3 Gateway | 9300 | HTTP | 只读 S3 API，匿名访问，不校验签名 |

规划端口时避开「gRPC 端口 + 1」：S3 桩、压测工具或别的服务占了 Raft 端口时，角色起不来，而且报错不直观。

---

## 2. 生产配置模板

### 2.1 目录与磁盘

**开发阶段只维护一套 v1 格式。** Master 和 MetaStore 共用 [OpenRaft](read-barrier.md) 和 v1 二进制 WAL，Master 快照也使用 v1。部署时请统一所有服务与客户端的构建。切换到本格式时，保留原环境的完整目录，另建空的数据目录和缓存目录，重新创建挂载并按需导入对象。新环境不会迁移原任务、挂载或元数据。相同构建重启时使用原目录，保持快照、WAL 和 RocksDB 配套。

| 内容 | 位置 | 要求 |
| :--- | :--- | :--- |
| Master 的 WAL 与快照 | `/data/open-store/master` | 本地 SSD，持久化目录；不要放 `/tmp`、tmpfs |
| MetaStore 的 WAL、快照、RocksDB | `/data/open-store/metastore` | 同上；数据量与目录树规模成正比 |
| Worker 缓存盘 | 每块 NVMe 一个目录，如 `/mnt/nvme0/open-store` | 须是支持 `O_DIRECT` 的**本地**文件系统（ext4/XFS）；tmpfs 不行。目录里是 `disk.meta` 与 16 个稀疏区域文件，合计约等于 `capacity_bytes` |
| S3 Gateway / FUSE | 无状态 | 不落盘 |

缓存盘目录的规矩：

- **一块盘一个目录、一个 Worker 进程**。Worker 打开目录时加文件锁，第二个进程会打不开同一目录。
- 盘的持久身份 `disk_id`（UUID）写在 `disk.meta` 里。盘序调换、少插一块盘都不影响其余盘上的块命中（HRW 选盘），但**删除 `disk.meta` 等于换了一块盘**，上面的缓存全部失联。
- `capacity_bytes` 建议不超过物理容量的 70%～80%，给日志和系统留余量。
- 缓存内容可随时丢弃：删掉目录重建即可，代价是回源。

### 2.2 `cluster.toml`

一份文件带三个节，每个角色只读自己那一节；命令行参数覆盖文件里的同名字段。**未知字段会被拒绝**，所以 `--metrics-addr` 只能写在命令行上。

```toml
# /etc/open-store/cluster.toml
# 三类节点共用一份；每台机器自己的身份（node_id、data_dir、监听地址）用命令行覆盖，见 2.3。

[master]
listen_addr = "0.0.0.0:9000"                   # gRPC；Raft 监听 peers 里本节点 id 对应的地址
data_dir = "/data/open-store/master"           # WAL 与快照
slot_count = 4096                              # 虚拟槽位数：决定块怎么摊到 Worker，上线后不要改
replication_factor = 2                         # 每个槽位几份缓存（含主）：每个槽位除主之外的副本 Worker 由它定
worker_timeout_ms = 30000                      # Worker 这么久没有心跳就标记离线，保留槽位
# 一个分片的三个 gRPC 地址放在同一个字符串中
metastore_addrs = ["http://10.0.0.21:9100,http://10.0.0.22:9100,http://10.0.0.23:9100"]

[master.raft]
node_id = 1
peers = { 1 = "10.0.0.11:9001", 2 = "10.0.0.12:9001", 3 = "10.0.0.13:9001" }

[metastore]
inode_cache_bytes = 134217728                  # 128 MiB，设为 0 关闭 inode 缓存
dentry_cache_bytes = 50331648                  # 48 MiB，设为 0 关闭目录项缓存
listen_addr = "0.0.0.0:9100"
data_dir = "/data/open-store/metastore"        # WAL、快照与 RocksDB
backend = "rocksdb"                            # 生产默认；memory 只用于测试，重启即丢
master_addr = "http://10.0.0.100:9000"         # 同步 Mount 表：必须落在 Leader 上（VIP/LB）

[metastore.raft]
node_id = 1
peers = { 1 = "10.0.0.21:9101", 2 = "10.0.0.22:9101", 3 = "10.0.0.23:9101" }

[worker]
data_addr = "10.0.0.31:9201"                   # 数据面地址：客户端和其它 Worker 要连得进来，不能写 0.0.0.0
control_addr = "10.0.0.31:9200"                # 控制面地址：Master 要连得进来
master_addr = "http://10.0.0.100:9000"
heartbeat_interval_ms = 5000                   # 须明显小于 worker_timeout_ms
disks = [
  { path = "/mnt/nvme0/open-store", capacity_bytes = 7000000000000 },
  { path = "/mnt/nvme1/open-store", capacity_bytes = 7000000000000 },
]

[worker.background]
mib_per_sec = 64   # 整数 MiB/s，0 关闭速率限制
concurrency = 4    # 后台并发填充的块数上限，最小为 1
```

多进程部署时，在 `[master]`、`[metastore]`、`[worker]` 三节分别设置相同的 `internal_token`。例如用 `openssl rand -hex 32` 生成一次，仅向这三类服务分发。Worker 注册、心跳和 MetaStore 挂载同步需要此令牌；缺失或不匹配会收到 `Unauthenticated`。控制面使用 HTTP，需通过受保护的网络传输令牌和回源凭据。`all-in-one` 在启动时自动生成并分发进程内令牌。Worker 的 `read_timeout_ms` 默认 30000，包括等待前台并发槽的时间。

实际部署里更省事的做法是每台机器只放自己那一节，免去一堆覆盖参数。FUSE 与 S3 Gateway 没有配置节，只有命令行参数（见 2.3）。

#### MetaStore 热缓存容量

以上是每个 MetaStore 进程的默认预算，修改配置后重启生效。两类缓存各有 64 个分片，独立均分预算，分片之间不借用空间。条目按需分配。读命中会设置引用位，空间不足时 CLOCK 会跳过最近使用的条目并清掉引用位。一次准入最多检查 64 个槽，放不下就直接返回后端读到的结果。缓存只保存已提交的正向记录，更新时失效，安装快照时清空。

计费按每个分片曾同时驻留的最大条目数为索引和槽位预留每条 128 B，另加键、inode 及其字符串容量，各部分向上取整到 16 B。删除记录会释放正文计费，已分配的槽位留待复用。以 64 位平台、32 B 文件名、96 B 相对路径、32 B ETag 的字符串容量为例，一个文件约占 448 B inode 和 176 B 目录项。5,000 万文件约需 29.1 GiB，另需考虑父目录、分片偏差、字符串容量差异和冷数据的影响。可从 inode 28 GiB、目录项 12 GiB 开始验证。进程内的 `MetaStoreHandle::cache_stats()` 依次返回这两类缓存的预算、计费、条目数、命中、未命中、淘汰和绕过次数。采样按分片汇总。

预算约束热缓存计费。评估进程和整机峰值时，还要为哈希表扩容、分配器、在途引用、RocksDB、Raft、快照和系统页缓存单独留空间。

### 2.3 启动命令

**首次部署先起 id 最小的那个节点**：Raft 组由 `peers` 里 id 最小的节点负责初始化。

```bash
# Master，节点 N = 1 2 3
open-store master --config /etc/open-store/cluster.toml --raft-id N \
  --data-dir /data/open-store/master

# MetaStore，节点 N = 1 2 3
open-store metastore --config /etc/open-store/cluster.toml --raft-id N \
  --data-dir /data/open-store/metastore --backend rocksdb

# Worker：--metrics-addr 不传则不开启端点，其余行为完全不变
open-store worker --config /etc/open-store/cluster.toml --metrics-addr 0.0.0.0:9400

# S3 Gateway：无状态，放在离读者最近的地方
open-store s3-gateway --master http://10.0.0.100:9000 --listen 0.0.0.0:9300

# FUSE：只读挂载。非 root 用户要 --allow-other，需在 /etc/fuse.conf 里放开 user_allow_other；可选 --cached-read 开启版本隔离的内核页缓存读取
mkdir -p /mnt/open-store
open-store fuse --master http://10.0.0.100:9000 --mountpoint /mnt/open-store --allow-other
```

命令行覆盖配置文件的参数：Worker 常用 `--data-addr`、`--control-addr`、`--master`、`--disk PATH:CAPACITY_BYTES`（可重复）；MetaStore 常用 `--listen`、`--data-dir`、`--raft-id`、`--voter ID=ADDR`（可重复）、`--master`、`--backend`；Master 常用 `--listen`、`--data-dir`、`--raft-id`、`--voter`、`--slot-count`、`--replication-factor`、`--metastore-addr`；日志用 `--log-level` 或环境变量 `RUST_LOG`，默认 `info`，写到 stderr。

单进程 `open-store all-in-one` 只用于开发与冒烟：所有角色同进程、单选民 Raft、每 Worker 一块盘。它同样接受 `--metrics-addr`，端点上的指标是进程内所有 Worker 之和。

同一数据目录内，`all-in-one` 按 `worker-N` 目录序号分配稳定的 `all-in-one/worker-N` 注册键。重新启动时 TCP 端口可以改变。减少 `--workers` 会在启动时移除超出数量的本地成员并重排槽位，保留它们的磁盘目录。之后增加数量时，重新加入的成员会获得新的 ID。独立部署的 Worker 仍由运维人员显式移除。验证结果见[一体化重启测试](worker-restart.md#一体化重启与扩缩容)。

### 2.4 systemd

```ini
# /etc/systemd/system/open-store-worker.service
[Unit]
Description=open-store worker
After=network-online.target remote-fs.target
Wants=network-online.target

[Service]
Type=simple
ExecStart=/usr/local/bin/open-store worker --config /etc/open-store/cluster.toml --metrics-addr 0.0.0.0:9400
Restart=on-failure
RestartSec=5
# SIGTERM 即优雅退出：停掉预读、关掉缓存引擎
KillSignal=SIGTERM
TimeoutStopSec=60
LimitNOFILE=1048576

[Install]
WantedBy=multi-user.target
```

Master 与 MetaStore 用同一个样子，把 `ExecStart` 换成 2.3 里对应的命令；MetaStore 的 `TimeoutStopSec` 给到 120，给 RocksDB 与快照留时间。

### 2.5 部署后的验证

```bash
OPEN_STORE="open-store --master http://10.0.0.100:9000"

$OPEN_STORE mount list                       # 连得上 Master Leader
curl -fsS http://10.0.0.31:9400/healthz       # 每台 Worker 都应答 ok
curl -s http://10.0.0.31:9400/metrics | grep -E "healthy_disks|unhealthy_disks"
#   open_store_worker_healthy_disks   的值 == 该 Worker 配置的盘数
#   open_store_worker_unhealthy_disks 0
```

---

## 3. 挂载与数据接入

```bash
# 1. 注册一个 bucket。凭据只进 Master（Raft 复制），由它同步给 Worker 和 MetaStore；客户端永远不碰 AK/SK
open-store mount create --master http://10.0.0.100:9000 \
  --name ds --endpoint https://s3.example.com --region us-west-2 \
  --bucket datasets --prefix "" --access-key "$AK" --secret-key "$SK"
#   公共 bucket 省略 --access-key / --secret-key
#   --block-size 默认 4 MiB（范围 64 KiB ~ 64 MiB），文件导入时固化进元数据

# 2. 可选。MASTER 指向上一步的 Master 地址，JOB_ID 取提交返回的 job_id
open-store job import /ds/train --master "$MASTER"
open-store job status "$JOB_ID" --master "$MASTER"
open-store job cancel "$JOB_ID" --master "$MASTER"  # 仅在需要停止时执行

# 3. 读取与校验
open-store ls   --master http://10.0.0.100:9000 /ds/train
open-store stat --master http://10.0.0.100:9000 /ds/train/part-000.bin
open-store cat  --master http://10.0.0.100:9000 /ds/train/part-000.bin | sha256sum
AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x aws configure set default.s3.addressing_style path
AWS_ACCESS_KEY_ID=x AWS_SECRET_ACCESS_KEY=x aws --endpoint-url http://10.0.0.41:9300 s3 ls s3://ds/train/
#   Gateway 不校验签名；aws CLI 没有匿名模式，随便填一对密钥即可
```

凭据从环境变量带进命令行，别写进脚本和 shell 历史；轮换见第 6 节。

**按需访问**。挂载后可直接读取或列举。未主动导入的目录按需发现直接子项，普通列举默认每页 1000 项。`ls` 逐页输出，SDK 的 `read_dir_page` 按续页标记继续，即使当前页未满也应检查该标记。`readdir` 会聚合全部页。

**后台导入**。原顶层 `import` 命令已迁移至 `job import`，无需挂载 ID。支持挂载根 `/ds`、子目录或文件。Master 在提交前检查挂载，拒绝相对路径、根路径和未挂载路径。挂载内的对象由后台任务检查。任务只导入元数据，预热文件内容可用 `load`。

已知是目录时，使用 `open-store job import /ds/train/ --master "$MASTER"` 可省去单文件探测。正常目录页直接采用 LIST 属性。缺少有效 ETag 或同一文件发生并发发布时，MetaStore 才补查相关文件。源端后续写入由下一次导入或单文件 `refresh` 发布。出现版本冲突时，确认目标内容后再显式发布并重新打开或重新提交 Load。详见[目录导入验证](import-list.md)。

提交成功返回 `job_id`，客户端可退出。用 `job status` 查看已处理文件数 `imported_files` 和遍历完成的目录数 `completed_dirs`。取消会阻止后续页调度，在途页可能完成，已提交的元数据会保留。SDK 对应 `import_async("/ds/train")`、`get_job_status` 和 `cancel_job`。

**调度与重试**。Leader 在创建任务的 Raft 写入成功后通知单个调度循环。空闲时首个通知开启固定 1 ms 合并窗口，后续通知不延长窗口。通知最多积存一个唤醒许可，任务以已提交的记录为准。每轮只遍历活跃任务，每个可运行任务最多处理一页。还有任务成功推进游标且未结束时，调度器让出执行权后继续下一轮。检查点写入不触发通知。

没有进展时，Leader 等待新通知或 20 ms 兜底定时器。单个任务的页请求遇可重试错误或游标停滞时，该任务从 20 ms 开始独立指数退避，最长 1 秒。其他任务的通知不能提前解除退避。检查点写入等整轮错误按 20 ms 退避。换届后新 Leader 从已提交的检查点恢复，不继承旧 Leader 的重试时间。调度循环按顺序执行页请求，慢页可能延后下一轮，20 ms 不保证任务启动或完成延迟。


---

## 4. 可观测性

### 4.1 端点

Worker 带 `--metrics-addr` 启动后，多出一个极简 HTTP 端点（`tokio::net::TcpListener`，零新增依赖）：

| 路径 | 应答 | 用途 |
| :--- | :--- | :--- |
| `GET /metrics` | `200`，`text/plain; version=0.0.4; charset=utf-8` | Prometheus 文本格式，每次抓取时实时读取 |
| `GET /healthz` | `200`，`ok\n` | 存活探针：进程还在、运行时还在干活 |
| 其它 | `404` | |

- 每次抓取都是实时值：回源字节由 Worker 边跑边计数，命中/回源/写失败读的是回源引擎的统计，健康盘数读的是缓存盘状态。抓取之间不缓存。
- `/healthz` 只表示存活。盘掉了它照样 200，那是 `open_store_worker_unhealthy_disks` 的事。
- 端点只监听，不认证：绑在内网地址或 `127.0.0.1` 上，不要暴露到公网。

### 4.2 指标

| 指标 | 类型 | 含义 |
| :--- | :--- | :--- |
| `open_store_cache_hits_total` | counter | 读请求在本地盘缓存里找到的块数 |
| `open_store_cache_misses_total` | counter | 没找到、于是去 Peer 或 UFS 拉取的块数：**按回源次数计**，多个读者共享一次回源只算 1 |
| `open_store_fetch_bytes_total{source="peer\|ufs"}` | counter | 回源字节，按来源分：`peer` 是从别的 Worker 拉（槽位迁移），`ufs` 是从对象存储拉 |
| `open_store_cache_write_failed_total` | counter | 回源成功但没能写进盘缓存的块数（盘满、盘故障）。读仍然成功，只是下次还得回源 |
| `open_store_stale_version_total` | counter | 因对象在记录版本之后被改写而拒绝的读（UFS 返回 `412`） |
| `open_store_singleflight_dedup_total` | counter | 预留。回源引擎目前不统计「加入在途回源」的次数，**当前恒为 0** |
| `open_store_worker_healthy_disks` | gauge | 正在服务的缓存盘数 |
| `open_store_worker_unhealthy_disks` | gauge | 不服务的缓存盘数：掉线，或启动时就没打开 |

命中率、各来源带宽这些比值由 PromQL 算，不单独导出（见 4.5）。进程重启计数器归零，`rate()` 会自动处理。

**尚未覆盖**：`fetch_bytes` 没有按优先级（P0/P1/P2）拆分——回源引擎没有把优先级传到能数字节的地方；Master、MetaStore、Job 的指标（`raft_apply_latency`、`job_progress`）与 `foyer` 淘汰率不在本端点。

### 4.3 Prometheus 抓取

```yaml
# prometheus.yml
scrape_configs:
  - job_name: open-store-worker
    metrics_path: /metrics
    scrape_interval: 15s
    scrape_timeout: 10s
    static_configs:
      - targets: ["10.0.0.31:9400", "10.0.0.32:9400", "10.0.0.33:9400"]
        labels:
          cluster: prod

  # 存活探针（可选，需要 blackbox_exporter）
  - job_name: open-store-worker-health
    metrics_path: /probe
    params:
      module: [http_2xx]
    static_configs:
      - targets: ["http://10.0.0.31:9400/healthz", "http://10.0.0.32:9400/healthz"]
    relabel_configs:
      - source_labels: [__address__]
        target_label: __param_target
      - source_labels: [__param_target]
        target_label: instance
      - target_label: __address__
        replacement: 127.0.0.1:9115   # blackbox_exporter
```

### 4.4 告警

```yaml
# rules/open-store.yml
groups:
  - name: open-store-worker
    rules:
      # 缓存盘离线：拔盘、挂载丢了、盘身份变了
      - alert: OpenStoreDiskOffline
        expr: open_store_worker_unhealthy_disks > 0
        for: 1m
        labels: { severity: warning }
        annotations:
          summary: "{{ $labels.instance }} 有 {{ $value }} 块缓存盘不服务"

      # 全部缓存盘都没了：这个 Worker 只能透传
      - alert: OpenStoreNoHealthyDisk
        expr: open_store_worker_healthy_disks == 0
        for: 1m
        labels: { severity: critical }
        annotations:
          summary: "{{ $labels.instance }} 没有任何可用缓存盘"

      # 缓存写失败：盘满或盘只读。读不断，但命中率会掉
      - alert: OpenStoreCacheWriteFailed
        expr: sum by (instance) (rate(open_store_cache_write_failed_total[5m])) > 0
        for: 5m
        labels: { severity: warning }
        annotations:
          summary: "{{ $labels.instance }} 回源块写盘失败，每秒 {{ $value | humanize }} 个"

      # 命中率骤降：有流量、但十次里超过两次要回源
      #   阈值 0.8 按业务基线调；冷启动、Free、Worker 重排后会短暂触发，属预期
      - alert: OpenStoreHitRatioDrop
        expr: |
          sum by (instance) (rate(open_store_cache_hits_total[10m]))
            / (sum by (instance) (rate(open_store_cache_hits_total[10m]))
              + sum by (instance) (rate(open_store_cache_misses_total[10m]))) < 0.8
          and
          sum by (instance) (rate(open_store_cache_hits_total[10m])
            + rate(open_store_cache_misses_total[10m])) > 10
        for: 10m
        labels: { severity: warning }
        annotations:
          summary: "{{ $labels.instance }} 命中率 {{ $value | humanizePercentage }}"

      # StaleVersion 飙升：对象在被并发改写，或客户端拿着过期元数据在读
      - alert: OpenStoreStaleVersionSpike
        expr: sum by (instance) (rate(open_store_stale_version_total[5m])) > 1
        for: 5m
        labels: { severity: warning }
        annotations:
          summary: "{{ $labels.instance }} 每秒 {{ $value | humanize }} 次读因对象版本变更被拒"

      # 端点抓不到：进程挂了，或运行时卡住
      - alert: OpenStoreWorkerDown
        expr: up{job="open-store-worker"} == 0
        for: 2m
        labels: { severity: critical }
```

### 4.5 常用查询

```text
# 命中率
sum(rate(open_store_cache_hits_total[5m]))
  / (sum(rate(open_store_cache_hits_total[5m])) + sum(rate(open_store_cache_misses_total[5m])))

# 回源带宽（字节/秒），按来源
sum by (source) (rate(open_store_fetch_bytes_total[5m]))

# 槽位迁移期间 Peer 承担的回源占比：越接近 1，说明迁移没走 S3
sum(rate(open_store_fetch_bytes_total{source="peer"}[5m]))
  / sum(rate(open_store_fetch_bytes_total[5m]))

# 每秒回源次数。命中 Peer 时无需访问 S3，Worker 每个冷块只需一次条件 Range GET
sum(rate(open_store_cache_misses_total[5m]))
```

对象存储侧实际收到多少请求，只有对象存储自己知道；`bench_m3.py` 的 S3 桩会直接给出 HEAD 与 GET 的次数，见第 7 节。

---

## 5. 部署与重启

### 5.1 数据面与缓存盘

Worker、SDK、CLI、Gateway 和 FUSE 统一使用 v1 数据帧。每块缓存盘的 `disk.meta` 记录磁盘 ID、`layout_version = 1` 和 `key_bytes = 52`。缓存键包含逻辑地址和[内容标识](cache-identity.md)。

首次部署使用空目录。相同构建正常重启时复用原目录和热块。Worker 在打开缓存引擎前检查盘格式。格式不符时保留原目录，另配空目录后按需回源或运行 Load。不要手动修改或单独删除 `disk.meta`。

同一构建逐台重启时，先验证当前节点恢复，再操作下一台。读请求受到的影响如下。

- Worker、Gateway、FUSE 无状态，重启只影响在途请求。
- **Master 不可用期间，读照常**：Worker 用最后一次同步到的 Mount 表和槽位表继续服务，只是新开文件（要查元数据）受影响。
- **MetaStore 不可用期间，已打开的文件继续读**，新开文件失败。
- MetaStore 发生故障后，恢复时间取决于选举、连接超时和重试时机。若分片失去多数派，切换入口也无法提交写入。

### 5.2 多地址故障转移与 Leader 探测

当前实现已支持**多地址配置与线性一致 Follower Read**，无需强依赖 VIP/LB：

- **Master**：Worker、MetaStore 与客户端的 `--master` / `master_addr` 均支持逗号分隔的多节点列表（如 `http://10.0.0.1:9000,http://10.0.0.2:9000,http://10.0.0.3:9000`），遇到连接断开或非 Leader 自动切换。如需接入四层 LB，健康检查仍可用 `open-store mount list --master http://127.0.0.1:9000`（仅在 Master Leader 上成功）。
- **MetaStore** 的 `metastore_addrs` 每个数组元素代表一个分片，同一元素中用逗号分隔副本地址。地址顺序不随 Leader 选举改变。SDK、Master 任务和跨分片路径查找都按 inode 确定分片，连接失败时仅在该分片内尝试其他副本。任何副本都可以把写请求转发给 Leader。
  - SDK 默认轮询健康副本读，Follower 通过合并的 `GetReadIndex` 确认读位置。设置 `OPEN_STORE_FOLLOWER_READ=0` 可关闭轮询和服务端 Follower 本地读，故障切换仍然生效。
  - `Refresh` 重试沿用原版本，后台导入重试沿用上一检查点的页游标。同步 `Import` 发出后丢失响应，SDK 返回 `OutcomeUnknown`。请先核对目录和文件版本，再决定是否重新导入。需要断点续跑时使用后台导入。

  MetaStore 默认在本地请求开始和结束时校验快照安装序号。安装期间或请求跨越快照替换时，服务返回可重试的 `Unavailable`，避免把恢复中的临时缺失报告为文件不存在或空目录。安装失败后，本地读取保持不可用，直到成功重试或重启恢复。普通日志提交和生成快照不会改变安装序号。详见[快照安装隔离选型记录](snapshot-install.md)。

  - **注意**：开启 Follower Read 后，`GetAttr` / `StatPath` 在 Follower 上也会正常返回成功，**不能再用 `GetAttr` 判断 MetaStore Leader**；如需定位 Leader，应检查 `GetReadIndex` RPC（仅 Leader 成功）或节点日志。

详见[MetaStore 副本路由和故障验证](metastore-failover.md)。

### 5.3 Worker

**原地重启（同一台机器、同样的地址和盘）——常规做法：**

```bash
systemctl stop open-store-worker          # SIGTERM：停预读、关缓存引擎，盘上的块都还在
install -m 0755 open-store /usr/local/bin/open-store
systemctl start open-store-worker
curl -fsS http://10.0.0.31:9400/healthz
curl -s   http://10.0.0.31:9400/metrics | grep -E "healthy_disks|unhealthy_disks"
```

Worker 以 `worker_key` 注册，未配置时使用规范化的数据地址。保持该键不变时，Master 沿用已有的 `worker_id`。心跳超时只会标记离线，恢复注册后可继续使用原有槽位和缓存。显式移除 Worker 才会删除注册记录并重排槽位。

重启期间发往这台 Worker 的读可能失败。逐台检查健康状态、缓存命中率和回源量。使用新缓存目录时，可以提前运行 `open-store load --master http://10.0.0.100:9000 1 train/ --recursive --replicas 2`。

**先扩后缩（希望迁移不碰 S3、且能腾出机器时）：**

1. 用同一构建增加一台 Worker，使用独立的 `worker_key`、地址和缓存目录。
2. Master 重排后，偏好新节点的槽位迁过去，`prev_primary` 指向还活着的旧 Worker。新主被读到时，从旧主一次内网单跳拉块，不走 S3。在 Prometheus 上看新节点：

   ```text
   rate(open_store_fetch_bytes_total{source="peer"}[1m]) > 0
   rate(open_store_fetch_bytes_total{source="ufs"}[1m])  == 0
   ```

3. 迁移按需进行。检查新节点的命中率，必要时运行 Load 预热。
4. 确认可以下线后停止原 Worker，通过 `open-store worker remove --master http://10.0.0.100:9000 --id <id>` 移除注册。确认槽位重排和读请求恢复。其余节点未命中的块会按需回源。

### 5.4 MetaStore

一次一个节点，**Follower 先、Leader 最后**：

```bash
# 对 Follower：
systemctl stop open-store-metastore && install -m 0755 open-store /usr/local/bin/open-store && systemctl start open-store-metastore
#   确认节点重新加入：gRPC 端口恢复监听，日志无错误；经 VIP 的读仍正常
open-store stat --master http://10.0.0.100:9000 /ds

# Leader 最后一个动：停掉后 Raft 在几百毫秒内选出新 Leader，VIP 跟过去
```

- 重启 Leader 的那一下，新开文件会失败一小段时间，已打开的文件不受影响。
- 不要同时停两个节点：丢了多数派，整个组不再应答，直到其中一个回来。
- MetaStore 的 RocksDB、快照和 WAL 共同保存目录树。重启失败时保留完整目录。

### 5.5 Master

与 MetaStore 相同：Follower 先、Leader 最后，一次一个。

- Master 不可用时，Worker 的心跳只是记一条警告，下一轮再试；读数据照常。受影响的是新 Worker 注册、Mount 变更、Job 提交与新开文件时的拓扑查询。
- Leader 重启后 `SlotTable` 仍在（Raft 复制的状态），不会因为切主而重排。

### 5.6 S3 Gateway 与 FUSE

无状态，随时重启，客户端自己会重连。FUSE 重挂前先确认挂载点已卸载干净：

```bash
umount /mnt/open-store && open-store fuse --master http://10.0.0.100:9000 --mountpoint /mnt/open-store --allow-other
```

### 5.7 验收与恢复

| 检查 | 命令 / 查询 | 期望 |
| :--- | :--- | :--- |
| 每台 Worker 存活、盘齐 | `curl :9400/healthz`；`open_store_worker_unhealthy_disks` | `ok`；`0` |
| 命中率回到基线 | 4.5 的命中率查询 | 不低于重启前 |
| 没有写失败、没有版本拒绝激增 | `rate(open_store_cache_write_failed_total[10m])`、`rate(open_store_stale_version_total[10m])` | `0` |
| 数据一致 | `open-store cat … \| sha256sum` 对比对象存储侧 | 相同 |

需要恢复开发环境时，使用与备份配套的构建和完整数据目录。恢复元数据后按上表核对数据内容。

---

## 6. 日常运维

### 6.1 告警处置

| 现象 | 先看 | 处置 |
| :--- | :--- | :--- |
| `OpenStoreDiskOffline` | Worker 日志里的 `cache disk offline`（掉了）或 `cache disk unavailable`（启动时没打开） | 挂载丢了就恢复挂载；盘坏了就换盘，换上的新盘是空目录，自动生成新的 `disk_id`。**下线的盘恢复后需要重启 Worker 才会重新启用** |
| `OpenStoreCacheWriteFailed` | 日志里的 `cache write failed`：是 `no healthy cache disk`、盘满，还是 `block was not admitted to disk cache` | 盘满了：调小 `capacity_bytes` 或扩盘，改了要重启。`not admitted` 且盘没满：并发回源丢写（第 8 节第 6 条），降低并发等修复 |
| `OpenStoreHitRatioDrop` | 是不是刚做过 Free / 升级 / 扩缩容；数据集是否大过缓存总容量 | 预期的就等它回来；数据集大于缓存时命中率上限就是容量比，考虑加盘 |
| `OpenStoreStaleVersionSpike` | 对象存储侧有没有在批量覆盖；客户端是否长时间持有打开的句柄 | 批量写入期间会触发，属于设计行为：宁可报错也不混版本。写入结束后主动刷新，核对目标 ETag 并重新打开文件 |
| 读报错 `does not answer` | Worker 进程在不在、端口通不通 | 检查 `worker list`。恢复原节点，或在确认退役后显式移除它以重排槽位 |

### 6.2 缓存管理

```bash
# 释放一个路径的缓存（异步 Job，按槽位下发到相关 Worker）
open-store free --master http://10.0.0.100:9000 1 train/old/ --recursive
open-store job status --master http://10.0.0.100:9000 <job_id>       # 等 state 变成 succeeded
open-store job cancel --master http://10.0.0.100:9000 <job_id>

# 预热（后台 Job）。--replicas：每个块最终几份缓存，含主，不传由 Master 定
open-store load --master http://10.0.0.100:9000 1 train/ --recursive --replicas 2
```

预热是离线任务。大文件处理期间，后续任务可能保持 `PENDING`。提交后可以断开连接，按需查询或取消。进度按页提交，处理大文件时可能长时间不变。

每个 Worker 上的 Load 和 Replicate 共用 `[worker.background]` 的额度，修改配置后重启该 Worker 生效。默认每秒补充 64 MiB，最多积攒 1 秒，提交新任务不会重置额度。本地未命中时，Worker 在读取 Peer 或 UFS 前按块的逻辑长度扣减额度。整块读写可能短时超过设定速率。前台读取使用独立额度。

### 6.3 对象被改写之后

**一致性边界**。UFS 是数据源。外部覆盖不会主动通知缓存，全部命中时可以一直读到旧版本。懒加载只有在回源校验发现 ETag 不匹配时才知道对象已变化。不要依赖下一次读取来发布更新。

**业务更新流程**。对同一对象串行执行覆盖，等待 UFS 写入成功并可读，再主动刷新元数据：

```bash
open-store refresh --master http://10.0.0.100:9000 /ds/train/part-000.bin
```

核对返回的 ETag 与业务写入的目标版本。并发刷新可能返回其他请求已提交的版本，超时或结果不符时应重新查询并核对，不能直接宣布发布成功。`free` 只释放数据块，不更新文件版本。需要预热时，在确认刷新后执行 `load`。

**单文件原子发布的目标语义**。以 MetaStore 提交该文件的新版本、ETag 和大小为切换点。与切换重叠的打开操作可绑定旧版或新版。发布成功后新打开的读者应绑定新版或更新的版本。已经绑定旧版的句柄或请求可以读完旧版，旧块无法取得时必须报错，不能用新版补齐。已输出部分内容的流失败后，调用方应丢弃本次结果并重新打开。多次独立 Range GET 需要调用方用同一个 ETag 做 `If-Match`。该边界不覆盖整目录、多个文件或 UFS 写入与元数据提交之间的时间窗口。

**读取冲突处理**。SDK 在检测到版本冲突时返回 `StaleVersion`，不会自动刷新元数据。FUSE 返回 I/O 错误。S3 GET 在响应开始前返回 `InternalError`，开始后中断传输。客户端重试前应确认业务已经发布目标版本。启用客户端属性缓存或 FUSE 内核缓存时，还需验证发布后的失效行为，仅靠 TTL 无法保证切换后立即可见。

**频繁覆盖同一对象时**，先核对每次 Refresh 返回的 ETag。若能控制发布节奏，可以用返回的属性调用 SDK 的 `open_attr`，完整读取该版本后再覆盖。此举会拉长发布间隔，且缓存仍可能被淘汰。需要让旧读者可靠地读完时，为各版本使用独立的对象路径，并在读者结束前保留旧对象。参见[并发覆盖验证结果与复现步骤](version-consistency.md)。

### 6.4 凭据轮换与卸载

- 轮换凭据、卸载 Mount 都会让 `mount_rev` 递增；Worker 在下一次心跳同步到新表，之后带着旧 `mount_rev` 的请求一律被拒（`InvalidMount`）。客户端重新打开文件即拿到新的 `mount_rev`。
- 卸载：`open-store mount delete --master http://10.0.0.100:9000 <mount_id>`。卸载后文件不可再读，各 Worker 盘上的缓存块留在原地等淘汰。
- `UpdateMountCredentials` RPC 已有（SDK `update_mount_credentials`），CLI 暂无对应子命令。

---

## 7. 压测与 Benchmark

`scripts/bench_m3.py`（纯 Python 3 标准库，3.8+）对比**直连 S3** 与**经 open-store 的冷读 / 热读**的吞吐（MB/s）和 P50 / P99 延迟（ms），输出 Markdown 报告。默认一条命令在一台机器上完成全部：起内置 S3 桩、`all-in-one` 集群（带 `--metrics-addr`）与 S3 Gateway，上传数据集，逐目标测量，打印报告，收尾清理。

```bash
# 报告里的数字只认 release 构建
cargo build --release -p open-store

# 单机全流程。运行目录放 SSD（实验室机器用 /media/ssd* 下的独立 per-run 目录）
scripts/bench_m3.py --open-store target/release/open-store \
  --work-dir /media/ssd0/bench/m3-$(date +%Y%m%d-%H%M) \
  --files 256 --file-size 64MiB --concurrency 32 \
  --out m3-64MiB.md --json m3-64MiB.json

# 接近真实 S3：每次读 20 ms 延迟、200 MB/s 带宽
scripts/bench_m3.py --stub-latency-ms 20 --stub-mbps 200 --files 128 --file-size 64MiB

# S3 故障注入：10% 的对象读返回 503（故障在数据集导入之后才生效）
scripts/bench_m3.py --stub-error-rate 0.1 --files 128 --file-size 16MiB

# 去掉页缓存干扰：每个阶段前执行的命令（需要相应权限）
scripts/bench_m3.py --pre-pass "sync && echo 3 | sudo tee /proc/sys/vm/drop_caches"
```

**多机拓扑**（集群按第 2 节部署）：S3 桩单独起在对象存储那台机器上，集群里的 Mount 指向它，然后附加到现成的集群与 Gateway：

```bash
# 对象存储机
scripts/bench_m3.py --serve-stub --stub-listen 0.0.0.0:9500 --stub-dir /media/ssd0/s3
# 压测机：--master-addr 指向 Master VIP，--gateway-addr 指向任一 Gateway
open-store mount create --master http://10.0.0.100:9000 --name bench --endpoint http://10.0.0.61:9500 \
  --region us-east-1 --bucket bench
scripts/bench_m3.py --no-launch --s3-endpoint http://10.0.0.61:9500 \
  --master-addr 10.0.0.100:9000 --gateway-addr 10.0.0.41:9300 --metrics-addr 10.0.0.31:9400 \
  --targets s3,gateway,fuse --fuse-dir /mnt/open-store
```

`--metrics-addr` 只能是一个端点：多 Worker 的集群里，它就是被指到的那台 Worker。集群一级的判断（热读有没有碰 S3）以 S3 桩自己的计数为准，那一列是全集群的。

怎么读报告：

| 列 | 含义 |
| :--- | :--- |
| **Read = cold** | 跑之前先执行了 `free` Job 丢掉缓存块，这一轮每个块都是回源 |
| **Read = hot** | 紧跟在 cold 之后再读一遍：应当全部命中，`S3 GET` 为 0 |
| **MB/s** | 该阶段总字节 ÷ 墙钟时间（10⁶ 字节 = 1 MB）；P50 / P99 是单个对象整读的延迟（最近秩） |
| **Hits / Misses / From UFS / From peers** | 阶段前后 `/metrics` 的增量，即 Worker 指标对这一轮的说法 |
| **S3 HEAD / S3 GET / S3 bytes** | S3 桩自己的计数：对象存储侧实际收到的请求 |

热读检查失败时，先看冷读那一行的 **Write failures**：不为 0 就是并发回源丢写（第 8 节第 6 条），检查的 Detail 里会直接写明。

冷读阶段 Hits 不为 0 是正常的：顺序读的预读（P1）会抢在读者前面把下一块拉进缓存，读者随后来取就算命中。判断冷读是否真冷，看的是**这一轮从 S3 拉了多少字节**，报告末尾的 Checks 直接给结论。退出码：`0` 全部读成功且检查通过；`1` 有读失败或运行中断；`2` 检查未通过（例如热读阶段出现了 S3 GET）。

对比一个**已有**的 S3（例如实验室的 S3 服务）时用 `--s3-endpoint`，凭据走 `AWS_ACCESS_KEY_ID` / `AWS_SECRET_ACCESS_KEY`。

---

## 8. 已知限制与灰度边界（当前实现）

1. **安全与鉴权边界**：`open-s3-gateway` 当前仅校验桶名和只读方法（`GET`/`HEAD`），尚未内置 SigV4 身份认证；控制面 gRPC 为明文传输，Mount 静态 AK/SK 随 Master Raft 状态持久化。内网单租户灰度请配合独立网段、端口白名单与仅限目标前缀的只读账号；多租户或共享网络上线前需先补齐认证与 TLS。
2. 每台 Worker 应使用唯一的 `worker_key`。两个在线进程复用同一键时，Master 会把它们当作同一台 Worker，后一次注册会覆盖地址。
3. SDK 的同步导入仍受客户端 RPC 时限约束。大目录建议使用 `job import`。主动导入完成的目录保留完成标记，外部新增对象可通过再次导入发现。
4. **指标与探针缺口**：当前仅 Worker 暴露 `/metrics` 与 `/healthz`；`singleflight_dedup_total` 恒为 0，`fetch_bytes` 没有优先级维度；Master / MetaStore / Gateway / FUSE 的独立指标、Raft lag 观测与 Worker 摘流命令尚未补齐。
5. **FUSE 边界**。只读挂载，`statfs` 当前返回 0 容量和 inode。目录按句柄分页，遍历期间的外部变更不提供跨页快照。

> **已修复的历史限制**：多 Master 故障转移、线性一致 Follower Read、文件末尾越界预读 `HEAD`、`foyer` 写队列阈值（已由默认 16 MiB 提升至 **256 MiB**）以及 S3 Gateway 连接任务回收与并发上限（4096）均已在主分支解决。
