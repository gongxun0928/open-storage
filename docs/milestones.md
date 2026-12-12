# Open-Storage (`open-store`) 架构基线与 Milestone 路线图

> **文档状态**：v3.2（终版定稿）  
> **研发纪律**：100% **Clean-Room** 从零实现。所有设计与开发仅在 `open-storage` 仓库内基于本规范与契约完成，严禁参考或复制任何第三方项目源码。

---

## 1. 产品定位与边界（Scope & Non-Goals）

### 1.1 核心定位
一个**极简、高性能、高可靠的分布式对象存储只读缓存加速层**，通过分布式内存 + 本地 NVMe 多级缓存，为 AI 训练、推理加载与数据湖分析提供低延迟、高吞吐的只读加速。

### 1.2 核心能力（In-Scope）
1. **三大对外语义统一收口**（全部直连唯一的 `CacheFileSystem`）：
   - **Rust 原生 SDK**（`open-client`，FUSE 与 S3 Gateway 的共同底座）
   - **POSIX FUSE**（`open-fuse`，基于 `fuser`，支持 Linux / macOS 只读挂载）
   - **S3 Gateway**（`open-s3-gateway`，基于 `s3s`，兼容 `GetObject` / `HeadObject` / `ListObjectsV2` / `ListBuckets`）
2. **100% 纯只读缓存（对象存储 UFS 是唯一数据源）**：
   - 缓存块不可变：`BlockKey = (inode_id, file_version, block_idx)`，与对象存储 `ETag` 绑定，回源强制带 `If-Match`。
   - Worker 完全无状态，随时可杀、重启、扩缩容，零脏数据风险。
3. **统一回源框架与通用轻量 Job 框架（`open-fetch` + `open-job`）**：
   - 零外部数据库依赖（无 MySQL / Postgres / SQLite），统一承载 **P0 前台 Miss 回源**、**P1 流式顺序预读**、**P2 异步集群任务（`Load` 预热 / `Free` 释放缓存 / `Replicate` 多副本内网复制等）** 与 **跨节点内网回源（`PeerSource`）**。
   - **与 `SlotTable` 虚拟槽位调度深度打通**：保证每个 Block 都在其所属的 Primary Worker 上回源；多副本预热/复制（N 副本）仅产生 **1 次 UFS 流量 + (N-1) 份内网流量**。

### 1.3 明确的非目标（Non-Goals / 坚决不做）
- ❌ **不做任何写路径**（不做写缓存/异步刷盘，也不在本轮塞入无跨系统原子性的透传写）
- ❌ **不做重型有状态块管理**（无全局块位置映射表、无全量块汇报、无块租约、无多层冗余文件系统适配）
- ❌ **不引入外部关系型数据库与独立重型数据传输平台**（无 MySQL / Postgres / SQLite / `sqlx`）
- ❌ **不引入非核心生态**：专用表格式/向量引擎绑定、SPDK / RDMA、Hadoop/HDFS JNI 桥接、CSI、回收站、旧式 WebUI
- ❌ **非 `open-metastore` 组件严禁引入 RocksDB**

---

## 2. 锁定架构与核心设计

```text
  [ POSIX (open-fuse) ]    [ Rust SDK (open-client) ]    [ S3 Gateway (open-s3-gateway) ]
          └─────────────────────────────┼─────────────────────────────┘
                                        ▼
                       ┌──────────────────────────────────┐
                       │     CacheFileSystem (Client)     │
                       │ - MetaRouter (Master发现/元缓存)  │
                       │ - SlotRouter + TCP 数据客户端     │
                       └────────┬────────────────┬────────┘
                 ┌──────────────┘                └─────────────────┐
                 ▼                                                 ▼
┌─────────────────────────────────┐  ┌───────────────────────┐  ┌────────────────────────────────┐
│     open-master (OpenRaft)      │◄►│open-metastore(OpenRaft)│ │     open-worker (无状态)        │
│ - 纯内存 + 分段WAL + 原子快照     │  │ - 纯目录树 / Inode    │  │ - 同步 Master Mount 表复用UFS   │
│ - Mount 唯一权威(含UFS凭据)      │  │ - file_version / ETag │  │ - LocalBlockStore (多盘 foyer)  │
│ - Namespace / SlotTable(主/副本  │  │ - 细粒度命名空间锁     │  │   同构盘 + disk_uuid + HRW 路由 │
│   与 prev_primary) / MetaRoute  │  │ - MetaStore trait:    │  │ - FetchEngine (open-fetch):    │
│ - 内嵌独立模块 open-job:         │  │   生产默认 RocksDB    │  │   SingleFlight + P0/P1/P2 QoS  │
│   Job(Load/Free/Replicate)+断点  │  │   测试参考 Mem+WAL    │  │   PeerSource(LocalOnly) -> UFS │
│   Leader独占调度 + SubmitTask   │  └───────────────────────┘  │ - 接收 SubmitTask 执行异步任务  │
└─────────────────────────────────┘                             └───────────────┬────────────────┘
                                                                                ▼
                                                                  [ Object Storage (S3/OpenDAL) ]
```

### 2.1 四项核心工程约定（简洁清晰，不搞过度设计）

1. **版本一致性（极简 `file_version + etag` 规则）**：
   - 打开文件或发起逻辑读时，从 `open-metastore` 获取 `(mount_id, ufs_rel_path, inode_id, file_version, etag, size, block_size)`。
   - 后续读每一块都携带 `(mount_id, ufs_rel_path, inode_id, file_version, etag, block_idx)`：
     - **全缓存热读**：未触发刷新且块全命中时，直接读缓存（0 S3 请求）；`import`/`refresh` 提交后新打开立即看到新 `file_version`。
     - **遇 `412 PreconditionFailed`（S3 被外部覆盖）**：若尚未向调用方交付任何字节，刷一次 `open-metastore` 拿新 `file_version` 整次重试 1 次；若已交付部分字节（例如块 0 已返回、块 1 遇 `412`），**直接报错中止，绝不拼凑半新半旧混版数据**。
2. **Worker 回源凭据**：
   - `open-master` 的 Raft 状态机是 Mount 表唯一权威（存 `mount_id, mount_rev, endpoint, bucket, prefix, ak/sk 或凭据引用`）。
   - Worker 启动及心跳时从 `open-master` 同步 Mount 表到内存，按 `mount_id` 懒初始化并复用 `OpenDAL Operator`；Client 永远不碰 AK/SK。
   - `umount` 或凭据轮换时 `open-master` 递增 `mount_rev`，Worker 同步后删除/重建 Operator，旧 `mount_rev` 请求直接拒绝。
3. **`open-job`（先嵌在 `open-master` 内启动，独立模块化通用任务框架）**：
   - **独立代码边界**：作为独立 crate `open-job`（核心 `JobScheduler`），通过窄 `JobStore` trait 读写控制面；当前挂在 `open-master` 进程内由 **Master Leader 独占启动**，未来可零改造成本拆为独立进程。
   - **多任务类型支持**：统一抽象 `JobKind`（`Load` 主动预热、`Free` 释放指定文件/路径缓存、`Replicate` 热点数据多副本内网扩散，后续按需扩展 `MetaRefresh` 等），Worker 侧统一通过 `SubmitTask` 接收执行。
   - **持久化与 HA**：`open-master` Raft 仅持久化粗粒度 `Job` 元信息 + 分页断点 `list_cursor` + 聚合统计（低频 checkpoint，零外部 DB）；Master 切主后新 Leader 从 `list_cursor` 幂等续跑。
   - **`SlotTable` 调度与多副本省流**：按虚拟槽位表 **`SlotTable`** 将任务通过 `SubmitTask` 下发至对应 **Primary Worker** 执行 UFS 回源并写本地 `foyer`；同槽位的其余 `(N-1)` 个副本 Worker 直接通过内网 `PeerSource` 从 Primary 拉块，保证 **1 次 UFS 流量 + (N-1) 份内网流量**。Worker 宕机/超时时按最新 `SlotTable` 幂等重派。
4. **Worker 多盘存储（方案 A：同构盘 + 每盘独立 `foyer` + `disk_uuid` + HRW）**：
   - 前提：同台 Worker 机器上的缓存盘均为**同构 NVMe 盘**。
   - 每块盘挂载目录写入持久 `disk.meta`（存固定 `disk_uuid`、集群身份、布局版本），每盘独立一个 `foyer` 实例（固定种子 Hasher + 零拷贝 `Bytes` `Code`）。
   - 选盘采用对在线 `{disk_uuid}` 的 **HRW（最高随机权重）一致性哈希**，严禁使用配置下标 `hash % disks.len()`：调换盘序 0 影响；拔掉 1 块故障盘，其余健康盘原有块 **100% 仍在原盘命中**，无需维护额外 Location DB。

### 2.2 技术栈选型与 13 Crate 布局（严格单向依赖）
| 组件 / 层级 | 选型 | 备注 |
| :--- | :--- | :--- |
| 统一共识 | `openraft` | `open-master` 与 `open-metastore` 共用 `open-consensus`（分段 WAL + 原子快照） |
| 控制面 / 数据面 | `tonic` (gRPC) / 轻量二进制 TCP 帧（`tokio`+`bytes`） | 数据面同时承载 Client→Worker 与 Worker↔Worker (`PeerSource`) |
| 对象存储适配 | `opendal`（`open-ufs`） | 首发 S3 兼容协议（`stat`/`range`/`If-Match`/`list`） |
| MetaStore 持久化 | **`RocksDB`（生产默认，严格隔离在 `open-metastore` 内）** | 保留内存实现作测试参考；其余所有 crate 零 RocksDB |
| Worker 本地缓存 | **`foyer`**（封装在 `LocalBlockStore` trait 下） | 每盘独立实例 + `disk_uuid` + HRW；macOS `fs` / Linux `O_DIRECT` |
| FUSE / S3 Gateway | **`fuser`** / **`s3s`** | 均直连 `open-client`（`CacheFileSystem`） |

```text
open-storage/
├── docs/
│   ├── milestones.md              # 本文档：Milestone 路线图与验收门禁
│   └── architecture.md            # M0 落盘：协议、SlotTable 测试向量、状态机与契约规范
├── crates/
│   ├── common/       (open-common)       # 错误码、配置、强类型 ID、SlotTable 确定性路由算法
│   ├── proto/        (open-proto)        # 控制面 gRPC Protobuf + 数据面二进制 TCP 帧编解码
│   ├── consensus/    (open-consensus)    # 统一 OpenRaft 封装（分段 WAL + 原子快照）
│   ├── ufs/          (open-ufs)          # OpenDAL S3 适配层（stat/range/If-Match/list）
│   ├── fetch/        (open-fetch)        # 统一回源框架（窄 trait / SingleFlight / QoS / PeerSource / UfsSource）
│   ├── job/          (open-job)          # 独立通用任务调度模块（JobScheduler: Load/Free/Replicate/Import，初期嵌在 open-master Leader 启动）
│   ├── master/       (open-master)       # Cluster Master（Mount/SlotTable/MetaRoute/Job 状态机）
│   ├── metastore/    (open-metastore)    # 目录树与版本元数据（OpenRaft + 细粒度锁 + RocksDB/Mem）
│   ├── worker/       (open-worker)       # CacheWorker（多盘 foyer + FetchEngine + SubmitTask + TCP Server）
│   ├── client/       (open-client)       # CacheFileSystem + Rust 原生 SDK
│   ├── fuse/         (open-fuse)         # POSIX FUSE 只读挂载（fuser -> open-client）
│   ├── s3-gateway/   (open-s3-gateway)   # S3 Gateway 只读入口（s3s -> open-client）
│   └── bin/          (open-store)        # 统一入口二进制（按 feature 分角色编译：master/metastore/worker/fuse/s3/cli/all-in-one）
└── tests/                                # 独立黑盒验收测试、Chaos 注入与 Benchmark（grok-4.7 主阵地）
```

**CI 强制允许依赖边门禁**：
- `open-consensus` 不依赖 `open-master` / `open-metastore`；
- `open-fetch` 不依赖 `open-worker` / `open-client` / `open-master`（通过窄 trait 反转注入）；
- `open-client` 仅依赖 `open-common` / `open-proto` / `open-ufs`；
- 全仓**仅 `open-metastore` 允许依赖 `rocksdb`**；独立构建 `worker` / `client` / `fuse` / `s3-gateway` / `master` 时依赖闭包严格 **0 `rocksdb`、0 `mysql`/`postgres`/`sqlite`/`sqlx`**。

---

## 3. 团队并行协作机制与评审纪律

| 角色 | 模型 | 职责边界 |
| :--- | :--- | :--- |
| **军师大脑 / Architect** | `gemini-4-neon` | 架构宪章、协议/Trait 契约定稿、任务拆解、调度编排与最终合并决策 |
| **主力编程 A（系统内核）** | `codex/gpt-6.2-astra` | `open-consensus`、`open-master`、`open-metastore`、`open-worker`（多盘 `foyer`）、`open-fetch`、数据面 TCP 协议、`open-fuse` |
| **主力编程 B（工程与访问层）** | `claudeAgent/GLM-5.4[1m]` | Workspace 骨架、`open-common`、`open-proto`、`open-ufs`（含 Mock S3）、`open-job`、`open-client`、`open-s3-gateway`、`open-store` CLI 与 CI 门禁脚本 |
| **专职 Code Review（人话总结）** | `acpRegistry_myflicker/wanqing/gemini-4-argon` | **所有代码实现必经评审与说人话总结**。铁律：**严禁过度防御设计**，只盯真实 Bug、并发竞态、资源泄漏、契约违背与可简化点 |
| **专职测试 / QA** | `cursor/grok-4.7` | **尽量不写生产/工具代码**，专职测试用例设计、黑盒集成验收、故障注入/压测执行与缺陷定位，把控各 Milestone 放行门禁 |

**研发闭环流程**：`架构契约（gemini-4-neon）` → `编码实现（gpt-6.2-astra / GLM-5.4[1m]）` → `说人话总结 & 去过度防御 Review（wanqing/gemini-4-argon）` → `测试验收放行（grok-4.7）`。

---

## 4. Milestone 规划与验收门禁（M0 ~ M3）

### M0：地基、契约与门禁（Foundation & Contracts）
**目标**：锁死项目骨架、跨模块硬契约与依赖边界门禁，打通崩溃安全的 `open-consensus` 与支持条件读的 `open-ufs`。

- **核心交付件**：
  1. **`docs/architecture.md`**：冻结 **`SlotTable`** 确定性路由算法与黄金测试向量（支持主/多副本与 `prev_primary`）、`BlockSize` 与尾块逻辑长度规则、数据面二进制 TCP 帧格式（含期望长度/结束状态/`LocalOnly` 标记）、Mount 凭据同步规则与 `file_version`/`etag` 一致性边界。
  2. **Workspace 与基础件**：`open-common`、`open-proto`（Master / MetaStore / Worker / `SubmitTask` gRPC + 公共数据面 TCP 编解码）、`open-fetch` 窄 Trait 定义（`LocalBlockStore`、`PeerBlockReader`、`FetchSource`、`FetchPriority`、`FetchPolicy`）。
  3. **`open-consensus`**：OpenRaft 封装 + 分段 WAL（CRC32 + `fdatasync`）+ 原子快照（写临时文件 → `fsync` → `rename` → 父目录 `fsync`）。
  4. **`open-ufs`**：OpenDAL S3 适配（`stat`/`range_read(if_match)`/`list_prefix`）+ 挂载条件读能力校验 + 内存/本地故障注入 Mock S3。
  5. **早期探针与 CI 门禁**：`fuser` 在 Linux/macOS 最小只读挂载编译探针；CI 依赖边检查与各角色 feature 闭包检查脚本。
- **团队分工**：
  - `gpt-6.2-astra`：`open-consensus` + 数据面 TCP 帧协议 + `open-fetch` 窄 Trait 契约 + `fuser` 探针
  - `GLM-5.4[1m]`：Workspace 骨架 + `open-common`（含 `SlotTable` 路由向量）+ `open-proto` + `open-ufs`（含 Mock S3 故障注入器）+ CI 依赖边门禁脚本
  - `wanqing/gemini-4-argon`：M0 全部代码实现的说人话总结与 Code Review（严禁过度防御）
  - `grok-4.7`：M0 测试验收执行（`SlotTable` 向量交叉校验、WAL/快照崩溃注入验收、依赖门禁与黑盒验证，不写生产代码）
- **放行门禁（Exit Criteria）**：
  - [ ] `cargo test --workspace` 全绿、零 warning；
  - [ ] `SlotTable` 黄金测试向量（含多副本与 epoch 变更）交叉验证 100% 一致；
  - [ ] WAL 尾部截断、快照 `rename` 前后、父目录 `fsync` 前后、日志截断前后崩溃注入恢复全部通过；
  - [ ] `open-ufs` 验证 `If-Match` 匹配读成功、`ETag` 变更返回 `PreconditionFailed`；
  - [ ] CI 依赖边与非 `open-metastore` 零 `rocksdb`/零 SQL 驱动检查 0 违规。

---

### M1：完整分布式只读缓存闭环（Distributed Read-Only Cache MVP）
**目标**：直接交付完整分布式版本（Master + MetaStore + 多 Worker + `SlotTable`），跑通 `mount -> import -> read(Miss 回源) -> read(Hit 缓存)`、SingleFlight 防击穿、多盘安全热恢复与版本防混读闭环。

- **标准测试拓扑**：多进程分布式部署（3 节点 `open-master` / 3 节点 `open-metastore` 或 1 Master + 1 MetaStore + 3 多盘 Worker 均可运行）+ 单进程 `all-in-one` 便捷开发模式。
- **核心交付件**：
  1. **`open-master`**：OpenRaft HA（纯内存 + 分段 WAL + 快照），实现 Mount 表（含 `mount_rev` 与 UFS 凭据）、Namespace、**`SlotTable`**（支持主/副本节点与 `prev_primary`）、`MetaRoute` 与 Worker 注册心跳及 Mount 表同步。
  2. **`open-metastore`**：OpenRaft HA + 细粒度命名空间锁 + `MetaStore`（**RocksDB 生产默认** + 内存参考实现，单次 Raft apply 原子落库目录项/`inode`/`file_version`/`last_applied`）；实现 `import` 与带 `expected_version` CAS 的 `refresh`。
  3. **`open-worker`**：
     - `ShardedFoyerStore`：同构多盘、每盘独立 `foyer` + 盘内 `disk.meta`（`disk_uuid` + 布局版本）+ HRW 路由 + 固定种子 Hasher + 零拷贝 `Bytes` `Code` + 尾块逻辑长度裁剪（支持 macOS `fs` 与 Linux `O_DIRECT`）；
     - 心跳同步 `open-master` Mount 表并按 `mount_id` 复用 `OpenDAL Operator`；
     - 数据面二进制 TCP Server。
  4. **`open-fetch`（Phase 1：P0 高并发 Miss 回源）**：
     - `UfsSource`（OpenDAL + 强制 `If-Match`）+ Worker 级 `SingleFlight`（首个等待者取消不影响其他读者，全部取消释放上游，晚加入获取完整前缀）；
     - Stream-Through 边拉边吐 + 有界内存缓冲与慢读者背压保护；短读/校验失败绝不提交缓存，盘满写缓存失败仍保证前台读成功。
  5. **`open-client` & `open-store` CLI**：
     - `CacheFileSystem` + Rust 原生 SDK（`MetaRouter` + `SlotRouter` + TCP 连接池）；
     - 版本固定与 0 字节边界跨块重试（已交付字节后遇 `412` 立即报错中止，绝不混版）；
     - CLI：`all-in-one` / `master` / `metastore` / `worker` / `mount` / `umount` / `job import` / `refresh` / `ls` / `stat` / `cat`。
- **团队分工**：
  - `gpt-6.2-astra`：`open-master`、`open-metastore`、`open-worker`（多盘 `foyer` + TCP Server）、`open-fetch` Phase 1
  - `GLM-5.4[1m]`：`open-client`（`CacheFileSystem` + Rust SDK）、`open-store` CLI 与多进程/all-in-one 启动器
  - `wanqing/gemini-4-argon`：M1 全部代码实现的说人话总结与 Code Review（严禁过度防御）
  - `grok-4.7`：M1 分布式端到端验收执行（多 Worker 读闭环、64 并发 SingleFlight、双块防混版、多盘换序/掉盘/强杀热恢复，不写生产代码）
- **放行门禁（Exit Criteria）**：
  - [ ] 多 Worker 集群跑通 `mount -> import -> read(Miss) -> read(Hit)`，已缓存热读 S3 GET 请求为 **0**；
  - [ ] **双块防混版测试**：旧块 0 命中缓存、块 1 回源前覆盖 S3——0 字节前遇 `412` 刷新重试成功，块 0 已交付后遇 `412` 立即报错，**混版字节数严格为 0**；`umount` / `mount_rev` 变更后旧请求立即被拒；
  - [ ] **SingleFlight & 背压测试**：64 并发读同一未缓存块仅触发 **1 次** S3 Range GET；首个读者取消不影响其余 63 个；慢读者停读 + 晚加入 + 慢盘场景下快读者成功、内存受预算约束；
  - [ ] **多盘 HRW 热恢复测试**：调换多盘配置顺序重启 100% 读对；拔掉 1 盘后其余健康盘原有块 100% 原盘命中；`kill -9` 重启残块/串块命中为 **0**；
  - [ ] 零字节文件、1 字节文件及跨对齐边界尾块读取字节精确无填充泄露；Linux 实盘 `O_DIRECT` 满盘淘汰无 OOM/无死锁。

---

### M2：三大语义全齐 + 统一回源与通用 Job 框架（FUSE / S3 Gateway / Peer & `open-job`）
**目标**：补齐 POSIX FUSE 与 S3 Gateway，打通 `PeerSource` 跨节点回源与基于 `SlotTable` 的 `open-job` 异步任务引擎（`Load` 预热 / `Free` 释放缓存 / `Replicate` 多副本复制），达到业务试用标准。

- **核心交付件**：
  1. **`open-fuse`（`fuser` 只读 POSIX）**：
     - `lookup`、`getattr`、`readdir`/`readdirplus`、`open`、`read`、`release`、`statfs`；同步回调经有界桥接调用 Tokio SDK；明确内核 page cache 与打开句柄的版本语义。
  2. **`open-s3-gateway`（`s3s` 只读 S3 API）**：
     - `ListBuckets`、`ListObjectsV2`（`prefix`/`delimiter`/`continuation-token`）、`HeadObject`、`GetObject`（Range、`If-Match`/`If-None-Match`、`206/304/412/416`、空对象、流中断截断识别）。
  3. **`open-fetch`（Phase 2：P1 顺序预读 + `PeerSource` 跨节点回源 + P2 QoS）**：
     - **P1 顺序预读**：识别顺序读步进，独立并发配额，满队列 Best-Effort 丢弃。
     - **`PeerSource`（跨节点回源）**：复用二进制 TCP 帧协议；Peer 服务端强制 `LocalOnly` 且**只读已提交本地块**（遇在途 flight 立即返 Miss，彻底防 A↔B 互等死锁）；支持槽位迁移 `prev_primary` 过渡期单跳拉块（超时无缝回退 UFS 且正确传播 `412`）。
     - **P2 QoS 与 Priority Elevation**：P0 命中排队/执行中的 P2 立即脱离后台令牌桶限速复用结果；P0 预留独立连接与字节配额；区分统计 `index_hint_skipped` / `verified_hit` / `fetched_written`。
  4. **`open-job`（嵌在 `open-master` Leader 启动，独立模块代码）+ Worker `SubmitTask`**：
     - `open-master` Raft 持久化粗粒度 `Job` + `list_cursor` 断点 + 聚合进度，Master Leader 独占调度，切主按断点幂等续跑；
     - 支持多种 `JobKind`：
       - **`Load`**（预热）：增量列举并顺带预热 `open-metastore` 元数据，严格按 **`SlotTable`** 通过 `SubmitTask` 派发给对应 Primary Worker 执行 UFS 回源；
       - **`Replicate`**（多副本扩散 / 含 N 副本预热）：Primary 回源写本地后，其余 `(N-1)` 副本 Worker 走内网 `PeerSource` 从 Primary 拉取，保证 **1 次 UFS 流量 + (N-1) 份内网流量**；
       - **`Free`**（缓存释放）：按 `SlotTable` 向相关 Worker 下发异步淘汰任务，释放指定文件/路径占用的缓存块；
     - Worker 失联按最新 `SlotTable` 幂等重派；
     - CLI：`open-store job submit --type load|free|replicate ...` / `job status` / `job cancel`（附带 `load` / `free` 快捷子命令）。
  5. **Rust SDK 完善**：`AsyncRead` + `AsyncSeek` 句柄、并发分片读、异步 Job 管理 API。
- **团队分工**：
  - `gpt-6.2-astra`：`open-fuse`、`open-fetch` Phase 2（P1 + `PeerSource` + P2 Priority Elevation）、Worker `SubmitTask` 执行引擎（`Load`/`Free`/`Replicate`）
  - `GLM-5.4[1m]`：`open-s3-gateway`、`open-job`（Master 内嵌独立模块 + `SlotTable` 批调度 + `list_cursor` 断点）、Rust SDK 与 `job` CLI
  - `wanqing/gemini-4-argon`：M2 全部代码实现的说人话总结与 Code Review（严禁过度防御）
  - `grok-4.7`：M2 测试验收执行（POSIX/FUSE + `fio`、`aws-cli`/`boto3`、多副本 1 次 UFS 验证、P0 vs P2 QoS 隔离与 Master 切主断点续跑，不写生产代码）
- **三组独立放行门禁（Exit Criteria）**：
  - [ ] **访问协议门禁**：Linux & macOS FUSE 通过只读 POSIX 测试与 `fio` 压测；S3 Gateway 通过 `aws-cli`/`boto3` 全套兼容性与边界状态码测试；三端双块防混版测试混版字节数为 0；
  - [ ] **Peer 跨节点回源门禁**：槽位迁移旧主命中时 UFS GET 为 **0**；验证 A→B→C 迁移、旧实例重启、超时单跳回退、无任何互等死锁；
  - [ ] **通用 Job 与 QoS 门禁**：
    - N 副本 `Load` / `Replicate` 同一数据集，校验 S3 GET 严格为 **1 份数据量**，其余 `(N-1)` 份走内网 `PeerSource`；
    - `Free` 任务执行后目标路径缓存块全部失效释放，再次读取准确回源；
    - 固定数据集与缓存容量比（≤ 0.7）及 P0 到达率，对比同负载 P2 关闭基线，P2 运行期间 P0 P99 延迟劣化 < 15%；Priority Elevation 无重复 GET；
    - 任务中途强杀 `open-master` Leader、强杀 Worker 并执行 `cancel`：切主后从 `list_cursor` 续跑、进度不重计、取消收敛。

---

### M3：生产高可用、无感懒加载与治理（HA, Lazy Passthrough & Hardening）
**目标**：消除人工预 `import` 门槛，达成多节点高可用、多 MetaStore 分片水平扩展、完整可观测性与 24h 满盘 Chaos 稳定性验证。

- **核心交付件**：
  1. **无感懒加载（Lazy Metadata Passthrough）**：
     - 访问未预先 `import` 路径时，`open-metastore` 按需穿透 UFS `stat`/`list` 懒加载并持久化目录树；支持元数据 TTL 与 Negative Cache（防热点不存在路径穿透打爆 S3）。
  2. **高可用与水平扩展**：
     - `open-master` 3 节点 / `open-metastore` 3 节点 OpenRaft 切主；
     - **MetaStore Follower Read**：Follower 校验读请求的最低提交位置（`read_index`），落后时自动转发 Leader，保证已确认元数据变更零回退；
     - `MetaRoute` 多 MetaStore 分片水平扩展；
     - Worker 单盘故障自动隔离降级（健康盘继续正常服务）。
  3. **可观测性与运维**：
     - Prometheus 全链路指标：`hit_ratio`、`fetch_bytes{source=peer|ufs, priority=p0|p1|p2}`、`singleflight_dedup_ratio`、`cache_write_failed`、`foyer_eviction_rate`、`raft_apply_latency`、`job_progress{kind=load|free|replicate}`。
     - 生产配置模板、平滑滚动升级手册与部署脚本。
  4. **Chaos 与性能 Benchmark 矩阵**（`GLM-5.4[1m]` 提供压测/注入工具，`grok-4.7` 主导测试执行与验收报告，`wanqing/gemini-4-argon` 负责 M3 全量代码人话总结与 Review）：
     - 故障注入（Master Leader / MetaStore Leader / Worker 强杀、网络分区、S3 503/限流/并发覆盖）；
     - Linux 实盘 24h 满盘淘汰 + 并发异步 Job + 混合读长跑测试；
     - 可复现 Benchmark 报告（冷读 / 热读 / 多机 AI DataLoader 对比直连 S3）。
- **放行门禁（Exit Criteria）**：
  - [ ] 无需预先 `import`，直接通过 FUSE / S3 Gateway / SDK 读取存量 S3 目录成功并进入缓存加速；
  - [ ] 任意单节点强杀在 SLA 内自动恢复，已确认元数据变更零回退、读请求零混版、零静默截断；
  - [ ] Follower Read 落后场景自动转发 Leader，零陈旧回退读；
  - [ ] Linux 实盘 24h 满盘长跑零 OOM、零 FD 泄漏、数据 SHA256 100% 一致，产出完整 Benchmark 报告。

---

## 5. 测试环境选取与验证规范（对接本地 `cv-verify-env` 方案）

所有跨机/Linux 实盘功能验证均由 `cursor/grok-4.7` 按本地环境技能 `~/.agents/skills/cv-verify-env` 执行，并严格遵守以下资源隔离与操作红线：

### 5.1 资源红线（严禁越界）
- **绝对禁区**：**严禁触碰 `full` / `full-ha` 性能测试环境（物理机 `49 / 53 / 54 / 55`）**，该环境正在运行性能测试，任何功能测试、部署、检查或清理命令均不得指向上述节点。
- **配置脱敏**：仓库内**严禁提交任何内部 IP、FQDN、凭据或内网 SSH 配置**；所有节点地址、跳板路由与连通性检查一律在运行时通过 `~/.agents/skills/cv-verify-env/scripts/env-hosts` 动态获取。

### 5.2 功能测试允许使用的机器池
仅允许从 **控制面虚拟机（`dev1 / dev2 / dev3`）** 与 **功能测试物理机（`50 / 52`）** 中按最小化原则抽选节点：

| 资源类型 | 允许节点 | 角色定位与存储要求 |
| :--- | :--- | :--- |
| **虚拟机池** | `dev1`, `dev2`, `dev3` | 运行 `open-master`（单节点或 3 节点 OpenRaft HA/切主测试）、`open-job` 调度验证及轻量客户端；Raft 状态放持久化工作目录，禁用 `/tmp`/tmpfs，不作为物理盘性能结论依据 |
| **物理机池** | `50`, `52` | 运行 `open-metastore`（RocksDB）、多盘 `open-worker`（Linux 实盘 `O_DIRECT`）、`open-fuse`、`open-s3-gateway` 与跨机分布式功能验收；所有数据/WAL/日志必须落在 `/media/ssd*` 下的独立 per-run 目录，不回退系统盘（访问 `52` 通过 `cv-verify-env` 指定的 VM 或 `50` 跳板） |

### 5.3 各 Milestone 功能验证拓扑映射
- **M0**：本地跑 `cargo test --workspace`；Linux `fuser` 最小挂载探针与崩溃恢复验证抽用 `functional-50`（`dev1` + `50`）。
- **M1（分布式只读闭环）**：抽用 `functional-50-52`（`dev1` 跑 `open-master`，`50` 与 `52` 分别部署 `open-metastore` 与多盘 `open-worker`），验证跨机 RPC、多 Worker `SlotTable` 路由、64 并发 SingleFlight、双块防混版及 Linux 实盘多盘 HRW 热恢复。
- **M2（三语义 + Peer + `open-job`）**：抽用 `dev1/dev2/dev3`（3 节点 `open-master` HA + `open-job` 切主断点续跑）+ `50/52`（跨机 `PeerSource` 回源、多副本 1 次 UFS 验证、`open-fuse` 与 `open-s3-gateway` 验收）。
- **M3（高可用与无感懒加载功能验证）**：在 `dev1/dev2/dev3` + `50/52` 完成 3 节点 Raft 切主、Follower Read、懒加载与 Chaos 功能验收；**大规模性能 Benchmark 须待用户另行批复性能池资源后再执行，绝不擅自占用 `full` 环境**。

### 5.4 每次远端验证的强制流程（`grok-4.7` 执行纪律）
1. **Preflight 与占坑检查**：部署前先运行 `env-hosts preflight <profile>`，并检查目标物理机及 VM 的存量进程、端口占用、`/media/ssd*` 挂载点与可用空间，确认不与已有任务冲突。
2. **严格隔离**：每轮验证使用独立的 run 目录与独立端口；严禁格式化/重挂载设备、修改整盘权限或触碰无关数据。
3. **证据留存与收尾清理**：记录拓扑、内核版本、源码版本及测试结果；结束后仅清理本次 run 拉起的进程、FUSE 挂载与临时目录。
