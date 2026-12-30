# Open-Storage (`open-store`) M0 架构与接口契约规范

> **状态**：M0 冻结基线（供 `codex/gpt-6.2-astra`、`claudeAgent/GLM-5.4[1m]`、`wanqing/gemini-4-argon`、`cursor/grok-4.7` 共同遵循）  
> **纪律**：100% Clean-Room 实现；**务实简洁、拒绝过度防御设计**。

---

想了解这些契约如何形成，可以从[工程经验与问题复盘](README.md)进入，或直接看[固定版本读取的边界](lessons/reads.md)。

## 1. 核心强类型与 Block 规则（`open-common`）

### 1.1 基础标识类型
| 类型 | 底层表示 | 语义与不变量 |
| :--- | :--- | :--- |
| `MountId` | `u32` | 集群内唯一挂载点 ID（单调分配，不复用） |
| `MountRev` | `u64` | Mount 配置与凭据修订号；`umount` 或轮换凭据递增，Worker 拒绝旧 `mount_rev` 请求 |
| `InodeId` | `u64` | 集群内全局唯一文件/目录 ID（单调分配，删除/跨分片/重启不复用） |
| `FileVersion` | `u64` | 每次 S3 对象 `ETag` 变更并提交刷新时单调递增（从 1 开始） |
| `BlockIdx` | `u32` | 文件内块序号，从 `0` 开始 |
| `SlotId` | `u32` | 虚拟槽位编号，`0 .. slot_count`（默认 `4096`） |
| `WorkerId` | `u64` | Worker 节点唯一 ID |
| `DiskId` | `[u8; 16]` (UUID v4) | 持久化在盘根目录 `disk.meta` 的物理盘身份，与挂载顺序无关 |
| `JobId` | `u64` | `open-job` 集群异步任务 ID |

### 1.2 逻辑块地址 `BlockKey` 与缓存键 `CacheKey`
```rust
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BlockKey {
    pub inode_id: InodeId,
    pub file_version: FileVersion,
    pub block_idx: BlockIdx,
}
```
- HRW 选盘沿用 20 字节的大端逻辑地址。
  `inode_id.to_be_bytes()[0..8] || file_version.to_be_bytes()[0..8] || block_idx.to_be_bytes()[0..4]`

元数据回退后，两个不同的对象版本可能共用同一个逻辑地址。[Worker 缓存键](../crates/fetch/src/identity.rs)在逻辑地址后追加 32 字节内容标识。磁盘布局 v1 的键共 52 字节，内存缓存、落盘、并发回源合并、预读、复制与 Free 均使用完整键。

- Worker 根据挂载表中的挂载 ID、endpoint、region、bucket 和 prefix 计算来源摘要。凭据不参与摘要，挂载修订号在读前单独验证。
- 内容标识以 SHA-256 覆盖来源摘要、相对对象路径、ETag、文件长度和块大小。两层摘要各有域标记，整数使用大端编码，字符串带 8 字节长度。该标识依赖 UFS 的 ETag 语义，不对文件正文做哈希。
- 所有请求都用同一份文件属性计算尾块范围。回源仍须通过条件 GET 和长度校验。详见[恢复实验](cache-identity.md)。

### 1.3 `BlockSize` 与尾块规则
- **作用域**：按 `Mount` 配置默认 `block_size`（默认 `4 MiB = 4 * 1024 * 1024`，范围 `[64 KiB, 64 MiB]`，须为 `4096` 的整数倍）；文件创建/导入时将 `block_size` 固化在文件元数据中。若未来修改文件的 `block_size`，必须递增 `file_version`。
- **零字节文件**：`size == 0` 时直接返回空字节，**不向 Worker 或 UFS 发送任何读块请求**。
- **尾块逻辑长度**：`block_len(file_size, block_size, block_idx) = min(block_size, file_size - block_idx * block_size)`。
  - 若 `block_idx * block_size >= file_size`，返回范围越界错误（`OutOfRange`）。
  - 缓存引擎按块写入磁盘时若需 `O_DIRECT` 对齐填充，必须存储真实逻辑长度并在读取时裁剪，**绝不向调用方返回任何填充字节**。

---

## 2. `SlotTable` 确定性路由与多盘 HRW 规范（`open-common`）

### 2.1 数据面虚拟槽位路由（Cluster Level）
- **哈希算法与固定种子**：`XXH3-64`，固定种子 `SLOT_HASH_SEED = 0x4F50_454E_5354_4F52`（ASCII `"OPENSTOR"`）。
- **槽位映射输入（固定 12 字节，大端序）**：
  `inode_id.to_be_bytes()[0..8] || block_idx.to_be_bytes()[0..4]`
  - 注：槽位映射**不包含 `file_version`**，保证同一文件更新版本后仍命中同一批 Worker，便于局部性复用与自然淘汰。
- **槽位计算**：`slot_id = (xxh3_64_with_seed(key_12_bytes, SLOT_HASH_SEED) % (slot_count as u64)) as u32`。
- **`SlotEntry` 结构**：
  ```rust
  pub struct SlotEntry {
      pub slot_id: SlotId,
      pub epoch: u64,
      pub primary: WorkerId,
      pub replicas: Vec<WorkerId>,      // 长度 = replication_factor - 1，不含 primary
      pub prev_primary: Option<WorkerId>, // 槽位迁移过渡期用于 PeerSource 单跳拉块
  }
  ```
- **M0 必交黄金测试向量**：`open-common` 必须提供确定性测试向量（覆盖 `slot_count = 4096` 与 `16`、边界 `inode_id` / `block_idx`、主/副本选择、`epoch` 与 `prev_primary` 切换），供测试端交叉校验。

### 2.2 单机多盘路由（Worker Level — 方案 A）
- 前提：同机多块缓存盘为同构 NVMe 盘；严禁使用配置顺序下标 `hash % disks.len()`。
- **HRW（Highest Random Weight）选盘算法**：
  - 对当前健康在线的每块盘 `disk_id: [u8; 16]`，构造 36 字节输入 `disk_id[0..16] || block_key.to_be_bytes()[0..20]`，计算 `score = xxh3_64_with_seed(input, DISK_HRW_SEED)`（`DISK_HRW_SEED = 0x4449_534B_5F48_5257`，ASCII `"DISK_HRW"`）。
  - 选取 `score` 最大的盘（若得分相同，按 `disk_id` 字典序较大者打破平局）。
  - 特性：调换配置文件盘顺序结果 100% 不变；拔掉 1 块故障盘，其余健康盘原有块 100% 仍在原盘命中。

---

## 3. 版本一致性与回源凭据契约

1. **单文件版本一致性**
   - Client 打开文件/发起逻辑读时从 `open-metastore` 获取 `(mount_id, mount_rev, ufs_rel_path, inode_id, file_version, etag, size, block_size)`。
   - 后续每块请求直接携带上述字段；UFS 回源强制带 `If-Match: etag`。
   - **版本冲突**。全缓存命中可能读到旧版。回源发现版本冲突时，读取立即失败，即使尚未交付字节也不自动刷新。调用方应丢弃失败流的全部内容。
   - **单文件发布**。业务覆盖 UFS 后显式调用 `refresh(inode_id, expected_version)` 并核对 ETag。MetaStore 按预期版本原子更新文件属性。旧句柄只能读旧版或报错，重新打开才能绑定已发布的新版。
   - **并行读取**。SDK 对至少 1 MiB 且大于一个块的范围按序交付，最多同时读取 4 块。窗口按 16 MiB 计算，单块更大时仍能读取一块。每个客户端共享 256 MiB 的额外预读预算，预算不足时回退到串行读取。该预算不限制调用方持有的结果或按需读取的首块。
2. **Worker 回源凭据**：
   - `open-master` 的 Raft 状态机是 Mount 表唯一权威（含 `mount_id, mount_rev, endpoint, bucket, prefix, auth_config`）。
   - Worker 启动与周期心跳时从 `open-master` 同步全量/增量 Mount 表到内存，按 `mount_id` 懒创建并复用 `OpenDAL Operator`；Client 永远不接触 AK/SK。
   - `umount` 或凭据轮换时 `open-master` 递增 `mount_rev`，Worker 同步后移除/重建对应 Operator，收到过期 `mount_rev` 的读请求返回 `InvalidMount`。

---

## 4. 数据面二进制 TCP 帧协议（`crates/proto/src/frame.rs`）

公共编解码放在 `open-proto`，同时服务 **Client → Worker** 与 **Worker ↔ Worker (`PeerSource`)**。

### 4.1 通用帧头（固定 20 字节，大端序）
```text
 0      2      3      4      5            13           17           20
+------+------+------+------+------------+------------+------------+
|Magic | Ver  | Type |Flags | RequestId  | PayloadLen |  Reserved  |
|0x4F53| 0x01 |  u8  |  u8  |    u64     |    u32     |  3 bytes   |
+------+------+------+------+------------+------------+------------+
|                       Payload (PayloadLen bytes)                 |
+------------------------------------------------------------------+
|                 Optional CRC32 (4 bytes if FLAG_CRC32)           |
+------------------------------------------------------------------+
```
- **Flags**：
  - `FLAG_LOCAL_ONLY = 0x01`：Peer 跨节点回源强制携带；服务端**仅查本地已提交块**，若未命中或同 key 有在途回源 flight，必须立即返回 `Status::Miss`（彻底杜绝 A↔B 互等死锁）。
  - `FLAG_CRC32 = 0x02`：帧尾附带 4 字节 IEEE CRC32（覆盖帧头 + Payload）。
- **FrameType**：
  - `1 = ReadBlockReq` 使用 `prost` 编码，携带与后台任务共用的 [BlockMeta](../crates/proto/proto/worker.proto)，以及块内偏移、请求长度、超时和 `expected_content_id`。SDK 将该标识留空。Peer 发送自己计算的标识，接收端独立计算并核对，不一致时返回 Miss。成功响应必须与请求等长。超时由请求时限与 Worker 上限共同决定。每条连接一次只处理一个请求。SDK 和 Peer 等待读取完成后再发送下一个请求。写端关闭即取消在途读取。
  - `2 = ReadBlockRespHeader`：包含 `status: FrameStatus`、`expected_len: u32`。
  - `3 = DataChunk`：原始字节块（零拷贝 `Bytes`，单帧 Payload 上限 `4 MiB`）。
  - `4 = ReadBlockEnd`：明确终止帧，包含 `final_status: FrameStatus` 与 `total_bytes_sent: u32`。**接收方只有收到 `ReadBlockEnd(Ok)` 且字节数等于 `expected_len` 才视为成功完成**，防止 TCP 连接提前断开被误判为成功 EOF。
  - `5 = Ping` / `6 = Pong`。
- **FrameStatus**：`0 = Ok`、`1 = Miss`、`2 = StaleVersion`、`3 = InvalidMount`、`4 = OutOfRange`、`5 = IoError`、`6 = Cancelled`。

---

## 5. 控制面 gRPC 契约（`crates/proto/proto/`）

控制面使用 `open.master.v1`、`open.metastore.v1` 和 `open.worker.v1` 三个包。

1. **`master.proto`**：
   - `MountService`：`CreateMount` / `DeleteMount` / `ListMounts` / `UpdateMountCredentials`。公开返回值省略凭据。MetaStore 通过认证后的 `SyncMounts` 获取完整配置，Worker 通过认证后的注册和心跳同步。
   - `ClusterService`：`RegisterWorker` / `Heartbeat`（返回 `SlotTable` 增量/全量、`Mount` 表修订、`MetaRoute`）/ `GetTopology`
   - `JobService`：`SubmitJob(kind: Load|Free|Replicate|Import, mount_id, target_path, recursive, replicas)` / `GetJobStatus` / `CancelJob`
   - `Import` 任务支持绝对路径。Master 在提交时将挂载名解析为固定 ID，按页调用 MetaStore 的内部 `ImportPage`，把游标和计数一起保存到任务检查点。该任务无需 Worker。
2. **`metastore.proto`**：
   - [目录 Import](import-list.md) 按页发现并发布对象元数据。每个文件的内容版本由 ETag 区分，内部另存最近一次元数据发布的 Raft 日志位置。提交时同时核对两者，避免迟到的 LIST 覆盖并发发布。单个批次原子提交，整个目录没有统一快照。读取和 Load 固定已发布的版本，后续源端变更需要显式 Refresh 或再次 Import。
   - `MetaService`：`StatPath` / `Lookup` / `GetAttr` / `ReadDir` / `Import` / `ImportPage` / `Refresh(inode_id, expected_version)`
   - `MetaRoute` 用一个 inode 区间和一份副本列表描述分片。SDK、Master 任务和 MetaStore 共用[副本选择与重试规则](metastore-failover.md)。写入由当前 Leader 提交。
   - SDK 用一次 `StatPath` 查询完整路径。路径离开根分片后，由服务端按父目录所在分片转发 `Lookup`。
   - `ReadDir` 只返回已列举范围内的直接子项。惰性列举与主动导入共享批量写入逻辑，只有主动遍历完成的目录才持久化完成标记。
3. **`worker.proto`**：
   - `WorkerControlService`：`SubmitTask(job_id, task_id, kind: Load|Free|Replicate, blocks, source_peer_hint)` / `CancelJob(job_id)` / `GetWorkerStats`
   - Master 调用 `SubmitTask` 和 `CancelJob` 时携带内部令牌，Worker 在执行前验证。每个 `BlockMeta` 的 `file_size`、`file_version` 和 `etag` 来自同一份 inode 属性。Worker 按文件长度校验块范围，冷块按 ETag 做条件读取并检查实际长度。
   - Load 在整页文件各自至多占一个块时，每组并发下发至多 4 个文件。每个文件先完成主副本再分发其他副本，每组收齐结果后才进入下一组。按目录页提交游标、完成块数和字节数，重试从上一次提交的页边界开始。
   - Load 和 Replicate 每批最多 64 个块、合计最多 64 MiB。按最低非零配置 1 MiB/s 算，4 个并发文件在同一 Worker 上最多需要 256 秒的速率额度。任务 RPC 超时为 5 分钟，取消 RPC 为 5 秒。Free 无需传输数据，每批只限制为 64 个块。

---

## 6. 统一回源框架窄 Trait 契约（`crates/fetch/`）

`open-fetch` 不依赖 `open-worker` / `open-client` / `open-master`，通过以下窄 Trait 实现依赖反转：
- `LocalBlockStore` 用 `CacheKey` 执行 `get`、`put`、`remove` 和 `contains`。后者只提供预读提示。
- `PeerBlockReader`：`read_from_peer(peer_addr, &FetchBlockMeta) -> Result<Option<Bytes>>`（底层走 `FLAG_LOCAL_ONLY` TCP 帧）。
- `FetchSource::fetch` 从对应挂载读取指定块，返回 `Result<Bytes>`。
- `FetchPriority`：`Foreground (P0)` / `Readahead (P1)` / `Background (P2)`。
- `FetchPolicy`：`LocalOnly` / `UfsOnly` / `PeerThenUfs { peer_addr: String }`。
- `P0FetchEngine::fetch` 接受已校验的块元数据，按完整缓存键合并请求，返回完整块或明确错误。
- 每个 Worker 用一个令牌桶和一组并发槽控制后台填充。本地命中不消耗额度。前台请求可提升正在排队或等待令牌的同一块，复用在途读取。配置见[运维手册](operations.md)。

---

## 7. 共识与崩溃安全持久化契约（`crates/consensus/`）

- `open-master` 与 `open-metastore` 共用基于 OpenRaft 0.10.2 的 [TCP 传输和节点启动](../crates/consensus/src/raft.rs)。写请求在状态机成功应用该条命令后才得到回复。MetaStore 将树变更与已应用位置放在同一批中同步提交。
- 单投票节点的 StatPath 可以[在调用方取得读位置](read-barrier.md)。多投票节点继续向多数派确认读位置。
- [v1 编码](../crates/consensus/src/disk.rs)使用三字节类型标识和一个二进制版本字节。WAL 记录的 payload 以 `OSW` 和 `0x01` 开头，Master 快照以 `OSS` 和 `0x01` 开头。恢复时先检查标识，再解码一份完整记录。格式不符时停止恢复。
- **分段 WAL**：
  - 每条记录格式：`len(u32) || crc32(u32) || payload(bytes)`；
  - 刷盘执行 `fdatasync`；重启恢复时按序扫描，尾部遇到不完整或 CRC 失败的截断记录安全丢弃并截断至最后一条合法记录。
- **原子 Snapshot**：
  - 收到的快照流先写入独立的 `incoming` 目录，传输完整后交给状态机。MetaStore 校验 CRC、日志位置和成员信息后才发布。快照文件同步后通过重命名发布，再同步目标目录。
- **M0 崩溃注入钩子（供 `grok-4.7` 验收）**：
  - 支持在测试模式下注入以下 4 类崩溃点并验证恢复后已提交状态与 `last_applied` 100% 一致：
    1. WAL 尾部半写/截断；
    2. Snapshot `rename` 前 / `rename` 后；
    3. 父目录 `fsync` 前 / 后；
    4. 日志 `purge` 前 / 后。

---

## 8. 强制允许 Crate 依赖矩阵（CI 门禁）

| Crate | 允许依赖的内部 Crate | 特殊限制 |
| :--- | :--- | :--- |
| `open-common` | 无 | 纯 Rust，零重型外部依赖 |
| `open-cas` | 无工作区依赖 | [本地快照实验](../crates/cas/README.md)，独立命令行工具 |
| `open-proto` | `open-common` | 仅 `prost`/`tonic`/`bytes`/`crc32fast` |
| `open-consensus` | `open-common` | 严禁依赖 `open-master`/`open-metastore` |
| `open-ufs` | `open-common` | `opendal` S3 兼容适配 + Mock S3 |
| `open-fetch` | `open-common`, `open-proto`, `open-ufs` | 严禁依赖 `open-worker`/`open-client`/`open-master` |
| `open-job` | `open-common`, `open-proto` | 严禁直接依赖 `open-master` 内部实现（通过窄 `JobStore` trait 解耦） |
| `open-master` | `open-common`, `open-proto`, `open-consensus`, `open-job` | 零 RocksDB |
| `open-metastore` | `open-common`, `open-proto`, `open-consensus`, `open-ufs` | **全仓唯一允许依赖 `rocksdb` 的 crate** |
| `open-worker` | `open-common`, `open-proto`, `open-ufs`, `open-fetch` | **零 RocksDB**，严禁依赖 `open-metastore`/`open-client` |
| `open-client` | `open-common`, `open-proto`, `open-ufs` | **零 RocksDB**，严禁依赖服务端 crate |
| `open-fuse` | `open-common`, `open-client` | **零 RocksDB** |
| `open-s3-gateway` | `open-common`, `open-client` | **零 RocksDB** |
| `open-store` (`crates/bin`) | 按 Cargo feature 装配 | CI 必须分别验证 `master`/`worker`/`client`/`fuse`/`s3-gateway` 独立 feature 闭包 **零 `rocksdb`、全仓零 `mysql`/`postgres`/`sqlite`/`sqlx`** |

---

## 9. M1 目录树与服务入口约定

- **根目录与挂载路径约定**：根目录固定为 `ROOT_INODE_ID = 1`（`parent_id = 0`）。每个名为 `mount.name` 的挂载点对应根目录下的子目录 `/<mount.name>`；`Import(mount_id, ufs_rel_path, recursive)` 将对象路径挂载至 `/<mount.name>/<ufs_rel_path>`。
- **服务启动入口**：`open_master::start/serve`、`open_metastore::start/serve`、`open_worker::start/serve` 分别返回对应 `Handle`（暴露绑定地址与 `shutdown()`），供 `open-store` CLI 的单角色及 `all-in-one` 启动复用。
