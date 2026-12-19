# 一个文件版本如何发布、读取和恢复

以 `models/file` 从 v1 切到 v2 为例。对象存储（UFS）保存字节，MetaStore 保存当前发布的文件属性，Worker 保存可以淘汰的分块。三个地方的状态可以暂时不同。系统依靠文件版本和 ETag 约束每一次读，依靠 Raft 和 RocksDB 确定已经发布的版本。

## 从覆盖对象到发布版本

1. **写入 UFS。** 此时旧对象可能已取不到，MetaStore 仍可能记录 v1。仅覆盖对象不会通知所有读者。发布者应保留本次写入返回的目标 ETag。
2. **调用 Refresh。** 传入 inode ID 和预期版本 1。[服务端](../crates/metastore/src/service.rs)对路径加锁，经过读屏障后复查版本。版本已变就返回当前属性，否则读取 UFS 属性，把结果放进 Raft 命令。各副本应用同一份属性，无需各自查询随时可能变化的 UFS。
3. **按 Raft 顺序应用。** [状态机](../crates/metastore/src/tree.rs)再次核对预期版本。如果仍是 v1 且 ETag 已变，就把版本升到 v2，连同 ETag、大小和修改时间一起更新。相同 ETag 不额外升版。过期的 Refresh 返回当前属性，不能覆盖已经提交的新版。
4. **确认目标。** 调用成功后还要比对返回的 ETag 和目标 ETag。其他发布者可能已经先完成了刷新。发生超时或存储错误时，等服务恢复后重新读取属性并核对，再决定是否重试。

`file_version` 代表这个 inode 的内容版本，ETag 用于向 UFS 校验对象。Raft 日志位置记录整个复制组中命令的顺序。一次新日志可以没有文件版本变化，也可以通过一条 ImportBatch 同时更新多个文件。

## 目录导入怎样处理并发发布

[Import](import-list.md) 使用 LIST 返回的 ETag、长度和修改时间。一次 LIST 看到了 B，随后外部写入 C，导入仍可以发布 B。已缓存的 B 可继续使用，缺块时条件 GET 可能报告版本冲突。用户可以显式 Refresh 单个文件或重新导入目录，已有句柄不会自动换版。

若另一个调用已把 C 发布到 MetaStore，迟到的 B 就不能仅凭 ETag 不同覆盖它。每个 inode 记录最近一次元数据发布的位置 `published_at`。LIST 发出前记录本地已应用的日志位置，准备批次时只补查有竞争或缺少 ETag 的对象。提交时同时比较文件版本和发布位置。即便 Refresh 确认的是相同内容，发布位置也会推进，早先的观察无法越过这次确认。

## 读者能看到什么

[MetaStore 读屏障](../crates/metastore/src/service.rs)在多投票节点上先封闭本批请求，再用 ReadIndex 向多数派确认读位置。晚到的请求进入下一批。Follower 通过 Leader 的 GetReadIndex 取得读位置并等本地追上，失败时可转发给 Leader。

单投票节点的 StatPath 直接向 OpenRaft 取得读位置。Leader 通常等本地应用到该位置。仅落后一条日志且状态机已证明该批只做新增时，StatPath 可以提前返回[变更前后完全相同的旧文件](read-barrier.md)。目录、新文件和覆盖写仍等待应用完成。

写入时[热点缓存](../crates/metastore/src/hot.rs)先失效受影响的键，并在回填前检查缓存的更新序号，防止并发读取把旧值重新写回缓存。跨越[快照安装](snapshot-install.md)的读会被拒绝，调用方需要重试。

[SDK 按路径打开](../crates/client/src/fs.rs)取得文件属性，并在这个句柄上固定版本、大小和 ETag。Worker 根据挂载来源、对象路径、ETag、大小和分块规格生成内容标识，连同 `(inode_id, file_version, block_idx)` 一起查找缓存和合并下载。即使[恢复旧备份后重新使用版本号](cache-identity.md)，不同内容也有独立的缓存键。缺块时，[回源读取](../crates/fetch/src/engine.rs)携带该版本的 ETag 执行条件 Range GET，依赖底层正确实现 `If-Match`。

- 打开时已绑定 v1 的句柄，在旧块齐全时可以继续读完 v1。缺块且 UFS 只剩 v2 时会收到版本冲突。流已经交付的前缀也要丢弃，核对发布状态后重新打开。
- 和发布重叠的打开可能拿到 v1 或 v2。发布确认后，重新向 MetaStore 查询应得到 v2 或更新版本。使用已有属性的 `open_attr` 会沿用传入版本，外部属性缓存和内核缓存也有各自的失效边界。
- 保证的范围是单文件、一次固定版本的读取。多次独立 Range 请求要自行固定 ETag。目录级发布、多个文件和 UFS 覆盖与 Refresh 之间的时间窗口均无统一事务。

## 为什么有两处同步写

[Raft 日志](../crates/consensus/src/log.rs)把命令追加到[分段 WAL](../crates/consensus/src/disk.rs)，`sync_data` 成功后更新内存并通知 Raft 日志刷盘完成。Raft 依靠多数派复制确定提交顺序。日志末尾可能包含尚未提交的命令。

[MetaStore](../crates/metastore/src/machine.rs)逐条应用已提交日志。在 [RocksDB 后端](../crates/metastore/src/backend.rs)，一条日志产生的目录项、inode、分配器和已应用位置 `last` 在同一个同步 WriteBatch 里生效。服务端等待 `client_write` 返回应用结果。重启时，Raft 可以从已应用位置开始补齐后面的已提交日志。快照保存某个位置上的完整状态，清理旧日志时 WAL 检查点保留投票、提交位置、已清理位置和剩余日志。

- ImportBatch 内最后一个文件发生业务冲突，整批业务变更丢弃，只推进 `last`，表示该命令已经处理完。原子性只覆盖这一条命令，多页 Import 可能包含多条命令。
- 在交给 RocksDB 之前写入失败，业务变更和 `last` 都保持原值，后续条目停止应用。
- 已经写出字节后同步失败，客户端无法从错误判断最终版本。完整记录可能在恢复时读到。需要核对结果，不能将失败响应当作回滚证明。

## 2026-12-15 正确性验证

基于 `c79dfd1`，Linux 本地 NVMe、XFS、RocksDB，使用隔离临时目录。对应 [#35](https://github.com/gongxun0928/open-storage/issues/35) 和 [#36](https://github.com/gongxun0928/open-storage/issues/36)。

- [WAL 回归](../crates/consensus/src/log/tests.rs)强制每条记录轮转。先截断冲突后缀，再分别中断替换记录和清理检查点，重开后核对日志顺序、内容、任期、投票及提交位置。封存段和活动段内部的 CRC 错误均触发打开失败，文件未被截短。
- [元数据回归](../crates/metastore/src/tests/durability.rs)覆盖批尾冲突、提交前故障和进程强杀。单投票节点在 v1 创建快照并清理日志，等 v2 Refresh 的 Raft 调用成功后由父进程发送 SIGKILL。选举前直接检查 RocksDB 和 WAL，再把 v1 快照装入空库并通过 Raft 重放。两条恢复路径得到的复制数据逐键一致。
- 补充实验用 `strace` 跟踪这个子进程的正常同步顺序，再在三个独立目录分别给 v2 的一次 `fdatasync` 注入 EIO。根据文件路径和前一笔写入核对故障位置。三次 `client_write` 都返回存储错误。关闭选举后检查恢复状态，得到下表。日志位置 2 对应 v1，位置 3 对应 v2。

| 同步报错的位置 | 重开 WAL 的提交位置 | 直接重开 RocksDB | Raft 启动重放后 |
| --- | --- | --- | --- |
| Raft 追加 v2 命令 | 2 | v1，位置 2 | v1，位置 2 |
| Raft 写入提交位置 | 3 | v1，位置 2 | v2，位置 3 |
| RocksDB 写入 v2 批次 | 3 | v2，位置 3 | v2，位置 3 |

上表是此次进程恢复的观测值。同步失败后页缓存仍可能保留写入，实际断电可能得到不同结果。没有模拟机器掉电或多副本同时丢盘，也没有评估锁等待和吞吐。这里的结果不足以支持省略任意一次同步。

全工作区 229 个测试通过。新增的 5 个用例各重复 20 轮，全部通过。在仓库根目录可执行以下命令复跑两个模块的自动化回归。系统调用注错属于独立补充实验。

```bash
cargo test --release --locked -p open-consensus --lib
cargo test --release --locked -p open-metastore --lib
```
