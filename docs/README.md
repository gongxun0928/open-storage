# Open-Storage 工程经验

本地快照工具 `open-cas` 和 Rust 构建加速工具 `cargo-cas` 已迁至独立仓库 [Workspace Cache](https://github.com/gongxun0928/workspace-cache)。本仓库保留[单机存储与构建缓存复盘](lessons/local-storage.md)。

从一个现象出发，先选一个能区分原因的实验，再看实现和验证记录。查接口约定见[架构与契约](architecture.md)，部署和恢复见[运维手册](operations.md)，任务调用见[缓存任务 API](cache-jobs.md)。[里程碑](milestones.md)保留了早期设计背景。

## 按问题查复盘

各案例记录当时的实现和验证条件。实验数字取自对应的 PR 或专题记录，复跑时先核对版本、环境和负载。

| 沿一条路径学习 | 按 issue 直达案例 |
| --- | --- |
| [读请求与版本一致性](lessons/reads.md) | [#1 凭据外泄](lessons/reads.md#1-公开接口在哪里去掉凭据) · [#2 断连取消](lessons/reads.md#2-客户端断连后谁负责取消回源) · [#3 副本切换](lessons/reads.md#3-主副本可连接却读失败时该不该换副本) · [#4 Range 偏移](lessons/reads.md#4-为什么响应是-206-却取错了末尾四字节) · [#5 完整块落盘](lessons/reads.md#5-缓存还有空间为什么完整块放不进去) · [#39 覆盖时读冲突](lessons/reads.md#39-读到版本冲突和读错内容有什么区别) · [#64 回退后混版](lessons/reads.md#64-恢复备份后相同的版本号还能代表同一内容吗) |
| [小文件与目录遍历](lessons/namespace.md) | [#6 页缓存隔离](lessons/namespace.md#6-怎样让内核缓存不混用两个版本) · [#7 读后查属性](lessons/namespace.md#7-已经读完数据为什么还要查一次属性) · [#8 打开文件](lessons/namespace.md#8-为什么打开文件要重新走一遍目录树) · [#9 目录分页](lessons/namespace.md#9-小缓冲区为什么会触发重复的全目录扫描) · [#10 批量取属性](lessons/namespace.md#10-每页为何又多出几百次属性查询) · [#11 递归扫描](lessons/namespace.md#11-列出一个目录为什么要扫描所有后代) · [#38 后台 Load](lessons/namespace.md#38-前台热读时后台预热为什么变慢) · [#40 热读口径](lessons/namespace.md#40-为什么同为热读吞吐可以相差几倍) · [#67、#69 后台预热预算](lessons/namespace.md#67-为什么预热只在-worker-上限速) · [#68 导入时省掉 HEAD](lessons/namespace.md#68-什么时候可以省掉覆盖文件的-head) |
| [写入与故障恢复](lessons/recovery.md) | [#12 流式快照](lessons/recovery.md#12-怎样导出大快照并保证崩溃后还能打开) · [#35 WAL 持锁](lessons/recovery.md#35-同步写持有互斥锁就能解释读延迟吗) · [#36 同步批写](lessons/recovery.md#36-既有-raft-日志为什么还要同步写-rocksdb) · [#37 安装快照时读空](lessons/recovery.md#37-通过读屏障后为什么还会读到临时空目录) · [#65 首地址失联](lessons/recovery.md#65-为什么仅停掉一台-follower-也会让写入失败) · [#66 重启后槽位错配](lessons/recovery.md#66-为什么同一数据目录重启会多出一个-worker) |
| [性能瓶颈与验证方法](lessons/performance.md) | [#33 读写干扰](lessons/performance.md#33-文件完全不重叠为什么读写仍相互影响) · [#34 缓存失效](lessons/performance.md#34-为什么消除了数百万次回读而尾延迟没有改善) · [#41 批量导入](lessons/performance.md#41-百万文件导入为什么要重复解析同一个父目录) · [#42 物理冷读](lessons/performance.md#42-关掉应用缓存就是冷读吗) · [#43 每文件内存](lessons/performance.md#43-每个热文件究竟占多少内存) · [#44 热点迁移](lessons/performance.md#44-更精细的频率统计为什么可能拖慢热点迁移) · [#45 吞吐上限](lessons/performance.md#45-增加线程和通道为什么不再提高吞吐) |

## 节点重启或切主后，为什么重试还会失败？

**重试前先问两件事。下一次尝试会改变什么？为了让它仍然是同一个请求，哪些信息必须保留？**

以 [#65](metastore-failover.md) 为例。A、B、C 属于同一分片，配置里 A 排第一，B 是 Leader。停掉 A 后，读还能成功，Refresh 却一直连接 A。恢复 A 会让故障消失，却解释不了故障。更有用的实验是让 A 保持离线，确认 B 仍是 Leader，只把同一条 Refresh 改发给 C。C 转发成功，文件内容正确。下一步就该查调用方拿到哪些地址、实际拨了哪一个。

另外两次故障也出现过“刷新拓扑后仍失败”。可以用下面的对照决定先查哪一层。

| 现象 | 只改变一个条件 | 如何解读结果 | 重试时应保留什么 |
| --- | --- | --- | --- |
| [首个 MetaStore 离线，写失败](metastore-failover.md) | 保持故障节点离线，改从同分片另一副本进入 | 能成功就检查入口选择。配置顺序不会随选举改变 | 目标分片、inode 和原预期版本 |
| [Worker 原地址重启，长连接报错](worker-restart.md#为什么刷新拓扑后还会失败) | 地址、文件和范围相同，分别用旧连接池和全新连接读取 | 只有旧池失败就检查残留连接。重取相同地址仍可能复用断连 | 打开时的版本、ETag 和字节范围 |
| [一体化重启，新客户端也读不到部分文件](worker-restart.md#一体化重启与扩缩容) | 保留数据目录并更换端口，对照重启前后的成员和槽位表 | 同一个目录注册出新 ID，旧成员仍占槽位，就要检查注册键 | 同一持久化目录下仍在使用的 Worker 身份 |

**如果请求已经到达，换入口后能直接重发吗？** 假如 C 把请求转给 B，B 提交后响应丢失，客户端看到的也可能是超时。此时要看怎样识别已经完成的工作。Refresh 可以核对原预期版本，后台 Import 可以从已保存的页游标继续。同步 Import 可能已完成多页，SDK 返回 `OutcomeUnknown`，调用方需要先核对结果。详见[丢失响应时的处理](metastore-failover.md#服务端可能已经提交时怎么办)。

在仓库根目录运行以下回归，分别观察副本选择、连接重建和成员身份。实机故障注入的环境与步骤见各篇记录。

```bash
cargo test --locked --release -p open-client --lib metastore_failover
cargo test --locked --release -p open-client --lib a_restart_at_the_same_address
cargo test --locked --release -p open-master --lib embedded_workers_follow_their_directory
```

## 如何判断读到的内容是否正确？

| 遇到的问题 | 先核对什么 | 设计与实验证据 |
| --- | --- | --- |
| 覆盖对象后 Refresh 成功，发布的一定是我的内容吗？ | 比对目标 ETag 和返回的属性。另一个发布者可能先提交 | [版本发布过程](metadata-consistency.md) · [RustFS 双写者实验](version-rustfs.md) |
| 旧句柄读完、报版本冲突、读到混合内容，哪些结果合法？ | 固定打开时的属性，分别让旧块全命中和部分缺失。成功结果逐字节比对，冲突单独计数 | [并发覆盖与旧句柄验证](version-consistency.md) |
| 恢复旧备份后，inode 和版本号相同就能复用缓存吗？ | 保留原缓存盘，检查新旧对象的 ETag、长度和块边界，也检查在途下载 | [缓存内容标识与回退实验](cache-identity.md) |
| 通过读屏障后，为什么仍可能误报空目录？ | 在读屏障和返回结果之间安装快照，检查跨越替换的读是否被拒绝 | [快照安装隔离](snapshot-install.md) |
| 停机时能取消正在构建的快照吗？ | 区分临时文件与已发布快照，重启后核对已经确认的写入 | [快照取消与恢复](snapshot-shutdown.md) |

## 性能变化如何解释？

先写出预测，再做能推翻预测的对照。例如 [#33 的读屏障实验](read-barrier.md#怎样区分排队和存储等待)保留真实 WAL 同步，只在同步完成后额外等待。若读请求被 Raft 核心任务阻塞，批次排队时间应明显增加。实测额外等待 500 微秒时，平均排队从 31.3 增至 207.8 微秒，请求 Raft 本身从 18.5 变为 20.0 微秒。这个实验定位了等待位置。只有单投票节点自己就构成多数派，多投票节点仍需确认读位置。

| 想解释的现象 | 建议按顺序阅读 |
| --- | --- |
| 新工作区首编很快，第一次分叉却很慢 | [单机存储和构建缓存复盘](lessons/local-storage.md) · [多工作区计时与物理占用](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/README.md) |
| 热读访问相同的段，改变顺序后 P99 却升高 | [段句柄分片冲突实验](open-volume-reader-conflicts.md) · [各轮延迟](open-volume-reader-conflicts.csv) |
| 导入另一个目录也拖慢热读 | [分段测量](stat-path.md) → [缓存失效范围](hot-cache-commit.md) → [提案前预计算](import-prepare.md) → [哪些旧文件能提前返回](import-visibility.md) → [读屏障与排队](read-barrier.md) |
| 4 KiB 热读和后台 Load 互相影响 | [固定句柄与每次打开的差别](read-path.md) → [拆分 HEAD、GET 和下发等待](load-rustfs.md) · [原始数据](load-rustfs.csv) |
| 重导时覆盖的文件越多，进度越容易停在零 | [LIST 发布、并发 Refresh 与慢源检查点](import-list.md) · [逐轮数据](import-list.csv) |
| 批量导入受计算还是落盘限制 | [父目录复用、Raft WAL 与 RocksDB 同步写](write-path.md) |
| 缓存未命中是否意味着物理读盘 | [内存预算、页缓存、磁盘读量与 CLOCK](capacity.md) · [分窗口记录](capacity.csv) |

## 选一个例子动手验证

在仓库根目录运行。下面四条命令依次验证旧请求晚到时不会污染新内容、目录回跳不会跳项、已确认写入能在强杀后恢复、提交期间不会回填旧值。每条命令都应选中并通过一项测试。若显示零项，先检查测试名。

```bash
cargo test --locked --release -p open-fetch --lib restored_version_is_independent_of_old_flight_and_late_fill
cargo test --locked --release -p open-fuse --lib readdir_pages_by_handle_and_handles_retry_rewind_and_release
cargo test --locked --release -p open-metastore --lib acknowledged_refresh_survives_kill_and_snapshot_replay
cargo test --locked --release -p open-metastore --lib commit_prevents_inflight_old_value_from_being_cached
```

这些回归只检查指定行为。要验证吞吐、尾延迟或多机故障下的进度，还要按对应专题重建负载并做对照。

## 下一次解决问题时，留下什么？

在相关章节补一个案例，从本页链接过去。可以用以下六个问题写 PR 总结。已有设计、脚本或数据直接链接，方便后来的人独立复核。

1. **现象**　用户看到了什么？哪些条件下能稳定复现？
2. **原理**　哪条保证必须成立？性能问题中，按调用次数和单次成本估算，时间应该花在哪里？
3. **根因**　还有什么解释？只改变哪个条件就能区分它们？什么结果会推翻判断？
4. **设计**　改动如何消除根因？保留了哪些约束？舍弃了什么方案，代价是什么？
5. **验证**　记录提交、环境、负载及复跑方法。正确性写清版本、内容和进度断言。性能写明计时范围、单位、轮次、汇总方法和原始数据。
6. **迁移**　下次碰到相似现象，最先做哪个实验？什么条件改变时，这次结论就不能沿用？

接口保证写进[架构文档](architecture.md)，操作步骤写进[运维手册](operations.md)，能自动判定的错误写成回归测试。专题记录保留推理和实验。修法发生变化时，给旧案例补上当前契约和后续 PR，参见 [#4 的 Range 处理](lessons/reads.md#4-为什么响应是-206-却取错了末尾四字节)。
