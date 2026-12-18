# 从一次写入到故障恢复，哪些状态已经生效？

[返回工程经验](../README.md) · [版本发布与恢复](../metadata-consistency.md) · [集群运维](../operations.md)

以一次 Refresh 为例。客户端选中入口，Leader 提交日志，状态机应用命令，响应才有机会回到调用方。每一步都可能中断。定位故障时，先确定最后一个有证据表明已完成的步骤。

## 写入已经走到哪一步

### 65 为什么仅停掉一台 Follower 也会让写入失败

[问题 #65](https://github.com/gongxun0928/open-storage/issues/65) · [PR #73](https://github.com/gongxun0928/open-storage/pull/73)

让同一分片的 A 排在配置首位，B 当选 Leader。停掉 A 后，读成功，Refresh 却连接被拒，后台任务持续零进度。此时恢复 A 会同时改变入口和集群状态。更有区分力的做法是保持 A 离线，确认 B 仍是 Leader，只把同一条 Refresh 改发给 C。C 转发后版本从 1 变为 2，读回内容匹配。

选举不会改写 Master 配置。旧写路径只选第一个地址，重取拓扑仍拿到 A。现在 [MetaRouter](../../crates/proto/src/meta.rs) 先按 inode 选分片，再尝试分片内的副本。Leader 仍负责提交。失去多数派时，换入口不能让写入成功。

**把建连失败和丢失响应分开测。** 建连失败可以切换。发出后丢失响应，Refresh 保留原预期版本，后台 Import 保留页游标，进度随下一检查点提交。同步 Import 可能已经处理多页，返回 `OutcomeUnknown`。进度只计一次不代表只执行了一次。[实机实验](../metastore-failover.md)分别截断两段链路的回包，并在处理 2,407 个文件时终止 Leader，核对版本、内容和最终计数。另见[分页重试回归 `import_retries_only_the_unacknowledged_page_on_a_replica`](../../crates/master/src/tests.rs)和[跨分片查找回归 `stat_path_fails_over_inside_the_remote_parent_shard`](../../crates/metastore/src/tests.rs)。

### 35 同步写持有互斥锁就能解释读延迟吗

[问题 #35](https://github.com/gongxun0928/open-storage/issues/35) · [PR #48](https://github.com/gongxun0928/open-storage/pull/48) · [PR #51](https://github.com/gongxun0928/open-storage/pull/51) · [PR #53](https://github.com/gongxun0928/open-storage/pull/53)

[日志存储](../../crates/consensus/src/log.rs)追加 WAL 时持有互斥锁，直到同步完成。一个看似合理的解释是读者在排队拿锁。若成立，人为延长持锁时间时，读日志的等锁时间也应显著增加。

[慢盘对照](../write-path.md#wal-持锁与读屏障)在每次 WAL 同步前额外阻塞 2 毫秒。持锁 P99 从 0.179 升到 2.232 毫秒，读日志等锁 P99 只从 102 变为 106 纳秒，而获取读屏障 P99 从 0.410 升到 4.527 毫秒。要继续追踪 Raft 任务排队。这个实验模拟执行线程被占用，不能还原真实磁盘队列饱和。

**能独立优化的是编码。** 百万文件实验中，JSON 将字节数组展开成十进制文本。换二进制后记录总量从约 343 MB 降至 129 MB，仍有 10,002 次 WAL 同步。当前只保留统一的 v1 格式。见[逐轮记录](../write-path.csv)和[日志回放测试](../../crates/consensus/src/log/tests.rs)。半写尾部可修复，完整但格式错误的记录或中段损坏不能当作尾部丢弃。

### 36 既有 Raft 日志为什么还要同步写 RocksDB

[问题 #36](https://github.com/gongxun0928/open-storage/issues/36) · [PR #48](https://github.com/gongxun0928/open-storage/pull/48) · [PR #51](https://github.com/gongxun0928/open-storage/pull/51) · [PR #53](https://github.com/gongxun0928/open-storage/pull/53)

WAL 保存复制组的命令和恢复所需的状态，日志末尾可能还没提交。RocksDB 保存已经应用的目录树、分配器和应用位置。若业务数据先落盘、位置丢失，恢复可能重复执行。反过来，位置跑在数据前面，恢复会跳过缺失的变更。

[状态机](../../crates/metastore/src/machine.rs)把同一条日志的变更和已应用位置放进同一份同步 WriteBatch。[百万文件首次导入的诊断窗口](../write-path.md)有 5,001 条 MetaStore 命令和 5,001 次 RocksDB 同步。基线 Apply 累计 11.764 秒，其中同步写调用占 1.186 秒，目录树处理占 9.929 秒。优先复用同批次父目录查找，可以保留原来的确认顺序。批内可以处理多份文件。一条命令的原子性并不覆盖整个多页任务。

| 注入点 | 正确的观察结果 |
| --- | --- |
| 同一批最后一个文件发生版本冲突 | 丢弃整批业务变更，推进已处理的日志位置 |
| 交给后端前报错 | 业务数据和已应用位置都不变，不能确认成功 |
| 字节写出之后同步报错 | 调用方无法推出最终版本，恢复后重新查询 |
| 成功确认后强杀进程 | 直接打开数据库与从旧快照加 WAL 重放，已确认数据一致 |

[异常退出实验](../metadata-consistency.md)在真实 RocksDB 上逐键比对，并做了同步错误注入。[`acknowledged_refresh_survives_kill_and_snapshot_replay`](../../crates/metastore/src/tests/durability.rs)覆盖进程强杀。掉电会影响页缓存，这组实验没有证明可以省略任何一次同步。

## 恢复过程本身也要满足读写契约

### 12 怎样导出大快照并保证崩溃后还能打开

[问题 #12](https://github.com/gongxun0928/open-storage/issues/12) · [PR #19](https://github.com/gongxun0928/open-storage/pull/19) · [PR #57](https://github.com/gongxun0928/open-storage/pull/57)

原流程把目录树收集到内存，编码后再把整份正文写进 RocksDB。构建过程同时持有多种表示。PR #19 的 RocksDB 实验中，百万 inode 的快照约 192 MB。改为分批导出后，构建时间从 18.6 秒降至 3.5 秒，峰值 RSS 增量从约 833 MB 降至 0.5 MB。RocksDB 中只写入 266 B 的描述符，快照正文仍需落盘。

[构建器](../../crates/metastore/src/machine.rs)从一个一致视图读取应用位置、成员和记录，每批最多 1,024 条，顺序写外部文件。先同步文件，再重命名并同步目录，最后发布 `@snapshot` 描述符，才可清理旧文件。分批限制在途记录数，同一视图保证每批属于同一份快照。

**检查发布顺序。** 在重命名和目录同步前后注入失败，重开后只能指向完整文件。接收中断时不安装半份快照。见 [`streaming_snapshot_descriptor_size_and_crash_consistency`](../../crates/metastore/src/tests.rs) 和 [TCP 追赶测试](../../crates/metastore/src/tests/snapshot.rs)。[停机实验](../snapshot-shutdown.md)还发现服务返回时构建线程可能仍在写，当前允许在重命名前取消本地构建。历史 RSS 测量不构成其他规模的内存上限。

### 37 通过读屏障后为什么还会读到临时空目录

[问题 #37](https://github.com/gongxun0928/open-storage/issues/37) · [PR #46](https://github.com/gongxun0928/open-storage/pull/46)

读屏障确认副本至少应用到了目标位置。它没有固定之后整个查询使用的数据库视图。让请求先通过屏障，再暂停在快照分批删除与回填之间。原实验前后目录各有 1,100 个文件，操作只改动其他路径，读者却能得到成功的空列表或 `NotFound`。

现在本地请求在执行前和返回时都核对安装序号，错误路径也检查。安装中、跨越替换、安装失败尚未恢复均拒绝暴露临时状态，返回可重试的 `Unavailable`。普通提交和生成快照不改变安装序号。

[三副本回归](../../crates/metastore/src/tests/snapshot.rs)覆盖 Follower、已经通过屏障又降级的 Leader，以及失败后重试。[独立建库切换原型](../snapshot-install.md)加速了恢复，但增加空间和崩溃恢复成本，落后副本也仍需追上读位置。主线采用原地安装。重新评估时要同时测恢复时长、恢复期间可用性和额外磁盘空间。

### 66 为什么同一数据目录重启会多出一个 Worker

[问题 #66](https://github.com/gongxun0928/open-storage/issues/66) · [PR #71](https://github.com/gongxun0928/open-storage/pull/71) · [PR #72](https://github.com/gongxun0928/open-storage/pull/72)

一体化模式重启时选择新端口，旧实现把可变地址当作成员标识。Master 分配新 ID，旧成员仍持有槽位。心跳超时仅说明暂时不可达，自动删除会误伤稍后恢复的独立 Worker。

**用新客户端做对照。** 若只有老连接失败，先查[连接池](../worker-restart.md#为什么刷新拓扑后还会失败)。本次新客户端重启后也只读对 24 个文件中的 5 个，成员表同时出现新旧地址。应追踪注册键、成员 ID 与槽位归属。

[一体化启动](../../crates/master/src/lib.rs)按持久化 Master 目录下的 Worker 序号生成稳定键。重启只更新地址，明确缩容才经 Raft 移除超出配置的成员。扩回来时分配新 ID。[九轮实机扩缩容](../worker-restart.md#一体化重启与扩缩容)每轮 24 个文件均匹配。见 [`embedded_workers_follow_their_directory_across_restarts_and_resize`](../../crates/master/src/tests.rs)。这套自动清理只适用于一体化部署。

## 换个条件想一想

客户端发出 Refresh 后超时，先查到版本已从 1 变成 2，能否立即用 2 再试？

<details>
<summary>展开推理</summary>

先核对版本 2 的 ETag 和这次打算发布的对象。换成预期版本 2 会授权一次新的发布。如果仍在重试原请求，保留预期版本 1，再核对返回的属性。两个写者竞争时，当前版本也可能是另一个写者发布的。见[双写者实测](../version-rustfs.md#两个写者竞争同一版本)。

</details>
