# 怎么证明找到了性能瓶颈？

[返回工程经验](../README.md) · [读取基准](../read-path.md) · [写入基准](../write-path.md) · [容量基准](../capacity.md)

先写下自己的预测。若瓶颈在目录锁，把读写移到不同挂载应当明显改善。若瓶颈在数据盘，减少实际物理读应当有帮助。若某个局部指标大幅改善而用户延迟不变，就继续沿请求路径找等待。以下数字取自各自的历史对照，跨实验的绝对值不能串成一条性能趋势。

## 后台导入如何影响前台读

### 34 为什么消除了数百万次回读而尾延迟没有改善

[问题 #34](https://github.com/gongxun0928/open-storage/issues/34) · [PR #49](https://github.com/gongxun0928/open-storage/pull/49)

原来每笔提交都修改全局序号，写入期间连无关目录也绕过缓存。提前绕过不会计入普通命中或未命中。计数点放在后端加载函数里，才看到了这批请求。

写入方修改数据库前已经在分片写锁下删除受影响的键，读者可在同一分片的读锁下使用仍然存在的记录。**命中和回填需要不同的证明。** 未命中者可能读到了提交前的旧值，只有加载前后序号相同且稳定，才允许回填。见[缓存并发回归 `commit_prevents_inflight_old_value_from_being_cached`](../../crates/metastore/src/hot/tests.rs)。

[同步写对照](../hot-cache-commit.md)中无关查询每轮的后端逻辑读取由约 263 万到 294 万次降到零，三轮都完成了 6,300 批以上写入。但完整 gRPC 对照中，同挂载跨目录的 StatPath P99 前后均为 3.252 毫秒。局部浪费确实存在，端到端尾延迟还要看读屏障与 Apply。

### 41 百万文件导入为什么要重复解析同一个父目录

[问题 #41](https://github.com/gongxun0928/open-storage/issues/41) · [PR #51](https://github.com/gongxun0928/open-storage/pull/51) · [PR #53](https://github.com/gongxun0928/open-storage/pull/53)

最初看到 LIST 只占整轮的一小部分，其余耗时不能直接归到锁。从 Master 取页、服务端处理到 Raft 提交和状态机 Apply，外层计时包含内层，逐项相加会重复计算。

两个可以独立缩短的阶段是提案前的路径查询与 Apply 内的目录树处理。对连续的同挂载、同父路径对象，准备阶段在同一个读视图内复用父目录，Apply 阶段在同一条命令内复用父目录和分配器。换挂载或换父目录必须重新校验，逐文件版本检查和整批冲突处理保留。

[单机空库、模拟对象源、三轮对照](../write-path.md)中，百万文件整轮中位耗时从 24.763 秒降到 13.680 秒。独立诊断构建中上述两段累计缩短约 11.49 秒。批量从 256 减到 128 后整轮又升到 15.158 秒，较小批次缩短单次应用，却增加同步次数。见[逐轮数据](../write-path.csv)和[跨目录与挂载回归 `siblings_cannot_cross_parent_or_mount_boundaries`](../../crates/metastore/src/tree.rs)。

### 33 文件完全不重叠为什么读写仍相互影响

[问题 #33](https://github.com/gongxun0928/open-storage/issues/33) · [PR #49](https://github.com/gongxun0928/open-storage/pull/49) · [PR #53](https://github.com/gongxun0928/open-storage/pull/53) · [PR #56](https://github.com/gongxun0928/open-storage/pull/56) · [PR #58](https://github.com/gongxun0928/open-storage/pull/58) · [PR #59](https://github.com/gongxun0928/open-storage/pull/59) · [PR #60](https://github.com/gongxun0928/open-storage/pull/60)

热点读取与导入换到不同挂载后干扰仍然存在。两者还共享同一个 Raft 组。[分段探针](../stat-path.md)记录到缓存分片读锁等待 P99 仅 0.2 微秒，而确实需要等 Apply 的请求，条件等待 P99 达 2.32 毫秒。后者只统计发生过等待的请求。

| 阶段 | 减少哪段等待 | 什么时候必须回到正常路径 |
| --- | --- | --- |
| [提案前预计算](../import-prepare.md) | 在提交之前算好批量导入变更，缩短串行 Apply | 前驱日志、命令、快照代次不符或候选丢失时重新计算 |
| [纯新增期间读取旧文件](../import-visibility.md) | 若写入前后结果相同，允许 Leader 提前返回已存在文件属性 | 目录、新文件、覆盖写、落后多条日志或无法证明批次性质时等待 |
| [缩短读屏障排队](../read-barrier.md) | 单投票 Leader 在调用方取得读位置，同时等应用进度和纯新增证明 | 多投票节点仍经 ReadIndex 确认，Follower 等待本地应用追上 |

**怎样验证因果。** 仅给真实 WAL 同步完成后的路径增加 500 微秒等待，旧路径的读批次平均排队由 31.3 增至 207.8 微秒。单独升级依赖却仍走原队列没有明显帮助。[暂停 Apply 的回归 `visibility_during_committed_import`](../../crates/metastore/src/tests/durability.rs)还要验证旧文件能返回而新文件必须等，后续覆盖成功后不能再返回旧属性。

最终用三组 SDK 客户端[交错复测五轮](../read-barrier-sdk.csv)，[第二阶段和第三阶段的混合读中位吞吐](../read-barrier.md)分别为 264,331 和 283,047 次/秒，P99 分别为 1.632 和 1.517 毫秒，后台为 51,396 和 52,899 文件/秒。相对各自纯读的损失为 8.35% 和 8.49%。这组数据支持绝对吞吐提升，不能声称相对干扰也降低了。另一台机器还有过 11.44% 的损失。

## 客户端、缓存和物理盘分别限制了什么

### 45 增加线程和通道为什么不再提高吞吐

[问题 #45](https://github.com/gongxun0928/open-storage/issues/45) · [PR #56](https://github.com/gongxun0928/open-storage/pull/56)

先检查压测端能否持续发满请求。固定服务端 12 线程、32 通道、128 并发，只将客户端线程从 4 加到 12，热查询从 136,381 升到 233,629 次/秒。只看第一组容易低估服务端能力。

再固定负载端，只改变 HTTP/2 通道数。相同连接上的流需要共享连接状态。独立采样中，4 到 32 通道时，h2 互斥锁竞争占服务端用户态采样周期的比例从 10.47% 降到 2.78%。32 和 64 通道的计时窗口分别为 230,090 和 227,398 次/秒，继续增加没有收益。

这是特定核数、并发和一万个热文件的结果。换到另一种 CPU 布局或冷数据集应重新测量。见[调用栈与分段计时](../stat-path.md)、[原始窗口](../stat-path.csv)和[基准入口 `stat_path_load`](../../crates/metastore/src/tests/mixed.rs)。采样与正式计时分开，避免把探针开销算进性能。

### 42 关掉应用缓存就是冷读吗

[问题 #42](https://github.com/gongxun0928/open-storage/issues/42) · [PR #55](https://github.com/gongxun0928/open-storage/pull/55) · [PR #57](https://github.com/gongxun0928/open-storage/pull/57)

一次查询可以先后命中应用缓存、RocksDB 块缓存和内核页缓存。进程的 `rchar` 包括页缓存满足的读取。判断是否触盘，还要看 `read_bytes`、设备计数和工作集大小，并排除同机其他进程的影响。

[实机容量实验](../capacity.md)将进程与页缓存合计限制在 1 GiB。第二个 50 万次随机叶子查询窗口内，百万、千万和一亿文件分别产生 0、1.290 和 5.379 GiB 物理读。另测亿级 gRPC StatPath 均匀随机，P99 为 2.344 毫秒，P999 为 11.324 毫秒。叶子点查不含 Raft、路径和 RPC 开销，两个窗口分别解读。

[原始记录](../capacity.csv)保留了停机超时的窗口。亿级实验里一次 shutdown 调用约 4 毫秒就返回，进程却又等了约 207 秒才完成快照。测停机要看到进程实际退出，还要重开并核对已确认版本。见[取消边界](../snapshot-shutdown.md)和[容量基准](../../crates/metastore/src/tests/capacity.rs)。

### 43 每个热文件究竟占多少内存

[问题 #43](https://github.com/gongxun0928/open-storage/issues/43) · [PR #55](https://github.com/gongxun0928/open-storage/pull/55)

先约定要算的是配置预算、堆分配还是进程常驻量。对文件名 32 B、相对路径 96 B、ETag 32 B 的样本，预算按 inode 448 B 加目录项 176 B，共 624 B。这里包含保守预留的槽位。不能直接把进程总 RSS 除以文件数当作单条缓存开销。

[独立进程实验](../capacity.md#单个文件占用多少内存)隔离 RocksDB 和网络，取填充前后匿名常驻内存增量。50 万条时同时保存两类记录约 584.3 B/文件。去掉单独的文件名分配可降到 536.4 B，但命中时要从路径还原名称，该档 P99 从 2.642 升至 2.847 微秒。另两档时延方向不一致，因此保留字段。

复测需固定字符串分布、表容量和分配器，逐项比较完整属性。不能把 50 万条的测量当作 5,000 万条的实测值。见 [`heap` 基准与历史块大小回归](../../crates/metastore/src/tests/capacity.rs)。

### 44 更精细的频率统计为什么可能拖慢热点迁移

[问题 #44](https://github.com/gongxun0928/open-storage/issues/44) · [PR #55](https://github.com/gongxun0928/open-storage/pull/55) · [PR #63](https://github.com/gongxun0928/open-storage/pull/63)

最初报告开启 HeavyKeeper 后 `rchar` 增长约 35%。统一进程生命周期和预算，按每百万请求归一化后，CLOCK 与 HeavyKeeper 分别为 2.225 和 2.227 GiB，物理读均为零。**原增幅未复现，无法据此确定那一次的原因。**

另一个可重复的现象来自热点迁移。旧指纹占据候选桶时，新热点可能反复得到零分而被拒绝。只放宽双方零分时的判定，两轮对照的第二个迁移窗口未命中均降到零，代价是扫描负载下后端点查增加。频率表也会占用同一份字节预算。

最终删除频率表和开关，inode 与目录项统一采用有界 CLOCK。一次或多次命中都只给一次额外机会。见[迁移实验](../capacity.md#热点迁移和准入判定)、[移除后复测](../clock-rpc.csv)和 [`repeated_hits_give_only_one_second_chance`](../../crates/metastore/src/hot/tests.rs)。选择淘汰策略时应同时测试稳定热点、顺序扫描和热点移动。

## 换个条件想一想

一次优化后，纯读从每秒 10 万次升到 12 万次，混合读从 8 万次升到 9 万次。读写干扰变小了吗？

<details>
<summary>展开推理</summary>

这是一个计算示例。混合读绝对吞吐提升了 12.5%，相对各自纯读的损失却从 20% 扩大到 25%。还要核对后台完成率和读尾延迟，防止一方少做工作让另一方显得更快。见[读屏障的实测口径](../read-barrier.md#三组-sdk)。

</details>
