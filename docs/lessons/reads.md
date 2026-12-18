# 从公开接口到缓存块，一次读取要守住哪些约束？

[返回工程经验](../README.md) · [版本发布过程](../metadata-consistency.md) · [数据面协议](../architecture.md)

读一个文件时，客户端先取得挂载和文件属性，再向 Worker 请求固定版本的字节。Worker 可能直接命中缓存，也可能和其他读者共享一次回源。沿这条路径排查，分别问谁有权拿到信息、谁还需要这次请求、返回的字节属于哪个版本。

## 谁可以发起和接管请求

### 1 公开接口在哪里去掉凭据

[问题 #1](https://github.com/gongxun0928/open-storage/issues/1) · [PR #14](https://github.com/gongxun0928/open-storage/pull/14)

普通 SDK 看不到对象存储的密钥，但直接调用 `ListMounts` 的人拿到了密钥。旧 SDK 收到完整挂载配置后才丢弃敏感字段。只测 SDK 类型就会漏掉已经发生的传输。

**把检查放在数据离开服务端的地方。** [Master](../../crates/master/src/service.rs) 构造公开摘要时省略凭据。MetaStore 通过内部 `SyncMounts` 取完整配置，Worker 通过注册和心跳同步。内部请求校验令牌，凭据轮换后仍可回源。令牌校验解决调用方身份问题，部署网络仍须保护传输内容。

**怎样检验。** 用虚构凭据启动真实 Master，检查公开 RPC 的原始响应，再分别用无令牌、错误令牌和正确令牌调用内部接口。若只清空所有响应，普通调用虽然通过，内部回源会失败。见 [`mount_revisions_and_cluster_views`](../../crates/master/src/tests.rs) 和 [`tcp_reads_and_mount_rotation`](../../crates/worker/tests/worker.rs)。

### 2 客户端断连后谁负责取消回源

[问题 #2](https://github.com/gongxun0928/open-storage/issues/2) · [PR #16](https://github.com/gongxun0928/open-storage/pull/16) · [PR #71](https://github.com/gongxun0928/open-storage/pull/71)

让 64 个客户端各读一个不同的阻塞对象，恰好占满前台槽位。客户端全部关闭后，原实验里 100 毫秒后仍有 64 个活跃请求，健康对象在 300 毫秒内也读不出来。放行旧请求后立刻恢复。不同对象避免了请求合并，这两个时长只是观察窗口。

原连接任务始终等待回源结果，断连后仍持有订阅。现在 [Worker](../../crates/worker/src/data.rs) 同时等待读取、截止时间和连接状态。订阅随请求结束而释放，[共享回源](../../crates/fetch/src/engine.rs)在最后一个订阅者退出后才可取消。当前 v1 连接串行使用，对端写端关闭表示放弃请求，不能把半关闭当成“发送完毕，仍等回复”。

**做两组相反的测试。** 不放行上游也能恢复空闲槽位，同时取消同一块的一个读者不能中断另一个读者。见 [`disconnect_releases_slots_without_cancelling_other_readers`](../../crates/worker/tests/worker.rs)。下一次看到队列堆积，先统计没有读者的活跃任务，再决定是否加并发。

### 3 主副本可连接却读失败时该不该换副本

[问题 #3](https://github.com/gongxun0928/open-storage/issues/3) · [PR #15](https://github.com/gongxun0928/open-storage/pull/15)

主 Worker 正常答复了 `IoError`。旧客户端把它归为内部错误，只有网络 I/O 错误能触发副本切换。双副本实验里，健康副本持有正确数据，请求计数却为零。

[状态码映射](../../crates/client/src/rpc.rs)现在把节点 I/O 失败归入可切换的错误。下一个 Worker 仍需提供原版本和原范围。`StaleVersion` 表示版本条件无法满足，不能借切换节点悄悄换版。挂载和范围错误同样要保留各自语义。

**判据要包含尝试路径。** 主副本失败时核对第二个副本确实收到请求，两个副本都失败时核对拓扑只额外刷新一次。再让主副本返回版本冲突，确认第二个副本没有请求。见 [`node_io_error_tries_replica_and_bounds_topology_reload` 和 `stale_primary_fails_without_trying_replica`](../../crates/client/src/tests.rs)。

## 如何确认读到的是目标字节

### 4 为什么响应是 206 却取错了末尾四字节

[问题 #4](https://github.com/gongxun0928/open-storage/issues/4) · [PR #13](https://github.com/gongxun0928/open-storage/pull/13) · [PR #29](https://github.com/gongxun0928/open-storage/pull/29)

`Range: bytes=-4` 表示最后四字节。文件长 16 字节时对应下标 12 到 15，增长到 24 字节后对应 20 到 23。旧实现可能返回新 ETag，却沿用旧偏移，得到 `bytes 12-15/24`。只检查状态码和正文长度会放过这个错误。

最初的修复在首字节前刷新后重新求值。**当前契约已经收紧。** 句柄固定打开时的版本。旧块不可取时本次读报错，发布方显式 Refresh 后，新请求按新长度重新解释原 Range。已经交付正文的流遇到冲突必须终止。客户端应丢弃失败响应的部分数据。

[Gateway HTTP 回归 `an_overwrite_requires_explicit_refresh_before_serving_new_ranges`](../../crates/s3-gateway/src/tests.rs) 同时检查增长、缩短、越界和显式范围。核对 ETag、Content-Range、Content-Length 和实际字节是否来自同一份属性。这个方法也适用于尾块长度和分页边界等派生值。

### 5 缓存还有空间为什么完整块放不进去

[问题 #5](https://github.com/gongxun0928/open-storage/issues/5) · [PR #17](https://github.com/gongxun0928/open-storage/pull/17)

在 32 MiB 测试盘上，小块可以写入，完整 2 MiB 块却总是失败。旧配置把容量除以 16，得到 2 MiB 的 Foyer region。单条落盘记录还需要索引、记录头、键和对齐空间，逻辑块已经占满整个 region。

[容量计算](../../crates/common/src/config.rs)与 [Worker 建盘](../../crates/worker/src/store.rs)一起约束最大块和最小分区数，为记录开销预留空间，过小的盘在使用前拒绝。排查同类故障时分别核对总容量、单条记录上限、最小分区数。单纯增加写队列无法让过大的记录装入分区。

**把内存命中排除掉。** [`complete_block_survives_disk_reopen`](../../crates/worker/src/store.rs) 在 32 MiB 与 512 MiB 盘上分别写入完整 2 MiB 与 64 MiB 块，关闭并重开后再读。另有小盘拒绝测试。两组是边界样例，不能据此推算业务命中率。

### 39 读到版本冲突和读错内容有什么区别

[问题 #39](https://github.com/gongxun0928/open-storage/issues/39) · [PR #47](https://github.com/gongxun0928/open-storage/pull/47) · [PR #48](https://github.com/gongxun0928/open-storage/pull/48) · [PR #50](https://github.com/gongxun0928/open-storage/pull/50) · [PR #52](https://github.com/gongxun0928/open-storage/pull/52) · [PR #54](https://github.com/gongxun0928/open-storage/pull/54) · [PR #61](https://github.com/gongxun0928/open-storage/pull/61)

读者打开 A 后，源对象被 B 覆盖。若旧块全部在缓存中，读者可以读完 A。若缺少一块且源端只剩 B，带 A 的 `If-Match` 回源应失败。把 B 的块补进 A 会让成功率更高，却破坏了完整性。

**分开测三个结果。** 成功读取逐字节比对，单列 `StaleVersion`，再统计其他错误。新打开的文件还要核对已确认的版本下界。

[模拟源并发矩阵](../version-consistency.md)中，4 MiB 文件连续覆盖时，197,211 次完整读尝试有 98.00% 遇到版本冲突。写者在每次发布后先完整读一遍再覆盖，47,877 次前台读都成功了。发布速度也从约 1,206 降到 122 次/秒，无法将改善全部归因于预热。文件换成 8 MiB 加 17 字节后，固定等 6 毫秒仍有 80.20% 的冲突。

[RustFS 双写实验](../version-rustfs.md)中 320 次同版本竞争均只推进一版，其中 148 次最终源对象与胜出的发布不同。发布者应核对目标 ETag，必要时重新读取属性再决定是否继续发布。

**测量本身也有版本问题。** 缓存覆盖率测试曾交替使用 A、B。并行读返回首个冲突后，晚到的 A 请求可能恰逢源端重新变成 A，干扰下一轮计数。[修正测量方法后](https://github.com/gongxun0928/open-storage/commit/393bba3b6b8943344098c4b032c0cfb8b5d63aca)，[缓存覆盖率测试](../../crates/bin/tests/version_consistency/matrix.rs)逐轮更换内容和标签，并发专项仍覆盖 A → B → A。

### 64 恢复备份后相同的版本号还能代表同一内容吗

[问题 #64](https://github.com/gongxun0928/open-storage/issues/64) · [PR #70](https://github.com/gongxun0928/open-storage/pull/70) · [PR #71](https://github.com/gongxun0928/open-storage/pull/71)

先保存版本 1 的元数据，发布 B 为版本 2，只缓存首块。回退元数据后发布 C，也得到版本 2。旧键只看 inode、版本号和块号，首块命中 B，尾块从 C 回源，Gateway 甚至可以带着 C 的 ETag 返回 200。回源条件校验没有机会检查命中的首块。

[当前缓存键](../../crates/fetch/src/identity.rs)把来源、对象路径、ETag、长度、块大小组成的摘要附加到逻辑块地址。选槽和选盘仍用逻辑地址，缓存、在途下载合并、预读、Peer 和 Free 都要按完整身份区分。摘要来自元数据，仍依赖源端可靠的 ETag 与条件读取。

**最容易漏测的是在途请求。** 在[恢复和重建实验](../cache-identity.md)中暂扣 B 的 GET 响应，确认 C 无需等 B 就能读完，放行 B 后重读仍是 C。再改变块大小，核对相同块号在不同偏移上不会串用。普通 Raft 切主沿用同一段历史，不能代替回退实验。见 [`restored_version_is_independent_of_old_flight_and_late_fill`](../../crates/fetch/src/engine.rs) 和 [`reused_address_survives_reopen_and_targeted_free`](../../crates/worker/src/store.rs)。

## 换个条件想一想

每秒只覆盖一次，能保证打开的旧句柄一定读完吗？

<details>
<summary>展开推理</summary>

先把覆盖间隔拉长，再故意让读者在覆盖之后才请求缺失的块。两种操作顺序会得到不同结论。[RustFS 实验](../version-rustfs.md)中，4 MiB 文件每次发布后等一秒，41,032 次重新打开并读取全部成功。另一组保留旧句柄，确定覆盖后才读缺块，60 次都发生版本冲突。低频覆盖降低了两者相遇的机会。需要保证读完时，必须让旧内容在读者完成前始终可取。

</details>
