# MetaStore 首地址故障与副本切换

## 为什么只停一台 Follower 也会影响写入

假设一个分片有 A、B、C 三个投票节点，B 是当前 Leader。Master 按下面的配置把三个地址下发给 SDK。

```toml
[master]
metastore_addrs = ["http://a:9100,http://b:9100,http://c:9100"]
```

**首地址**指字符串里排第一的 A。配置顺序由部署者决定，Leader 由 Raft 在运行中选举。两者可以随时不同。这里一个字符串代表一个分片，写成三个数组元素会把 inode 空间划给三个分片。

旧的 `MetaRoute` 同时包含首地址和副本列表。SDK 默认读路径可以轮询三个副本，写路径、Master 任务和 MetaStore 跨分片查找只取首地址。A 在线时，即使它是 Follower，也会把写请求转给 B。A 离线后，B 和 C 仍有多数票，但发给 A 的连接在转发之前就失败了。重新获取拓扑仍会得到相同的配置顺序。

可以用一个对照实验定位问题。保持 A 离线，用 `GetReadIndex` 确认 B 仍是 Leader，再把同一个 `Refresh(inode, 1)` 直接发给 C。实测 C 转发成功，文件版本从 1 变为 2，读回的 4 KiB 与新对象逐字节相同。这样就把故障范围缩小到调用方选择入口的逻辑。

## 现在如何选择入口

v1 的 [MetaRoute](../crates/proto/proto/master.proto) 只保留 inode 范围和一份 `replicas` 列表。[MetaRouter](../crates/proto/src/meta.rs) 先按 inode 选分片，再在该分片内选副本。

- [SDK](../crates/client/src/fs.rs) 默认轮询副本读。关闭轮询后仍可切换副本。写入优先尝试最近成功的入口，Follower 继续把写请求转发给 Leader。
- [Master 任务](../crates/master/src/jobs.rs) 从根分片导入元数据。Load 和 Free 按父目录查找路径，按目录 inode 列举子项。
- [跨分片 StatPath](../crates/metastore/src/service.rs) 按每一级父目录的 inode 重新选择分片。某个分片全部不可用时，即使其他分片有同名文件，也不能用它替代。

每次尝试的超时包括建连和 RPC。连接断开、超时或收到 `Unavailable` 后，故障地址移到候选列表末尾 2 秒。即使所有地址都处于冷却期，也会尝试请求。SDK 用尽当前分片的候选地址后至多刷新一次拓扑。文件不存在、参数错误和权限错误直接返回。

## 服务端可能已经提交时怎么办

连接尚未建立时，调用方可以直接尝试下一个副本。请求发出后，如果响应丢失，处理方式取决于请求携带的状态。

| 操作 | 丢失响应后的处理 | 保证 |
| --- | --- | --- |
| Refresh | 重发相同的 `expected_version` | 若版本已推进，返回当前属性。旧请求不会再次发布后来覆盖的对象 |
| 后台 Import | 从 Master 已保存的页游标重发 `ImportPage`，每次携带内部凭据 | 成功取得一页后，下一页游标和进度一同写入任务检查点。同一页可以执行多次，进度只累计一次 |
| 同步 Import | 返回 `Error::OutcomeUnknown` | 一次调用可能已经导入多页。SDK 不自动从头重跑，调用方应先核对文件和目录 |
| Load / Free | 在同分片重试元数据查询，沿用原目录游标 | 已提交的任务进度保留，副本切换不会重置计数 |

## 实机复现和验证

在一台 Xeon Gold 5218R 物理机上运行 Release 构建，使用 NVMe、RocksDB 和独立 RustFS 1.0.4。Master、Worker 和三个 MetaStore 投票节点各自运行在独立进程，使用本机 TCP。验证覆盖进程退出、选举与丢失响应，不包含跨主机网络分区。

1. 在 `0db8f84` 上分别让首地址指向 Leader 和 Follower。停止首节点，等 `GetReadIndex` 确认存活的 Leader。两次都能读已有文件，Refresh 和同步导入都连接被拒，Load、Free、后台 Import 在 4 秒后仍为 Running 且进度为零。恢复首节点后原任务完成。
2. 用修复后的构建重复上述步骤，保持首节点离线。五项操作全部完成。对已预热的 SDK 连续五次提交预期版本 1，均返回版本 2 和同一 ETag。再次覆盖源对象后，预期版本 1 仍返回版本 2，预期版本 2 才发布版本 3。关闭 Follower Read 后也通过了首地址为 Follower 的场景。
3. 分别在调用方与首节点之间、Follower 与 Leader 之间截断已生成的 gRPC 响应。Refresh 回包被扣住时再次改写源对象，重试仍返回第一次发布的版本和 ETag。同步导入回包丢失时返回结果未知，未导入第二次覆盖的对象。后台导入丢失页响应后，单文件的导入计数为 1。
4. 写入 2,407 个 4 KiB 对象。在 Import、Load、Free 各自已有进度时终止当前 Leader，每项任务完成后再恢复该节点。轮询到的进度均单调递增，Import 完成 2,407 个文件和 1 个目录，Load 和 Free 各完成 2,407 个块，失败块为零。抽查文件版本和完整内容均匹配。
5. 只保留一个投票节点，确认本次 Refresh 未成功。关闭全部节点，请求返回错误。重新启动后核对版本仍为 3，再显式刷新到 4 并核对文件内容。

仓库内的回归测试可以单独运行。

```bash
cargo test --locked --release -p open-client metastore_failover
cargo test --locked --release -p open-master import_retries_only_the_unacknowledged_page_on_a_replica
cargo test --locked --release -p open-metastore stat_path_fails_over_inside_the_remote_parent_shard
```
