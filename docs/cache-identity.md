# 元数据回退后如何隔离 Worker 缓存

[问题 #64](https://github.com/gongxun0928/open-storage/issues/64) 的触发条件是旧元数据历史和已有 Worker 数据同时出现。普通 Refresh 会沿着同一条历史增加版本号。人工恢复较早的元数据备份，或重建元数据后继续使用缓存盘，都可能让新对象复用旧的 inode 和版本号。这里的恢复实验不涉及正常的 Raft 切主、追赶或快照安装。

## 数据如何隔离

每个打开的句柄固定一份文件属性。[读协议](../crates/proto/src/frame.rs)和后台任务共用 `BlockMeta`。Worker 先核对挂载修订号，再用本机挂载表和请求中的文件属性[计算缓存键](../crates/fetch/src/identity.rs)。选槽、选盘的规则保持不变。

- 恢复后，B 和 C 都可以是 inode 3 的 v2。两者 ETag 不同，首块会占用不同的缓存项和[在途下载](../crates/fetch/src/engine.rs)。B 的延迟回填仍写入 B 的键。
- 同一对象按 1 MiB 和 2 MiB 分块时，编号 1 的块分别从 1 MiB 和 2 MiB 开始。块大小参与内容标识，即使 ETag 相同也不会复用错误的偏移。
- 文件长度参与标识，Worker 直接计算尾块范围，不再单独缓存长度。短请求不能把截断的数据写进正常读者的缓存项。未命中时，Worker 执行带 If-Match 的 Range GET，检查实际字节数后才允许回填。
- Peer 查找会核对两端计算的标识。Free 精确移除指定内容的块。回退后没有读者再使用的历史块会随容量压力自然淘汰。

以上依赖对象存储为同一路径提供可靠的 ETag 并正确执行 If-Match。如果旧对象已被覆盖且缺失的块无法获取，旧读者仍可能收到版本冲突。独立的上层属性缓存、内核页缓存和多个文件的原子发布不在本次保证范围内。升级前请阅读[数据面 v2 的一次性升级步骤](operations.md#数据面-v2-的一次性升级)。

## 物理机复现与验证

2026-12-18，在单台 Xeon Gold 5218R、NVMe、XFS、RustFS 1.0.4、RocksDB 上对照主干 `0b21113` 和修复版。采用隔离目录和回环端口，独立启动 Master、MetaStore 和 Worker。使用 release 构建，优化级别 2。

1. 创建内容全为 A 的 2 MiB 文件，块大小 1 MiB。确认版本为 v1，关闭单节点 MetaStore，备份整个数据目录。保持 Master 和 Worker 在线。
2. 重启 MetaStore，覆盖成 B，Refresh 至 v2。只读第一个字节，缓存首块。
3. 停掉 MetaStore 并恢复 v1 的备份。启动后覆盖成 C，Refresh 再次发布 v2。确认 inode、版本号和 B 相同，ETag 对应 C。
4. 为 CLI、带 C 的 If-Match 的 S3 Gateway、Linux 直读 FUSE 分别准备独立文件。逐字节比对整份响应，避免不同入口的读取互相预热。

| 场景 | 修复前 | 修复后 |
|---|---|---|
| 恢复备份，首块已缓存 | 三个入口均成功返回 B + C，Gateway 报 200 和 C 的 ETag | 三个入口均返回完整 C |
| 重建 Master 和 MetaStore，复用原 Worker 盘 | 3 轮均混读 | 3 轮均完整匹配新内容 |
| 代理暂存旧 GET 的 B 响应，再发布 C | 3 个新请求全部加入旧下载 | 新请求在 B 放行前全部读到 C，放行后重读也为 C |
| C 比 B 多 17 字节 | 读新增范围越界，Free 后仍越界 | Free 前后均读到 17 字节 |
| 原对象每 MiB 分别填充 A 到 E，重建后块大小加倍 | 偏移 2 MiB 读到 B | 读到 C |

另用两个独立 Worker 运行双副本 Load。每份文件有两个 1 MiB 整块和 17 字节尾块。B、C 各从 RustFS 读取 2,097,169 字节，再从 Peer 复制同样多的字节。Free C 后，逐块查询两台 Worker，C 的 6 个块全部未命中，B 的 6 个块全部正确。重新读取 C 完整匹配。单 Worker 上跨内容的连续偏移没有触发预读，同一份内容的顺序读正确预取了后续 1 MiB 和 17 字节。Worker 正常重启后热块未产生额外 HEAD 或 GET。

仓库内的[身份与边界测试](../crates/fetch/src/identity.rs)、[并发测试](../crates/fetch/src/engine.rs)、[磁盘恢复测试](../crates/worker/src/store.rs)和[双 Worker 测试](../crates/worker/tests/worker.rs)可通过下列命令运行。

```sh
cargo test --locked --release -p open-fetch -p open-worker -p open-proto
```

另在独立 RustFS 测试对象上运行 [64 轮并发发布](../crates/bin/tests/rustfs_publish.rs)。4,180 次成功读取全部匹配发布历史，438 次版本冲突明确失败。

## 热读开销

对照两个版本的 all-in-one 进程和各自版本的 [SDK 读客户端](../crates/bin/tests/read_paths.rs)。服务端绑定 CPU 22–33，压测端绑定 CPU 34–39、74–79，RustFS 绑定 CPU 2–9。每组 64 个 4 KiB 文件，16 并发。每次启动先预热，按相反顺序启动两轮集群，在每轮内交替测试两个版本和两种读法。下表取每种组合 8 个 4 秒窗口的中位数。[32 个窗口](cache-identity.csv)共 23,559,084 次读取，逐字节校验，命中数与成功数相等，计时期间无回源。

| 读法 | 主干请求/秒 | 修复后请求/秒 | 吞吐变化 | 主干 P99 | 修复后 P99 |
|---|---:|---:|---:|---:|---:|
| 复用打开的句柄 | 291,172 | 286,372 | −1.65% | 80.86 μs | 82.44 μs |
| 每次打开路径 | 79,690 | 79,648 | −0.05% | 283.42 μs | 281.08 μs |

新协议每块传输已固定的文件大小。热命中也要计算内容摘要、比较更长的键并检查返回长度。来源摘要在装入挂载表时计算，单块请求只散列元数据。按路径打开还包含元数据 RPC。以上为端到端开销，未独立测量各项指令的贡献。该测试只代表本机小文件热读。
