# 小文件读取和预热的物理机验证

2026-12-16，基线为 `d870680` 的 Master 和读取协议。[#40](https://github.com/gongxun0928/open-storage/issues/40) 解释按路径读取的代价，[#38](https://github.com/gongxun0928/open-storage/issues/38) 检查后台 Load 的进度，[#39](https://github.com/gongxun0928/open-storage/issues/39) 检查覆盖期间能否读到完整版本。各次计时见[原始窗口](read-path.csv)。

## 测试条件

在一台双路 Xeon Gold 5218R 物理机上运行独立进程，Linux 6.6、XFS、NVMe、RustFS 1.0.4、RocksDB 11.8.1，Rust release 构建，优化级别 2。单 Master、单 RocksDB MetaStore、两个 Worker 各 4 GiB 磁盘缓存、一个副本。源端用独立 RustFS 实例提供 S3 服务。服务均使用回环地址，RustFS、元数据和缓存共享一块 NVMe。这能观察 RPC 和调度开销，不能外推跨机带宽。既有服务仍在运行。

每个进程分别绑定不同物理核及其超线程。Master 2 核，MetaStore 6 核，Worker 各 5 核，RustFS 6 核，Linux 直读 FUSE 和 S3 Gateway 各 4 核，负载端 6 核。SDK 有 4 条元数据通道，数据连接按 Worker 复用。每个对象 4096 字节，内容为文件序号的小端 u32 重复 1024 次。所有完整读逐字节比对，任何不符均终止该轮。

## 按路径读取多花了什么时间

前 64 个文件预热后，单客户端 16 并发，每种路径 3 轮，每轮 5 秒，轮换运行顺序。下表取各列中位数。Stat 校验长度，其余均读完整文件。固定句柄在计时前创建，按路径读取计入每次 Open，POSIX 每次打开、读完并关闭，S3 每次 GET 并消费整个响应。

| 路径 | 每秒成功数 | 平均耗时（μs） | P99（μs） |
|---|---:|---:|---:|
| SDK Stat | 86,339 | 185.1 | 257.8 |
| SDK 已固定句柄 | 189,645 | 84.2 | 133.3 |
| SDK 按路径打开后读取 | 62,530 | 255.6 | 346.1 |
| FUSE 直读 | 38,350 | 417.0 | 616.9 |
| S3 Gateway | 37,173 | 430.2 | 573.6 |

按路径读取平均约 256 μs，其中打开文件占 172 μs，余下约 84 μs，和固定读取相符。SDK 的 [Open](../crates/client/src/fs.rs) 先请求 StatPath，拿到 inode、版本和 ETag 后才能向 Worker 发起读取。16 个连续请求流下，16 ÷ 256 μs 约为 62,500 请求/秒。三轮共 4,914,110 次完整读，Worker 命中计数与成功数逐轮一致，无回源和读取错误。允许持续使用同一版本的应用可在句柄生命周期内复用 OpenFile。要求获取最新已发布版本的场景应重新打开。

另用独立计时构建记录客户端和服务端各阶段，在相同 16 并发下采集约 30 万次按路径读。客户端 StatPath RPC 平均 170.5 μs，取元数据连接池 0.27 μs。服务端从路由选择到通过读屏障约 13.0 μs，在本地解析路径并读取属性约 4.3 μs。Worker RPC 平均 80.8 μs，其中接收响应及校验帧约 66.9 μs。查找 Worker 池和取空闲连接分别约 0.36、0.14 μs。这里每块只返回一个 DataChunk，客户端直接交付其 Bytes，无需再拼接复制。套接字到接收缓冲区的拷贝已含在接收时间中。上述时长有嵌套关系，RPC 还含编解码、内核、排队及调度，不应把差值全算成网络往返或锁等待。

## 每页重复的两项工作

[Master 任务调度](../crates/master/src/jobs.rs)按 32 条目录项翻页。原先在 ReadDir 已为每项查到 inode 后，仍逐文件单独调用 GetAttr。每个小文件发给 Worker 时还会建立一条新的 gRPC 连接。调度器等待该文件完成才处理下一个，额外开销会累加。

现在 ReadDir 一并返回同一读取视图内的属性。Master 检查属性的 inode 和类型，缺失或不一致时任务失败。每页复用同一地址、同一超时的 Worker 通道，翻页时释放，避免旧地址长期残留。变化只涉及任务下发。每个文件仍携带版本及 ETag，Worker 沿用挂载校验、冷块长度检查和条件 GET。任务的副本顺序、取消、进度提交和失败重试策略不变。

单独的连接采样以每次遍历一页建立的 MetaStore 连接作分母。原版 41 条 MetaStore 连接对应 1,300 条 Worker 连接，仅复用通道后为 50 对 100，同时复用属性和通道后为 60 对 119。采样窗口在运行中截取，首尾可能只覆盖半页。下表的正式计时均未开启跟踪。

| Master | 单独 Load 文件/s | 混合 Load 文件/s | 混合前台 QPS | 前台 P99（μs） | 混合窗口 Master CPU 秒 |
|---|---:|---:|---:|---:|---:|
| 原版 | 837 | 723 | 240,789 | 337 | 1.68 |
| 仅复用下发通道 | 923 | 778 | 238,616 | 339 | 1.00 |
| 同时复用通道和属性 | 1,019 | 832 | 239,378 | 338 | 0.70 |

每组重建 Worker 缓存、重新预热 8192 个前台文件，用相同的 65,536 个冷文件做递归 Load。前台固定版本、48 并发。按合并优化、原版、仅复用通道顺序测试。每组 3 轮，每轮交替进行单独 Load 和混合读取，第二轮交换次序。混合前台读 11 秒，在其稳定运行期间截取约 7 秒的后台窗口。后台窗口首尾任务均在运行，统计已确认块数增量，均无失败。前台单独读另测 3 轮，每轮 6 秒。CPU 秒为进程累计用户态与系统态时间增量。每次 Worker 成功回源字节数除以 4096 与进度差距最多约一页，差异来自分页提交和采样时差。窗口结束后取消剩余任务。

混合时后台进度比原版提升约 15%，单独 Load 提升约 22%。混合前台 QPS 相差约 0.6%，这几轮不足以确认前台有变化。**混合 Load 仍比优化后单独运行慢约 18%。** 独立诊断构建的两轮中，每次后台操作等待并发槽均低于 1 μs。Worker 观察的 HEAD 从 370–388 μs 增至 438–443 μs，GET 从 356–374 μs 增至 429–432 μs，写缓存从 66–70 μs 增至 84–86 μs。Master 下发直到完成从 942–980 μs 增至 1,150–1,152 μs。这些时长包含异步任务被唤醒的时间，仍需跨机和分离运行时对照才能分摊源端、传输及 Worker 调度的影响。

### 进度和字节校验

- 让前台 48 个读者与 Load 同时访问同一目录的 1024 个冷块。后台完成 1024 块，前台 523,691 次完整读均通过。Worker 记录 40,584 次合并请求，实际成功回源 1024 块、4,194,304 字节，无额外成功 GET。
- 另一轮 Load 确认第 192 块时停止一个 Worker，同址重启。任务继续并成功完成 8192 块，失败数为零。新客户端随后执行 376,034 次固定版本读，全部命中且内容正确。
- [Master 选举回归](../crates/master/src/tests.rs)核对接管后从目录页检查点继续、版本和 ETag 透传、同页两文件复用一个连接及最终进度。

## 复跑

在隔离的测试桶中按上述格式写入 `warm/000000` 至 `warm/008191`，另建 `cold/000000` 至 `cold/065535`。挂载为 `dataset`，完成递归 Import 和对 warm 的 Load。使用已有的 Master 地址、FUSE 挂载点和 S3 Gateway URL 运行[只读客户端](../crates/bin/tests/read_paths.rs)。前缀不带开头的斜杠。

```bash
export READ_MASTER="$MASTER_URL" READ_PREFIX=dataset/warm OPEN_STORE_META_CHANNELS=4
export READ_FILES=64 READ_CLIENTS=16 READ_SECONDS=5
for mode in stat pinned path posix s3; do
  export READ_MODE="$mode"
  case "$mode" in
    posix) export READ_ENDPOINT="$FUSE_MOUNT" ;;
    s3) export READ_ENDPOINT="$GATEWAY_URL" ;;
  esac
  cargo test --release --locked -p open-store --test read_paths -- --ignored --nocapture
done
```

混合窗口把 `READ_MODE` 改为 `pinned`，文件数 8192，并发 48，读取 11 秒。在未预热的 cold 上启动递归 Load，首尾以 `job status` 获取 `blocks_done`，同时对两个 Worker 的 `/metrics` 取差值。每次比较前确保这批块仍冷，避免把缓存命中的重复 Load 计入冷读。CSV 中混合窗口的读请求和 P99 取自完整前台计时，其他计数器取自后台窗口，两个时长分别列出。
