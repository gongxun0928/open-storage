# Worker 原地址重启后，长连接客户端的前几次读取失败

2026-12-16，在[小文件物理机验证](read-path.md)中发现。两个 Worker 均已重新在线，另起客户端能正常读取，持续运行的 S3 Gateway 和直读 FUSE 却仍返回 HTTP 500 和 EIO。三轮共 384 次读取，旧版失败 71 次，修复版失败 0 次。各轮成功结果都与文件内容逐字节相符。

## 为什么刷新拓扑后还会失败

[数据面客户端](../crates/client/src/data.rs)按 Worker 地址缓存空闲 TCP 连接。并发读取会留下多个连接。Worker 原地址重启时，服务端关闭了这些连接，客户端在下次使用前仍把它们放在池里。Linux 上可以看到它们处于 `CLOSE_WAIT`。

原来的首次读碰到断连时只丢弃这一条连接。[SDK 的恢复逻辑](../crates/client/src/fs.rs)允许刷新拓扑后再试一次。拓扑仍指向原地址，第二次又可能拿到同一池里的另一条断连。旧版 Gateway 的 30 次失败均记录了 `Broken pipe`。自动回归预留两条空闲连接再关闭服务端连接，在旧版也复现了相同错误。

现在，客户端在遇到 `UnexpectedEof`、`BrokenPipe`、`ConnectionReset`、`ConnectionAborted` 或 `NotConnected` 时，仅移除该地址下发生断连的那一代连接池。正在处理的读取可以自行完成。通过 `Arc::ptr_eq` 核对连接池身份，旧请求迟到的错误不会影响已经替换的新池。一次偶发断连也可能使同池的其他健康连接需要重建。

读取仍按原有次数重试，使用原句柄的版本、ETag 和范围。Worker 返回的 `StaleVersion`、`OutOfRange`、`IoError` 以及协议错误和读超时都不触发整池替换。Worker 仍未恢复、网络持续中断或旧版缺块时，请求依然可能失败。

## 同机对照与复跑

单 Master、单 RocksDB MetaStore、两个 Worker、独立 RustFS 1.0.4，单副本。对照时固定服务端二进制和数据目录，切换 Gateway 和 FUSE 内的客户端实现。两种实现各执行三轮，每轮按以下步骤操作。

1. 按[小文件数据集](read-path.md)准备 64 个 4 KiB 文件。启动新的 Gateway 和直读 FUSE，各以 16 并发完整读取 1 秒，使每个进程保存多条空闲连接。
2. 保持两个客户端进程存活，依次停止两个 Worker，再用原数据目录、地址和 Worker 标识启动。通过 `worker list` 核实两者在线，另起客户端执行 `cat` 核实可读。用 `ss -ntp state close-wait` 按进程及 Worker 数据端口统计断连。
3. 先经 Gateway，再经 FUSE，各按序逐个重新打开并读取这 64 个文件，按文件序号校验全部 4096 字节。下表每格按轮次列出结果。每轮结束后两个客户端指向这两个 Worker 的 `CLOSE_WAIT` 均为零。

| 客户端 | 旧版断连数 | 旧版失败数 | 修复版断连数 | 修复版失败数 |
|---|---|---|---|---|
| S3 Gateway | 20 / 20 / 22 | 10 / 10 / 10 | 20 / 23 / 19 | 0 / 0 / 0 |
| 直读 FUSE | 29 / 28 / 27 | 14 / 14 / 13 | 27 / 28 / 26 | 0 / 0 / 0 |

在修复版最后一轮结束后，保留这两个进程，连续交替上传两份等长 4 MiB 对象并显式 Refresh 64 次。每份对象的四个 1 MiB 块各用不同字节填充。每次发布核对返回的 ETag、长度和版本号，版本从 66 连续推进到 130。SDK 命令行、Gateway 和直读 FUSE 各两个并发读者，分别完成 390、2,151、2,179 次完整读取，全部属于其中一个版本。Gateway 同时校验响应 ETag 与正文对应。此轮持续约 8.76 秒，上传占用时间，不能据此推断[更高频更新下的冲突率](version-consistency.md)。

## 自动回归

```bash
cargo test --release --locked -p open-client --lib
cargo test --release --locked -p open-store --test version_consistency
```

[SDK 重启回归](../crates/client/src/tests.rs)先打开旧版本、并发预留两条连接，再发布新版本并断开旧连接。原句柄重试后必须读出原来的字节范围，缺块仍须返回版本冲突，重新打开才能看到新版本。[连接池回归](../crates/client/src/data.rs)覆盖迟到的断连以及 Worker 明确拒绝请求的情况。

## 一体化重启与扩缩容

[问题 #66](https://github.com/gongxun0928/open-storage/issues/66) 影响重启后新建连接的客户端。原先 `all-in-one` 每次启动都选择新的空闲 TCP 端口。Worker 没有指定注册键时，Master 用数据地址识别成员，重启后会分配新的 ID。超时只会标记旧成员离线。它仍持有槽位，单副本读没有其他可选地址。

[一体化启动](../crates/master/src/lib.rs)现在按 Worker 目录的序号分配注册键，键的作用域是该 Master 的持久化目录。同一成员重启只更新地址和盘信息。单节点 Master 确认已应用此前提交的命令后，才根据 `--workers` 移除超出配置数量的一体化成员。缩容复用显式移除命令，经 Raft 提交。独立部署的心跳超时依然保留成员和槽位。

2026-12-18 在 Xeon Gold 5218R、NVMe、XFS、RocksDB 和独立 RustFS 上运行 release 构建。每次启动都用新客户端逐字节核对同一组 24 个 4 KiB 文件。

- 修复前，主干 `faeee0b` 和仅清理兼容代码的 `8da8a50` 都从首次启动的 24 个正确降到重启后的 5 个。两次实验的成员表都同时保留了新旧地址。
- 修复后，在相同数据目录按 1、1、1、3、3、2、1、3、1 启动九轮。每轮注册成员数均与配置相同，24 个文件均正确。第三轮再等待 35 秒，超过默认心跳超时，复读全部正确。始终保留的 Worker 的 ID 为 1，缩容后重新加入的 Worker 分配了新 ID。
- 在另一个空目录运行两个 Worker，重新创建挂载，核对磁盘 UUID 与原目录无交集。切回原目录，原成员身份保持不变，两个目录中全部读取均正确。

[自动回归](../crates/master/src/tests.rs)使用真实的单节点 Master、持久化目录及 gRPC 注册请求，检查地址更新、成员数、槽位归属和相同规模重启时槽位表不变。
