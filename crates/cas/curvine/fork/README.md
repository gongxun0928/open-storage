# curvine-max 本地 main 上的 cargo-cas 和 huacnlee/cargo

三棵 worktree 都在线时，cargo-cas 在新工作区首编、无改动和并发改不同命令行时都更快，huacnlee/cargo 的磁盘占用更低。同时修改同一个 Worker 的耗时、冷启动和三次首编合计在两轮中排名相反。对已经有一棵编好、经常再开两棵 worktree 修改代码的用户，新树首编和并发修改更能反映等待时间。

## 编译等待和实际占用

时间单位为秒，空间单位为 GiB。每组从空构建缓存开始。末列按第二轮未舍入的数值计算，负号代表 cargo-cas 用时更短或占用更少。

| 场景 | fork 1 | cargo-cas 1 | fork 2 | cargo-cas 2 | 第二轮变化 |
| --- | ---: | ---: | ---: | ---: | ---: |
| A 冷首编，前台 | 107.39 | 111.74 | 121.49 | 111.76 | −8.0% |
| A 依赖可复用 | 107.39 | 119.27 | 121.49 | 119.14 | −1.9% |
| B 首编 | 23.23 | 20.28 | 23.69 | 19.80 | −16.4% |
| C 首编 | 23.27 | 23.21 | 23.31 | 19.31 | −17.2% |
| B、C 首编平均 | 23.25 | 21.74 | 23.50 | 19.55 | −16.8% |
| 三次首编合计，含发布等待 | 153.89 | 162.76 | 168.49 | 158.25 | −6.1% |
| 无改动，中位数 | 0.74 | 0.48 | 0.76 | 0.42 | −44.0% |
| B 首次改 Worker | 6.23 | 8.96 | 6.02 | 7.10 | +17.9% |
| B 再改 Worker，两次平均 | 4.79 | 5.37 | 4.83 | 4.52 | −6.5% |
| B、C 并发改不同命令行 | 5.35 | 3.39 | 5.30 | 2.87 | −45.9% |
| B、C 并发改相同 Worker | 11.78 | 5.83 | 8.44 | 9.04 | +7.1% |
| 三树首编后，GiB | 8.05 | 10.09 | 8.05 | 10.09 | +25.3% |
| 单树反复编辑后，GiB | 8.05 | 10.19 | 8.05 | 10.19 | +26.7% |
| 并发改 Worker 后，GiB | 8.05 | 10.19 | 8.05 | 10.24 | +27.2% |

## 哪些优化起了作用

**新树首编。** 两边在 B、C 都直接复用了 426 个 registry 产物。第二轮 cargo-cas 恢复依赖耗时分别为 2.00 和 2.06 秒，31 个本地普通库调用中分别跳过了 27 和 29 次，包括 Worker。fork 两棵树都只报告 21 个非 fresh 产物。两种工具的复用发生在不同阶段，不能按 Cargo 表面的重建数推断 rustc 调用次数。

**首次修改。** 仅复用产物的[旧版记录](../units/final/runs.csv)为 11.78 秒，加入共享增量会话后两次为 8.96 和 7.10 秒。第二轮比旧记录少约 40%，仍比同轮 fork 慢 1.08 秒，未达到 4–5 秒的首改目标。两次后续修改的平均时间为 4.52 秒。旧记录来自此前同提交的实验，不能视作本轮随机交替的对照。

**并发。** B、C 各改自己的命令行时可以独立链接。改成同一份 Worker 代码时，两轮都只运行了一次 Worker 库编译。第一轮 C 等待后复用 B 的 Worker 和 Server，第二轮 B 只复用 C 的 Worker。Server 还直接依赖 curvine-pd。第二轮生成的 PD Rust 文件虽然相同，两个 PD 的 rmeta 字节却不同，导致 Server 的编译输入键不同。保留内容校验，避免误用不兼容的库。摘要差异的来源仍待定位。[第一轮摘要](cas1/inputs.csv) · [第二轮摘要](cas2/inputs.csv)

**磁盘。** 第二轮三树首编相差约 2.04 GiB。每份 librocksdb.a 实占 822,743,040 字节，cargo-cas 保留三个不同 inode，三份 SHA-256 相同。fork 保留一个 inode。两份额外副本约占 1.53 GiB，另有约 0.44 GiB 的压缩快照库。构建脚本可能原地改写静态库，直接硬链接这些输出会使写入跨树传播。本次保持独立副本。下一步优先验证能否在重新执行构建脚本之前可靠地隔离静态库写入。

**回收。** 计时期间使用 50 GiB 预算，未自动清理。完成计时后把预算设为在线数据占用减 256 MiB，先预演再手动 sweep，未启用整树归档。两轮分别用 0.214 和 0.181 秒，均移除 15 个增量缓存目录，释放 260.43 MiB。第二轮含快照总量从 10.24 降到 9.99 GiB，三个二进制和 CAS 校验通过。自动触发、锁冲突、pin、超额后归档及恢复另外使用[集成测试](../../tests/cargo.rs)验证。没有把回收后的空间与未清理的 fork 直接对比。

## 测量方法与适用范围

- 两轮都从本机 curvine-max 的 `refs/heads/main` 单独克隆，固定提交 `770ca09da938c9dbbc4cadc3aecb6c1f9d01f128`，再创建 A、B、C 三棵 detached worktree。A 不修改源码，B、C 首编前各自改一行服务端帮助文案。未接管原仓库的 target。
- 对照使用 [huacnlee/cargo v0.103.0-6](https://github.com/huacnlee/cargo/releases/tag/v0.103.0-6) Linux x86_64 发行包，校验 SHA-256 为 `f372e8a1bc0b8d2839c3c3f43684de81d153ee3c33952767cb12abe127fe06ec`。直接执行解包后的二进制，关闭自更新。其 Cargo 为 1.102.0，cargo-cas 通过官方 Cargo 1.98.1 调度，两边都用 rustc 1.98.1。对比的是实际可用的两套工具，不能把差值完全归因于某个选项。
- 同一台 Xeon Gold 5218R，Linux XFS，reflink=0。每组限定 CPU 0–39、Cargo -j 40，使用相同内容的静态链接脚本并对各自三棵树固定脚本路径。每组有独立的 HOME、CARGO_HOME、空构建输出和空 sccache 服务，依赖源码预先可用。未清内核页缓存。首次构建都报告 464 个产物，含 426 个 registry 产物。核对 Cargo 的 JSON 输出，两边的调试信息设置分布相同。
- 计时包含命令启动、等待、恢复、编译与链接，单独记录 cargo-cas 前台返回和 `wait-deps` 完成时间。首编合计按 A 就绪加 B、C 首编计算。无改动取首编后三棵树的中位数。两组并发均只计从首个命令启动到最后一个命令完成的时间。首次改 Worker 后再改两次，最后 B、C 同时使用一份新 Worker 源码，保留各自不同的命令行。每次运行检查版本、当前树标记和帮助信息。第二轮还逐次核对二进制标记全集，排除其他树的旧值。第一轮额外核对了结束状态。
- 每轮先跑 fork，后跑 cargo-cas。第一轮两组有数秒交叠，第二轮两组完全错开。机器未独占，第一轮 cargo-cas 的编辑阶段、第二轮 fork 的冷编阶段可见其他构建。第一轮用于诊断，第二轮使用补齐工具链探测、会话锁继承和回收时间精度后的版本。样本量有限，尤其不宜据冷编或几百毫秒的差值判断优劣。
- 磁盘使用一次 `du -sc -B1` 统计实际分配块，同一 inode 只算一次。fork 统计三个项目 target 和私有 Cargo 主目录的 targets，cargo-cas 统计完整管理目录和压缩快照库。两边均排除源码、工具链和下载目录。sccache 在 space.csv 单列。GC 预算只约束可回收在线数据，故预算统计与整个磁盘占用的口径有区别。
- runs.csv 中 rebuilt 是 Cargo 发出的非 fresh 产物数，包含 wrapper 直接命中的请求。local_hits、local_misses、unit_waits、incremental_warm 只对 cargo-cas 有意义，fork 未采集，表内补零。incremental_warm 仅说明目录已有内容。验证是否提速看端到端耗时。

## 数据与复跑

| 轮次 | 单树与编译计数 | 并发 | 物理空间 | RocksDB 副本 | 清理 |
| --- | --- | --- | --- | --- | --- |
| fork 1 | [runs](fork1/runs.csv) | [parallel](fork1/parallel.csv) | [space](fork1/space.csv) | [archives](fork1/archives.csv) | — |
| cargo-cas 1 | [runs](cas1/runs.csv) | [parallel](cas1/parallel.csv) | [space](cas1/space.csv) | [archives](cas1/archives.csv) | [budget](cas1/budget.csv) |
| fork 2 | [runs](fork2/runs.csv) | [parallel](fork2/parallel.csv) | [space](fork2/space.csv) | [archives](fork2/archives.csv) | — |
| cargo-cas 2 | [runs](cas2/runs.csv) | [parallel](cas2/parallel.csv) | [space](cas2/space.csv) | [archives](cas2/archives.csv) | [budget](cas2/budget.csv) |

从 Open Storage 根目录运行。需要本地缓存的锁定依赖、Rust 1.98 工具链、sccache、GNU du、独立解压的 fork 发行版和两个新结果目录。脚本默认在临时目录创建仓库和构建输出，退出时删除。每组约需 14 GiB 临时空间。实际构建命令为 `build --offline --locked -j 40 -p curvine-server --bin curvine-server --message-format=json`。

```bash
cargo build --offline --locked --release -p open-cas --bin cargo-cas
taskset -c 0-39 python3 -B crates/cas/bench_fork.py /path/to/curvine-max target/fork-results --fork /path/to/unpacked/cargo
taskset -c 0-39 python3 -B crates/cas/bench_fork.py /path/to/curvine-max target/cas-results
```

[脚本](../../bench_fork.py) · [开关、信任范围与使用方法](../lifecycle.md#增量编译并发与容量预算) · [此前只复用本地库的测量](../units/README.md)
