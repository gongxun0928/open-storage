# curvine-max 本地 main 的普通 Cargo 命令与多 worktree 实测

有一棵已经构建并发布依赖的工作区时，B、C 两棵新树的首编合计用时从 46.58 秒降到 14.80 秒。相对减少 68.2%。三棵树同时在线，刚完成首编时 cargo-cas 含压缩库占 7.39 GiB，fork 占 8.05 GiB。三轮分叉编辑后空间差距缩小到 3.2%。如果主要在同一棵树上反复改 Worker，本轮 fork 三次都更快。

## 编译时间

单位为秒。最后一列为 cargo-cas 相对 fork 的时间变化。负数表示用时更短。首编与首次编辑各取一次。重复编辑部分为交替跑三轮的中位数。

| 场景 | cargo-cas | huacnlee/cargo | 用时变化 |
| --- | ---: | ---: | ---: |
| A 冷编前台，受干扰 | 176.55 | 107.99 | +63.5% |
| A 到可供其他树使用，受干扰 | 187.81 | 107.99 | +73.9% |
| B 改 CLI 后首编 | 7.97 | 23.23 | -65.7% |
| C 改 CLI 后首编 | 6.83 | 23.35 | -70.7% |
| B 和 C 顺序首编合计 | 14.80 | 46.58 | -68.2% |
| 含 A 发布的三树累计，受干扰 | 202.61 | 154.58 | +31.1% |
| B 首次改 Worker | 9.20 | 6.19 | +48.7% |
| 两树均无改动 | 0.72 | 0.99 | -27.7% |
| 两树分别改 CLI 文案 | 3.44 | 6.35 | -45.9% |
| B 单独改 Worker | 7.66 | 5.92 | +29.5% |
| 两树改相同 Worker 代码 | 5.62 | 9.61 | -41.5% |
| 两树改不同 Worker 代码 | 8.20 | 9.94 | -17.5% |

A 的冷编不可作为稳定结论。cargo-cas 组与另外四个编译或测试任务重叠，后台发布另用 11.25 秒。两组都没有独占机器。预跑中旧版 B 的前两次 Worker 数据也与其他任务重叠，未用于表中计算。这里未对时间做负载校正。

| 重复场景 | cargo-cas 三轮原值 | fork 三轮原值 |
| --- | --- | --- |
| 两树均无改动 | 0.75 / 0.72 / 0.66 | 1.09 / 0.99 / 0.95 |
| 两树分别改 CLI 文案 | 3.44 / 3.47 / 3.05 | 6.96 / 6.35 / 5.54 |
| B 单独改 Worker | 8.82 / 7.29 / 7.66 | 5.92 / 5.68 / 6.18 |
| 两树改相同 Worker 代码 | 5.62 / 7.73 / 4.97 | 11.57 / 8.49 / 9.61 |
| 两树改不同 Worker 代码 | 13.56 / 5.39 / 8.20 | 9.98 / 9.94 / 9.00 |

B、C 各复用 713 个第三方文件，约 1.85 GiB。两组在这两棵树上的 registry 重编数均为 0。CAS 的本地库命中分别为 28/31 和 31/31，均命中 PD 与 Worker。两树资源时间不同，[PD 元数据摘要](cas/inputs.csv)仍相同。三轮同改共跳过 3 次 Worker 编译。三轮分叉修改的 Worker 命中为 0 次，出现 5 次转用私有增量会话。详见[复用明细](cas/reuse.csv)。

## 实际磁盘占用

单位为 GiB。CAS 各行均已计入压缩快照，最后一行还包含各自的 sccache。项目依赖、调试信息和增量缓存都会影响空间收益。

| 三棵树同时在线 | cargo-cas | huacnlee/cargo | 占用变化 |
| --- | ---: | ---: | ---: |
| 刚完成首编 | 7.39 | 8.05 | -8.2% |
| 首次同改 Worker 后 | 7.54 | 8.05 | -6.4% |
| 交替编辑三轮后 | 7.79 | 8.05 | -3.2% |
| 交替编辑三轮后，含 sccache | 8.03 | 8.46 | -5.1% |

[原生归档验证](cas/native.csv)核对了 316 个对象。第一轮同改后 CAS 活动目录有 0 个独立的 librocksdb.a，fork 有 1 个。CAS 仍保留压缩快照和包含原生对象的 rlib。每棵树免去一个 784.6 MiB 的独立归档。最后单独使 B 的 librocksdb-sys 指纹失效，整次重新构建用时 8.70 秒，其中只有 librocksdb-sys 被 Cargo 报告为重编。该时间包含整个命令的开销，不能当作单文件解压时间。恢复后归档的硬链接计数为 1，A/C 未生成该文件，CAS 校验通过。

## 模拟 IDE 先执行 check

D 是全新、未改源码的第四棵树。使用 JSON 诊断格式和相同的包与二进制选择。这里统计的是一次端到端命令行验证。

| D 的命令 | cargo-cas | huacnlee/cargo | 用时变化 |
| --- | ---: | ---: | ---: |
| 首次 check | 35.95 | 35.84 | +0.3% |
| 紧接着 build | 3.81 | 26.97 | -85.9% |
| 两步合计 | 39.75 | 62.81 | -36.7% |

check 的 registry 非 fresh 单元数为 315 和 0，后续 build 为 0 和 0。check 与 build 的输出类型不同。提前加载 build 快照只用于下一次可复用的编译单元。已存在内容的目录没有增量合并。未运行真实 IDE、T3 Code 或 Codex 会话。

## 对本地开发的建议

1. 多个 agent 频繁开新树时，先在常用配置下构建一次并完成依赖发布。首次编译和并发修改的收益最大。只在可信仓库试用代理，保留普通 Cargo 的退出路径。
2. 一棵树长期改同一个库时，优先比较当前共享增量会话和固定的私有会话。下一轮应分开记录 rustc 编译、依赖校验与链接时间。当前数据不足以把单树回退归因于某一项。
3. 三树空间差距随私有增量缓存增长而缩小。后续应先评估失效工作区清理和本地库只读共享。已有非空目录暂时不补入新依赖单元。先在空目录恢复，再由 Cargo 自己判断哪些需要重编。
4. 如果可以修改上游项目，可单独比较本次锁定的 rust-embed 8.14.0 自带的 `deterministic-timestamps` 和当前的单库环境设置。该功能会改变文件时间语义。另可对两组同时尝试关闭开发模式下 librocksdb-sys 的调试信息。这两项没有混入本轮对照。

## 方法与复现

- 本机 `curvine-max` 的 `refs/heads/main`，提交 `770ca09da938c9dbbc4cadc3aecb6c1f9d01f128`。从本地克隆后建立临时 worktree。测试开始时本地 main 比已记录的 origin/main 落后 9 个提交。没有更新引用或修改原工作区。
- [huacnlee/cargo v0.103.0-6](https://github.com/huacnlee/cargo/releases/tag/v0.103.0-6) 的 Linux x86_64 发行包，SHA-256 为 `f372e8a1bc0b8d2839c3c3f43684de81d153ee3c33952767cb12abe127fe06ec`。直接运行解包后的 Cargo 1.102.0，关闭自更新。另一组用官方 Cargo 1.98.1 加 cargo-cas 代理。两组都调用相同的 rustc 1.98.1。结果代表两套工具的端到端体验，不能单独归因于某一个优化。
- Xeon Gold 5218R，NVMe，Linux XFS，`reflink=0`，CPU 0–39，`-j 40`。每组使用隔离的 HOME、CARGO_HOME 和独立空 sccache。预先复制相同的下载缓存，固定各组内链接脚本路径，脚本内容相同。未清理内核页缓存。机器另有构建负载，冷编及新树首编各一组，不能据此推断稳定的冷编差距。
- 固定目标为 `cargo build --offline --locked -j 40 -p curvine-server --bin curvine-server --message-format=json`。A 使用原始提交，B 和 C 先分别改一处 CLI 文案。刻意将 A、B、C 的 PD 静态资源 mtime 分设为相邻的三个秒值。代理配置见 [使用说明](../lifecycle.md#用普通-cargo-命令接入)，含 `--share-incremental` 实验性编译参数。
- 先依次跑完 fork 和 cargo-cas 的基础场景。每组的 A 都从空输出和空 sccache 开始。CAS 前台时间截至 Cargo 结束，另测 `wait-deps` 返回时刻。B、C 等待快照已就绪后分别首编。两组各自完成三次单树 Worker 编辑及一次同改，作为后一阶段的预热。
- 接下来针对无改动、不同 CLI 文案、B 单独改 Worker、B/C 同改 Worker、B/C 分别改 Worker 各采集三轮。场景之间交替先跑哪一组。单树记录进程墙钟时间，并发记录最早启动至两个进程都退出的跨度。每轮都检查 Cargo 的 build-finished、最终程序的版本和帮助文本、二进制内标记集合。复用库时 Cargo 仍会报告该编译单元为非 fresh，实际跳过的 rustc 调用见 local_hits。
- 磁盘用同一次 `du -sc -B1` 对同一组的所有构建目录计数，共享 inode 只算一次。CAS 包含三棵树公开 target、私有 build-dir、共享池、增量会话、索引、压缩快照。fork 包含三棵树的 target 和其 HOME 下的共享 targets。下载缓存和源码均排除。sccache 另列，未在两组之间共享。最后才创建 D 树和触发原生恢复，不计入三树空间。
- 实验不在真实项目中安装代理。脚本默认退出时清理临时文件。若需查看原始编译日志，在命令后加 `--keep /一个尚不存在的目录`。该目录应与结果目录分开。

```bash
# 在 open-storage 根目录执行，指定本机 main 仓库和已解包的 fork 可执行文件
RUSTC_WRAPPER= cargo build --release --locked -p open-cas --bin cargo-cas
taskset -c 0-39 python3 crates/cas/bench_pairs.py \
  /path/to/curvine-max /path/to/fork/bin/cargo /path/to/new-results
```

[对照脚本](../../bench_pairs.py) · [共用基准](../../bench_fork.py) · [CAS 单次记录](cas/runs.csv) · [fork 单次记录](fork/runs.csv) · [CAS 并发](cas/parallel.csv) · [fork 并发](fork/parallel.csv) · [CAS 磁盘](cas/space.csv) · [fork 磁盘](fork/space.csv)
