# curvine-max 的工作区库复用、后台压缩与重复文件清理

在本地 main 上为三个同时在线的 worktree 构建 curvine-server。相对原有 `--share-active`，最终版新 worktree 首编均值从 **46.21 秒**降到 **19.65 秒**，减少 57.5%。含快照库的总占用从 **14.43 GiB** 降到 **10.10 GiB**，节约 4.33 GiB。第一次修改刚复用的 Worker 库比原有活动共享慢，第二次修改恢复到约 4.6 秒。

[用法和限制](../lifecycle.md#本地库复用与后台发布) · [原有活动共享](base/runs.csv) · [第一轮组合测试](trial/runs.csv) · [最终复跑](final/runs.csv) · [复跑脚本](../../bench_units.py)

## 编译速度

单位为秒。每组从独立的空 target 和空 sccache 开始。A 用原始 main，B、C 在首编前各改一行命令行帮助文案。三棵树完成首编后先测无改动，再同时修改 B、C 的命令行，最后单独修改 B 的 Worker 日志。总计包含完成 A 的依赖发布所需的等待。

| 指标 | 原有活动共享 | 开启四项优化 | 最终版复跑 |
| --- | ---: | ---: | ---: |
| A 前台返回 | 122.45 | 112.76 | 111.26 |
| A 的依赖快照就绪 | 122.45 | 120.32 | 118.64 |
| B 首编 | 45.27 | 19.69 | 19.36 |
| C 首编 | 47.15 | 19.39 | 19.93 |
| B、C 首编均值 | 46.21 | 19.54 | 19.65 |
| 其中依赖恢复均值 | 2.504 | 2.086 | 2.038 |
| 三棵树首编合计，含等待 | 214.87 | 159.41 | 157.93 |
| 无改动中位数 | 0.451 | 0.450 | 0.451 |
| B、C 同时改命令行，全部完成 | 2.974 | 2.821 | 2.948 |
| B 首次改 Worker | 4.49 | 12.05 | 11.78 |
| B 再次改 Worker | — | 4.61 | 4.57 |

- 后台任务让首次命令提前 7.38 秒返回。工作包括对象清理 0.80 秒、快照保存 6.18 秒和建池 0.39 秒。若 B 立即需要这份快照，仍要等到就绪。[后台计时](final/publish.csv)
- 两个新目录都由 Cargo 直接复用 426 个 registry 产物。Cargo 仍然调度其余 38 个本地产物，包括编译脚本、宏和二进制。其中 31 次为普通 Rust 库调用。wrapper 在 B、C 分别命中 27、29 次，命中时不执行 rustc。CSV 中的 rebuilt 包含这些命中，不能将这些调用都算作实际编译。[库命中明细](final/hits.csv)
- 更早的[试验版本](pilot/runs.csv)没有复用生成的 Rust 源码，并且没有统一过程宏的编译路径，B、C 只命中 14、15 个本地库，首编平均 38.63 秒。第二版加入路径映射、对受限 include! 的校验和多来源记录。第一轮组合测试后又限定只有构建前确实共享的文件才能恢复原时间戳，并加强路径检查。最终复跑使用安装版。
- 命中库会跳过本树的增量缓存生成。第一轮单独把其他树的 Worker 和 Server 增量目录复制给 C，复制花了 0.12 秒，首次修改仍花 11.80 秒。未在功能中启用这种复制。两轮中 B 的第二次 Worker 修改都使用了本树的增量缓存。若工作区主要用于反复修改大库，可保留 `--share-active` 并省略 `--share-local`。
- 上一轮[普通 Cargo 对照](../hot/cargo/runs.csv)使用相同本地提交、命令和 CPU 范围，B、C 首编平均 94.62 秒，三树占用 17.68 GiB。普通 Cargo 使用原项目链接器路径。此数据来自另一次运行，不计入本轮配对差值。

## 物理占用

单位为 GiB。对管理目录做一次 du 统计，硬链接按 inode 去重，再加独立的压缩快照库。sccache 单列，不计入合计。三棵树都保留在线，未启用空闲归档。

| 指标 | 原有活动共享 | 开启四项优化 | 最终版复跑 |
| --- | ---: | ---: | ---: |
| 三棵树首编后合计 | 14.43 | 10.09 | 10.10 |
| 并发修改和 Worker 编辑后合计 | 14.55 | 10.25 | 10.27 |
| 首编后 sccache | 0.41 | 0.23 | 0.23 |

每份原始 RocksDB 构建含 316 个可从 librocksdb.a 找回的 .o 文件，每份共 0.743 GiB。A 验证并清理后才发布，B、C 从一开始就无需恢复这些 .o，三棵树约省 2.23 GiB。其余差额包括跳过本地库编译后没有生成的增量文件和快照库的变化。本地库命中会创建私有文件，第三方池才使用只读硬链接。没有把未来可能被编辑的库永久计为节省。

[原有占用](base/physical.csv) · [第一轮占用](trial/physical.csv) · [最终占用](final/physical.csv)

## 正确性与边界

- 所有模式核对版本、帮助输出和修改标记。新树检查 RocksDB 的原生链接搜索目录和构建脚本关注的 Git HEAD 均指向本树。本地版本库读取构建脚本发出的环境变量。A 干净而 B 有改动，B 因而不能复用 A 的版本记录。C 可以使用环境输入相符的记录。
- 在临时 B 中移除 cfg-if 的 Cargo 指纹，重编后两个文件再次链接到同一池对象。随后两次均为零重建。A 和 C 的 713 个共享文件逐项核对 SHA-256、inode、只读状态及纳秒 mtime，未发现变化。[隔离校验](final/integrity.csv) · [链接数](final/links.csv)
- 三树占用测完后额外创建 D，在首次构建前同时改 Worker 和命令行。用时 19.74 秒，命中 28 个普通库，Worker 未命中。D 的两个修改标记在其他三棵树中均不存在。复测强制重编后 D 再次共享 cfg-if，A、B、C 最后均复用 464/464 个产物。压缩库通过 verify。
- 仅在可信环境中启用。外部编译器、宏和构建脚本可能依赖 rustc 未记录的状态。已加测试覆盖回填旧时间戳的源码变化、路径绑定、跟踪环境变化、生成源码变化和提供者文件损坏。没有运行集群功能测试或完整工作区的 release 构建。

## 从 huacnlee/cargo 借鉴的做法

阅读该项目 main 的 [1fdbe04](https://github.com/huacnlee/cargo/tree/1fdbe0483a2131312aab323a22b2a0222e749641)。没有安装 fork，也未将该项目公布的性能数字用于本地对比。

1. [工作区单元与构建脚本输入](https://github.com/huacnlee/cargo/blob/1fdbe0483a2131312aab323a22b2a0222e749641/src/compiler/shared_units.rs)按目标和输入内容区分不同版本，显式标记与工作区路径绑定或构建期间发生变化的版本。当前 wrapper 已采用按输入校验、路径敏感回退和多提供者记录。仍让每棵树自己运行 build.rs。
2. [单元锁](https://github.com/huacnlee/cargo/blob/1fdbe0483a2131312aab323a22b2a0222e749641/src/compiler/locking.rs)使等待某个编译单元的任务也能阻止回收。最值得继续尝试的是多个空 worktree 同时启动时只编译一次相同依赖。目前 cargo-cas 串行化的是同一 target 的写入和部分磁盘操作，尚未合并同时发生的冷编译。
3. [构建目录回收](https://github.com/huacnlee/cargo/blob/1fdbe0483a2131312aab323a22b2a0222e749641/src/compiler/build_dir_gc.rs)区分增量会话、普通构建产物和共享依赖，按最近使用时间和容量控制。这适合处理长期运行的开发机。当前 cargo-cas 仍以空闲归档、共享池引用和显式 GC 为主。
4. [编译路径处理](https://github.com/huacnlee/cargo/blob/1fdbe0483a2131312aab323a22b2a0222e749641/src/compiler/mod.rs#L1742-L1760)还涉及不稳定的 cwd 映射选项。此次仅用稳定的 --remap-path-prefix，未替换 Cargo 或设置 RUSTC_BOOTSTRAP。直接复制增量目录未复现该 fork 的增量复用收益。

## 复跑

2026-12-30，在本地 curvine-max 的 [main](final/revision.txt) 提交 `770ca09da938c9dbbc4cadc3aecb6c1f9d01f128` 上，使用独立临时克隆和 detached worktree。Linux XFS，reflink=0，Rust/Cargo 1.98.1，sccache 0.17.0。CPU 0–39，开发配置，依赖事先已下载，没有清空操作系统页缓存。各阶段重复次数有限，较小差值受机器负载影响。每组的首次构建、恢复及后台发布按墙钟计时，后续的输出验收和磁盘统计另计。

```bash
cargo build --offline --locked --release -p open-cas --bin cargo-cas
taskset -c 0-39 python3 crates/cas/bench_units.py /path/to/curvine-max target/cas-unit-results
```

脚本只复跑对照和最终两种模式，使用独立的新结果目录。两组都指定 `--linker build/static-link-wrapper.sh`。对照使用 `--share-active`，新组另加 `--share-local --trim-rocksdb --background-deps --rededup`。构建命令为 `cargo cas auto build --offline --locked -j 40 -p curvine-server --bin curvine-server --message-format=json`。Python 只用于编排和验收。
