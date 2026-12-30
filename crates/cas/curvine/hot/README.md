# curvine-max 三个在线 worktree 的编译和磁盘对照

同一份本地 main 上，新 worktree 修改代码后首次构建 curvine-server 的平均用时从普通 Cargo 的 **94.62 秒**降到 **44.97 秒**，缩短 52.5%。单独使用依赖快照已经达到 45.55 秒。在这个基础上开启 `--share-active`，三棵树和快照库合计少用 **3.70 GiB**，减少 20.4%。三棵树都保留完整的 target。

[启用和限制](../lifecycle.md#活动-target-共享) · [复跑脚本](../../bench_hot.py) · [普通 Cargo](cargo/runs.csv) · [依赖快照](baseline/runs.csv) · [活动共享](active/runs.csv)

## 编译耗时

单位为秒。A 从空 target 和独立的空 sccache 开始。B、C 在各自的 worktree 先改一行命令行帮助再构建，沿用本组的 sccache。随后依次进行无改动、并发修改命令行、单独修改 B 的 Worker 日志三项测试。

| 场景 | 普通 Cargo | 依赖快照 | 依赖快照加活动文件共享 |
| --- | ---: | ---: | ---: |
| A 冷启动 | 102.87 | 121.96 | 122.21 |
| B 首编 | 94.54 | 45.32 | 44.87 |
| C 首编 | 94.70 | 45.77 | 45.06 |
| B、C 首编均值 | 94.62 | 45.55 | 44.97 |
| 三棵树首编合计 | 292.11 | 213.05 | 212.15 |
| 无改动，三棵树中位数 | 0.428 | 0.446 | 0.450 |
| B、C 并发修改，全部完成 | 3.045 | 2.944 | 2.970 |
| B 修改 Worker | 4.523 | 4.449 | 4.457 |

- 首棵树开销最高。活动共享组中，保存压缩依赖快照花了 7.43 秒，建立共享池花了 0.39 秒。普通 Cargo 使用项目原始链接脚本，两种受管模式均使用内容一致的固定路径。冷启动差异还受配置和系统负载影响。
- 两种受管模式的 B、C 均复用了 426 个 registry 产物，只重建 38 个本地产物。普通 Cargo 各需构建 464 个产物，部分编译可能命中 sccache。直接硬链接使两次依赖恢复均值从 2.935 秒降至 2.553 秒，少用约 13.0%。端到端均值只相差 0.58 秒，样本不足以确认稳定加速。
- 无改动时均重建 0 个产物。活动共享组 A 第一次无改动耗时 0.824 秒，B、C 为 0.450 和 0.446 秒。并发修改命令行时每棵树各重建 1 个产物，修改 Worker 时重建 3 个。每组只跑一轮，计时包括启动、按需恢复、构建、首次保存及建池，排除事后验证。

## 物理占用

单位为 GiB。合计含在线 target、管理状态、共享池和压缩库。sccache 单列，不计入合计。源码、工具链及依赖下载缓存未计入。

| 场景 | 普通 Cargo | 依赖快照 | 依赖快照加活动文件共享 |
| --- | ---: | ---: | ---: |
| 首编后 target 及管理目录 | 17.68 | 17.67 | 13.98 |
| 首编后合计 | 17.68 | 18.13 | 14.43 |
| 命令行和 Worker 修改后合计 | 17.80 | 18.25 | 14.55 |
| 首编后 sccache | 1.16 | 0.41 | 0.41 |

- 相对普通 Cargo，首编后合计节省 3.25 GiB，约 18.4%。压缩库本身仍占约 0.45 GiB。仅用依赖快照会增加这部分磁盘占用。
- A 在原文件上建立 713 个只读池对象。B、C 各直接链接 1,983,993,007 字节，约 1.85 GiB。两棵树完成日常修改后，所有 713 个文件在 A、B、C 和池内都指向同一 inode，链接数为 4。每次恢复都验证 BLAKE3、模式和 mtime。没有清理 RocksDB 的 .o，也没有共享原生库。
- 统计使用 `du -s -B1` 对共同的管理目录做一次遍历，同一 inode 只计一次，再加快照库。普通 Cargo 的三个独立 target 各测一次。逐次构建 CSV 的 target_bytes 表示单棵树可见的已分配量，跨树相加会重复计入硬链接。

[普通 Cargo 占用](cargo/physical.csv) · [依赖快照占用](baseline/physical.csv) · [活动共享占用](active/physical.csv) · [建池和恢复](active/pool.csv)

## 受控重编和归档

1. 在临时 B 中仅移除 cfg-if 的一个 Cargo 指纹。第一次用时 0.62 秒，重建 1 个产物，.rlib 与 .rmeta 均已分离。下一次构建重建 111 个下游产物，耗时 97.13 秒。期间另一次普通 Cargo 试跑短暂争用了 CPU，该试跑已丢弃。强制失效仅验证隔离，没有配对的计时对照。
2. 深度重编后，B 仍共享 561 个文件，另有 152 个原本合计 1.10 GiB 的文件变为独立文件。保留编译器生成的时间戳，避免干扰 Cargo 的新旧判断。共享率会随依赖重编下降。
3. 固定 A、B，只归档 C，耗时 16.55 秒。C 再打开共需 3.76 秒，其中恢复 3.32 秒，重新链接 713 个文件，Cargo 复用 464/464 个产物。此时总量为 17.21 GiB，已包含深度重编产生的私有文件和 C 的完整快照。
4. 在日常修改、强制失效和 C 重开后，分别核对 A、C 的 713 个文件。每轮均检查 SHA-256、inode、只读位和纳秒 mtime，变化数为零。另检查了二进制的 Git 版本、帮助输出和源码标记，验证 B、C 首编时 RocksDB 链接路径和 Git HEAD 均属于本树。未运行集群测试。
5. 计时后加强了目标身份检查、中断恢复和回收范围校验，省去全部命中后的重复文件检查。使用最终安装的程序再构建三棵树，每棵均复用 464/464 个产物，A 和 C 仍共享 713 个文件，B 共享 561 个。快照库 `verify` 校验通过 7,666 个文件。未重跑完整冷启动计时。

[完整性](active/integrity.csv) · [分离统计](active/links.csv) · [归档](active/retire.csv) · [原型的写入风险](../active/README.md)

## 复跑

2026-12-30，curvine-max 本地 [main](active/revision.txt) 提交 `770ca09da938c9dbbc4cadc3aecb6c1f9d01f128`。Linux XFS，reflink=0，逻辑 CPU 0–39，Cargo 和 rustc 1.98.1，sccache 0.17.0。每组从本地 main 独立克隆，在临时副本内创建三个 detached worktree，启动独立的 sccache。使用已下载的依赖，未清空操作系统页缓存。测试开发配置下的 curvine-server 二进制，范围不含整个工作区的测试或 release 构建。

在 Open Storage 根目录运行以下命令，结果目录应尚不存在。Python 只用于编排和验收。正常使用时执行 Rust 子命令即可。

```bash
cargo build --locked --release -p open-cas --bin cargo-cas
taskset -c 0-39 python3 crates/cas/bench_hot.py /path/to/curvine-max target/cas-hot-results
```

两种受管模式分别使用 `cargo cas enable --share-deps --linker build/static-link-wrapper.sh` 和 `cargo cas enable --share-active --linker build/static-link-wrapper.sh`。普通 Cargo 使用下面第一条命令，受管组使用第二条。

```bash
cargo build --offline --locked -j 40 -p curvine-server --bin curvine-server --message-format=json
cargo cas auto build --offline --locked -j 40 -p curvine-server --bin curvine-server --message-format=json
```
