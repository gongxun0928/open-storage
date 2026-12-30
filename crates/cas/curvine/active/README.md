# 三个活动 target 共享物理文件的实验

在本机 XFS 上，三个 curvine-max worktree 的 target 都保留在线，单独共享第三方 Rust 库使占用从 **18.14 GiB 降到 14.44 GiB**，节省 **3.70 GiB（20.4%）**。本次没有归档任何活动目录。这是早期手动原型，实验只操作临时副本。现已加入可选的 `--share-active`，见[集成版本实测](../hot/README.md)。

## 测了哪些文件

先用现有的 [依赖快照](../deps/README.md) 构建 A、B、C。每棵树都从 Cargo JSON 清单中挑选 registry 的库文件，要求三个目录中的相对路径、SHA-256、权限、mtime 纳秒完全相同，且原本是同设备、无其他硬链接的普通文件。构建全部停止后去除写权限，使用临时硬链接和原子替换将三个路径指向同一 inode。实验中 A 提供初始文件，B、C 的链接不依赖 A 的路径存在。没有共享本地 crate、指纹、incremental、build.rs 输出、可执行程序或任何可写缓存。

| 每棵树的候选 | 实际三方共享的文件数 | 释放的重复数据 |
| --- | ---: | ---: |
| Rust 库 .rlib | 345 | 2.76 GiB |
| 元数据 .rmeta | 345 | 0.54 GiB |
| 过程宏 .so | 23 | 0.39 GiB |
| 合计 | 713 | 3.70 GiB |

按管理目录的共同父目录做一次 du，同一 inode 只算一次，再加约 0.45 GiB 的压缩快照库。表中细项独立四舍五入。未计入源码、工具链或单独统计的 sccache。每个 target 分开测量再相加会重复计数。参见[候选清单统计](linked.csv)、[分阶段物理占用](physical.csv)和[首编占用](space.csv)。

## 并发、重编和删除

- B、C 同时改动命令行帮助并编译，等两边都完成。独立文件 3.090 秒，共享后 2.976 秒，清理下述中间文件后 2.952 秒。每次各重建一个产物。每个场景只测一轮，不能据此判断稳定加速。共享后的三个无改动构建各耗时 0.44–0.46 秒，均没有重建。
- 单独修改 B 的 Worker，重建 3 个产物，用时 4.64 秒。每次验证编译输出、Git 版本、命令行和源码标记。
- 人为删除 B 中 cfg-if 的一个 Cargo 指纹文件，让同名依赖重新编译。只读硬链接直接触发了 Rust 的 `.rmeta is not writeable` 报错。此时 B 的旧 .rlib 路径已被移除，.rmeta 仍然共享。A、C 的文件完好。
- 在 B 的重试中使用[实验 Rust wrapper](../../experiments/active_wrapper.rs)并保留原 sccache。只在当前目标目录、预先记录的文件名和设备号、inode、只读模式、链接数及 rustc 输出参数都匹配时，删除 B 即将完整重建的路径。编译器随后创建新文件。重试共 90.33 秒，重建 112 个产物，包括 RocksDB 的原生构建。这是一次强制失效后的整个依赖链耗时，没有配对的无共享对照，无法用来推算 wrapper 开销。
- Wrapper 移除了 77 个链接，另有一部分由构建工具自行替换。重试后 B 共有 152 个候选文件变成独立文件，占 1.10 GiB。其中 140 个内容与旧文件相同，152 个的 mtime 均变了。保留这些独立文件，避免人为改变 Cargo 的新旧判断。
- 并发编译、Worker 修改、只读报错、重试成功以及删除 B 的实验 target 后，均检查 A、C 仍共享同一 inode，并验证内容、只读位和时间戳。五轮每轮 713 个文件，均未发现变化。删除 B 后 C 无改动构建用时 0.478 秒，全部 464 个产物复用。

[各次成功构建](runs.csv) · [并发时间](parallel.csv) · [重建后分离的文件](detach.csv) · [完整性检查](integrity.csv)

## 两个必须分开的收益

1. **共享相同的 Rust 文件**节省了 3.70 GiB。本次原型为验证可行性，在三棵树构建后执行全量哈希和合并，耗时 18.16 秒。另测已有可信文件清单时，在同一设备的新目录中放置 713 个文件。热缓存下复制两次各约 1.07 秒，硬链接两次为 9.3 和 8.4 毫秒，链接额外分配约 52 KiB 目录空间。此项只测物化文件，不含验证、构建、解压、fsync 或首次创建底层文件的成本。
2. **清理 RocksDB 中间文件**额外减少 2.23 GiB。实验确认每棵树 316 个 .o 在对应 librocksdb.a 内都有唯一同名成员，并逐字节校验后，在临时副本移除 .o，保留 .a。三棵树合计降到 12.21 GiB。后续强制重建使 B 再次生成这些对象，加上部分依赖分离等变化，合计回升到 15.02 GiB。不能据此对任意 build.rs 的输出做清理，也不能把这 2.23 GiB 算成共享收益。

[放置文件耗时](placement.csv) · [全量核对成本](cost.csv) · [中间文件统计](objects.csv)

## 为什么还不能透明接管任意写入

Linux [硬链接](https://man7.org/linux/man-pages/man2/link.2.html)共用文件内容和元数据。[替换一个路径](https://man7.org/linux/man-pages/man2/rename.2.html)能保留其他路径的旧文件，但通过该路径[截断原文件](https://man7.org/linux/man-pages/man2/open.2.html)或对[可写共享映射](https://man7.org/linux/man-pages/man2/mmap.2.html)写入会改变所有链接看到的数据。只读位可以挡住普通误写，文件所有者仍可改权限，已有的写句柄也不会自动消失。

本机 GNU ar 2.37 的[独立复现](ar.csv)中，更新 B 的可写 .a 使 A 的哈希一起变化。系统调用跟踪显示工具以 O_WRONLY 和 O_TRUNC 打开原路径。改成只读后更新失败，先给 B 建私有副本则成功且 A 不变。因此原生库和可写中间目录继续各自保留。[Cargo 对构建脚本的说明](https://doc.rust-lang.org/cargo/reference/build-scripts.html#outputs-of-the-build-script)明确指出 OUT_DIR 会跨构建保留。[RUSTC_WRAPPER](https://doc.rust-lang.org/cargo/reference/environment-variables.html)仅覆盖 rustc 调用，无法拦截所有外部程序的写操作。本机 XFS 对 FS_IOC_ENABLE_VERITY 的测试返回 ENOTTY。[fs-verity](https://docs.kernel.org/filesystems/fsverity.html) 在支持它的文件系统上可禁止修改文件数据，仍允许改元数据。

## 原型阶段的设计建议

- 仅在可信、受管的工作区内显式启用。首次发布时建立内容校验过的只读普通文件池，按内容、模式、时间戳区分对象，引用已有文件作为第一份，避免再存一份未压缩副本。压缩包内的数据不能直接硬链接。新树恢复时按清单建立链接，跳过对命中文件的重复解压、写入和整树哈希。
- 限定完整替换的输出，验证编译器版本、参数和包装器链。重建前解除当前路径的链接，保留其他树的旧文件。不能证明写入方式时，先给当前树准备独立副本。补测异常中断、最后一个链接、重试、跨设备、构建脚本、归档及并发回收。共享时 chmod、mtime 和链接数都会影响其他目录，还需处理归档还原时的原始权限。
- 当前原型只能验证受控编译流程。若要求普通程序任意原地修改仍自动隔离，需要在文件系统或所有写入口执行写时分离。

## 复跑

2026-12-30，curvine-max 本地 main 的 [770ca09da](revision.txt)。独立副本，三个 detached worktree，CPU 0–39，Rust/Cargo 1.98.0、sccache 0.17.0、XFS reflink=0，使用与[依赖快照实验](../deps/README.md)相同的开发构建和链接脚本。首次构建和后续测试保留专用 sccache 磁盘缓存，重试前曾重启专用服务。其他进程也在使用本机，时间只供参考。脚本在临时目录内进行破坏性测试，要求同一版本的 Cargo 指纹布局和只读失败行为。

```bash
cargo build --release --locked -p open-cas --bin cargo-cas
taskset -c 0-39 python3 -B crates/cas/bench_active.py /path/to/curvine-max target/active-results
```

[复跑脚本](../../bench_active.py)仅操作它创建的实验目标目录。实验 wrapper 未安装，未修改日常构建路径。
