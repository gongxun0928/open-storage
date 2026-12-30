# cargo-cas 使用与实测

`cargo-cas` 是 [Cargo 外部子命令](https://doc.rust-lang.org/cargo/reference/external-tools.html#custom-subcommands)。它和 `open-cas` 链接同一个 Rust 库。构建、保存、恢复均无需 Python、挂载、FUSE 或专用缓存服务。现有的 `RUSTC_WRAPPER`、`RUSTC_WORKSPACE_WRAPPER`、sccache 和 Cargo 配置继续生效。

[curvine-max 的三个 worktree 实测](curvine/auto/README.md)对比了改代码重编、并发构建、归档恢复和实际磁盘占用。[自动归档与恢复](curvine/lifecycle.md)使用 `cargo cas auto build` 进入受管工作区。日常编译只更新状态，空闲后再回收。原有 `cargo cas build` 仍会在每次构建后同步保存。

要加速同仓库新 worktree 首次编译，可用 `cargo cas enable --share-deps`，再执行 `cargo cas auto build`。第一次成功构建可生成一份 CDC + Zstd 的 registry 依赖快照。已有私有目录继续做增量构建。[适用条件和限制](curvine/lifecycle.md) · [首次构建、增量与占用实测](curvine/deps/README.md)

若多个可信 worktree 需要同时在线，可用 `cargo cas enable --share-active`，此选项包含 `--share-deps`。相同的第三方 Rust 库可以通过只读硬链接共享，原生库、增量缓存和工作区产物仍各自保存。只通过 `cargo cas auto` 写入受管 target。硬链接没有通用写时复制保护。[共享范围和退出方法](curvine/lifecycle.md#活动-target-共享) · [三组对照实测](curvine/hot/README.md)

如果新 worktree 还要复用本地 Rust 库，使用 `cargo cas enable --share-local`。适合同时维护多棵短期开发树。首编命中会跳过对应的 rustc 编译，该树第一次修改这个库时需要建立自己的增量缓存。[四个可选开关和限制](curvine/lifecycle.md#本地库复用与后台发布) · [curvine-max 本地库复用实测](curvine/units/README.md)

需要让新树首次修改大库也能使用增量编译时，可选 `--share-incremental`。相同编译请求可以用 `--coalesce` 合并。超额时优先清理增量目录用 `--max-size 50GiB`。[使用条件](curvine/lifecycle.md#增量编译并发与容量预算) · [与 huacnlee/cargo 的实测对比](curvine/fork/README.md)

想继续使用普通 `cargo build` 时，可在 Cargo 1.98 上选择 [PATH 代理与独立 build-dir](curvine/lifecycle.md#用普通-cargo-命令接入)。[本轮与 huacnlee/cargo 的对照](curvine/paired/README.md)包含三棵活动树、同改和分叉修改、先 check 再 build 与原生库恢复。

多棵树交替改同一个库时，可在现有策略上加 `--sticky-incremental --coalesce`。希望在活动目录里共享本地 rlib 和第三方构建脚本可执行文件，再加 `--share-outputs`。允许直接丢弃已消失工作区的可重建私有缓存时才加 `--prune-missing 24h`。这三项默认关闭。每次 enable 都要传完整策略。[配置与边界](curvine/lifecycle.md#多棵活动树和已删除的工作区) · [curvine-max 本地 main 的新实测](curvine/p0/README.md)

## 用一份独立的 target 试跑

从 Open Storage 根目录安装一次。默认库位于 `$XDG_DATA_HOME/open-storage/cargo`，未设置时使用 `$HOME/.local/share/open-storage/cargo`。可用 `OPEN_CAS_STORE` 或优先级更高的 `--store` 指定其他路径。第一次保存时自动初始化。建议每个工作区使用自己的 target，同一用户的可信项目可共用一个库。

```bash
cargo install --locked --path crates/cas --bin cargo-cas

demo=$(mktemp -d target/cas-build.XXXXXXXX)
export OPEN_CAS_STORE="$PWD/$demo/store"
export CARGO_TARGET_DIR="$PWD/$demo/target"

cargo cas --name first build --locked --release -p open-cas
cargo cas build --locked --release -p open-cas
cargo cas list
cargo cas stats
cargo cas verify first
```

CAS 参数放在构建命令前。构建命令及其后面的参数原样交给 Cargo，支持 `build`、`check`、`test`、`bench`、`clippy`。例如 `cargo cas --jobs 4 --name run-1 test -j 8 -- --nocapture` 使用 4 个快照工作线程和 8 个 Cargo 作业。未指定名称时自动生成。成功的构建才发布快照。统计写到标准错误，保留 Cargo 的标准输出、JSON 消息和失败退出码。构建成功后快照失败也会返回非零，已生成的编译文件仍在原处。

优先按 `--target-dir`、`CARGO_TARGET_DIR` 找到目标。需要解析工作区和配置时调用 `cargo metadata --no-deps`，包含 `--manifest-path` 和 `--config`。只保存整个目标目录，其中可能有多个 profile 和历史产物。单独设置在其他路径的 Cargo build 目录不在快照内。上面实测的构建路径显式指定了 `--target-dir`。另用一个无依赖小程序测得，自动发现路径比显式指定多花约 13 ms，7 次中位数。

## 归档和恢复

```bash
# 只保存，保留可写目录
cargo cas --name before-clean archive --target-dir "$CARGO_TARGET_DIR"

# 仅对空闲且可重建的演示目录执行，成功后会删除该目标目录
cargo cas --name cold archive --target-dir "$CARGO_TARGET_DIR" --remove-target

# 目标路径不存在时，可恢复后立即构建，也可以单独执行 cargo cas restore cold
cargo cas --restore cold build --locked --release -p open-cas

cargo cas delete before-clean
cargo cas gc --background
cargo cas wait
cargo cas compact --background
cargo cas wait
```

- `archive` 默认保留原目录。释放空间需显式给出 `--remove-target` 和 `--target-dir`，目录需有 Cargo 生成的 `CACHEDIR.TAG` 与 `.rustc_info.json`。预先手建的目录可能缺少标记。该操作会强制全量哈希，重新打开已发布的清单、校验每个文件，再把旧目录移到同级临时目录逐文件复核，匹配后才删除。若复核失败，优先原路放回，原路径已占用时保留临时副本并报出位置。
- 仅在同一 Linux 网络命名空间内，同一规范化目标路径的 `cargo cas` 通过抽象 Unix socket 互斥。普通 Cargo、IDE、其他命名空间和直接文件操作不受这个锁约束。务必在它们停止写入后归档。禁止将快照库放进目标树，恢复不会覆盖已存在的路径。不要从不可信来源恢复可执行产物。
- 正常保存走增量扫描，可用 `--full` 强制全量扫描。可选 `--cdc --zstd` 在前台压缩新增数据。频繁编译建议沿用默认策略，空闲时另行 `compact --background`。每个快照仍有一份清单，打开库需加载历史清单，建议定期删除旧版本并回收。
- 同一位置重用产物仍由 Cargo 判断。不同的路径、编译器、特性和编译选项可能导致重编。归档格式与原 [open-cas](README.md) 一致，只适用于可重建的缓存。一次快照无法让多个正在使用的独立目录自动共享磁盘块。

## 三轮构建对照

[复跑脚本](bench_cargo.py) · [54 次命令的 CSV](bench-cargo.csv)

本机 Xeon Gold 5218R、NVMe XFS，Cargo 1.98.0、sccache 0.17.0，固定 8 个逻辑 CPU，release 模式。使用临时 Rust 二进制项目，直接依赖本仓库的 `open-cas` 库。74 个构建产物，目标目录约 131 MiB。每种模式每轮都使用全新的项目、target、独立的 sccache Unix socket 和空磁盘缓存。依赖源码已下载，未清空页缓存。轮换执行顺序。计时包含 CLI 启动、Cargo 调用、可能的恢复和构建后保存，不含独立 sccache 服务的启动、测试准备和事后校验。

| 场景 | 原生 Cargo | Python 接入 | Rust cargo-cas |
| --- | ---: | ---: | ---: |
| 空 target 和空 sccache 首次构建 | 20.563 s | 20.666 s | 20.635 s |
| 无修改再次构建 | 66.18 ms | 130.82 ms | 93.92 ms |
| 修改主程序后构建 | 433.77 ms | 499.73 ms | 466.42 ms |
| 移走 target 后重新构建 | 4.865 s | 224.10 ms | 179.88 ms |

数字为中位数，无改动场景每组 9 次，其余每组 3 次。首次构建差距小于轮间波动。已有 target 时，Rust 版本比 Python 分别节省约 37 和 33 ms，比普通 Cargo 增加约 28 和 33 ms，后者没有保存快照。无改动时两种接入的数据包新增均为零。小幅修改后 Cargo 判定 73/74 个产物仍可用。

移走 target 后，普通 Cargo 保留了 sccache 并从空目录重建，另两组恢复相同路径的已修改快照再编译、再次保存，74/74 个产物均为 fresh。该场景约 27 倍的差距来自复用完整 target，不能解释为编译器加速。未测大型 Rust 项目或大量历史快照。

```bash
cargo build --locked --release -p open-cas
taskset -c 8-15 python3 crates/cas/bench_cargo.py > target/bench-cargo.csv
```

## 无 FUSE 的共享工作目录实验

[OverlayFS 探针](bench_overlay.py) · [原始记录](bench-overlay.csv) · [Linux OverlayFS 文档](https://docs.kernel.org/filesystems/overlayfs.html)

本机 XFS 报告 `reflink=0`。用两个相同的 64 KiB 临时文件分别尝试 `FICLONE` 和 `FIDEDUPERANGE`，在项目所在 XFS 和主目录 ext4 上均返回不支持。XFS 上第二个调用本身返回成功，但目标状态为 -95，实际共享 0 字节。没有修改挂载配置。

用同一份 CAS 快照恢复一次，得到只读使用的普通文件目录。以此为 [OverlayFS](https://docs.kernel.org/filesystems/overlayfs.html) 的共享下层，三个临时项目副本各用自己的 upper、work 和合并视图。对照组在 XFS 上分别复制同一份目录，保留原本的硬链接关系。都由普通 Cargo 在各自的目标目录中构建。每个项目先直接构建，再把主程序改为不同输出并重编。检查三个可执行程序的结果并逐文件检查共享底稿，均通过。

| 指标 | XFS 三份独立副本 | OverlayFS 共享下层 |
| --- | ---: | ---: |
| 准备单份目录中位数 | 108.28 ms | 2.74 ms |
| 已有产物重编中位数 | 67.85 ms | 69.75 ms |
| 修改后重编中位数 | 461.94 ms | 458.79 ms |
| 修改后三份活动目录合计 | 394.51 MiB | 134.16 MiB |

后者包含一份 131.50 MiB 共享底稿及三份各约 0.89 MiB 的 upper 和 work 目录。节省约 66%。两边都不计共同的 CAS 库、最初构建副本、sccache、源码和一次性恢复底稿的时间。样本只有三个高度相似的项目副本，各修改一个小文件。工作负载中若大文件需要 copy-up 或大量重编，耗时和占用会增加。

此为独立实验，`cargo cas build` 默认直接写本地文件系统。OverlayFS 没有常驻用户态文件系统进程，仍需内核支持和挂载权限，必须保证下层只读不变，不可把活动的 SQLite/WAL 放在共享下层。下列命令在独立用户和挂载命名空间内运行，退出时卸载实验视图。不要在宿主机上用 root 直接运行脚本。

```bash
taskset -c 24-31 unshare --user --map-root-user --mount --propagation private \
  python3 -B crates/cas/bench_overlay.py > target/bench-overlay.csv
```
