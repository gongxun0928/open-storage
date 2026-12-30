# 在构建完成和会话归档时保存快照

Cargo 推荐使用 [Rust 原生子命令](cargo.md)。本文保留 [Python 接入脚本](integrate.py)作为性能对照和 T3 Code 导出工具。Cargo 继续使用普通可写目录。T3 Code 继续管理自己的活动会话。脚本不会修改 Cargo、T3 Code 的全局配置，也不会自动替换或清理原文件。以下命令从仓库根目录运行，使用 Python 3.9 或更高版本和当前版本的 `open-cas`。

```bash
cargo build --locked --release -p open-cas
bin="$PWD/target/release/open-cas"
adapter="$PWD/crates/cas/integrate.py"
base=$(mktemp -d "$HOME/open-cas-demo.XXXXXXXX")
"$bin" --store "$base/builds" init
"$bin" --store "$base/sessions" init
```

两个独立的库便于分开管理保留周期和访问权限。快照名在库内唯一，重跑前换一个名字。**库中没有加密**，会话正文、附件和数据库内容可能敏感，请限制访问并避免同步到公共目录。

## Cargo 构建结束时保存

```bash
python3 "$adapter" --store "$base/builds" --jobs 8 cargo build-1 \
    --target-dir "$base/target" -- build --locked --release -p open-cas

python3 "$adapter" --store "$base/builds" --jobs 8 cargo build-2 \
    --target-dir "$base/target" -- build --locked --release -p open-cas
```

脚本把 `--` 后的命令传给 Cargo，设置指定的 [Cargo target 目录](https://doc.rust-lang.org/cargo/reference/build-cache.html)。仅在命令成功后保存这个目录。支持 `build`、`check`、`test`、`clippy` 和 `bench`。如果另设了独立的 Cargo build 目录，目录外的中间产物不会进入这份快照。请保证同一目录没有其他构建在并发改写。构建日志和快照统计走标准错误，标准输出可继续接收 Cargo 的 JSON 消息。

建议多个 worktree 各自使用独立的 `--target-dir`，指向同一个 `--store`。已经有本地 target 时直接增量构建。需要重建已移走的 target 时使用 `--restore`，目标必须不存在。下面的移动只作用于刚才创建的演示目录。

```bash
mv "$base/target" "$base/target.saved"
python3 "$adapter" --store "$base/builds" --jobs 8 cargo build-3 \
    --target-dir "$base/target" --restore build-2 -- build --locked --release -p open-cas
```

只恢复可信的编译产物。尽量保持项目位置、工具链、编译选项、源码时间戳和目标路径一致。恢复后由 Cargo 决定哪些产物能复用。文件内容相同并不能保证不同 worktree 都命中编译缓存。

**本机验证**。独立空 target 构建本仓库的 `open-cas`，限制在 8 个逻辑 CPU，使用已缓存的依赖和 `--message-format=json`。冷构建连同快照耗时 15.657 秒，直接再编耗时 0.235 秒。移走原目录、恢复到原路径、重编并再次保存合计 0.285 秒。两次重编均有 67/67 个 `compiler-artifact` 的 `fresh` 为真。直接再编只哈希 604 个文件中的 1 个，恢复后 inode 改变，重新哈希全部文件，两次新增数据包字节均为零。这是同项目同路径的单次测量。

## T3 Code 会话归档

本机 T3 Code v0.1.17 支持 `t3 thread show --messages N --json`。下面两个入口择一使用。

**单个会话的最近消息**。从 T3 Code 取线程 ID，使用当前运行中的 T3 服务导出一份 JSON。适合在任务结束时留档，消息数有限，附件文件不包含在这个入口内。

```bash
python3 "$adapter" --store "$base/sessions" thread review-1 "$THREAD_ID" --messages 200
"$bin" --store "$base/sessions" restore review-1 "$base/thread-view"
```

**本地会话库和附件**。下面的命令会复制选定 T3 实例的整个状态数据库和附件目录。默认数据目录示例为 `$HOME/.t3`，自定义数据目录请传实际路径。先确认有足够空间容纳临时副本。

```bash
python3 "$adapter" --store "$base/sessions" --jobs 4 t3 archive-1 --home "$HOME/.t3"
"$bin" --store "$base/sessions" verify archive-1
"$bin" --store "$base/sessions" restore archive-1 "$base/session-export"
```

- 使用 [SQLite 在线备份接口](https://www.sqlite.org/backup.html)从只读事务导出 `userdata/statev2.sqlite`，包含已提交的 WAL 数据。对副本做 `quick_check`，不复制活动 WAL、SHM、配置、日志或密钥目录。数据库本身仍可能含敏感信息。
- 在同一临时目录复制 `userdata/attachments`，前后核对文件列表、inode、大小和时间戳。有变化就放弃导入，等附件写入结束再试。数据库和附件没有跨资源事务，需要严格一致时请在 T3 空闲或关闭后导出。
- 将临时副本用 CDC 和 Zstd 导入，完成后清理临时目录。每次数据库导出都会生成新文件，仍需要全量读库和计算哈希。CAS 复用相同块，无法减少这一步的读取量。
- 恢复命令只生成可检查的独立副本。脚本没有实现把线程导入运行中的 T3、合并会话、恢复供应商运行状态或替换活动数据库。不要覆盖正在使用的 `userdata`。其他 T3 版本请先核对本机 CLI 和文件布局。
- 测试使用合成的 WAL 数据库和附件，验证已提交记录可恢复、未提交记录被排除、越界链接被拒绝。单线程 JSON 导出通过模拟 CLI 验证参数和归档，未读取真实会话。

## 空闲时压缩，按需清理

```bash
"$bin" --store "$base/builds" --jobs 4 compact --background
"$bin" --store "$base/builds" wait
"$bin" --store "$base/builds" list
"$bin" --store "$base/builds" delete build-1
"$bin" --store "$base/builds" stats
"$bin" --store "$base/builds" gc --background
"$bin" --store "$base/builds" wait
```

全局选项 `--compact` 也可放在接入脚本的子命令前，保存成功后启动一次后台维护。它处理全库，频繁编译时建议把维护单独安排在空闲时段。删除只影响快照库，仍被其他快照引用的块不会被回收。空间和耗时见 [P0 实测](p0.md)。
