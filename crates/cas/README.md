# open-cas 本地内容寻址快照

给空闲的 Rust `target`、工作区、归档后的 JSONL 会话和附件做本地快照。多个目录可以共用一个库。每个普通文件自动获得整文件 BLAKE3 ID，同一份内容可以对应多个路径、权限或修改时间。工具独立运行，无需启动 Open Storage 服务。

**手动快照只适用于静止的目录。** 原目录会保留，快照和恢复副本都会额外占磁盘。不要对正在写入的 SQLite、WAL 或活跃的构建目录直接做快照。实验格式不宜作为唯一备份。

使用 [Rust 原生 cargo-cas](cargo.md) 在构建成功后保存 target、归档和恢复。同仓库的可信 worktree 可选用 [Cargo 代理和独立构建目录](curvine/lifecycle.md#用普通-cargo-命令接入)，共享已验证的只读产物。先看[多工作区编译耗时与物理占用](curvine/p0/README.md)，尤其是首次分叉的额外成本。

[T3 Code 导出与原 Python 适配器](integration.md)适用于已归档的会话和附件。[P0 验证记录](p0.md)包含增量扫描、后台压缩与 GC 的性能和并发测试。

## 先用一个小目录跑通

在仓库根目录执行。需要支持 `openat2` 的 Linux 和支持 `RENAME_NOREPLACE` 的文件系统。库和恢复目标必须是新路径，父目录已存在。

```bash
cargo build --release --locked -p open-cas
base=$(mktemp -d target/cas-demo.XXXXXXXX)
bin=target/release/open-cas
"$bin" --store "$base/store" init
"$bin" --store "$base/store" snapshot v1 crates/cas
"$bin" --store "$base/store" snapshot v2 crates/cas
"$bin" --store "$base/store" list
"$bin" --store "$base/store" id v2 src/main.rs
"$bin" --store "$base/store" stats
"$bin" --store "$base/store" verify
"$bin" --store "$base/store" restore v2 "$base/out"
diff --no-dereference -qr crates/cas "$base/out"
```

第二次导入相同内容时应看到 `added_pack_bytes=0`，仍会写入一份独立的目录清单。要测不同工作区，请给每个目录取不同的快照名，使用同一个 `--store`。快照名称允许 ASCII 字母、数字、下划线、连字符和点，长度 1 到 128 字节，首字符不能是点。

## 增量扫描、快照删除与后台维护

以下命令沿用上面的演示库。先保留 `v2`，删除实际写入数据包的 `v1`，再验证共享引用。

```bash
"$bin" --store "$base/store" snapshot v3 crates/cas --full
"$bin" --store "$base/store" delete v1
"$bin" --store "$base/store" stats
"$bin" --store "$base/store" gc
"$bin" --store "$base/store" verify v2
"$bin" --store "$base/store" --jobs 4 compact --background
"$bin" --store "$base/store" wait
```

- 默认在同一来源目录的有效快照里查找文件。规范化目录路径、设备、目录 inode 和相对路径要匹配，文件的设备、inode、长度、纳秒级 mtime 和 ctime、模式都相同才复用整文件 ID。仍会在前后遍历目录并检查变化。旧版清单可读，缺少记录时自动重算。新清单与旧二进制不兼容。
- `hashed_files`、`hashed_bytes` 只统计第一遍实际参与哈希的文件及字节。`reused_files` 表示跳过正文的文件数。该优化信任本机时间戳，无法识别所有元数据碰巧一致的内容变化。时间戳分辨率低、文件系统回滚或怀疑缓存过期时用 `snapshot ... --full`。`verify` 始终读取并校验库存内容。
- `delete` 立即隐藏指定快照并保留数据包，回收前不能复用同名。`stats` 的 `live_files` 和 `live_blocks` 按有效快照的文件 ID 与分块列表去重，`reclaimable_pack_bytes` 只统计无引用数据块的存储长度。`gc` 复制仍引用的块并保留其编码，`compact` 还会对全库有效内容做 CDC 和 Zstd。
- 两个维护命令都支持 `--background`，默认前台同步执行。每库同时只运行一个维护任务。`wait` 等待当前任务并返回最近一次结果，失败或被中断会以非零状态退出。任务为单次独立进程，未安装定时器。维护期间要预留一份新库的空间。

## 在什么时机做 CDC

```bash
# 编译结束后，直接对新数据分块和压缩
"$bin" --store "$base/store" --jobs 8 snapshot build-1 target/release --cdc --zstd

# 也可先按默认方式导入，到空闲时间再把全部快照重打包到新库
"$bin" --store "$base/store" --jobs 8 repack "$base/compact" --cdc --zstd
"$bin" --store "$base/compact" stats
"$bin" --store "$base/compact" id v2 src/main.rs
```

- 默认只对扫描索引未命中的文件并行计算整文件 ID。若同一库已有这个 ID，直接复用内容。没有命中的新文件再读一遍，边打包边复核整文件哈希。大文件在默认模式下按 8 MiB 固定块存储，限制缓冲区大小。
- `--cdc` 对新文件用 Gear 顺序寻找边界，块最小 16 KiB、掩码目标 64 KiB、最大 256 KiB，最后一块可更小。按块哈希查重，无需读取旧版本逐字节比较。可以在导入新内容时运行，也可单独安排后台压缩。
- `--zstd` 对至少 128 字节的新块尝试 Zstd 级别 3，只有体积变小时才保留压缩结果。两个开关互相独立，对已存内容没有追溯效果。`repack` 按指定策略重建、校验并发布独立新库，保留旧库。它会持有原库的共享锁，同库写入需等待。
- `--jobs` 默认 4，范围 1 到 32。并行度按文件划分。打包阶段每个活动任务有 8 MiB 读取窗口，另有压缩缓冲和索引占用。

## 首版基线

下列数据记录加入增量扫描之前的版本。对照脚本保留了重复导入时的全量哈希，当前格式还会存储扫描信息。

### 同一份 Open Storage 编译产物

在 Intel Xeon Gold 5218R、NVMe XFS 上运行，限制在逻辑 CPU 0 到 7。输入为同一份 `target/release`，约 9.04 GiB，17,329 个普通文件，按 inode 合并硬链接。未清空页缓存。每种策略用空库跑两轮，第二轮反转顺序。耗时为命令端到端墙钟时间，包含打开库和构建索引。导入会同步数据和清单，恢复只计到可见，不含整棵恢复树的持久化屏障。

| 策略 | 首次占用 GiB | 相对逻辑大小减少 | 首次导入秒 | 重复导入秒 | 校验秒 | 恢复秒 |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 默认 | 8.91 | 1.4% | 7.750 | 0.696 | 1.029 | 2.441 |
| CDC | 6.68 | 26.1% | 7.454 | 0.754 | 0.905 | 2.519 |
| Zstd | 2.71 | 70.0% | 9.651 | 0.691 | 2.274 | 3.41 |
| CDC + Zstd | 2.22 | 75.5% | 10.675 | 0.766 | 2.421 | 3.709 |

首次占用取第一次快照发布后的磁盘分配量，包含清单和目录，使用 `du -s -B1` 复核。导入、重复导入和全库校验为两轮均值。恢复只测第一轮，四种策略的恢复结果均通过 `diff --no-dereference -qr`。重复导入时各策略新增数据均为 0 字节，另有约 1.77 MiB 元数据。样本是编译产物，结果不能外推到已压缩附件或正在编译时的开销。

[两轮原始数据](bench.csv)由[对照脚本](bench.py)生成。复跑前先构建好程序并停止对源目录的写入。临时目录默认建在 `target` 下，预留至少一个完整库和一个恢复副本的空间。脚本会自动清理自己的临时文件。

```bash
taskset -c 0-7 python3 crates/cas/bench.py target/release --jobs 8 > target/cas-results.csv
```

### 三个 T3 工作区的 Rust target

同一台机器，用 8 个工作线程和 `--cdc --zstd` 逐个导入三个空闲的编译目录。仅用编号标识目录。分别建库时，第一个目录沿用共享库首次导入的结果。

| 工作区 | 文件数 | 逻辑字节 | 单独建库占用字节 | 共用库累计占用字节 | 共用库导入秒 |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 24,228 | 5,785,141,646 | 1,548,521,472 | 1,548,521,472 | 7.321 |
| 2 | 29,794 | 17,247,468,310 | 4,589,973,504 | 5,859,196,928 | 17.787 |
| 3 | 5,410 | 2,071,553,821 | 434,692,096 | 6,207,963,136 | 2.274 |

23.38 GiB 逻辑内容去重后剩 16.90 GiB 原始块，压缩并加上元数据后实际分配 5.78 GiB。独立建库合计 6.12 GiB，共用库额外节省 348.3 MiB，约 5.6%。全库校验耗时 6.578 秒，三个快照均恢复到临时目录并通过逐文件内容比对，实验副本已清理。会话日志追加和附件改名使用合成样本做功能测试。

## 存储与恢复边界

- 每个快照有自己的 `manifest` 和 `data.pack`。清单记录路径、文件 ID、新增文件的块列表和新增块的位置，块可引用旧快照的数据包。**不能手动删除单个快照目录**。使用 `delete` 和 `gc` 管理生命周期。打开库会读取全部清单，索引内存和文件描述符随库增长。
- `list` 输出每份快照新增的数据包字节。`stats` 的 `logical_bytes` 跨快照累加，每份快照内硬链接只算一次。`unique_bytes` 为去重后压缩前的原始块总长，`pack_bytes` 为压缩后数据包总长，`allocated_bytes` 包含已发布目录、标记、清单和数据包实际分配的空间。
- 写入用独占文件锁，读取用共享锁。快照先在同一文件系统的临时目录写入并同步，再以禁止覆盖的重命名发布。中断残留的 `.stage-*` 目录会被忽略。源目录在读前、读后检查 inode 和时间等属性，仍无法提供文件系统级一致性快照。
- `verify [名称]` 校验块和重建后的整文件哈希。恢复到临时目录时同样校验，通过后再发布。只在可信的本机目录和库上使用。内容未加密，校验和用于检测意外损坏。
- 恢复文件和目录的普通权限位与 mtime，重建原有硬链接。原本独立的同内容文件恢复后仍可独立编辑。只接受受限的相对符号链接，拒绝指向树外的链接和特殊文件。暂不保留属主、ACL、扩展属性、稀疏布局、特殊权限位或符号链接时间戳。

运行 `cargo test --release --locked -p open-cas` 验证命令行、分块和并发逻辑。构建 release 二进制后运行 `python3 crates/cas/test_integrate.py -v` 验证接入脚本。
