# Rust 工作区的自动归档与恢复

`cargo cas auto` 只在需要时恢复私有 target。默认只在构建成功后记录状态。可选的 `--share-deps` 会在第一次符合条件的构建后同步保存一份第三方依赖快照，供新 worktree 使用。对照[原有的逐次保存模式](../cargo.md)，两者可以同时使用。相同项目若分别调用普通 Cargo 和 auto，会在项目目录和管理目录各保留一套产物。

## 在项目里启用

从 Open Storage 根目录执行一次 `cargo install --locked --path crates/cas --bin cargo-cas`。以下命令在要启用的 Rust 工作区内执行。

```bash
cargo cas enable --idle 24h --evict
cargo cas auto build
cargo cas auto check
cargo cas auto test --lib
cargo cas status --json
cargo cas sweep --dry-run
cargo cas pin
cargo cas unpin
```

- 默认不删除目录。`--evict` 允许归档并移除整个私有 target。另行开启 `--prune-missing` 时，已消失工作区的私有缓存可以在宽限期后直接清理。启用 `--max-size` 后，超额时也可清理增量缓存。空闲时间支持 s、m、h、d，默认 24h。再次执行 enable 会重设该仓库的策略，单独执行 `cargo cas enable` 可以关闭自动回收。pin 只保护当前 worktree。受管目录与库同级，默认位于 `$XDG_DATA_HOME/open-storage/.cargo.managed/targets`，未设置 XDG 时使用 `~/.local/share`。使用 `--store` 或 `OPEN_CAS_STORE` 时保持路径一致。
- 每个工作区的规范路径、文件系统设备号和目录 inode 决定独立的可写目录。Git 同仓库、同一相对工作区路径的 worktree 共用策略。第一次创建目录前执行 Cargo metadata。从工作区根目录再次显式执行 auto 时跳过 metadata 查询。PATH 代理仍会通过 metadata 检查目录配置。没有登记过的仓库需要显式 enable。
- 这是 [Cargo 外部子命令](https://doc.rust-lang.org/cargo/reference/external-tools.html#custom-subcommands)。保留 sccache、Cargo 的输出和退出码，支持 build、check、test、clippy、bench。默认情况下普通 `cargo build` 和 IDE 仍使用原 Cargo。启用下文的 PATH 代理后，可直接调用普通构建命令。不要让其他工具直接写入受管目录。请从项目目录启动，auto 拒绝显式 target 路径、--manifest-path、--config 和外部 target 环境变量。首次发现工作区时会拒绝单独的 build-dir。
- status 给出目录、状态、快照及空闲策略。库里的快照仍占空间。归档新版本时会将上一个快照标为已删除，批量回收无引用数据使用 `cargo cas gc`。维护需要额外临时空间。

## 用普通 Cargo 命令接入

这是 Linux 上的可选实验。先从 open-storage 根目录安装本次的 `cargo-cas`。再在可信的 Rust 项目根目录启用。下面的项目配置用于 curvine-max 的本地开发，不适合原生库打包任务。

```bash
# open-storage
cargo install --locked --path crates/cas --bin cargo-cas

# curvine-max，使用用户自己的可写目录
export OPEN_CAS_STORE="$HOME/.local/share/open-storage/cargo"
export CAS_BIN="$HOME/.local/share/open-storage/cargo-bin"
cargo cas setup --bin-dir "$CAS_BIN"
cargo cas enable --transparent --share-incremental --coalesce \
  --share-native --deterministic-assets curvine_pd=curvine-pd/console/public \
  --background-deps --rededup --max-size 50GiB --linker build/static-link-wrapper.sh
export PATH="$CAS_BIN:$PATH"

cargo build --locked -p curvine-server --bin curvine-server
cargo cas wait-deps
cargo cas status --json
cargo metadata --format-version=1 --no-deps
```

其他 Rust 项目可以从 `cargo cas enable --transparent --share-active --background-deps` 开始。每次 enable 都替换仓库策略。新 worktree 共用同一个 Git 公共目录和策略。将 PATH 和 OPEN_CAS_STORE 传给 T3 Code、Codex 或 IDE 启动的构建进程。agent 的隔离环境需要能写入该库。直接指定绝对 Cargo 路径或另设 target 的工具会绕过代理。这里验证了命令行和 IDE 常用参数，未测试具体 IDE 或 agent 的完整会话。

- **目录。** 代理用 `CARGO_BUILD_BUILD_DIR` 指向各树的私有中间目录。最终程序留在项目的 `target/debug` 或 `target/release`。用 metadata 的 `build_directory` 和 `target_directory` 查看两者。原有项目 target 不迁移，已有中间文件可能继续占空间。自动回收只处理私有目录。建议让存储库和项目在同一文件系统。
- **范围。** 只接管启用该策略的 Cargo 1.98 工作区。支持 build、check、test、bench、clippy、run、clean、metadata 和 b、c、t、r。可传工作区根清单的 `--manifest-path`。不认识的命令、CI、显式目录覆盖、单独的构建目录、其他清单和 `--config` 交给原 Cargo。保留 rustup 的 `+1.98` 选择、标准输出及已有的 rustc wrapper。构建和运行期间仍持有本树的互斥锁，长时间运行的 test 或 run 会阻塞本树的其他受管构建。
- **退出。** 单次用 `OPEN_CAS_BYPASS=1 cargo build`。彻底退出当前 shell 的代理可以执行 `cargo cas setup --bin-dir "$CAS_BIN" --remove` 和 `hash -r`，再移除 PATH 中该段。setup 只创建独立的符号链接，不覆盖已有 cargo，也不写 shell 配置。通过代理调用 `cargo clean` 时 Cargo 可清理当前树的公开 target 和私有构建目录。快照和共享池有独立生命周期。
- **原生库。** `--share-native` 包含 `--share-active` 和 `--trim-rocksdb`。只接受 registry 的 `librocksdb-sys 0.16.0+8.10.0` 与相应的静态链接声明。发布时核对归档成员名与内容、对应 rlib 及快照，确认可从压缩快照按原始哈希读回后才移除活动目录的 `librocksdb.a`。新树可直接用已打包对象的 rlib。仅检查元数据时无需恢复。重新链接该 sys crate 时按需恢复一个私有文件，保留到下一次清理。归档和关闭共享前也会补齐。仍有恢复记录时，`cargo cas delete` 拒绝删除对应的快照。不要直接清除其底层库。依赖裸 .a 的工具、检查 inode 的脚本及 CI 应关闭此选项。
- **内嵌资源。** `--deterministic-assets CRATE=目录` 包含 `--share-local`。只对指定本地库的编译进程补充缺省的 `SOURCE_DATE_EPOCH=0`。复用时核对资源相对路径、完整文件清单及每个文件内容，拒绝链接、未知绝对输入和嵌入提供者路径的产物。需要资源原始时间时不要启用。首次切换请用新工作区验证，Cargo 已判定 fresh 的库不会因开关本身重新编译。宏未声明的输入仍由项目负责跟踪。可用 `OPEN_CAS_EXPLAIN=1 cargo build` 查看候选库为何未命中。

## 多棵活动树和已删除的工作区

以下为 [curvine-max 对照实验](p0/README.md)的完整策略。先按上节准备独立的代理目录和库。每次 enable 都会替换整个策略。只在可信、可重建的本机开发环境里开启，需要保留已删除工作区的缓存时去掉 `--prune-missing 24h`。

```bash
cargo cas enable --transparent --sticky-incremental --coalesce --share-outputs \
  --prune-missing 24h --share-native --deterministic-assets curvine_pd=curvine-pd/console/public \
  --background-deps --rededup --max-size 50GiB --linker build/static-link-wrapper.sh
cargo build --locked -p curvine-server --bin curvine-server
cargo cas wait-deps
cargo cas sweep --dry-run
```

- `--sticky-incremental` 包含 `--share-incremental`，沿用其[实验性编译参数和限制](#增量编译并发与容量预算)。首编留下的共享增量目录供后续有 dep-info 的编辑者认领。其他树第一次独立编译时建立自己的增量目录，后续沿用。与 `--coalesce` 一起使用时，如果原编辑者正在构建，尚无个人增量目录的树可以短暂让出编译机会，最多尝试 20 次、每次睡眠 2 毫秒。等待在途编译结束另计。首次分叉仍有冷编成本，目录被回收后需要重新预热。用 `OPEN_CAS_TIMINGS=1 cargo build` 查看实际经过 wrapper 的本地库会话、准备、等待、查找和 rustc 耗时。单位为微秒，gate_us 含计算输入和竞争等待，hit 表示校验后直接复用。
- `--share-outputs` 包含 `--share-local`。按 debug 和 release 分开，在首次成功且有候选文件的 build 后处理 Cargo 报告的本地库 rlib 与 registry 构建脚本的两个可执行文件名。核对路径、文件类型、链接数、权限和内容，拒绝时间更新的供体。只读硬链接直接连到其他树的已有文件。可用 `linked_local`、`linked_scripts` 和 `output_bytes` 检查结果。脚本输出、工作区 rmeta、最终程序及可写增量文件均不加入。重编前由 wrapper 解除本树的链接，后续编辑不逐次重新去重。停止共享后，下一次受管构建会将剩余只读文件私有化。请勿直接改权限、写入私有目录或用其他构建工具绕过 wrapper，硬链接没有通用写时复制能力。
- `--prune-missing 24h` 从首次实际 sweep 确认工作区不存在或同路径目录身份已改变开始计时。要求父目录的设备与 inode 未变，源目录重新出现会重置计时。迁走目录也会使原路径消失，需保留时先 pin。成功构建可触发后台 sweep，空闲时可定时运行 `cargo cas sweep`。dry-run 不启动计时。只删除已登记、标记为构建缓存且身份相符的私有目录和相关记录，不会为它新建快照。跳过加锁、pin、发布中、失败或已有关联快照的树。保留源码、公开 target、压缩快照、共享增量目录和小型登记信息。容量预算另行生效，可能先回收部分增量目录。此选项适合临时 worktree，生产环境不要用测试用的零宽限期。

## 空闲调度与资源限制

启用回收后，每次 auto 启动都会尝试触发一次异步检查，同一库每分钟至多一次。在没有后续构建的机器上，可以让用户级 systemd 每 15 分钟执行 `cargo cas sweep`。从 Open Storage 根目录安装下列可选单元，示例假设使用默认仓库位置及默认 Cargo 安装目录。

```bash
mkdir -p ~/.config/systemd/user
cp -n crates/cas/systemd/cargo-cas-sweep.{service,timer} ~/.config/systemd/user/
systemctl --user daemon-reload
systemctl --user enable --now cargo-cas-sweep.timer
```

- [服务](../systemd/cargo-cas-sweep.service)配置低优先级和 200% CPU 配额。[定时器](../systemd/cargo-cas-sweep.timer)只在用户级 systemd 运行期间调度。自定义路径需要同步修改服务的 ExecStart 和 --store。可用 `systemctl --user disable --now cargo-cas-sweep.timer` 停止定时调度。没有用户级 systemd 也能使用构建触发的检查和手动 sweep。
- 空闲从上次构建结束计算，先处理最久未用的目录。失败、中断、固定、未到期或正忙的目录不会自动归档。显式 `cargo cas sweep --dry-run` 仅列出候选。手动执行 `cargo cas sweep` 使用同一策略。
- 恢复默认 4 个线程，回收默认 2 个。可用 `cargo cas --jobs 2 auto build -j 12` 分别设置恢复和 Cargo 的并行度。同一用户和 Linux 网络命名空间内，每个文件系统设备最多一个受管恢复或回收任务，回收遇忙跳过，恢复等待最多 600 秒。该限制不覆盖独立的手工快照、GC 以及其他程序。线程限制不能限制每秒写入的字节数。
- 恢复前要求可用空间至少为原始快照逻辑字节的 1.2 倍再加 512 MiB。最后一项可通过 enable 的 --reserve-mib 调整。检查无法阻止其他程序同时占用磁盘。恢复失败会保留原快照，原生 Cargo 不会接着写入一个半成品。

## 目录安全和故障恢复

每棵树有独立的目录锁，覆盖恢复以及 Cargo 子进程的整个生命周期。Cargo 继承锁，包装进程意外退出也不会立即解除保护。不同工作区可以同时编译。使用同一目录的两个命令会串行执行。

sweep 在持锁时重新核对目录身份、构建结果和 Cargo 标记。先做全量哈希、去重和 CDC + Zstd 压缩，重开快照校验，再将目录改名为 retiring 并复核文件。保存新快照指针和原目录身份后才删除该副本。中断时，若新指针尚未提交，下次进入会移回旧目录。若新指针已提交，恢复前会重新验证快照并清理残留副本。恢复使用临时目录和禁止覆盖的原子改名。请只使用可信本地库。该机制面向可以重建的编译缓存，无法代替源码或业务数据备份。

## curvine-max 的跨 worktree 编译环境

对于已确认不依赖自身位置的链接脚本，可以显式指定工作区相对路径。以下为 Linux x86_64 示例。

```bash
cargo cas enable --share-deps --idle 24h --evict --linker build/static-link-wrapper.sh
cargo cas auto build -p curvine-server --bin curvine-server
```

链接脚本以内容哈希存放到独立目录。每次启动会检查内容，修改脚本会自动切换到新路径。默认使用 rustc 的主机架构，可通过 --linker-target 指定目标。已有显式链接器环境变量会报冲突。其他构建配置和编译参数仍由 Cargo 管理。仅使用 `--share-deps` 时，各 worktree 共享库中的相同数据和已有的 sccache，活动 target 的文件互相独立。

## 让新 worktree 复用第三方依赖

在同一个可信 Git 仓库里执行一次 `cargo cas enable --share-deps`，其他 worktree 使用同一份策略和同一个库。上面的 curvine-max 示例同时启用空闲回收。若只想加速新工作区，省略 `--evict` 即可。从工作区根目录执行同一条 `cargo cas auto build` 命令。已有的受管目录也可以贡献依赖，普通 Cargo 的项目内 target 不会被接管。详见[三组实测](deps/README.md)。

- 开始复用时需要已有 Cargo.lock。如果首轮由 Cargo 生成锁文件，将在下次符合条件的构建中尝试发布。默认输出和 `--message-format=json` 都支持。首次 `auto build` 或 `auto check` 成功后，这棵树就回到常规增量构建。建议先运行最常用的构建命令。新树首次 check 优先查 build 快照，没有时再查独立的 check 快照。test、bench、run 或 clippy 可以恢复已有的 build 快照，不发布依赖。已存在的目录不会合并其他快照。
- 查找范围由仓库和相对工作区路径、锁文件、根清单、Cargo 配置、工具链、编译参数、部分环境变量和受管链接器决定。并行度和 JSON 输出选项不参与区分。切换配置和特性可能产生独立快照。包及二进制选择不再区分依赖快照，缺少的单元由 Cargo 补编。新版首次使用时会生成新的 v2 依赖键。没有匹配项时按常规编译，成功后同步发布。库出错时仅警告，保留 Cargo 自身的构建结果。
- 只收录 Cargo 在本次构建报告中列出的 registry 库、过程宏、构建脚本、输出目录和对应指纹。当前支持默认主机的 debug 和 release 目录布局。排除 path、Git 依赖、工作区二进制和 incremental。过去的[整树迁移实验](README.md)曾使版本脚本继续跟踪原树的 Git HEAD，现在版本脚本在新工作区重建。
- 新目录命中后，CAS 解压并校验数据，再将独立副本交给 Cargo。没有跨目录可写硬链接。Cargo 仍按正常指纹规则决定重编范围。例如，若每棵树各有一份 vendor 目录，Cargo 可能因依赖源码路径变化而重建。已有活动 target 不会被覆盖。恢复同一棵树时优先使用它自己的归档。依赖快照使用相同的设备并发限制、恢复空间检查和 CAS 数据块，使用 `--jobs` 控制读写线程数。
- 只在信任构建脚本、依赖和本地库时开启。第三方脚本可能嵌入绝对路径或读取 Cargo 未跟踪的环境和系统库，无法保证所有依赖可迁移。关键环境变化后建议清掉相应的依赖快照并从新目录构建。再次 enable 时去掉 `--share-deps` 会停止使用依赖快照。旧快照会保留，可用 `cargo cas list` 查看，按名称执行 `cargo cas delete deps-…` 和 `cargo cas gc` 回收。

## 恢复阶段的资源实测

2026-12-30，本机 NVMe XFS、Xeon Gold 5218R，限制为逻辑 CPU 0–39。在本地 main 的 `770ca09da` 上重新编译 curvine-server，依次修改命令行、Worker、共享配置，再修改一次命令行。使用独立库保存一份 CDC + Zstd 快照，库占 1.43 GiB。此处只计恢复，未计编译。六次恢复的服务端二进制均与归档前逐字节相同。

| 恢复线程 | 冷读耗时 | 冷读平均占核 | 热读耗时 | 热读平均占核 | 进程最高 RSS |
| ---: | ---: | ---: | ---: | ---: | ---: |
| 2 | 9.98 s | 1.67 | 7.96 s | 1.94 | 21.7 MiB |
| 4 | 5.10 s | 3.26 | 5.26 s | 3.03 | 22.8 MiB |
| 12 | 3.29 s | 4.95 | 2.72 s | 5.78 | 27.8 MiB |

- 每格一次。冷读前只对实验库文件调用 POSIX_FADV_DONTNEED，热读前完整预读。冷读进程读取约 1.43 GiB，热读的存储层读取为零。每次写入计数约 6.65 GiB。测量采用 [Linux 资源统计](https://man7.org/linux/man-pages/man2/getrusage.2.html) 和 [内核块计数单位](https://github.com/torvalds/linux/blob/v5.14/include/linux/task_io_accounting_ops.h)，不等于 SSD 内部的实际闪存写入。平均占核是进程 CPU 秒数除以墙钟时间，RSS 不包含系统页缓存。
- 临时目录校验成功后原子改名，无需再复制一遍。恢复结果占 6.65 GiB。每 10 ms 采样整个文件系统剩余空间，相对开始时的峰值下降为 6.96–7.28 GiB，可能含其他进程和 XFS 预分配，不能当成进程独占的精确峰值。建议本样本至少额外预留 8 GiB，再加下一次编译的增长空间。压缩库仍然保留。
- 命令返回后另行遍历普通文件并逐个 fsync 耗时 4.18–4.94 秒。这是额外主动同步实验，包含遍历和系统调用开销。正常 Cargo 无需等待该步骤，但内核回写仍有可能与编译争用磁盘。
- 初始建议为交互恢复 4 线程，后台归档 2 线程，每块盘同时最多一个恢复或回收任务。只调线程数无法减少总写入量，切换频繁的 worktree 应固定在线。对经常同时编译的机器需要另测混合负载。

[六次记录](restore.csv) · [复跑脚本](../bench_restore.py)。使用与[多 worktree 实验](README.md)相同的本地依赖和工具链，预留足够的临时空间。脚本在临时副本运行，六次恢复合计会产生约 40 GiB 的写入计数，另有首次编译和打包。

```bash
cargo build --locked --release -p open-cas --bin cargo-cas
export PATH="$PWD/target/release:$PATH"
taskset -c 0-39 python3 -B crates/cas/bench_restore.py /path/to/curvine-max target/restore-results
```

## 活动 target 共享

在同一个可信仓库的一个工作区根目录执行一次 enable。下例适用于 curvine-max。其他项目没有可迁移的链接脚本时省略 `--linker`。

```bash
cargo cas enable --share-active --linker build/static-link-wrapper.sh
cargo cas auto build --locked -p curvine-server --bin curvine-server
cargo cas status --json
```

在其他 worktree 的根目录运行相同的 `cargo cas auto build` 命令。默认关闭共享。启用后包含 `--share-deps`，可另行指定 `--evict` 和 `--idle`。如果只运行普通 Cargo，项目内原来的 target 会继续独立存在，占用也不会自动减少。

- 首次成功发布依赖快照后，[共享池](../src/bin/cargo_cas/active.rs)只接收 Cargo 报告的 registry 依赖，限制在 debug 或 release 下 deps 目录内带编译哈希的 .rlib、.rmeta 和过程宏 .so。文件必须是内容、权限和纳秒修改时间与快照相符的普通文件。私有、单链接的首份文件直接加入同仓库的池，并去掉写权限。原生 .a、.o、构建脚本输出、指纹、incremental、本地 crate 和最终程序保持私有。
- 新目录恢复时先核对池文件的 BLAKE3、只读权限和时间，匹配后直接硬链接，命中部分跳过解压和写入。未命中时从压缩包读回。已归档工作区优先恢复自己的快照，仅重新链接仍与原共享清单完全一致的只读文件。恢复空间预检仍按完整逻辑大小计算。已有目录不会被依赖快照覆盖，只有与快照完全匹配的文件有机会加入池。
- [Rust wrapper](../src/bin/cargo_cas/wrapper.rs)按 rustc 的输出目录、crate 名、编译后缀和 emit 参数识别将完整重建的文件。检查登记信息、路径和 inode 后只移除本树的输出链接，随后执行原 wrapper 或 rustc。其他树保留原文件。默认让已重新编译的文件保持独立。可用下文的 `--rededup` 再次共享相同输出。可使用现有 sccache、环境变量和常见的 `build.rustc-wrapper` 配置。配置包含 include 且无法确定 wrapper 时回退到私有文件，必要时显式设置 `RUSTC_WRAPPER`。
- 只在信任同一用户下的源码、构建脚本、依赖和工具时使用。硬链接共享 inode，文件所有者仍能改权限，已有可写句柄也不会失效。wrapper 只处理已识别的编译输出，无法隔离任意脚本、chmod、原地写和共享映射。不要让 IDE 或其他程序直接写入受管目录。需要任意写入隔离的项目应保留独立副本。
- 再次执行 `cargo cas enable --share-deps` 可退出物理共享并保留压缩依赖复用。要继续使用链接脚本或自动回收，须同时传入原有参数。各工作区在下一次 `auto` 时独立复制尚在共享的文件并恢复写权限，请预留空间。非预演的 `sweep`、`gc` 和 `compact` 可清理只剩池内一个链接的对象。压缩快照单独管理。

`status --json` 中的 `share_active` 表示策略已经开启。实际共享数见构建标准错误中的 `active_published`、`active_linked` 和 `active_linked_bytes`。统计物理空间时对管理目录的共同父目录做一次 du，另外加上压缩库。各树分别测量再相加会重复计费。见[实测与复跑方法](hot/README.md)。

## 本地库复用与后台发布

以下四项都需要显式启用。curvine-max 在可信的工作区根目录执行一次配置，此后各 worktree 使用相同的 auto 命令。其他项目应省略项目专用的链接脚本。示例保留活动目录，若还需自动归档，请在 enable 时同时指定 `--evict --idle 24h`。

```bash
cargo cas enable --share-local --background-deps --trim-rocksdb --rededup \
  --linker build/static-link-wrapper.sh
cargo cas auto build --locked -p curvine-server --bin curvine-server
cargo cas status --json
```

| 开关 | 何时工作 | 行为与限制 |
| --- | --- | --- |
| `--share-local` | 从工作区根目录运行 auto build 或 check，Cargo 要调用 rustc 时 | 包含 `--share-active`。工作区普通库按实际编译输入复用。命中后校验并复制库文件到当前树，重写当前树的 dep-info。保留独立的 Cargo 指纹和可写目录。 |
| `--background-deps` | 首次成功构建有可发布的依赖时 | 包含 `--share-deps`。单独进程持有该树的排他锁，在后台发布压缩依赖快照。需要这份快照的新树或再次构建原树可能等待。 |
| `--trim-rocksdb` | 成功构建后，能看到 Cargo 报告的 registry 版 librocksdb-sys 输出时 | 对 GNU ar 普通归档逐项核对文件名、大小和全部字节。整组通过才删除重复的单链接 .o 文件，保留 librocksdb.a。工具缺失、格式不符、缺失或额外成员均跳过。 |
| `--rededup` | 成功重编已共享的 registry 库后 | 包含 `--share-active`。构建前只核对登记文件的元数据。构建后只对 Cargo 报告为已重编的候选做内容校验。文件内容和权限相符才重新链接原池对象，沿用其较早的 mtime。 |

**后台任务。** 若要等到第一次发布完成，在原工作区运行 `cargo cas wait-deps`。可以在 status 的 `deps_pending` 字段查看待处理任务，日志路径由 `deps_background` 旁的 `log` 给出。任务清单保存在目标目录的上级目录。进程异常退出时，后续 wait-deps 或 auto 可以在取得锁后继续处理。后台进程完成任务就退出。新树第一次运行时会等待同策略下已排队的发布。未开启 `--coalesce` 时，两棵树在任何快照排队前就同时从空缓存启动，仍可能各自编译依赖。发布减少的是前台等待，压缩本身仍耗费 CPU 和磁盘带宽。

**哪些文件可以复用。** [本地库实现](../src/bin/cargo_cas/local.rs)核对编译器、wrapper、实际编译参数、工作区及包清单、锁文件和 extern 输入内容。记录来自 rustc dep-info 的源码与环境依赖。对路径敏感的输入、未知格式、工作区外的普通源码以及校验不通过的文件，交给原有编译链处理。只对明确列出的输出启用。过程宏、最终二进制、build.rs 本身及其执行结果由当前树生成。允许在本树运行脚本后，按字面量 include! 引用的生成 Rust 源码逐字节相符时复用相应库。直接使用 OUT_DIR 作为运行时路径的代码会跳过。

**空间与时延。** 本地库索引只记录提供者和内容摘要。来源已归档、被清理或产物被覆盖时，其他树仍可作为来源。如果没有可用来源则正常编译。索引不额外保存完整的库文件。多个本地库副本不会共享可写 inode。仅开启 `--share-local` 时，命中不会复制 rustc 增量目录，因此第一次修改刚复用的库可能变慢。需要频繁修改大型 crate 的长驻工作区可以只用 `--share-active` 加其他三个开关。

**信任范围。** 只在信任构建工具和所有项目代码的本机启用。自定义宏、编译包装器或系统工具可能读取 rustc 没有记录的输入。普通库使用路径映射，调试器可能需要从工作区根目录启动。不要把未跟踪的外部配置、路径敏感的构建或互不信任的仓库放入同一复用流程。要关闭某项功能，重新执行 enable 并保留其他所需开关。详情见[实测与正确性检查](units/README.md)。

## 增量编译、并发与容量预算

在可信仓库的工作区根目录执行一次。其他项目没有这个链接脚本时，去掉最后一行的 `--linker` 参数。

```bash
cargo cas enable --share-incremental --coalesce --max-size 50GiB \
  --background-deps --rededup --trim-rocksdb \
  --linker build/static-link-wrapper.sh
cargo cas auto build --locked -p curvine-server --bin curvine-server
cargo cas status --json
cargo cas sweep --dry-run
```

三个选项可以分开使用。再次执行 enable 会替换整个策略。旧的 Cargo 指纹仍然有效，已有工作区要等下次实际编译对应的库才会生成共享增量缓存。

- **`--share-incremental`** 包含 `--share-local`。在符合条件的普通工作区库上，把 rustc 自己的增量会话放在同仓库共享目录。编译器、参数、目标和依赖路径共同区分会话，依赖内容变化由 rustc 做增量检查。直接复用编译产物仍须校验依赖内容、源码、环境和输出。命中时不复制增量目录，修改时由 rustc 读取上次留下的会话。不会把其他树的可写 target 直接链接过来。
- **实验性编译参数。** 为消除工作区绝对路径差异，先探测实际 rustc，再对支持的库设置 `-Zremap-cwd-prefix=.` 和 `-Zallow-features=`，只在该次编译链设置 `RUSTC_BOOTSTRAP=<crate 名>`。从工作区根目录启动调试器。已有 bootstrap 配置、已有 -Z 选项、设置 OUT_DIR、关闭增量编译或编译器不支持时跳过共享会话。二进制、过程宏和构建脚本不使用共享会话。不希望使用实验性参数时，可只开 `--coalesce` 和原有选项。
- **`--coalesce`** 包含 `--share-local`。同一依赖快照尚不存在时，首个请求负责构建，其他请求等待其发布后重新检查。若配置了后台发布，等待可能持续到前台返回之后。已有快照时，各树按各自 Cargo 指纹决定是否重编。工作区库按编译单元加锁，等待方醒来后重新校验自己的输入和提供方文件。已有 dep-info 时按输入内容选择锁，冲突时仍会等待。不同输入同时竞争共享增量目录时，后到的编译直接使用私有增量目录。没有可用 dep-info 时仍按编译单元等待。编译失败不会发布记录。最终链接和各工作区的 Cargo 指纹依然独立。
- **计数含义。** `unit_waits` 是等待其他库编译的次数，`incremental_private` 是选择私有增量目录的次数，`local_hits` 是校验后跳过 rustc 的次数。`incremental_warm` 表示实际编译前共享或固定的私有会话目录非空，不能据此断言 rustc 复用了多少代码生成任务。
- **`--max-size 50GiB`** 给同仓库的活动 target、共享文件池、增量目录和本地库索引设置软上限。支持正整数字节及 KiB、MiB、GiB、TiB。按实际分配块计数，硬链接只计一次。压缩快照库、sccache、源码和下载缓存单独管理。成功构建后触发后台检查，每个库至多每分钟启动一次，也可用 `cargo cas sweep` 立即执行。后台结果写入管理目录的 last-sweep.log。
- **回收顺序。** 超出预算时，按最近使用时间清理闲置共享增量会话和较旧工作区的私有增量目录。共享会话与编译互斥。最近使用的树和 pin 的树保留私有目录，构建中、待发布和失败的树也会跳过。pin 不保证共享会话常驻。仅同时开启 `--evict` 时，预算仍不足才可提前归档较旧的完整 target，沿用原有快照验证和源文件复核。独立的空闲归档仍按 `--idle` 执行。无法达到预算时报告 `over_bytes`。回收会牺牲下次编辑的增量编译速度。

[同一提交对比 huacnlee/cargo](fork/README.md) · [编译与复用](../src/bin/cargo_cas/local.rs) · [容量回收](../src/bin/cargo_cas/budget.rs)
