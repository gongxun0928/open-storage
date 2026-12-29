# 用一份 Manifest 发布一批编译产物

2026-12-26。适合缓存一组需要一起读的编译产物。一个名字指向一个已发布的构建。上传期间，读者只能打开上一个完整版本。每个文件需要立即独立可见时，继续用 [PutObject](open-native-slots.md)。

2026-12-29 更新。CLI 现在最多并发上传 8 批，按清单顺序提交回执。整包恢复使用 `ReadBatch`，每批最多 32 个文件、正文合计最多 2 MiB，并发上限 16 批。只有服务端返回 `Unimplemented` 时才回退到逐项 `Read`。两条路径都会核对长度和 SHA-256。见[当前实现的六轮对照](open-native-perf.md)。

## 写入与读取

沿用 [Native P0](open-native-p0.md) 的单个 MetaStore Raft 组、一个 DataNode 和一个 v3 卷。构建名与普通对象键分开。成功的新构建只提交两条应用层 Raft 提案，分别用于登记和发布。卷的同步写批次独立计数。

1. **登记整份清单。** `BeginBuild` 接收构建 UUID、名称、预期 revision，以及按 UTF-8 路径字节严格递增的文件列表。每项包含独立的分配 ID、相对路径、长度和 SHA-256。成员的对象 revision 固定为 0。清单摘要绑定构建参数、数量和每一项。首次申请在同一条日志内检查名称版本和所有分配 ID，再写入 Pending、成员记录、有序 ID 列表与反向归属。重复申请相同 UUID 必须有相同摘要，只有 Pending 会签发写凭证。
2. **上传正文。** 客户端凭授权直接调用 DataNode 的 `Seal` 或 `SealBuildBatch`。批量接口先验证凭证与成员身份，预留队列空间，再交给原有的卷写线程。一个 RPC 最多 32 个文件且正文总和至多 2 MiB。卷仍按自身批上限和字节预算拆分或合并，写入同步后才能签回执。批内失败可能留下已落盘的成员，客户端不能据此推断整批回滚。构建成员不能通过普通 `CompletePut` 提前发布。
3. **切换版本。** 客户端把回执按原清单顺序交给 `CommitBuild`。Leader 验证每份回执的签名、用途、卷会话、成员类型、块摘要并重算清单摘要。提交给 Raft 的命令只含会话、构建 ID 和摘要。状态机复核当前挂载、登记摘要和名称版本条件，原子写入 Published 与新指针。0 表示只新建，成功后 revision 加一。竞争同一版本的两个 Pending 最多一个成功，另一个记录为 Rejected。条件已经失效的新登记直接被拒绝。
4. **按一个版本读。** `OpenBuild` 经线性一致读取得当前指针，核对有序成员、归属和摘要，为这次打开的所有文件返回读凭证。后续覆盖不改变已打开的文件集合。重挂后旧凭证失效，需要重新打开。逐次独立调用 `build-get` 可能跨版本，整包恢复只调用一次 `OpenBuild`。

[协议](../crates/proto/proto/native.proto) · [清单校验](../crates/proto/src/native.rs) · [状态机](../crates/metastore/src/native/build.rs) · [服务端验证](../crates/metastore/src/native/service.rs) · [卷写入口](../crates/datanode/src/lib.rs)

## 失败、取消和重挂

| 现象 | 处理 |
| --- | --- |
| Begin 或 Commit 回包丢失 | 保留原 UUID，先用 `GetBuild` 查询。未知结果不能当成功或失败。gRPC 成功返回也须检查 phase，只有 Published 代表该构建曾经发布，当前指针可能已前进 |
| 回执缺少、重复、调序、伪造或来自不同清单 | 不切换指针。仍在当前会话的 Pending 可由调用方补齐正确回执或明确取消 |
| 取消和提交交错 | `AbortBuild` 校验 ID 与摘要，只有 Pending 能转为 Cancelled。已决状态不可逆，按实际返回状态处理 |
| DataNode 重启 | 按[重挂流程](open-native-p0.md)隔离旧持有者并推进挂载代次。旧 Pending 投影为 Cancelled，旧回执不得发布。冻结期间从构建逐个核对成员，再按每个成员的归属投影卷清单。缺失已发布成员须拒绝上线 |

**空间与故障边界。** 构建登记和成员元数据写入、凭证流量、提交验签、打开清单都随文件数增长。重挂还需核对历史构建。覆盖后的旧版仍受保护，取消也不会立刻收回授权已写入的空间。迟到的授权在同一挂载内可能留下不可发布的正文。尚未接入租约、逻辑退休和后台 GC，没有跨构建内容复用。限可信本机、单数据副本、可重建的实验数据。未验证设备掉电和跨机故障，禁止托管唯一副本。

## 本机试用

先按[启动说明](open-native-p0.md)编译和配置身份，在全新私有临时目录 `$root` 启动 MetaStore 并生成挂载凭证。用下列命令启动唯一的 DataNode，最后一个参数将卷写批上限从默认 1 调到 8。客户端另开终端，沿用同一路径和客户端凭证。

```sh
target/release/native-data "$root/volume" 127.0.0.1:9200 127.0.0.1:9100 8 < "$root/mount.pb"
```

```sh
ctl=target/release/examples/native_ctl
meta=127.0.0.1:9100
data=127.0.0.1:9200
mkdir -p "$root/artifacts/deps"
printf 'pub fn add(a:i32,b:i32)->i32 {a+b}\n' > "$root/example.rs"
rustc --crate-type=lib --emit=metadata,dep-info --out-dir "$root/artifacts/deps" "$root/example.rs"
id=$(python3 -c 'import uuid; print(uuid.uuid4())')
"$ctl" "$meta" build-put "$data" cargo/debug 0 "$id" "$root/artifacts"
"$ctl" "$meta" build-status "$id"
"$ctl" "$meta" build-list cargo/debug
"$ctl" "$meta" build-get "$data" cargo/debug deps/libexample.rmeta > "$root/copy.rmeta"
"$ctl" "$meta" build-restore "$data" cargo/debug "$root/restored"
diff -r "$root/artifacts" "$root/restored"
```

也可以手动分开暂存和发布。二进制回执只保存在私有目录，不能写进日志。以下操作以第一个版本为前提。

```sh
umask 077
next=$(python3 -c 'import uuid; print(uuid.uuid4())')
printf 'second' > "$root/artifacts/version"
"$ctl" "$meta" build-stage "$data" cargo/debug 1 "$next" "$root/artifacts" > "$root/commit.pb"
"$ctl" "$meta" build-status "$next"
"$ctl" "$meta" build-commit < "$root/commit.pb"
```

若决定放弃，在提交前执行 `"$ctl" "$meta" build-abort "$next"`。查看返回的实际终态。

[CLI](../crates/proto/examples/native_ctl/build.rs) 只处理静止、可信目录中的 1–2,048 个普通文件，单文件 1 字节至 2 MiB，相对路径 1–1,024 字节。扫描时计算摘要，上传时重读并检查文件。不会保存空目录、权限和时间戳，拒绝符号链接、空文件、超限文件与不规范路径。恢复目标必须是可信父目录下的新目录，恢复失败可能留下部分本地文件。这里验证的是存储端版本原子性。整个 Cargo `target` 的采集、缓存命中判定和本地原子安装尚未实现。

## 2026-12-26 的 4 KiB 文件实测

**建议在本机构建缓存实验中使用批量上传，DataNode 批上限设为 8。普通对象服务保留默认 1。** 8 路并发和卷批上限 8 时，1,024 个文件的整批耗时下降 34.1%，吞吐提高 51.8%。同样的 8 路并发若固定卷批上限为 1，吞吐只提高 7.9%，逐文件 Seal 甚至略快于批量上传。相对本轮最快的逐对象组合（8 路、上限 1），最快构建组合的吞吐提高 37.6%，这个比较同时改变了协议和卷批上限。

三种模式都要等所有文件发布完成才停表。逐对象允许提前读部分文件，构建只在最后一起可见。以 1,024 个文件为例，客户端调用数包括领取凭证。

| CSV 模式 | 写入路径 | 客户端 RPC | 额外的内部发布 RPC |
| --- | --- | ---: | ---: |
| `individual` | 逐对象预领 32，剩 8 时提前补充，逐个 PutObject | 1,056 | 1,024 |
| `manifest` | 登记一次，每个文件单独 Seal，发布一次 | 1,026 | 0 |
| `batch32` | 登记一次，每次最多 32 个文件，发布一次 | 34 | 0 |

每列为六轮中位数。三列时间单位均为毫秒。D 为每次卷写入可合并的文件数上限。最后一列按批量与逐对象的文件吞吐计算。

| 并发 | D | 文件数 | 逐对象 | 清单逐传 | 清单批传 | 逐对象文件/s | 批传文件/s | 吞吐比 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 1 | 1,024 | 638.8 | 230.5 | 125.8 | 1,603 | 8,141 | 5.08× |
| 1 | 8 | 1,024 | 637.0 | 230.6 | 102.2 | 1,608 | 10,024 | 6.24× |
| 8 | 1 | 1,024 | 118.7 | 108.3 | 109.9 | 8,629 | 9,315 | 1.08× |
| 8 | 8 | 1,024 | 130.9 | 95.1 | 86.2 | 7,822 | 11,878 | 1.52× |
| 8 | 8 | 256 | 34.3 | 25.0 | 23.4 | 7,471 | 10,941 | 1.46× |
| 8 | 8 | 2,048 | 259.5 | 188.9 | 171.0 | 7,892 | 11,975 | 1.52× |

8 路、D=8、1,024 个文件时，批传登记耗时 14.3 ms，正文阶段 64.8 ms，最终发布 7.1 ms。正文阶段约占 75%，里面包含 gRPC、校验、排队和卷写入。卷成功写批次中位数从逐对象的 641.5 降至清单逐传的 260.5，再降至批传的 128。Raft 提案中位数分别为 494.5、2 和 2。提案计数只含本次应用写入，不能据此推算实际磁盘同步次数。批次与提案的半数来自偶数轮的中位数。

只有一个上传任务时，即使 D=1，批传也能在相同的 1,024 个卷写批次下把耗时从 638.8 ms 降到 125.8 ms。数值来自当时的基准客户端。

### 复现和范围

[基准客户端](../crates/metastore/examples/native_p0.rs) · [108 条原始记录](open-native-build.csv) · [专项测试](../crates/metastore/src/tests/native_p0/build.rs) · [独立进程验证](../scripts/test_native_process.py)

```sh
cargo build --release --locked -p open-metastore --example native_p0
out=$(mktemp -d "$PWD/target/native-build.XXXXXXXX")
for i in 1 2 3 4 5 6; do
  timeout 90s taskset -c 2-9 target/release/examples/native_p0 "$out" "$i" build > "$out/build$i.csv" || exit 1
done
```

- 本机 Intel Xeon Gold 5218R，Linux XFS/NVMe，CPU 2–9，6 个 Tokio 工作线程。单进程回环 gRPC，客户端任务共享连接。单投票节点、MetaStore 自然合批上限 8、一个 DataNode、一个 v3 卷和一个 ACTIVE。每个样本新建目录、服务与卷。六轮轮换场景和三种模式的执行顺序。
- 共写入 115,200 个 4 KiB 文件。计时含全部写入 RPC、首次领用和补充、清单摘要、回执排序、同步等待及发布。输入已按路径排序并预先生成正文和文件摘要。计时不含编译、目录扫描、输入摘要计算、服务启动、挂载、建连和事后读回。每个样本计时后都打开并逐文件核对内容。`individual` 的所有阶段都在 `upload_ns` 内完成。三个独立阶段的中位数相加不一定等于整批中位数。
- 没有控制冷缓存，未覆盖换段、长期 GC、多机吞吐或真实 Cargo 命中率。三个投票节点的测试只验证同机切主时已发布版本与在途构建的处理。独立进程验证用 rustc 生成元数据和依赖文件，发布第一版、暂存另一版后向 DataNode 发送 SIGKILL，正常重启 MetaStore 并推进挂载代次，确认未提交构建取消，整包恢复并逐件比对，再验证取消和条件覆盖。
