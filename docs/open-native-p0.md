# Native P0 单组 MetaStore、DataNode 与自然合批

2026-12-29 更新。**一个 MetaStore Raft 组负责分配、发布、卷会话和回收见证。正文直达独立的 DataNode。** 当前实现使用一个桶、一块盘和一个 v3 卷。每卷默认一个 ACTIVE，可显式配置最多 8 个。仅用于本机可重建数据。External 的 Master、Worker 和 UFS 不参与这条路径。

后续[预领写入凭证与单次 PutObject](open-native-slots.md)提供两种可选路径，把分配开销分摊到多个小对象。[构建级发布](open-native-build.md)允许多个产物一起变为可见，使用独立的构建名称空间。下文写入流程与原始性能结果保留三步调用作为基线。

## 启动与验证

在仓库根目录构建。以下[独立进程测试](../scripts/test_native_process.py)生成临时凭证、地址与空目录，写入 2 MiB 随机对象，得到发布确认后向 DataNode 发 SIGKILL，正常关闭并重启 MetaStore，查询原操作、推进挂载代次、全量读回比对、条件覆盖并再次读回。进程退出试验没有模拟介质掉电。

```sh
cargo build --release --locked -p open-metastore -p open-datanode -p open-proto \
  --bin native-meta --bin native-data --example native_ctl
timeout 75s python3 -B scripts/test_native_process.py
```

手动启动时保留同一组凭证和目录。管理员、客户端、DataNode 的令牌分别为 `OS_NATIVE_ADMIN`、`OS_NATIVE_CLIENT`、`OS_NATIVE_NODE`。`OS_NATIVE_SIGNING` 是独立的共享签名密钥，至少 32 字节。四个值均应随机、非空、互异，不能与 External 内部令牌相同。只向对应进程提供所需值。地址仅限回环。各条命令按顺序在对应终端执行，前台服务保持运行。示例假设 `$root` 为新建的私有临时目录，所有终端使用同一路径。

```sh
# MetaStore 需要上述四项环境变量，两个端口分别用于 gRPC 与 Raft
target/release/native-meta "$root/meta" 127.0.0.1:9100 127.0.0.1:9101 8

# 管理员只需 ADMIN。仅在全新组注册新盘时使用 format
target/release/examples/native_ctl 127.0.0.1:9100 format > "$root/mount.pb"

# DataNode 只需 NODE 和 SIGNING。首次启动才会格式化新卷
target/release/native-data "$root/volume" 127.0.0.1:9200 127.0.0.1:9100 1 < "$root/mount.pb"

# 客户端只需 CLIENT。每次新写分配一个非零 UUID
id=$(python3 -c 'import uuid; print(uuid.uuid4())')
printf 'hello' | target/release/examples/native_ctl 127.0.0.1:9100 put 127.0.0.1:9200 demo 0 "$id"
target/release/examples/native_ctl 127.0.0.1:9100 status "$id"
target/release/examples/native_ctl 127.0.0.1:9100 get 127.0.0.1:9200 demo
```

对于多份构建清单并发写入，启动 DataNode 时可将最后一个参数 `1` 换成 `32 2`，指定每批最多 32 个对象、两个写线程。每个线程使用独立的 ACTIVE。切换线程数仍需正常推进挂载代次。旧程序不能直接打开有多个 ACTIVE 的卷。详见[并发发布实测与恢复边界](open-native-100k.md)。

`native_ctl META mount` 把当前挂载记录写到标准输出，把代次和在线状态写到标准错误。**必须先在卷外隔离旧持有者、确认介质允许重新上线。** 例如旧代次为 1 时，管理员执行 `native_ctl 127.0.0.1:9100 advance 1 > "$root/next.pb"`，再用原卷目录和新的输入文件启动 DataNode。挂载凭证只供一次交接。确认结果不明时先查状态，再隔离旧实例并推进代次，不能复用同一代次授予第二个进程。已知同步 EIO、异常残尾、盘身份可疑时保持隔离。此工具没有设备隔离和 EIO 检测基础设施。

## 从请求到可见对象

[两个 gRPC 服务](../crates/proto/proto/native.proto)分别由 [MetaStore](../crates/metastore/src/native/service.rs) 和 [DataNode](../crates/datanode/src/lib.rs) 提供。`start_native` 仅开放 NativeMeta，使用 RocksDB 和 OpenRaft，不需要 Master 配置。单组可以有多个投票节点。[本地启动器](../crates/metastore/src/bin/native-meta.rs)使用一个投票节点。组员的持久化和 RPC 编码必须一致，使用独立于 External 的数据目录。

1. **分配。** `BeginPut` 在 Raft apply 时检查在线状态、请求 ID、对象键、长度、内容摘要和预期 revision。0 表示只新建，覆盖必须给当前 revision。相同 ID 与参数返回原操作，异参拒绝。首次申请写入 Pending。P0 一个对象占一个 extent，键长 1–1,024 字节，正文 1 字节至 2 MiB。请求 UUID 同时标识上传、版本和分配，issue 固定为首次签发的挂载代次。
2. **落盘。** 客户端把写授权和正文交给 `Seal`。DataNode 验证当前会话与授权，卷验证内容并完成同步。DataNode 核对卷回执后签发带会话的证明。写授权、回执、读授权的 [HMAC 用途](../crates/proto/src/native.rs) 分离。正文和签名密钥不进 Raft。
3. **发布。** `CompletePut` 验证回执，在同一条状态机操作内复核会话、分配、摘要和版本条件，原子写入 Published 与 Head。两个竞争同一 revision 的请求最多成功一个。小对象正常路径共两次逻辑 Raft 操作。也可单独调用 `RegisterReceipt`，把已收到的回执先记为 Registered，这会增加一次提交。收到 Seal 成功时对象仍不可见。发布结果不明时用 `GetOperation` 按原 ID 查询。
4. **读取。** `Open` 经 Leader ReadIndex 读取当前 Head，返回固定不可变版本的读授权。DataNode 校验授权与会话后直读卷，[示例客户端](../crates/proto/examples/native_ctl.rs)复核长度和 SHA-256。覆盖后旧授权在当前会话仍能读旧版本。P0 保留全部已发布版本，尚无租约到期、权限撤销或历史版本回收。

### 冻结与重挂

[状态机](../crates/metastore/src/native/mod.rs)将挂载、请求记录和当前版本分别存入 `native/v1/mount`、`native/v1/ops/`、`native/v1/head/`。挂载和 `volume/v1/` 的会话、物理回收见证由同次 Raft apply 更新。快照导出和替换共用复制范围下界 `b"A"`，排除 `@` 开头的私有状态。

- `PrepareMount` 比较完整前态，在一次提交内推进代次、冻结服务并计算有序清单摘要。新盘同样先冻结。MetaStore 此时拒绝签发、发布、读路由和更新回收见证。外部必须已切断旧执行器的设备访问，这一步不能由代次替代。
- [重挂](../crates/datanode/src/mount.rs)按页拉取最多 128 条记录，验证顺序和全清单摘要。所有 Published（含被覆盖的版本）及 Registered 都要能在盘上核验。旧 Pending 和未发布的 Reserved 按代次确定为 Cancelled，涵盖写成后丢回包和从未发送两种情形。取消授权来自 MetaStore，卷内观察只用于匹配相同的终止证据。
- `open_log` 以独立清单、取消决定和卷外回收见证检查卷。缺失已登记数据、残尾、代次异常或摘要不符时拒绝上线。`ConfirmMount` 只接受仍匹配的冻结记录。旧回执不能直接发布，Registered 可用相同参数获取新授权并由新挂载重新签回执。
- 冻结时每个投票节点在 apply 中扫描全部请求，DataNode 聚合全量清单再开卷。单卷实验接受这个开销。多盘前应测量重挂峰值内存、冻结时长和对其他对象的影响。

## 自然合批如何工作

两层都没有凑批定时器。限制是每批上限。配置 8 不保证实际凑到 8 条。独立对象高并发写入可以在 `native-meta` 的三个必选参数后加 `32 2`，允许两批提案同时等待 apply。默认仍为 `8 1`。参见[独立 PUT 吞吐和时序](open-native-put-perf.md)。

| 层 | 默认与上限 | 约束 |
| --- | --- | --- |
| [MetaStore](../crates/metastore/src/native/group.rs) | 默认 8，允许 1–32，1 直接提案 | 256 项队列。Begin 和回执操作共享 Raft 日志条目，逐项读取本批之前成功的更新。条件冲突独立返回，不遗留部分写入。挂载及物理回收单独提案 |
| [DataNode](../crates/datanode/src/writer.rs) | 启动器默认 1，允许 1–512 | 每卷默认 1 个阻塞写线程，可选 1–8 个。线程共享 256 个对象和 32 MiB 正文额度，一批最多 2 MiB。普通对象由写线程验证。显式构建批先验正文，再整批入队，按批上限拆帧同步，成功后逐项签回执。客户端断开不撤回已入队写入 |

单写线程取出首项时按队列长度决定本轮上限，积压达到半批才接收校验期间新到的条目。多写线程将普通对象按连续小批轮转到不同 ACTIVE，校验期间继续接收新到的请求，仍受数量和字节数限制。早期单写结果见[单机吞吐、尾延迟和段空间对照](open-native-perf.md)。

## 4 KiB 写入实测

[原始 CSV](open-native-p0.csv) 有 84 个样本，26,880 次写入并逐个读回比对。下表使用 `experiment=native` 的 36 个样本。每列取三轮中位数。`M` 是 MetaStore 批上限，`D` 是 DataNode 批上限。完整 PUT 计入 BeginPut、Seal、CompletePut 三次 gRPC，含两次逻辑元数据提交。提案数仅统计对象操作。

| 客户端 | M / D | PUT/s | P50 µs | P95 µs | P99 µs | Raft 提案 | 卷写批次 |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| 8 | 1 / 1 | 5,248 | 1,501.7 | 1,698.6 | 1,948.9 | 1,024 | 512 |
| 8 | 1 / 8 | 5,163 | 1,515.2 | 1,773.4 | 2,372.0 | 1,024 | 476 |
| 8 | **8 / 1** | **5,571** | **1,373.3** | **1,659.4** | 1,950.5 | 334 | 512 |
| 8 | 8 / 8 | 5,222 | 1,506.3 | 1,826.1 | 2,218.4 | 360 | 354 |
| 1 | 1 / 1 | 1,038 | 957.5 | 1,023.4 | 1,129.4 | 256 | 128 |
| 1 | 1 / 8 | 1,049 | 948.5 | 996.7 | 1,035.0 | 256 | 128 |
| 1 | 8 / 1 | 1,004 | 991.1 | 1,048.4 | 1,069.8 | 256 | 128 |
| 1 | 8 / 8 | 1,007 | 989.8 | 1,035.1 | 1,120.9 | 256 | 128 |

**选择 M=8、D=1 作为并发 PUT 的实验默认值。** 8 客户端时，相比逐条提交，提案数少 67.4%，吞吐增加 6.2%，P95 下降 2.3%，P99 基本持平。单客户端没有积压，提案数相同，P50 多 33.6 µs。延迟优先的单客户端可把 M 也设为 1。短测结果不宜用来断言最优批大小。

**三种测量边界。** [早先的约 99% 增幅](open-volume-parallel.md)来自本地 v3 单卷合批。只测 DataNode 的 Seal RPC 时，8 客户端 D=1 到 D=8 从 11,643 到 13,894 次/秒，增加 19.3%，P95 从 713.2 降至 650.5 µs，P99 从 841.0 升至 1,167.2 µs。完整 PUT 中每个客户端还要等待分配和发布，单开 DataNode 合批只把 512 批减少到 476 批。两层同时合批也没有观察到叠加收益。

**监听选项。** 另两组 `delayed` 和 `nodelay` 各 24 个样本记录修改 DataNode TCP_NODELAY 前后的对照。8 客户端 D=8 的 Seal P95 从 40.54 ms 降至 0.665 ms。最终入口已开启该选项。早期样本未记录提案数。Seal 组的提案列包含计时前的计划签发，计时内没有元数据提交。

### 复现与局限

[基准程序](../crates/metastore/examples/native_p0.rs)每个样本新建一组单投票节点、一台 DataNode 和空卷，同进程回环 gRPC，6 个 Tokio 线程，Linux XFS、同一块 NVMe，绑定 CPU 2–9。并发客户端共享通道，每人最多一个未完成请求。1 客户端共 128 个对象，8 客户端共 512 个。请求内容和摘要预生成，建连和逐个读取校验在计时外。三轮轮换场景与配置顺序。以下命令复现当前版本的 `native` 组。

```sh
cargo build --release --locked -p open-metastore --example native_p0
run=$(mktemp -d "$PWD/target/native-p0-XXXXXXXX")
timeout 100s taskset -c 2-9 target/release/examples/native_p0 "$run" 1 > "$run/1.csv"
timeout 100s taskset -c 2-9 target/release/examples/native_p0 "$run" 2 > "$run/2.csv"
timeout 100s taskset -c 2-9 target/release/examples/native_p0 "$run" 3 > "$run/3.csv"
```

[集成测试](../crates/metastore/src/tests/native_p0.rs)另测同机三个投票节点冻结期间切主、缺失已登记数据拒绝上线、分页和快照替换、同批条件冲突。该测试不提供三机吞吐结论。基准没有控制冷缓存，没有跑到换段、持续 GC 或多副本稳态。[后续对照](open-native-slots.md)已测量分摊 Begin 的收益。三个投票节点的完整写入性能仍待验证。

**禁止用作唯一副本。** P0 仅一个数据副本，依赖可信的本机进程，没有跨机传输保护、设备排他证明、跨故障域修复或真实断电验收。逻辑退休、租约和后台 GC 尚未接入 Native 服务，旧版本、登记记录和取消凭证会持续占用空间。需要先补齐授权与回收协议，再开放长期写入。
