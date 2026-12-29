# Native 小对象 PUT 能省掉哪些调用

**客户端可以在已有写凭证时一次 RPC 完成一个对象。** P0 新增两条可选路径，共用同一组 MetaStore、同一个 DataNode 和同一份 v3 格式。保留[原三步写入](open-native-p0.md)作对照。

如果读者需要一组产物同时生效，可使用[构建级发布](open-native-build.md)。下文的 `PutObject` 仍逐对象生效。

## 语义和代价

| 路径 | 客户端每对象调用 | DataNode 向 MetaStore 发起的发布 | 预先工作 |
| --- | --- | --- | --- |
| 原路径 | BeginPut → Seal → CompletePut | 无 | 无 |
| 两次交互 | SealReserved → CompletePut | 无 | 每批 ReservePuts 一次 |
| 一次交互 | PutObject | PublishReserved，或多条回执共享 PublishReservedBatch | 每批 ReservePuts 一次 |

以 32 个对象为例，原路径有 96 次客户端 RPC。预领一批后，两次交互路径有 65 次。一次交互路径有 33 次客户端 RPC，逐条转发时有 32 次内部 RPC。高并发下 [DataNode 可合并转发](open-native-put-perf.md)，一次最多 32 条独立回执。这两条预领路径都只有 33 次逻辑元数据写操作，原路径有 64 次。Raft 可把多个发布合并到一次实际提案中。以上均不计建连、Raft 内部复制和读回。

**分配可以提前做。** 客户端选取 1–128 个互异非零 UUID，在一次 Raft apply 中原子登记本次挂载的独立分配。只需要 ID，文件名、版本条件和内容可以稍后决定。每个 ID 都有独立的签名授权。重新申请仍未绑定的同一 ID 只返回同一代次的凭证。已经终结的 ID 或其他路径占用的 ID 会拒绝整批。预领不预写正文、不预分配磁盘空间。

**落盘与发布仍有顺序。** [DataNode](../crates/datanode/src/lib.rs) 校验凭证用途、会话、ID、长度、摘要，经原有写队列同步正文并核对卷回执。`PutObject` 内部将签名后的证明发给 MetaStore。只有 [Raft apply](../crates/metastore/src/native/mod.rs) 原子验证条件、写入 Head 和结果且返回精确对应的 Published 后，才向客户端确认。客户端选择 `SealReserved` 时则自行转交回执。仅完成 Seal 不可见。两条路径均不把正文放入 Raft。

**预领推迟了键和条件的绑定。** 授权是当前单桶内可用一次的写能力，只能交给可信持有者。卷以分配 ID 固定内容，MetaStore 在首次发布判定时绑定完整参数。即使不同请求使用相同正文，只有第一个判定能够消费这个 ID。调用方必须固定 ID 与参数，同一凭证不可分给两个独立请求。预领路径不能像 BeginPut 一样提前拒绝过期条件，失败也可能已经占用正文空间。高冲突写、需要预校验业务键的写和需独立登记回执的上传继续使用原路径。

## 出错时如何判断

| 场景 | 结果 |
| --- | --- |
| 已预领、未写或刚 Seal 就中断 | MetaStore 只知道 Reserved，无法据此判定正文是否已经写入。不能读取或推断成功 |
| 发布前遇到条件冲突 | 持久写入 Rejected，Head 不变。即使稍后条件变为真，同一请求也不能成功 |
| 发布成功后丢回包 | 用原 ID 查询 GetOperation。同参数重复发布返回原结果，即使 Head 已被新版本覆盖也不回滚 |
| MetaStore 不可用或响应不确定 | 不向客户端报告成功，不自动换 ID 重发。恢复后先查请求状态。Reserved 可能仍有在途发布 |
| 换挂 | 新代次使旧 Reserved 投影为 Cancelled，拒绝旧回执。Rejected 保留拒绝结果。两者由卷外清单明确授权取消对应 ID，卷核对物理身份或已有终止记录。已发布对象必须全部可核验 |
| 旧 Leader 不可用 | 当前 DataNode 固定连接挂载时的 MetaStore 地址。无自动跟随和重试。对新 Leader 查证，必要时隔离后换挂 |

[重挂代码](../crates/datanode/src/mount.rs)不按盘上多出来的内容猜测可清理对象。只接受冻结清单授权的分配。没有独立登记过正文的空凭证也会产生取消记录。旧版本、终止凭证和失败写的空间仍要靠后续逻辑退休与 GC 释放。当前没有租户授权、跨机认证、配额和多副本，仍限本机可重建数据。

## 实测

2026-12-26。4 KiB，回环 gRPC，单进程单投票节点、单 DataNode、单卷、单 ACTIVE。MetaStore 合批上限 8，DataNode 上限 1。固定 CPU 2–9，6 个 Tokio 线程，XFS 和同一块 NVMe。每客户端串行等待发布，每样本新建空目录。1 客户端总共写 1,024 个对象，8 客户端总共写 2,048 个。四轮轮换顺序，每列取中位数。正文及其摘要预生成。**首批领取和后续补充都在计时内**，建连、挂载及逐个 Open/Read 比对在计时外。

[路径对照原始数据](open-native-slots.csv)共 32 个样本。每次耗尽后同步领取，补领耗时计入当次 PUT。

| 客户端 | 路径 | PUT/s | P50 µs | P95 µs | P99 µs | Raft 提案 |
| ---: | --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 原三次 | 1,006 | 991 | 1,034 | 1,061 | 2,048 |
| 1 | 每次领 1 个再 PutObject | 1,025 | 973 | 1,013 | 1,041 | 2,048 |
| 1 | 领 32 个，分两次 | 1,586 | 612 | 655 | 1,182 | 1,056 |
| 1 | 领 32 个，单次 PutObject | 1,565 | 619 | 662 | 1,207 | 1,056 |
| 8 | 原三次 | 5,643 | 1,385 | 1,622 | 1,707 | 1,310.5 |
| 8 | 每次领 1 个再 PutObject | 5,419 | 1,431 | 1,778 | 1,869 | 3,139 |
| 8 | 领 32 个，分两次 | 8,579 | 847 | 1,156 | 1,856 | 918.5 |
| 8 | 领 32 个，单次 PutObject | 8,683 | 843 | 1,151 | 1,908 | 906 |

8 客户端用一批 32 个凭证和 PutObject 比原路径快 53.9%。两次交互也快 52.0%。改成每次领一个时，预领操作单独提案，原 BeginPut 可自然合批，吞吐反而下降。主要收益来自分摊分配操作。两次和一次交互的吞吐差距约 1.2%，回环结果不足以断言跨机情况。

[补充时机单独对照](open-native-refill.csv)共 16 个样本，比较相同 PutObject 的两种客户端调度。提前补充时，手上剩 8 个凭证且后面仍有需求才并发申请下一批 32 个。每客户端最多一次补充在途。首批照常同步申请，计时结束前用完全部凭证。此策略在[基准客户端](../crates/metastore/examples/native_p0.rs)中实现，普通 CLI 显式领用。

| 客户端 | 补充方式 | PUT/s | P50 µs | P95 µs | P99 µs |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | 耗尽后 | 1,561 | 622 | 675 | 1,205 |
| 1 | 剩 8 个 | 1,596 | 624 | 662 | 691 |
| 8 | 耗尽后 | 8,541 | 853 | 1,168 | 1,876 |
| 8 | 剩 8 个 | 8,650 | 859 | 1,158 | 1,410 |

同步补领每 32 次写约有一次要多等一次元数据提交，影响 P99。提前补充后，8 客户端 P99 在配对测试中下降约 25%。建议连续小对象流使用预领加提前补充。孤立单次写没有这项摊销收益。两组短测都未覆盖换段、GC、跨机多副本或真实断电。

## 使用与复现

按[基础说明](open-native-p0.md)启动服务。以下示例预领两个 ID。带凭证的命令直接连接 DataNode。凭证文件必须私有，内容不得写进日志。

```sh
umask 077
ctl=target/release/examples/native_ctl
meta=127.0.0.1:9100
data=127.0.0.1:9200
a=$(python3 -c 'import uuid; print(uuid.uuid4())')
b=$(python3 -c 'import uuid; print(uuid.uuid4())')
"$ctl" "$meta" reserve "$a" "$b" > "$root/grants.pb"
printf 'hello' | "$ctl" "$data" put-reserved a 0 "$a" "$root/grants.pb"
printf 'world' | "$ctl" "$data" seal-reserved b 0 "$b" "$root/grants.pb" > "$root/receipt.pb"
"$ctl" "$meta" complete < "$root/receipt.pb"
"$ctl" "$meta" status "$a"
```

[独立进程测试](../scripts/test_native_process.py)同时验证三条路径，保留一个只写未发布对象和一个未用凭证，在 DataNode 被 SIGKILL 后重新挂载。另见[状态机和故障测试](../crates/metastore/src/tests/native_p0.rs)。

```sh
cargo build --release --locked -p open-metastore --example native_p0
out=$(mktemp -d "$PWD/target/native-slots-XXXXXXXX")
for suite in slots refill; do
  for i in 1 2 3 4; do
    timeout 75s taskset -c 2-9 target/release/examples/native_p0 "$out" "$i" "$suite" > "$out/$suite-$i.csv" || exit 1
  done
done
```
