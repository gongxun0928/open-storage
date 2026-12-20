# 打开、读取和遍历目录，各自花了多少次请求？

[返回工程经验](../README.md) · [FUSE 实现与回归](../../crates/fuse/src/filesystem.rs) · [SDK 读路径实测](../read-path.md)

同一份文件可以在三个位置命中缓存。内核页缓存命中时，FUSE 甚至收不到 READ。Worker 命中时仍需数据 RPC。MetaStore 热缓存命中只能减少元数据查询成本。排查之前先选好要计数的边界。

## 从打开文件到读取字节

### 8 为什么打开文件要重新走一遍目录树

[问题 #8](https://github.com/gongxun0928/open-storage/issues/8) · [PR #20](https://github.com/gongxun0928/open-storage/pull/20)

内核发起 OPEN 时已有 inode。旧实现取得目标属性后，逐级查询祖先拼出路径，再按路径打开一次。路径越深，串行访问越多。减少这类开销最直接的办法是把已经确定的对象身份传下去。

[Bridge](../../crates/fuse/src/filesystem.rs) 检查打开标志、文件类型和 inode 是否相符，再调用 [`open_attr`](../../crates/client/src/fs.rs)。计数回归 `open_uses_fetched_attr_without_walking_ancestors` 在深度 1、10、100 下每次 OPEN 都只有一次目标 GetAttr。这个结论从收到 OPEN 开始计数，路径查找阶段的开销要另算。

### 7 已经读完数据为什么还要查一次属性

[问题 #7](https://github.com/gongxun0928/open-storage/issues/7) · [PR #21](https://github.com/gongxun0928/open-storage/pull/21) · [PR #25](https://github.com/gongxun0928/open-storage/pull/25) · [PR #29](https://github.com/gongxun0928/open-storage/pull/29)

过去一次 READ 可能隐式换版，FUSE 只能事后再问当前版本。即便两个时刻属性相同，也无法靠最后一次查询证明每块来自同一版本。改成打开时固定属性，每一块都按该版本读取，就能删掉事后的 GetAttr。

[`pinned_reads_avoid_post_read_getattr_and_never_mix_versions`](../../crates/fuse/src/filesystem.rs) 对一个句柄做十轮整读和跨块读，元数据调用数保持不变。再发布新版本，让两个句柄并存，分别读取自己的内容。旧块无法取得时 FUSE 返回 `EIO`，不能伪装成 EOF。当前读失败不会替发布者执行 Refresh。

### 6 怎样让内核缓存不混用两个版本

[问题 #6](https://github.com/gongxun0928/open-storage/issues/6) · [PR #22](https://github.com/gongxun0928/open-storage/pull/22) · [PR #25](https://github.com/gongxun0928/open-storage/pull/25)

默认直读时，同一份 4 KiB 文件连续读两遍都会访问 Worker。开启 `--cached-read` 后，如果内核复用同一页，第二次可以不访问 Worker。风险在于旧句柄还开着时，新版本的页不能覆盖旧读者看到的内容。

[FUSE](../../crates/fuse/src/filesystem.rs) 在查找时区分真实 inode、版本和 ETag，允许并存的版本使用不同的 FUSE inode。同版本再次打开可以保留页，重绑定时不能沿用旧页。不满足安全条件时仍可直读。该选项不提供历史对象存储。

[Linux 挂载回归 `linux_fuse_mount_cached_read_and_shared_mmap_isolation`](../../crates/fuse/src/filesystem.rs) 用模拟 Worker 计数，检查直读两次均有请求、缓存读第二次没有新增请求。保持旧的 4 KiB 只读共享映射，刷新到 8 KiB 后核对新句柄与旧映射各自的字节。缺少 `/dev/fuse` 或首次挂载失败时该用例会提前返回，复跑时要确认确实挂载。

### 40 为什么同为热读吞吐可以相差几倍

[问题 #40](https://github.com/gongxun0928/open-storage/issues/40) · [PR #50](https://github.com/gongxun0928/open-storage/pull/50)

[同机三轮对照](../read-path.md)固定 64 个 4 KiB 文件、16 个并发读者。已打开句柄的读取中位吞吐为 189,645 次/秒，按路径打开再读为 62,530 次/秒。两组都命中 Worker，后者每次还要确定最新发布的文件属性。

**用延迟反推吞吐。** 每次按路径读取平均约 256 微秒，打开约 172 微秒，余下约 84 微秒。16 个连续请求流除以 0.000256 秒，约为 62,500 次/秒，与实测接近。独立测得的 Stat 吞吐不能直接与读取吞吐相加。

允许固定同一版本时可以复用句柄，要看到新发布的版本就要重新打开。见 [`single_shard_stat_and_resolve_each_use_one_rpc`](../../crates/client/src/tests.rs)、[读路径基准](../../crates/bin/tests/read_paths.rs)和[逐轮数据](../read-path.csv)。

## 一次目录遍历的三种放大

假设目录只有几个直接子项，子目录里却有上万个对象。先看源端 LIST 是否多读了后代，再看内核每次回调是否重读了前面的页，最后看取得一页后是否又逐项查属性。三层都有独立的计数器或测试替身，可以分别验证。

### 11 列出一个目录为什么要扫描所有后代

[问题 #11](https://github.com/gongxun0928/open-storage/issues/11) · [PR #18](https://github.com/gongxun0928/open-storage/pull/18)

旧实现递归取回所有对象，再截取第一层名称。`p/a/`、`p/b/`、`p/c/` 各含一万个对象，再加 `p/root.bin`，结果只有四项。历史对照中递归扫描需要 31 页，直接列举只取一页。

[对象存储适配器](../../crates/ufs/src/opendal_ufs.rs)用非递归列举取得文件与公共前缀，S3 使用分隔符 `/`。[惰性目录发现](../../crates/metastore/src/lazy.rs)按页推进，递归导入仍遍历子树。`lazy_readdir_lists_direct_children_without_scanning_descendants` 将每个子树从一千项增到一万项，计数源两次都只需一次列举。再看[分页失败重试](../../crates/metastore/src/tests.rs)，直接子项本身超过一页时仍须继续翻页。

### 9 小缓冲区为什么会触发重复的全目录扫描

[问题 #9](https://github.com/gongxun0928/open-storage/issues/9) · [PR #23](https://github.com/gongxun0928/open-storage/pull/23) · [PR #25](https://github.com/gongxun0928/open-storage/pull/25)

一万个子项，每页 256 项，需要 40 页。内核每次只能接收 17 项，加上 `.` 和 `..`，仅填充数据就需要 589 次回调。每次回调都拉完整目录再跳过前缀，工作量就会接近 589 × 40 次取页。

现在每个目录句柄保存当前位置对应的页令牌，最多缓存两页和 4,096 个检查点。顺序读复用当前页，跳转时从可用的前序检查点继续，释放句柄后回收。这个上限约束页和检查点的数量，不能推断固定字节数。

[`readdir_pages_by_handle_and_handles_retry_rewind_and_release`](../../crates/fuse/src/filesystem.rs) 检验完整遍历、重复 offset、从头读取、两个独立句柄和释放后的错误。PR 的顺序遍历对照只需 40 次取页。任意回跳可重新取页，分页本身也不提供目录快照。

### 10 每页为何又多出几百次属性查询

[问题 #10](https://github.com/gongxun0928/open-storage/issues/10) · [PR #24](https://github.com/gongxun0928/open-storage/pull/24) · [PR #25](https://github.com/gongxun0928/open-storage/pull/25)

普通 readdir 主要需要名称和类型，readdirplus 还要返回属性。逐项串行 GetAttr 会为 K 个条目增加约 K 次往返。把这 K 次请求全部并发发出仍然要处理 K 次调用。

[ReadDir](../../crates/metastore/src/service.rs) 按需携带属性，带属性的页最多 256 项。FUSE 优先使用页内属性，缺失时保留单项查询路径。[`readdirplus_fetches_batch_attributes_without_per_entry_getattr`](../../crates/fuse/src/filesystem.rs) 在打开目录之后开始计数，300 个子项、每页 128 项，遍历共 3 次 ReadDir 和 1 次父目录 GetAttr。测试还核对 `.`、`..`、文件类型和大小。只统计调用次数会漏掉属性错配。

## 从目录页到后台预热

目录页里已经有一批文件的属性。如果把这批属性一路传到 Worker，还能省掉哪些远程调用？

### 38 前台热读时后台预热为什么变慢

[问题 #38](https://github.com/gongxun0928/open-storage/issues/38) · [PR #50](https://github.com/gongxun0928/open-storage/pull/50) · [PR #52](https://github.com/gongxun0928/open-storage/pull/52) · [PR #54](https://github.com/gongxun0928/open-storage/pull/54) · [PR #62](https://github.com/gongxun0928/open-storage/pull/62)

目录页带回的属性也可以供 Master 下发任务。第一步省掉逐文件查属性并复用页内连接。跨机复测仍慢，于是把每块时间拆开。后台并发槽平均等待不到 1 微秒，源端 HEAD 和 GET 却各需数百微秒。单独拆分运行时没有稳定收益。

Worker 已经可以从同一版本的属性得到文件长度，直接计算范围即可省去 HEAD，仍需条件 GET 和长度校验。[调度器](../../crates/job/src/lib.rs)只对整页文件均至多一块的 Load 最多并发四个文件，按页提交进度。见 [`load_overlaps_only_one_group_and_commits_at_page_end`](../../crates/job/src/tests.rs)。

[三机 RustFS 对照](../load-rustfs.md)用 48 个前台读者读热文件，后台加载另一批 8,192 个 4 KiB 冷文件。混合组 Load 中位吞吐为基线 809、传递长度并验证控制请求后 1,126、增加并发后 3,168、最终版 3,223 文件/秒。**3.98 倍指后台文件完成率。** 每轮还核对 8,192 个成功回源及 32 MiB 正文，并单看[完全重叠窗口的前台延迟](../load-overlap.csv)。该结果不覆盖大文件公平性或限速准确性。

### 68 什么时候可以省掉覆盖文件的 HEAD

[问题 #68](https://github.com/gongxun0928/open-storage/issues/68) · [实机数据与复跑步骤](../import-list.md) · [并发回归](../../crates/metastore/src/tests/import_list.rs)

用转发器暂扣一页 LIST，让源对象从 B 变成 C。只做外部覆盖时，允许发布已观察到的 B。若 Refresh 已经发布 C，再放行的旧 LIST 就不能覆盖 C。两个实验只差一次元数据发布，说明判断依据应当是文件在 MetaStore 中的发布顺序。逐文件补查也无法阻止 HEAD 返回后的外部写入。

还有一个容易漏掉的次序。MetaStore 原来记录 A，LIST 读到 B 后，源对象恢复为 A，Refresh 再次确认 A。公开版本号没有变化，旧 B 仍能通过只比较版本号的检查。因此要把最近一次发布的位置和内容版本分开记录。下次去掉一次远程检查时，可以先列出它原本防住的并发顺序，再用可控的延迟逐个验证。

### 67 为什么预热只在 Worker 上限速

[问题 #67](https://github.com/gongxun0928/open-storage/issues/67) · [排队行为 #69](https://github.com/gongxun0928/open-storage/issues/69) · [Worker 配置](../operations.md)

旧版能在任务状态里回显 1 MiB/s。Master 用这个值计算 RPC 超时并附在请求头上，Worker 只读请求体，填充缓存仍使用固定的 64 MiB/s。验证限速时要看 Worker 实际读取的字节和经过的时间。单看任务状态只能证明参数传到了 Master。

预热允许排队。要保护的是同一台 Worker 上的前台读，所以所有后台填充共享[一个令牌桶](../../crates/fetch/src/engine.rs)和一组并发槽。新任务不会得到一份新额度。大文件可以先做完，后续小任务没有启动时限。前台需要正在等额度的同一块时，可以提升这次读取的优先级。

如何检查桶有没有放行过多数据？从满桶开始，速率为 R MiB/s、初始额度为 R MiB，D MiB 冷数据至少需要 `max(0, D / R - 1)` 秒才能全部获得额度。测试时排除前台提升，核对 UFS 和 Peer 字节增量，再逐字节读回。热命中应当没有新增传输。

在 Xeon Gold 5218R、NVMe、独立 RustFS 1.0.4 和单 Worker 上，用 4 MiB 块加载 128 MiB 加 123 字节的新文件。每轮先空闲 1.1 秒，从提交到查到成功计时，三轮取中位数。旧版给 Job 设 1 MiB/s 只用了 1.07 秒。改为 Worker 级 16 MiB/s 后，理论下限约 7 秒，实测 7.10 秒，33 块全部读回正确。再把 Worker 设为 1 MiB/s，用 1 MiB 块加载 66 MiB，实测 65.17 秒。这个用例能发现原先 60 秒的 RPC 超时会打断正常的慢速预热。

另用 8 个 SDK 读者反复读同一热文件的 4 KiB，交替测纯读和后台预热其他文件两种情况，各 5 个 2 秒窗口。后台配置为 4 MiB/s、2 个并发槽，所有混合窗口都落在预热期间。两组吞吐中位数都约为 13.1 万次/秒，各窗口 P99 的中位数分别为 87 和 88 微秒。混合组 1,310,031 次读取均通过内容校验。该结果只覆盖这台机器上的这组负载。

## 换个条件想一想

十万个直接子项，增大 FUSE 回调缓冲区后仍然慢，先数什么？

<details>
<summary>展开推理</summary>

对同一次完整遍历，分别记录内核回调数、ReadDir 页数、GetAttr 次数和源端 LIST 页数。若 ReadDir 随页数增长、GetAttr 却随条目数增长，先查页内属性是否缺失。若只增大后代子树就让 LIST 变多，先核对源端列举的深度。

</details>
