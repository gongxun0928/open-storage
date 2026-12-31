# 单机存储与 Cargo 缓存的性能复盘

[返回工程经验](../README.md) · [Cargo 接入与退出](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/lifecycle.md) · [多工作区实测](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/README.md) · [段句柄实验](../open-volume-reader-conflicts.md)

在本地开发机上，我们关心从改完代码到拿到正确程序要等多久，以及同时打开多个工作区要占多少磁盘。最容易误判的是只测第二次构建，或只统计一个目录。复测时先写清楚起始状态、何时停表、哪些文件仍然存在。

构建缓存已迁至 [Workspace Cache](https://github.com/gongxun0928/workspace-cache)。这里有两条独立路径。`cargo-cas` 直接使用本机文件系统和 `open-cas` 快照库。单卷读写和 Raft 发布由 Native 基准单独测量。Cargo 编译数据不能用来推算 DataNode 的吞吐量。

## 复用成功了，为什么下一次修改还会慢？

同一份构建结果可以跳过一次 rustc 调用。下一次修改时，rustc 还需要自己的增量历史。我们把几种状态分开处理。

| 状态 | 已采用的做法 | 如何验证 |
| --- | --- | --- |
| 新 worktree 需要已有依赖 | 优先恢复受信任的依赖快照，保留本树的构建目录 | 统计真正跳过的 rustc 调用，运行最终程序并核对修改标记 |
| 两棵树同时改成相同内容 | 合并相同输入的编译请求，给已有热会话的编辑者短暂优先权 | 查看等待时间和实际执行 rustc 的工作区，等待方醒来后重新验证输入 |
| 两棵树开始各改各的 | 已经分开的会话继续留在各自工作区 | 分开报告第一次分叉与后续修改，检查两边程序各自包含正确的改动 |
| 工作区删除或长期不用 | 按需启用宽限期清理或归档，保留 pin 和构建锁保护 | 先运行 `cargo cas sweep --dry-run`，实际回收后复核其余工作区 |

最有用的一条线索来自[首次同改的计时](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/cas/units.csv)。C 先获得编译机会，从空增量目录开始编译 Worker。B 的增量目录已经预热，却等了约 9.13 秒。调整调度后，依赖一致的[竞争实验](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/matching/parallel.csv)中位耗时从 12.29 秒降到 5.27 秒。[依赖已分叉的对照](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/handoff/worker.csv)仍需分别编译。源码相同不足以证明产物可复用。

这也解释了优化的边界。[最终版连续三次分叉](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/final/parallel.csv)耗时 12.40、5.22 和 4.94 秒。[C 首次独立编译 Worker](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/final/units.csv)花了 9.48 秒，后两次约 1.8 秒。下次评估增量优化时，要同时保留首次分叉和热编辑两组样本。

## 节省的时间和空间分别去了哪里？

**首编要记两个时间。** 在 curvine-max 本地 main 的[主对照](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/README.md)中，A 的前台命令用时 113.08 秒，依赖可供其他树使用时已过 123.77 秒。只看 B、C 顺序首编，相对 huacnlee/cargo 节省 69.9%。从空缓存开始，把 A 和发布等待也计入，三树累计节省 10.3%。单树冷编仍由对照组领先。选择策略取决于实际会开多少棵树。

**共享前先查清写入方式。** 在 [GNU ar 实验](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/active/README.md)中，修改 B 的可写硬链接会同时改掉 A 的静态库。因而只对能识别的完整输出做只读共享，在 wrapper 观察到重编时先解除本树的链接。构建脚本可执行文件的两个名字要一起处理。脚本写入的 OUT_DIR、可写增量文件和最终程序保持私有。绕过 wrapper 的写入不受保护。

**容量要覆盖全部副本。** 在一次 `du -sc -B1` 中列出所有工作区的公开 target、管理目录和压缩库，共享 inode 只计一次，另列 sccache。三轮交替修改后，[新策略](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/cas/space.csv)为 6.51 GiB，[此前版本](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/previous/space.csv)为 7.80 GiB，[对照组](https://github.com/gongxun0928/workspace-cache/blob/main/docs/curvine/p0/fork/space.csv)为 8.05 GiB。归档后释放活动目录与多棵树同时在线是两种使用状态，分别报告。

## 读写性能异常时，先做哪个对照？

**热读突然变慢，先保留访问顺序。** [段句柄缓存实验](../open-volume-reader-conflicts.md)中，同样的 48 个段、每段相同的访问次数，仅改变顺序就让热读 P99 从 8.04 升到 11.79 微秒。三段轮流访问同一个只有两个位置的分片，造成持续淘汰。单独用 strace 跟踪时，冲突组 960 次读取触发了 960 次打开段文件。这里统计的是打开文件的系统调用，物理读盘量还要看块设备。改变段号哈希又让原先分散的访问出现冲突。保留现有生产布局，先用真实轨迹和并发测试验证候选布局。

**写入达到目标，先核对确认语义。** [构建清单发布](../open-native-100k.md)按一份清单内的文件计数，[独立 PUT](../open-native-put-perf.md)逐对象返回发布结果。单机四组超过 10 万独立 PUT/s 的实验由压测器事先分配互不重叠的键。相同键及请求 ID 的重试需要回到同组。百万对象全部读回能验证这批写入的结果，几秒的写入窗口仍无法说明全天的尾延迟。

## 下一轮保留什么证据？

下面是待验证的实验计划。优先在同一挂载上按固定到达率连续运行热读、扫描、热读、覆盖写与 GC、热读。阶段之间保留缓存与队列，按秒对齐指标，记录回到初始热读基线所需的时间。

| 要区分的原因 | 至少留下的证据 | 下一步对照 |
| --- | --- | --- |
| 热点被扫描挤出或分片持续冲突 | 每片命中、淘汰、打开次数及慢窗口的段号序列 | 在固定句柄预算下重放原序列，改变分片布局，检查多线程锁等待 |
| 旧段释放跟不上写入 | 无效字节产生速率、搬迁量、实际释放速率、被 pin 阻塞的字节及最老 pin | 在相同写入压力下控制读者持有时间，单列[删除凭证等待](../../crates/volume/src/gc.rs) |
| 设备延迟上升或后台任务抢占 | 前台 P99、同步耗时、块设备队列和完成延迟、温度、剩余空间 | 在隔离盘上做稳态长测，交替启停可控的后台维护，避免仅凭一次抖动归因于 SSD 固件 |
| 启动扫描随容量增长 | 扫描字节、首个正确读写的时间、服务恢复后的尾延迟 | 对照[完整扫描](../../crates/volume/src/recovery.rs)与关闭段索引快照加尾部重放，注入过期快照和中断写入，验证回退或拒绝挂载 |

无论采用哪种恢复方案，卷身份、代次、删除凭证和未决写入的处理都要在服务前完成。只有能验证这些约束，才值得继续研究冷段的按需校验。
