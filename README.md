# gang-admission-atomicity-validator

零第三方依赖的 Node.js ESM 项目，用来验证调度器滚动升级期间多个 gang 作业
竞争 GPU、内存和独占卷时的**整体准入、代次围栏、租约释放、副作用补偿和
有界收敛**。它不是真实 Kubernetes 调度器，而是一个确定性的协议内核 +
离散事件混沌实验台 + SLA 验收器；所有资源、租约、外部启动/释放和调度代次
都在进程内建模，可作为真实调度器/资源网关适配层的参考实现与回归基线。

## 一分钟运行

```bash
npm test
npm run acceptance:fast
npm run acceptance
npm run demo
```

- `npm test`：运行 15 个 `node:test` 用例，包含快速 SLA 验收。
- `npm run acceptance:fast`：2 个随机种子 + 脚本混沌 + 恢复/边界/性能门限。
- `npm run acceptance`：8 个随机种子、完整性能样本，写入
  `artifacts/gang-admission-report.json`；任一门限失败则退出码非 0。
- `npm run demo`：打印题面故障链对应的确定性剧本和最终状态。
- `npm run check`：对 `src/`、`test/`、`scripts/` 做语法检查。
- `npm run stress`：运行 64 个高故障率随机种子的压力战役（可用 `STRESS_SEEDS` 调整）。

运行环境为 Node.js 20+；开发验证环境为 Node.js `v24.16.0`。

## 解决的故障链

题面中的危险序列被显式建模，并由同一个剧本验证安全协议：

1. 旧、新两个调度代次在滚动升级期间持有交叉的机会预留和租约。
2. 旧路径按成员逐个启动，首个成员已产生外部占用，其余成员因租约过期失败。
3. 另一 gang 拿到相同 GPU/内存/独占卷，形成资源双占。
4. 旧调度器恢复后重放过期预留，试图重新激活旧票据。
5. 重复启动、循环抢占和部分成员永久等待进一步放大故障。

项目同时实现 `runNaiveNegativeControl()`：用旧的逐成员预留/无围栏重激活
模型复现上述五类违规，并要求独立检查器全部识别。安全协议跑同一类故障时
必须保持零违规。

## 核心保证

- **Gang 全有或全无**：所有成员的 GPU、内存和独占卷在一个同步线性化临界区
  内完成原子放置和预留；任何成员无法放置时，不创建任何 gang 资源占用。
- **启动前无外部副作用**：`PREPARED` 预留只占用权威资源台账；只有带正确
  fence token 的 `COMMIT` 成功后才调用幂等外部启动网关。
- **独占资源单一所有者**：`ResourceRegistry.volumeOwners` 对每个独占卷维护
  唯一 owner；容量与卷检查在预留时再次执行，冲突直接拒绝并计数。
- **代次 fencing**：调度器命令携带单调 `term`。旧 term 的新准备和提交返回
  `stale_scheduler_epoch`；已过期票据返回 `reservation_expired`；已关闭票据
  返回 `reservation_closed`。
- **部分启动可补偿**：任一成员启动失败后，已成功启动的成员按幂等键调用
  release；释放失败进入 `RELEASE_FAILED`，由扫描循环重试，直到外部所有者
  和权威台账同时清零。
- **过期预留有界回收**：预留 TTL 与 100ms 扫描堆配合；未提交的过期预留释放
  资源并把 gang 重新放回有界等待队列；超过准入截止时间才整体失败。
- **未确认作业可恢复**：`Journal` 记录 gang、reservation、effect、normal job
  和 leadership 的 upsert；重建权威状态后，`recoverPending()` 提交仍有效的
  未确认预留、继续补偿失败路径、重放运行中作业的完成定时器。
- **无循环等待/抢占循环**：gang 不持有部分资源等待其他成员；队列按入队时间
  公平扫描，容量不足时跳过并继续尝试后续作业；协议不做抢占。
- **内存和队列有真实上限**：`maxQueueSize`、`maxGangs`、
  `maxMembersPerGang`、`maxTotalMembers`、`maxReservations`、`maxEffects`、
  `maxNormalJobs`、`maxAuditEvents` 和 `maxStateBytes` 均在状态写入路径执行；
  审计事件使用定容环形缓冲。
- **普通负载不受影响**：CPU/内存普通作业走独立但同一资源台账的路径；随机
  战役统计普通作业提交/完成数，完整验收中 1536/1536 完成。

## SLA 验收门限

完整报告由 `src/acceptance.js` 生成。当前本地确定性结果（机器负载会影响原始
微秒数，但建模后的控制面 P99 比值有充足余量）：

| 门限 | 要求 | 当前报告 |
| --- | --- | --- |
| 脚本故障收敛 | `<= 5000ms` | `2300ms` |
| 安全路径不变量违规 | `0` | `0`（脚本 + 8 种子 + 64 种子压力） |
| 旧代次/过期重放 | 全部拒绝 | `stale_scheduler_epoch`、`reservation_expired`、`reservation_closed` |
| 负面对照检测 | 至少 4 类 | 5 类原始故障 |
| 稳态资源利用率 | `>= 85%` | 8 种子均值 `93.27%`，最低种子 `88.76%` |
| 调度 P99 增加 | `<= 20%` | 本次复跑建模比值 `1.0465`（门限 `1.20`） |
| 失败释放截止 | `<= 5000ms` | 注入故障重试均在扫描周期内完成，deadline 超限 `0` |
| 普通作业 | 持续调度且全部完成 | `1536/1536` |
| 状态内存 | 显式上限 | 峰值估算约 2.9MB，远低于 64MiB 字节预算和计数上限 |

P99 基准同时报告原始准入内核耗时和加入 `5ms` 真实控制面基础时延后的建模
P99。富协议的额外 Map/日志/fence 校验在微秒级，真实调度链路的 RPC、排队和
框架开销占主导；门限使用配对交替采样和 P99 最近秩计算。

## 目录结构

```text
src/
  model.js          # 配置、状态枚举、错误码
  clock.js          # 确定性虚拟时钟和二叉堆事件调度
  bounded.js        # 定容事件环、最小堆
  util.js           # ID、种子 RNG、百分位等工具
  resources.js      # 集群模型、资源台账、原子最佳适配放置器
  gateway.js        # 幂等外部启动/释放网关和确定性故障计划
  ledger.js         # 恢复用追加日志
  authority.js       # 核心 gang 准入状态机、fence、补偿、队列、恢复
  monitor.js        # 不变量检查器和旧版不安全负面对照
  simulator.js      # 脚本混沌、随机战役、恢复、边界场景
  performance.js    # 配对 P99 基准
  acceptance.js     # 门限聚合和 JSON 报告
  cli.js            # demo / acceptance 命令
test/
  clock.test.js
  gang-protocol.test.js
  chaos-scenarios.test.js
  acceptance-gates.test.js
scripts/acceptance.js
docs/design.md      # 协议设计与需求追溯矩阵
artifacts/gang-admission-report.json
```

## 编程接口示例

```js
import { VirtualClock } from "./src/clock.js";
import { GangAdmissionAuthority } from "./src/authority.js";
import { createCluster } from "./src/resources.js";
import { gangMembers } from "./src/simulator.js";

const clock = new VirtualClock(0);
const cluster = createCluster({ nodeCount: 4, gpuPerNode: 8, volumesPerNode: 8 });
const authority = new GangAdmissionAuthority({ clock, cluster });
const caller = { instanceId: "scheduler-1", term: 1 };

const ticket = authority.prepareGang({
  jobId: "gang-1",
  idempotencyKey: "gang-1-key",
  durationMs: 30_000,
  members: gangMembers(8),
}, caller);

authority.commitGang(ticket.reservation, caller);
console.log(authority.getGang("gang-1").state); // RUNNING
```

真实接入时，`ResourceRegistry` 对应 etcd/资源 API 的线性化事务或带 CAS 的
租约存储；`ExternalEffectGateway` 对应容器/设备/卷管理客户端；`Journal` 对应
调度器持久化日志或检查点。协议状态机和故障剧本可以直接迁移到这些边界。

## 设计文档

完整状态机、时序、故障映射和需求追踪见 [`docs/design.md`](docs/design.md)。
