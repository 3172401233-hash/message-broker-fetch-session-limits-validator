# message-broker-fetch-session-limits-validator

Fetch Session 限制验证器：模拟 Kafka 风格的 broker fetch session，同时处理**分区数上限**、**`max_bytes` 字节截断**和**增量会话/重平衡更新**，并逐轮计算 fetch 是否完整、给出正确的续读 offset。

运行环境：Node.js `v24.16.0`，纯 ESM、零第三方依赖。

## 快速开始

```bash
node --test            # 运行全部测试（等价于 npm test）
node bin/fetch-session-validator.js   # 运行三个场景的可执行自检演示（等价于 npm run demo）
npm run bench         # 运行 P99 基线、端到端 drain 和零重复/遗漏基准
npm run bench:json     # 输出机器可读的基准报告
```

当前套件共 44 个 `node:test` 用例，连续运行稳定通过；演示脚本为 23/23 项检查并以退出码 `0` 结束。基准在本机（Node v24.16.0）的典型结果为：普通 fetch P99 < 1 ms（SLO 50 ms 测试阈值 / 25 ms 脚本阈值），128 个协调器 drain 轮次 P99 约 1 ms，8,192 条记录审计重复和遗漏均为 0。

## 重要声明：所有 broker 状态均为模拟

本仓库**不连接任何真实 broker、Kafka 集群或网络服务**。以下状态全部是进程内的内存模拟，见 [`src/broker.js`](src/broker.js) 中的 `SimulatedBroker`：

- topic / partition 日志（记录数组，offset 从 0 连续）；
- fetch session（session ID、epoch、分区集合、`maxBytes`、`maxPartitions`、TTL 过期时间）；
- 重平衡事件、时钟推进与过期判定。

记录字节数优先使用显式 `record.size`（测试中用于精确边界），否则按 key/value 的 UTF-8 字节数加固定记录头开销估算。

## 要验证的问题

1. **分区新增后旧 session 只返回部分分区**：session 绑定分区集合与 epoch。客户端扩充分区却复用旧 session ID/epoch 时，broker 只服务已注册的旧分区；验证器把该轮判定为 `partition-set-stale`，列出缺失分区，并要求消费 rebalance 事件、增量更新 session（epoch +1）后再拉取。
2. **`max_bytes` 截断后 offset 续读错误**：broker 按 `已用字节 + 记录字节 <= maxBytes` 逐记录装填（**恰好等于上限也会放入**），每条分区结果返回 `nextOffset = 最后一条返回记录 offset + 1`；协调器只按 `nextOffset` 推进游标，下一轮从该位置继续。
3. **空响应当成“分区无数据”**：`records: []` 有两种含义——`truncated:false` 且 `nextOffset === logEndOffset` 表示追平；`truncated:true`（例如单条记录就大于剩余预算，或预算被前序分区耗尽）表示仍有数据未读，此时 `nextOffset` 等于当前游标、游标不得前进。验证器以 `emptyWithDataKeys` 显式标记后者。
4. **session 过期 / epoch 陈旧**：TTL 到期返回 `SESSION_EXPIRED`，epoch 不匹配返回 `STALE_EPOCH`。协调器保留客户端游标，重建 session（新 ID、epoch 重置）或采纳 broker 的新 epoch 后重试，保证记录不丢不重。
5. **量化交付约束**：完整运行后用 `auditDeliveryIntegrity` 比对全部 broker 日志与交付流，要求重复、遗漏、越界记录均为 0；P99 通过 `src/performance.js` 和 `bench/fetch-p99-benchmark.js` 持续测量；broker session 表和协调器历史/交付诊断日志均有显式容量上限。
6. **不全量重拉**：分区扩展/重平衡只对受影响 consumer session 做增量 `add/remove` 并递增 epoch；已有分区游标保持单调，迁移分区从 group committed offset 续读。`ConsumerGroupCoordinator` 的测试会断言未变化 consumer 的 session ID/epoch 不变，且所有请求 offset 不回退。

## 模块结构

| 文件 | 职责 |
| --- | --- |
| [`src/model.js`](src/model.js) | 分区 key 解析、记录工厂与字节计量、可注入时钟 |
| [`src/rebalance.js`](src/rebalance.js) | 重平衡事件类型、构造与 added/removed 汇总 |
| [`src/broker.js`](src/broker.js) | 模拟 broker：日志、session 生命周期、三类限制、错误信封、固定 session 容量与 TTL/LRU 淘汰 |
| [`src/validator.js`](src/validator.js) | `evaluateFetchRound` 纯判定 + `FetchSessionValidator` 有状态协调器（游标、事件队列、恢复、drain、有界历史、ledger） |
| [`src/bounded.js`](src/bounded.js) | 固定容量 `BoundedArray`，用于轮次、rebalance、恢复和淘汰日志 |
| [`src/integrity.js`](src/integrity.js) | 全量日志/交付身份审计与 O(分区数) 的跨轮 `ConsumptionLedger` |
| [`src/performance.js`](src/performance.js) | 延迟样本、百分位统计、fetch P99 基线和端到端 drain P99 测量 |
| [`src/consumer-group.js`](src/consumer-group.js) | 多 consumer 分配、增量重平衡、committed offset 迁移和组级完整性审计 |
| [`src/index.js`](src/index.js) | 统一导出 |
| [`src/testing/helpers.js`](src/testing/helpers.js) | 测试共享的模拟 broker/日志夹具与断言辅助 |
| [`bin/fetch-session-validator.js`](bin/fetch-session-validator.js) | 三场景中文自检演示 |
| [`bench/fetch-p99-benchmark.js`](bench/fetch-p99-benchmark.js) | P99 基线/容量/完整性命令行基准 |
| [`test/`](test) | `node:test` 测试套件 |

## 每轮判定（verdict）

`evaluateFetchRound({ session, maxBytes, requested, response, rebalanceEvents })` 返回：

- `complete` / `valid`：该轮是否完整且记账正确；
- `status`：`complete`、`bytes-truncated`、`partition-limit`、`partition-set-stale`、`stale-epoch`、`session-expired`、`session-not-found`、`offset-error` 等；
- `cursors` / `cursorUpdates`：每个请求分区的正确续读位置（含 `from -> to`、是否推进、交付条数与字节数）；
- `truncatedKeys`、`emptyWithDataKeys`、`caughtUpEmptyKeys`、`missingKeys`、`omittedKeys`、`unknownSessionKeys`、`offsetErrors`；
- `actions`：推荐下一步（`continue-fetch`、`update-session-partition-set`、`fetch-omitted-wave`、`adopt-epoch`、`create-session`、`halt-and-inspect` 等）；
- `nextRequest`：可直接发送的下一轮请求（session、epoch、maxBytes 与各分区 offset）。

`FetchSessionValidator` 在判定之上维护客户端状态：`createSession()`、`ingestRebalance()` / `expandPartitions()`、`fetchRound()`、`runRoundWithRecovery()`、`drain()`，并维护 `deliveredRecords`（默认最多保留 10,000 条诊断记录，可通过 `maxDeliveredRecords` / `maxDeliveryBytes` 调整）、累计 `stats` 与 `ConsumptionLedger`。权威续读位置是 `cursors`；诊断日志有界，不会随长跑无限增长。调用 `memoryStats()` 可查看游标数、各环形历史长度、交付日志保留量和 broker session 容量/淘汰计数。

Broker 默认最多保留 64 个 session（`maxSessions` 可配置）。容量不足时先清理 TTL 过期 session，再按最近使用顺序淘汰最旧 session；被淘汰 session 的下一次 fetch 收到 `SESSION_NOT_FOUND`，协调器会保留游标并只重建该 session，不会把所有消费者重置到 offset 0。

## 测试覆盖

`node --test` 发现并运行 `test/*.test.js`：

- [`test/partition-expansion.test.js`](test/partition-expansion.test.js)：分区新增——旧 session 部分返回、`partition-set-stale` 判定、rebalance 事件消费与 epoch 递增、自动同步恢复、全量恰好一次；
- [`test/max-bytes-boundary.test.js`](test/max-bytes-boundary.test.js)：`maxBytes` 等于边界（20 = 2×10）、差 1 字节、小于单条记录的空截断、跨分区字节饥饿、极小预算多轮续读；
- [`test/session-expiry.test.js`](test/session-expiry.test.js)：TTL 过期后重建 session 并保留游标续读、session 被删除的 not-found 恢复、外部 epoch 递增后的 stale-epoch 采纳；
- [`test/broker-limits.test.js`](test/broker-limits.test.js)：broker 侧分区数上限、未知分区、字节装填与过期/陈旧信封；
- [`test/round-validator.test.js`](test/round-validator.test.js)：纯判定的边界语义，包括 `nextOffset` 跳变检测、空响应两种语义、错误动作映射；
- [`test/integrity-stress.test.js`](test/integrity-stress.test.js)：固定种子随机混合分区扩展/移除、`max_bytes`、TTL、session 删除和外部 epoch 递增；12 分区 × 160 条记录最终重复/遗漏/越界均为 0，请求 offset 不回退；
- [`test/consumer-group.test.js`](test/consumer-group.test.js)：多消费者重平衡只迁移受影响分区，部分消费的分区从 committed offset 续读，未变化 consumer 的 session 不重建；单 consumer 过期只恢复自身；
- [`test/memory-bounds.test.js`](test/memory-bounds.test.js)：broker `maxSessions` 的 TTL/LRU 淘汰、协调器历史/交付日志容量、队列背压和累计计数器；
- [`test/performance-baseline.test.js`](test/performance-baseline.test.js)：普通 fetch 与协调器 drain 的 P99 阈值/基线守卫，并再次校验 8,192 条记录审计为零重复零遗漏；
- [`test/cli-demo.test.js`](test/cli-demo.test.js)：以子进程运行 README 中的演示命令并校验退出码与关键输出。

## 硬性验收口径

- **零重复**：`auditDeliveryIntegrity(...).duplicateCount === 0`，且 `ConsumptionLedger.duplicateCount === 0`。
- **零遗漏**：完整 drain 后 `missingCount === 0`、`unexpectedCount === 0`，每个分区游标等于日志长度。
- **P99 基线**：`npm run bench` 同时测量最小基线 fetch、固定负载普通 fetch 和完整 coordinator drain；脚本在 P99 超过绝对 SLO 或相对预算时以非零码退出。测试使用宽松但确定的 50 ms 守卫，避免共享 CI/本机多任务调度造成假失败。
- **内存上限**：broker session 数受 `maxSessions` 限制并记录淘汰；协调器的 `rounds`、`rebalanceLog`、`recoveries`、`deliveredRecords` 和事件队列均可配置上限；`memoryStats()` 暴露当前保留量与容量。
- **增量恢复**：分区变化走 `updateSession` 的 add/remove 与 epoch 递增；TTL/not-found 只重建当前 session 并保留客户端游标；stale epoch 只采纳新 epoch；多消费者组中未参与重平衡的 consumer 不发生 session 重建或 offset 重置。

## 用法示例

```js
import { SimulatedBroker, FetchSessionValidator, createRebalanceEvent, REBALANCE_TYPE, makeRecord } from './src/index.js';

const broker = new SimulatedBroker();
broker.seedPartition('orders', 0, [
  makeRecord(0, { size: 10 }),
  makeRecord(1, { size: 10 }),
  makeRecord(2, { size: 10 }),
]);
broker.seedPartition('orders', 1, [makeRecord(0, { size: 10 })]);

const client = new FetchSessionValidator(broker, { maxBytes: 20, maxPartitions: 8, ttlMs: 30_000 });
client.createSession(['orders:0']);

let verdict = client.fetchRound({ maxBytes: 20 });
console.log(verdict.status, client.cursorOf('orders:0')); // bytes-truncated 2

client.ingestRebalance(createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, ['orders:1']));
const drain = client.drain({ maxBytes: 20 });
console.log(drain.ok, client.deliveredRecords.length); // true 4
```
