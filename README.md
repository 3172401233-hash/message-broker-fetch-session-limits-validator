# message-broker-fetch-session-limits-validator

Fetch Session 限制验证器：模拟 Kafka 风格的 broker fetch session，同时处理**分区数上限**、**`max_bytes` 字节截断**和**增量会话/重平衡更新**，并逐轮计算 fetch 是否完整、给出正确的续读 offset。

运行环境：Node.js `v24.16.0`，纯 ESM、零第三方依赖。

## 快速开始

```bash
node --test            # 运行全部测试（等价于 npm test）
node bin/fetch-session-validator.js   # 运行三个场景的可执行自检演示（等价于 npm run demo）
```

预期 `node --test` 全部通过；演示脚本会打印三个场景的逐步判定并以退出码 `0` 结束。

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

## 模块结构

| 文件 | 职责 |
| --- | --- |
| [`src/model.js`](src/model.js) | 分区 key 解析、记录工厂与字节计量、可注入时钟 |
| [`src/rebalance.js`](src/rebalance.js) | 重平衡事件类型、构造与 added/removed 汇总 |
| [`src/broker.js`](src/broker.js) | 模拟 broker：日志、session 生命周期、三类限制与错误信封 |
| [`src/validator.js`](src/validator.js) | `evaluateFetchRound` 纯判定 + `FetchSessionValidator` 有状态协调器（游标、事件队列、恢复、drain） |
| [`src/index.js`](src/index.js) | 统一导出 |
| [`src/testing/helpers.js`](src/testing/helpers.js) | 测试共享的模拟 broker/日志夹具与断言辅助 |
| [`bin/fetch-session-validator.js`](bin/fetch-session-validator.js) | 三场景中文自检演示 |
| [`test/`](test) | `node:test` 测试套件 |

## 每轮判定（verdict）

`evaluateFetchRound({ session, maxBytes, requested, response, rebalanceEvents })` 返回：

- `complete` / `valid`：该轮是否完整且记账正确；
- `status`：`complete`、`bytes-truncated`、`partition-limit`、`partition-set-stale`、`stale-epoch`、`session-expired`、`session-not-found`、`offset-error` 等；
- `cursors` / `cursorUpdates`：每个请求分区的正确续读位置（含 `from -> to`、是否推进、交付条数与字节数）；
- `truncatedKeys`、`emptyWithDataKeys`、`caughtUpEmptyKeys`、`missingKeys`、`omittedKeys`、`unknownSessionKeys`、`offsetErrors`；
- `actions`：推荐下一步（`continue-fetch`、`update-session-partition-set`、`fetch-omitted-wave`、`adopt-epoch`、`create-session`、`halt-and-inspect` 等）；
- `nextRequest`：可直接发送的下一轮请求（session、epoch、maxBytes 与各分区 offset）。

`FetchSessionValidator` 在判定之上维护客户端状态：`createSession()`、`ingestRebalance()` / `expandPartitions()`、`fetchRound()`、`runRoundWithRecovery()`、`drain()`，并累计 `deliveredRecords` 便于校验恰好一次。

## 测试覆盖

`node --test` 发现并运行 `test/*.test.js`：

- [`test/partition-expansion.test.js`](test/partition-expansion.test.js)：分区新增——旧 session 部分返回、`partition-set-stale` 判定、rebalance 事件消费与 epoch 递增、自动同步恢复、全量恰好一次；
- [`test/max-bytes-boundary.test.js`](test/max-bytes-boundary.test.js)：`maxBytes` 等于边界（20 = 2×10）、差 1 字节、小于单条记录的空截断、跨分区字节饥饿、极小预算多轮续读；
- [`test/session-expiry.test.js`](test/session-expiry.test.js)：TTL 过期后重建 session 并保留游标续读、session 被删除的 not-found 恢复、外部 epoch 递增后的 stale-epoch 采纳；
- [`test/broker-limits.test.js`](test/broker-limits.test.js)：broker 侧分区数上限、未知分区、字节装填与过期/陈旧信封；
- [`test/round-validator.test.js`](test/round-validator.test.js)：纯判定的边界语义，包括 `nextOffset` 跳变检测、空响应两种语义、错误动作映射；
- [`test/cli-demo.test.js`](test/cli-demo.test.js)：以子进程运行 README 中的演示命令并校验退出码与关键输出。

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
