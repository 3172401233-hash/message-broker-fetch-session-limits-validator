#!/usr/bin/env node
// Standalone demo/self-check for the fetch-session limits validator.
// Every broker/session/log state is simulated in-process (see src/broker.js);
// no network or real message broker is involved.
//
// Run: node bin/fetch-session-validator.js   (or: npm run demo)

import { SimulatedBroker } from '../src/broker.js';
import { FetchSessionValidator, FETCH_STATUS } from '../src/validator.js';
import { createRebalanceEvent, REBALANCE_TYPE } from '../src/rebalance.js';
import { createMutableClock, makeRecord } from '../src/model.js';

const checks = [];

function check(name, condition, detail = '') {
  checks.push({ name, ok: Boolean(condition) });
  const mark = condition ? 'PASS' : 'FAIL';
  console.log(`  [${mark}] ${name}${detail ? ` :: ${detail}` : ''}`);
}

function seedOrders(broker, partitions, recordsPerPartition, recordSize) {
  for (let partition = 0; partition < partitions; partition += 1) {
    broker.seedPartition(
      'orders',
      partition,
      Array.from({ length: recordsPerPartition }, (_, offset) =>
        makeRecord(offset, { size: recordSize, value: `orders-${partition}-${offset}` }),
      ),
    );
  }
}

function offsetsFor(validator, key) {
  return validator.deliveredRecords
    .filter((record) => record.partitionKey === key)
    .map((record) => record.offset);
}

function scenarioPartitionExpansion() {
  console.log('\n=== 场景 1：分区新增 —— 旧 session 只返回部分分区 ===');
  const broker = new SimulatedBroker();
  seedOrders(broker, 4, 3, 12);
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 8 });
  validator.createSession(['orders:0', 'orders:1']);

  // Buggy-style reuse of the old session id/epoch after expanding assignment.
  const staleRound = validator.fetchRound({
    keys: ['orders:0', 'orders:1', 'orders:2', 'orders:3'],
  });
  console.log(`  旧 session 轮次状态=${staleRound.status}，缺失分区=${staleRound.missingKeys.join(',') || '无'}`);
  check('旧 session 轮次被判为 partition-set-stale', staleRound.status === FETCH_STATUS.PARTITION_SET_STALE);
  check('新增分区没有被误判为“无数据”', staleRound.missingKeys.length === 2);
  check('旧分区游标正常推进', validator.cursorOf('orders:0') === 3);
  check('新分区游标保持 0 等待同步', validator.cursorOf('orders:2') === 0);

  // Correct path: consume the rebalance event, incrementally extend the session
  // (epoch bumps), then drain.
  validator.ingestRebalance(
    createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, [
      { topic: 'orders', partition: 2 },
      { topic: 'orders', partition: 3 },
    ]),
  );
  const drain = validator.drain({ maxBytes: 120 });
  const allOnce = [0, 1, 2, 3].every(
    (partition) => JSON.stringify(offsetsFor(validator, `orders:${partition}`)) === JSON.stringify([0, 1, 2]),
  );
  check('重平衡后四个分区全部读完且每条恰好一次', drain.ok && allOnce, `epoch=${validator.session.epoch}`);
  check('session epoch 已随增量更新递增', validator.session.epoch === 2);
}

function scenarioMaxBytesBoundary() {
  console.log('\n=== 场景 2：max_bytes 边界截断与 offset 续读 ===');
  const broker = new SimulatedBroker();
  seedOrders(broker, 1, 5, 10);
  const validator = new FetchSessionValidator(broker, { maxBytes: 20 });
  validator.createSession(['orders:0']);

  const round1 = validator.fetchRound({ maxBytes: 20 });
  console.log(`  第 1 轮 delivered=[${offsetsFor(validator, 'orders:0')}] nextOffset=${validator.cursorOf('orders:0')}`);
  check('20 字节恰好容纳两条 10 字节记录', JSON.stringify(offsetsFor(validator, 'orders:0')) === '[0,1]');
  check('边界轮被标记 bytes-truncated', round1.status === FETCH_STATUS.BYTES_TRUNCATED);
  check('续读位置保留为 2', validator.cursorOf('orders:0') === 2);

  const round2 = validator.fetchRound({ maxBytes: 20 });
  console.log(`  第 2 轮 delivered=[${offsetsFor(validator, 'orders:0').slice(2)}] nextOffset=${validator.cursorOf('orders:0')}`);
  check('第 2 轮从 offset 2 续读', JSON.stringify(offsetsFor(validator, 'orders:0').slice(2)) === '[2,3]');
  check('第 2 轮后仍有 offset 4 未读', round2.truncatedKeys.includes('orders:0'));

  const round3 = validator.fetchRound({ maxBytes: 20 });
  console.log(`  第 3 轮 delivered 累计=[${offsetsFor(validator, 'orders:0')}]`);
  check('第 3 轮读完全部 5 条且轮次完整', round3.complete && validator.cursorOf('orders:0') === 5);
  check('累计记录无重复无丢失', JSON.stringify(offsetsFor(validator, 'orders:0')) === JSON.stringify([0, 1, 2, 3, 4]));

  // Undersized budget: a record larger than the budget yields an empty but
  // truncated partition; the cursor must not move.
  const smallBroker = new SimulatedBroker();
  seedOrders(smallBroker, 1, 3, 10);
  const smallValidator = new FetchSessionValidator(smallBroker, { maxBytes: 9 });
  smallValidator.createSession(['orders:0']);
  const emptyRound = smallValidator.fetchRound({ maxBytes: 9 });
  check('预算小于单条记录时返回空记录', emptyRound.accountedKeys.length === 1 && emptyRound.cursorUpdates[0].delivered === 0);
  check('空响应被识别为 empty-with-data', emptyRound.emptyWithDataKeys.includes('orders:0'));
  check('空截断轮不推进 offset', smallValidator.cursorOf('orders:0') === 0);
  const drained = smallValidator.drain({ maxBytes: 100 });
  check('放宽预算后空分区数据完整读出', drained.ok && JSON.stringify(offsetsFor(smallValidator, 'orders:0')) === '[0,1,2]');
}

function scenarioSessionExpiry() {
  console.log('\n=== 场景 3：session 过期与恢复（保留续读位置）===');
  const clock = createMutableClock(0);
  const broker = new SimulatedBroker({ now: clock.now });
  seedOrders(broker, 2, 4, 10);
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 8, ttlMs: 1000 });
  validator.createSession(['orders:0', 'orders:1']);
  const originalSessionId = validator.session.sessionId;

  const partial = validator.fetchRound({ maxBytes: 20 });
  console.log(`  过期前部分轮状态=${partial.status}，orders:0 游标=${validator.cursorOf('orders:0')}，orders:1 游标=${validator.cursorOf('orders:1')}`);
  check('过期前已推进 orders:0 到 offset 2', validator.cursorOf('orders:0') === 2);

  clock.advance(1001);
  const drain = validator.drain({ maxBytes: 100 });
  const recovery = validator.recoveries.find((entry) => entry.type === 'create-session');
  check('过期后自动重建 session', Boolean(recovery) && validator.session.sessionId !== originalSessionId);
  check('重建后 epoch 从 1 重新开始', validator.session.epoch === 1);
  check('drain 在恢复后完成', drain.ok);
  const p0 = offsetsFor(validator, 'orders:0');
  const p1 = offsetsFor(validator, 'orders:1');
  check('orders:0 从保留的 offset 2 续读且全量恰好一次', JSON.stringify(p0) === JSON.stringify([0, 1, 2, 3]), `got [${p0}]`);
  check('orders:1 全量恰好一次', JSON.stringify(p1) === JSON.stringify([0, 1, 2, 3]), `got [${p1}]`);
}

scenarioPartitionExpansion();
scenarioMaxBytesBoundary();
scenarioSessionExpiry();

const failed = checks.filter((entry) => !entry.ok);
console.log(`\n检查结果: ${checks.length - failed.length}/${checks.length} 通过`);
console.log('说明: 本演示中的 broker、fetch session、epoch、日志与时钟全部为进程内模拟状态。');
if (failed.length > 0) {
  console.error(`演示自检失败: ${failed.map((entry) => entry.name).join('; ')}`);
  process.exit(1);
}
console.log('全部场景自检通过。运行 `node --test` 执行完整测试套件。');
