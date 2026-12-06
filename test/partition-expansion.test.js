import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FetchSessionValidator, FETCH_STATUS } from '../src/validator.js';
import { createRebalanceEvent, REBALANCE_TYPE } from '../src/rebalance.js';
import { createFixture, offsetsByKey } from '../src/testing/helpers.js';

test('客户端扩充分区后复用旧 session：旧轮次只覆盖旧分区并被判定 stale', () => {
  const { broker } = createFixture({ partitions: 4, recordsPerPartition: 4, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 8 });
  validator.createSession(['orders:0', 'orders:1']);

  const staleRound = validator.fetchRound({
    keys: ['orders:0', 'orders:1', 'orders:2', 'orders:3'],
  });

  assert.equal(staleRound.complete, false);
  assert.equal(staleRound.valid, true);
  assert.equal(staleRound.status, FETCH_STATUS.PARTITION_SET_STALE);
  assert.deepEqual(staleRound.missingKeys, ['orders:2', 'orders:3']);
  assert.deepEqual(staleRound.unknownSessionKeys, ['orders:2', 'orders:3']);
  assert.ok(staleRound.actions.includes('update-session-partition-set'));

  // Old partitions keep advancing; the new partitions are not dropped or
  // marked empty — their cursors stay at the start position.
  assert.equal(validator.cursorOf('orders:0'), 4);
  assert.equal(validator.cursorOf('orders:1'), 4);
  assert.equal(validator.cursorOf('orders:2'), 0);
  assert.equal(validator.cursorOf('orders:3'), 0);

  const delivered = offsetsByKey(validator);
  assert.deepEqual(delivered['orders:0'], [0, 1, 2, 3]);
  assert.deepEqual(delivered['orders:1'], [0, 1, 2, 3]);
  assert.equal(delivered['orders:2'], undefined);
});

test('消费 rebalance 事件并增量更新 session（epoch 递增）后，新分区数据完整且不重复', () => {
  const { broker } = createFixture({ partitions: 4, recordsPerPartition: 3, recordSize: 12 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 8 });
  validator.createSession(['orders:0', 'orders:1']);

  // First the buggy-style stale round over the expanded assignment.
  validator.fetchRound({ keys: ['orders:0', 'orders:1', 'orders:2', 'orders:3'] });
  assert.equal(validator.session.epoch, 1);

  // The rebalance event arrives and is consumed by the next round.
  validator.ingestRebalance(
    createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, [
      { topic: 'orders', partition: 2 },
      { topic: 'orders', partition: 3 },
    ]),
  );
  const drain = validator.drain({ maxBytes: 120 });

  assert.equal(drain.ok, true);
  assert.equal(validator.session.epoch, 2);
  assert.deepEqual(validator.session.keys, ['orders:0', 'orders:1', 'orders:2', 'orders:3']);
  assert.equal(validator.rebalanceLog.length, 1);
  assert.equal(validator.rebalanceLog[0].type, REBALANCE_TYPE.PARTITIONS_ADDED);

  const delivered = offsetsByKey(validator);
  for (let partition = 0; partition < 4; partition += 1) {
    const key = `orders:${partition}`;
    assert.deepEqual(delivered[key], [0, 1, 2], `${key} records delivered exactly once`);
    assert.equal(validator.cursorOf(key), 3);
  }
  assert.equal(validator.deliveredRecords.length, 12);
});

test('runRoundWithRecovery 自动同步缺失分区并在同一轮恢复后读全', () => {
  const { broker } = createFixture({ partitions: 3, recordsPerPartition: 2, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 8 });
  validator.createSession(['orders:0']);

  const verdict = validator.runRoundWithRecovery({
    keys: ['orders:0', 'orders:1', 'orders:2'],
    maxBytes: 4096,
  });

  assert.equal(verdict.recoveredFrom, FETCH_STATUS.PARTITION_SET_STALE);
  assert.equal(verdict.complete, true);
  assert.equal(validator.session.epoch, 2);
  assert.deepEqual(validator.session.keys, ['orders:0', 'orders:1', 'orders:2']);
  assert.ok(
    validator.recoveries.some((entry) => entry.type === 'update-session-partition-set'),
  );

  const delivered = offsetsByKey(validator);
  assert.deepEqual(delivered['orders:0'], [0, 1]);
  assert.deepEqual(delivered['orders:1'], [0, 1]);
  assert.deepEqual(delivered['orders:2'], [0, 1]);
});

test('expandPartitions 便捷路径立即应用重平衡，下一轮即覆盖新分区', () => {
  const { broker } = createFixture({ partitions: 3, recordsPerPartition: 2, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096 });
  validator.createSession(['orders:0']);

  validator.expandPartitions([{ topic: 'orders', partition: 1 }, 'orders:2']);
  const round = validator.fetchRound({ maxBytes: 4096 });

  assert.equal(round.status, FETCH_STATUS.COMPLETE);
  assert.deepEqual(round.accountedKeys, ['orders:0', 'orders:1', 'orders:2']);
  assert.equal(validator.session.epoch, 2);
});

test('drain 在分区数超过 maxPartitions 时分波覆盖全部分区且不丢记录', () => {
  const { broker } = createFixture({ partitions: 5, recordsPerPartition: 3, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 2 });
  validator.createSession([
    'orders:0',
    'orders:1',
    'orders:2',
    'orders:3',
    'orders:4',
  ]);

  const drain = validator.drain({ maxBytes: 4096 });
  assert.equal(drain.ok, true);
  assert.ok(drain.roundCount >= 3, `expected at least 3 waves, got ${drain.roundCount}`);

  const delivered = offsetsByKey(validator);
  for (let partition = 0; partition < 5; partition += 1) {
    assert.deepEqual(delivered[`orders:${partition}`], [0, 1, 2]);
    assert.equal(validator.cursorOf(`orders:${partition}`), 3);
  }
  assert.equal(validator.deliveredRecords.length, 15);
});
