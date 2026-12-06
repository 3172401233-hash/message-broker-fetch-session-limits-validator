import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FetchSessionValidator, FETCH_STATUS } from '../src/validator.js';
import { createRebalanceEvent, REBALANCE_TYPE } from '../src/rebalance.js';
import { createFixture, offsetsByKey } from '../src/testing/helpers.js';

test('分区移除事件增量更新 session：epoch 递增且后续轮次不再请求被移除分区', () => {
  const { broker } = createFixture({ partitions: 3, recordsPerPartition: 2, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096, maxPartitions: 8 });
  validator.createSession(['orders:0', 'orders:1', 'orders:2']);

  const before = validator.fetchRound({ maxBytes: 4096 });
  assert.equal(before.complete, true);
  assert.equal(validator.cursorOf('orders:1'), 2);

  validator.shrinkPartitions(['orders:1']);
  assert.equal(validator.session.epoch, 2);
  assert.deepEqual(validator.session.keys, ['orders:0', 'orders:2']);
  // Client cursor history is retained even though the partition is no longer active.
  assert.equal(validator.cursorOf('orders:1'), 2);

  const after = validator.fetchRound({ maxBytes: 4096 });
  assert.equal(after.status, FETCH_STATUS.COMPLETE);
  assert.deepEqual(after.accountedKeys, ['orders:0', 'orders:2']);
  assert.ok(!after.requestedKeys.includes('orders:1'));
});

test('混合 added/removed 重平衡事件入队后在下一轮被统一消费', () => {
  const { broker } = createFixture({ partitions: 3, recordsPerPartition: 1, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 4096 });
  validator.createSession(['orders:0', 'orders:1']);

  validator.ingestRebalance(
    createRebalanceEvent(REBALANCE_TYPE.REBALANCE, [], {
      added: ['orders:2'],
      removed: ['orders:1'],
    }),
  );
  assert.equal(validator.eventQueue.length, 1);

  const round = validator.fetchRound({ maxBytes: 4096 });
  assert.equal(validator.eventQueue.length, 0);
  assert.equal(round.rebalance.count, 1);
  assert.deepEqual(round.rebalance.added, ['orders:2']);
  assert.deepEqual(round.rebalance.removed, ['orders:1']);
  assert.deepEqual(validator.session.keys, ['orders:0', 'orders:2']);
  assert.deepEqual(round.accountedKeys, ['orders:0', 'orders:2']);

  const delivered = offsetsByKey(validator);
  assert.deepEqual(delivered['orders:0'], [0]);
  assert.deepEqual(delivered['orders:2'], [0]);
  assert.equal(delivered['orders:1'], undefined);
});
