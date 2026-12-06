import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FetchSessionValidator, FETCH_STATUS } from '../src/validator.js';
import { createFixture, offsetsByKey } from '../src/testing/helpers.js';

test('max_bytes=20 边界：每轮恰好两条 10 字节记录，offset 逐级续读不丢不重', () => {
  const { broker } = createFixture({ partitions: 1, recordsPerPartition: 5, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 20, maxPartitions: 4 });
  validator.createSession(['orders:0']);

  const round1 = validator.fetchRound({ maxBytes: 20 });
  assert.equal(round1.status, FETCH_STATUS.BYTES_TRUNCATED);
  assert.deepEqual(round1.truncatedKeys, ['orders:0']);
  assert.deepEqual(round1.cursorUpdates[0], {
    key: 'orders:0',
    from: 0,
    to: 2,
    advanced: true,
    delivered: 2,
    bytes: 20,
  });
  assert.equal(validator.cursorOf('orders:0'), 2);
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1]);

  const round2 = validator.fetchRound({ maxBytes: 20 });
  assert.equal(round2.status, FETCH_STATUS.BYTES_TRUNCATED);
  assert.equal(validator.cursorOf('orders:0'), 4);
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1, 2, 3]);

  const round3 = validator.fetchRound({ maxBytes: 20 });
  assert.equal(round3.complete, true);
  assert.equal(round3.status, FETCH_STATUS.COMPLETE);
  assert.equal(validator.cursorOf('orders:0'), 5);
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1, 2, 3, 4]);
});

test('max_bytes 比边界大 1 时仍按记录粒度截断，续读位置正确', () => {
  const { broker } = createFixture({ partitions: 1, recordsPerPartition: 5, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 21 });
  validator.createSession(['orders:0']);

  const first = validator.fetchRound({ maxBytes: 21 });
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1]);
  assert.equal(validator.cursorOf('orders:0'), 2);
  assert.equal(first.status, FETCH_STATUS.BYTES_TRUNCATED);

  const drain = validator.drain({ maxBytes: 21 });
  assert.equal(drain.ok, true);
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1, 2, 3, 4]);
  assert.equal(validator.cursorOf('orders:0'), 5);
});

test('max_bytes 小于单条记录：空响应用 empty-with-data 表示，游标不动，放宽后读全', () => {
  const { broker } = createFixture({ partitions: 1, recordsPerPartition: 3, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 9 });
  validator.createSession(['orders:0']);

  const emptyRound = validator.fetchRound({ maxBytes: 9 });
  assert.equal(emptyRound.complete, false);
  assert.equal(emptyRound.status, FETCH_STATUS.BYTES_TRUNCATED);
  assert.deepEqual(emptyRound.emptyWithDataKeys, ['orders:0']);
  assert.deepEqual(emptyRound.caughtUpEmptyKeys, []);
  assert.equal(emptyRound.cursorUpdates[0].delivered, 0);
  assert.equal(emptyRound.nextRequest.partitions[0].offset, 0);
  assert.equal(validator.cursorOf('orders:0'), 0);
  assert.equal(validator.deliveredRecords.length, 0);

  const drain = validator.drain({ maxBytes: 100 });
  assert.equal(drain.ok, true);
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1, 2]);
  assert.equal(validator.cursorOf('orders:0'), 3);
});

test('跨分区字节饥饿：前序分区占满预算时后序分区为空截断，各自保留正确 offset', () => {
  const { broker } = createFixture({ partitions: 2, recordsPerPartition: 3, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 15, maxPartitions: 4 });
  validator.createSession(['orders:0', 'orders:1']);

  const round = validator.fetchRound({ maxBytes: 15 });
  assert.equal(round.status, FETCH_STATUS.BYTES_TRUNCATED);
  assert.deepEqual(round.truncatedKeys.sort(), ['orders:0', 'orders:1']);
  assert.deepEqual(round.emptyWithDataKeys, ['orders:1']);
  assert.equal(validator.cursorOf('orders:0'), 1);
  assert.equal(validator.cursorOf('orders:1'), 0);

  const drain = validator.drain({ maxBytes: 100 });
  assert.equal(drain.ok, true);
  const delivered = offsetsByKey(validator);
  assert.deepEqual(delivered['orders:0'], [0, 1, 2]);
  assert.deepEqual(delivered['orders:1'], [0, 1, 2]);
});

test('drain 在极小 max_bytes 下多轮续读，全部记录恰好一次', () => {
  const { broker } = createFixture({ partitions: 3, recordsPerPartition: 4, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { maxBytes: 10, maxPartitions: 8 });
  validator.createSession(['orders:0', 'orders:1', 'orders:2']);

  const drain = validator.drain({ maxBytes: 10, maxRounds: 100 });
  assert.equal(drain.ok, true);
  assert.ok(drain.roundCount > 3, 'tiny budget should require several rounds');

  const delivered = offsetsByKey(validator);
  for (let partition = 0; partition < 3; partition += 1) {
    assert.deepEqual(delivered[`orders:${partition}`], [0, 1, 2, 3]);
    assert.equal(validator.cursorOf(`orders:${partition}`), 4);
  }
  assert.equal(validator.deliveredRecords.length, 12);
});
