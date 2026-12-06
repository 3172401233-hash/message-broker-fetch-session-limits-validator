import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SimulatedBroker, BROKER_ERROR, BrokerProtocolError } from '../src/broker.js';
import { createMutableClock, makeRecord } from '../src/model.js';
import { createFixture } from '../src/testing/helpers.js';

function brokerWithOnePartition(recordCount = 5, recordSize = 10) {
  const broker = new SimulatedBroker();
  broker.seedPartition(
    'orders',
    0,
    Array.from({ length: recordCount }, (_, offset) => makeRecord(offset, { size: recordSize })),
  );
  return broker;
}

function fetchOne(broker, session, maxBytes, offset = 0) {
  return broker.fetch({
    sessionId: session.sessionId,
    epoch: session.epoch,
    maxBytes,
    partitions: [{ topic: 'orders', partition: 0, offset }],
  });
}

test('max_bytes 恰好容纳整数条记录时边界记录被放入，nextOffset 指向下一条', () => {
  const broker = brokerWithOnePartition(5, 10);
  const session = broker.createSession({ partitions: ['orders:0'], maxBytes: 1024, maxPartitions: 4 });

  const response = fetchOne(broker, session, 20);
  const partition = response.partitionResults[0];

  assert.equal(response.ok, true);
  assert.deepEqual(partition.records.map((record) => record.offset), [0, 1]);
  assert.equal(response.bytes, 20);
  assert.equal(partition.bytes, 20);
  assert.equal(partition.nextOffset, 2);
  assert.equal(partition.logEndOffset, 5);
  assert.equal(partition.truncated, true);
  assert.equal(partition.reason, 'max_bytes');
});

test('max_bytes=21 时按记录粒度截断，多轮续读 offset 连续不跳变', () => {
  const broker = brokerWithOnePartition(5, 10);
  const session = broker.createSession({ partitions: ['orders:0'] });

  const response = fetchOne(broker, session, 21);
  const partition = response.partitionResults[0];

  assert.deepEqual(partition.records.map((record) => record.offset), [0, 1]);
  assert.equal(partition.nextOffset, 2);
  assert.equal(partition.truncated, true);

  const next = fetchOne(broker, session, 21, partition.nextOffset);
  const nextPartition = next.partitionResults[0];
  assert.deepEqual(nextPartition.records.map((record) => record.offset), [2, 3]);
  assert.equal(nextPartition.nextOffset, 4);
  assert.equal(nextPartition.truncated, true);

  const tail = fetchOne(broker, session, 21, nextPartition.nextOffset);
  const tailPartition = tail.partitionResults[0];
  assert.deepEqual(tailPartition.records.map((record) => record.offset), [4]);
  assert.equal(tailPartition.nextOffset, 5);
  assert.equal(tailPartition.truncated, false);
});

test('单条记录大于剩余预算时返回空记录并标记 truncated，offset 保持原位', () => {
  const broker = brokerWithOnePartition(3, 10);
  const session = broker.createSession({ partitions: ['orders:0'] });

  const empty = fetchOne(broker, session, 9);
  const partition = empty.partitionResults[0];
  assert.equal(partition.records.length, 0);
  assert.equal(partition.truncated, true);
  assert.equal(partition.hasMore, true);
  assert.equal(partition.nextOffset, 0);
  assert.equal(partition.reason, 'max_bytes');

  const fit = fetchOne(broker, session, 10);
  assert.deepEqual(fit.partitionResults[0].records.map((record) => record.offset), [0]);
  assert.equal(fit.partitionResults[0].nextOffset, 1);
});

test('分区数上限按 key 排序确定性省略尾部常用分区', () => {
  const { broker } = createFixture({ partitions: 4, recordsPerPartition: 2, recordSize: 10 });
  const session = broker.createSession({
    partitions: ['orders:0', 'orders:1', 'orders:2', 'orders:3'],
    maxPartitions: 2,
  });

  const response = broker.fetch({
    sessionId: session.sessionId,
    epoch: session.epoch,
    maxBytes: 1000,
    partitions: [0, 1, 2, 3].map((partition) => ({ topic: 'orders', partition, offset: 0 })),
  });

  assert.deepEqual(response.servedKeys, ['orders:0', 'orders:1']);
  assert.deepEqual(response.omittedKeys, ['orders:2', 'orders:3']);
  assert.equal(response.partitionLimitTruncated, true);
  assert.equal(response.truncated, true);
});

test('请求中不属于 session 集合的分区上报为 unknownSessionKeys', () => {
  const { broker } = createFixture({ partitions: 2 });
  const session = broker.createSession({ partitions: ['orders:0'] });

  const response = broker.fetch({
    sessionId: session.sessionId,
    epoch: session.epoch,
    maxBytes: 1000,
    partitions: [
      { topic: 'orders', partition: 0, offset: 0 },
      { topic: 'orders', partition: 1, offset: 0 },
    ],
  });

  assert.deepEqual(response.servedKeys, ['orders:0']);
  assert.deepEqual(response.unknownSessionKeys, ['orders:1']);
});

test('全局字节预算被前序分区耗尽时后序分区得到空的截断结果', () => {
  const { broker } = createFixture({ partitions: 2, recordsPerPartition: 3, recordSize: 10 });
  const session = broker.createSession({ partitions: ['orders:0', 'orders:1'] });

  const response = broker.fetch({
    sessionId: session.sessionId,
    epoch: session.epoch,
    maxBytes: 15,
    partitions: [
      { topic: 'orders', partition: 0, offset: 0 },
      { topic: 'orders', partition: 1, offset: 0 },
    ],
  });

  const [first, second] = response.partitionResults;
  assert.deepEqual(first.records.map((record) => record.offset), [0]);
  assert.equal(first.nextOffset, 1);
  assert.ok(first.truncated);
  assert.equal(second.records.length, 0);
  assert.ok(second.truncated);
  assert.equal(second.nextOffset, 0);
});

test('maxPartitionBytes 单分区预算按分区粒度截断并给出 reason', () => {
  const broker = brokerWithOnePartition(4, 10);
  const session = broker.createSession({ partitions: ['orders:0'] });

  const response = broker.fetch({
    sessionId: session.sessionId,
    epoch: session.epoch,
    maxBytes: 1000,
    maxPartitionBytes: 15,
    partitions: [{ topic: 'orders', partition: 0, offset: 0 }],
  });

  const partition = response.partitionResults[0];
  assert.deepEqual(partition.records.map((record) => record.offset), [0]);
  assert.equal(partition.nextOffset, 1);
  assert.equal(partition.truncated, true);
  assert.equal(partition.reason, 'max_partition_bytes');
});

test('TTL 过期返回 SESSION_EXPIRED 信封，旧 epoch 返回 STALE_EPOCH', () => {
  const clock = createMutableClock(0);
  const broker = new SimulatedBroker({ now: clock.now });
  broker.seedPartition('orders', 0, [makeRecord(0, { size: 10 })]);
  const session = broker.createSession({ partitions: ['orders:0'], ttlMs: 1000 });

  clock.advance(1001);
  const expired = fetchOne(broker, session, 100);
  assert.equal(expired.ok, false);
  assert.equal(expired.errorCode, BROKER_ERROR.SESSION_EXPIRED);

  const freshClock = createMutableClock(0);
  const liveBroker = new SimulatedBroker({ now: freshClock.now });
  liveBroker.seedPartition('orders', 0, [makeRecord(0)]);
  const liveSession = liveBroker.createSession({ partitions: ['orders:0'], ttlMs: 60_000 });
  const updated = liveBroker.updateSession(liveSession.sessionId, liveSession.epoch, { add: [] });
  assert.equal(updated.epoch, 2);

  const stale = liveBroker.fetch({
    sessionId: liveSession.sessionId,
    epoch: 1,
    maxBytes: 100,
    partitions: [{ topic: 'orders', partition: 0, offset: 0 }],
  });
  assert.equal(stale.ok, false);
  assert.equal(stale.errorCode, BROKER_ERROR.STALE_EPOCH);
  assert.equal(stale.epoch, 2);

  assert.throws(
    () => liveBroker.updateSession(liveSession.sessionId, 1, { add: [] }),
    (error) => error instanceof BrokerProtocolError && error.code === BROKER_ERROR.STALE_EPOCH,
  );
});
