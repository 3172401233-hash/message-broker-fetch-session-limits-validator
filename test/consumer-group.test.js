import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SimulatedBroker } from '../src/broker.js';
import { ConsumerGroupCoordinator } from '../src/consumer-group.js';
import { createMutableClock, makeRecord } from '../src/model.js';

function seedGroupBroker(partitionCount = 7, recordsPerPartition = 10, recordSize = 10) {
  const broker = new SimulatedBroker({ maxSessions: 16 });
  seedBrokerRecords(broker, partitionCount, recordsPerPartition, recordSize);
  return broker;
}

function seedBrokerRecords(broker, partitionCount, recordsPerPartition = 10, recordSize = 10) {
  for (let partition = 0; partition < partitionCount; partition += 1) {
    broker.seedPartition(
      'orders',
      partition,
      Array.from({ length: recordsPerPartition }, (offset) =>
        makeRecord(offset, { size: recordSize, value: `orders-${partition}-${offset}` }),
      ),
    );
  }
}

function installRequestSpy(broker) {
  const requests = [];
  const originalFetch = broker.fetch.bind(broker);
  broker.fetch = (request) => {
    requests.push({
      sessionId: request.sessionId,
      offsets: Object.fromEntries(
        (request.partitions ?? []).map((partition) => [`${partition.topic}:${partition.partition}`, partition.offset]),
      ),
    });
    return originalFetch(request);
  };
  return requests;
}

function deliveredOffsets(validator, key) {
  return validator.deliveredRecords
    .filter((record) => record.partitionKey === key)
    .map((record) => record.offset)
    .sort((left, right) => left - right);
}

function assertRequestOffsetsNeverMoveBackward(requests) {
  const previousOffsets = new Map();
  for (const request of requests) {
    for (const [key, offset] of Object.entries(request.offsets)) {
      const previous = previousOffsets.get(key);
      if (previous !== undefined) {
        assert.ok(
          offset >= previous,
          `request offset for ${key} moved backward: ${previous} -> ${offset}`,
        );
      }
      previousOffsets.set(key, offset);
    }
  }
}

test('group rebalance moves only affected partitions and preserves committed offsets', () => {
  const broker = seedGroupBroker();
  const requests = installRequestSpy(broker);
  const group = new ConsumerGroupCoordinator(broker, { maxBytes: 4096, maxPartitions: 8 });
  const consumerA = group.addConsumer('A', ['orders:0', 'orders:1']);
  const consumerB = group.addConsumer('B', ['orders:2', 'orders:3']);
  const consumerC = group.addConsumer('C', ['orders:4', 'orders:5']);
  const consumerD = group.addConsumer('D', ['orders:6']);

  const sessionIds = {
    A: consumerA.session.sessionId,
    B: consumerB.session.sessionId,
    C: consumerC.session.sessionId,
    D: consumerD.session.sessionId,
  };
  const epochs = {
    A: consumerA.session.epoch,
    B: consumerB.session.epoch,
    C: consumerC.session.epoch,
    D: consumerD.session.epoch,
  };

  // A 30-byte round fills the first partition of each two-partition consumer
  // with exactly three 10-byte records; the second partition stays at offset 0.
  for (const consumer of [consumerA, consumerB, consumerC, consumerD]) {
    const round = consumer.fetchRound({ maxBytes: 30 });
    assert.equal(round.valid, true);
  }
  assert.equal(consumerA.cursorOf('orders:0'), 3);
  assert.equal(consumerA.cursorOf('orders:1'), 0);
  assert.equal(consumerB.cursorOf('orders:2'), 3);
  assert.equal(consumerB.cursorOf('orders:3'), 0);
  assert.equal(consumerC.cursorOf('orders:4'), 3);
  assert.equal(consumerC.cursorOf('orders:5'), 0);
  assert.equal(consumerD.cursorOf('orders:6'), 3);

  const rebalance = group.rebalance({
    A: ['orders:1', 'orders:3'],
    B: ['orders:2'],
    C: ['orders:0', 'orders:4', 'orders:5'],
    D: ['orders:6'],
  });

  assert.deepEqual(rebalance.removedByConsumer.A, ['orders:0']);
  assert.deepEqual(rebalance.removedByConsumer.B, ['orders:3']);
  assert.deepEqual(rebalance.addedByConsumer.C, ['orders:0']);
  assert.deepEqual(rebalance.addedByConsumer.A, ['orders:3']);

  // No consumer is replaced; only incremental epoch updates occur.
  for (const [id, consumer] of [['A', consumerA], ['B', consumerB], ['C', consumerC], ['D', consumerD]]) {
    assert.equal(consumer.session.sessionId, sessionIds[id], `${id} session must not be recreated`);
  }
  assert.equal(consumerA.session.epoch, epochs.A + 2);
  assert.equal(consumerB.session.epoch, epochs.B + 1);
  assert.equal(consumerC.session.epoch, epochs.C + 1);
  assert.equal(consumerD.session.epoch, epochs.D);
  assert.equal(broker.sessionSequence, 4);

  const drain = group.drainAll({ maxBytes: 100, maxRounds: 500 });
  assert.equal(drain.ok, true, JSON.stringify(drain.results.map((result) => ({
    id: result.consumerId,
    ok: result.ok,
    status: result.status,
    pending: result.pending,
  }))));
  assert.equal(drain.audit.ok, true, JSON.stringify(drain.audit));
  assert.equal(drain.audit.expectedCount, 70);
  assert.equal(drain.audit.deliveredCount, 70);
  assert.equal(drain.audit.duplicateCount, 0);
  assert.equal(drain.audit.missingCount, 0);

  for (let partition = 0; partition < 7; partition += 1) {
    assert.equal(broker.getLog('orders', partition).length, 10);
    assert.equal(drain.committedOffsets[`orders:${partition}`], 10);
    assert.equal(group.committedOffsets.get(`orders:${partition}`), 10);
  }

  // The partially consumed orders:0 prefix was delivered by A; C resumes at 3.
  assert.deepEqual(deliveredOffsets(consumerA, 'orders:0'), [0, 1, 2]);
  assert.deepEqual(deliveredOffsets(consumerC, 'orders:0'), [3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(deliveredOffsets(consumerB, 'orders:2'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(deliveredOffsets(consumerA, 'orders:2'), []);
  assert.deepEqual(deliveredOffsets(consumerA, 'orders:3'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(deliveredOffsets(consumerC, 'orders:4'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(deliveredOffsets(consumerC, 'orders:5'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);
  assert.deepEqual(deliveredOffsets(consumerD, 'orders:6'), [0, 1, 2, 3, 4, 5, 6, 7, 8, 9]);

  assertRequestOffsetsNeverMoveBackward(requests);
});

test('one consumer session expiry recovers only that consumer and preserves group cursors', () => {
  const clock = createMutableClock(0);
  const broker = new SimulatedBroker({ now: clock.now, maxSessions: 16 });
  seedBrokerRecords(broker, 4, 4, 10);
  const group = new ConsumerGroupCoordinator(broker, { maxBytes: 4096, maxPartitions: 8, ttlMs: 60_000 });
  const expiredConsumer = group.addConsumer('A', ['orders:0', 'orders:1'], { ttlMs: 1000 });
  const stableConsumer = group.addConsumer('B', ['orders:2', 'orders:3'], { ttlMs: 60_000 });
  const expiredSessionId = expiredConsumer.session.sessionId;
  const stableSessionId = stableConsumer.session.sessionId;

  expiredConsumer.fetchRound({ maxBytes: 20 });
  stableConsumer.fetchRound({ maxBytes: 20 });
  assert.equal(expiredConsumer.cursorOf('orders:0'), 2);
  assert.equal(stableConsumer.cursorOf('orders:2'), 2);

  clock.advance(1001);
  const drain = group.drainAll({ maxBytes: 100, maxRounds: 200 });

  assert.equal(drain.ok, true);
  assert.equal(drain.audit.duplicateCount, 0);
  assert.equal(drain.audit.missingCount, 0);
  assert.equal(drain.audit.expectedCount, 16);
  assert.equal(drain.audit.deliveredCount, 16);
  assert.notEqual(expiredConsumer.session.sessionId, expiredSessionId);
  assert.equal(stableConsumer.session.sessionId, stableSessionId);
  assert.equal(expiredConsumer.cursorOf('orders:0'), 4);
  assert.equal(expiredConsumer.cursorOf('orders:1'), 4);
  assert.equal(stableConsumer.cursorOf('orders:2'), 4);
  assert.equal(stableConsumer.cursorOf('orders:3'), 4);
});
