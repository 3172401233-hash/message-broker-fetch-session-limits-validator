import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SimulatedBroker } from '../src/broker.js';
import { FetchSessionValidator } from '../src/validator.js';
import { createMutableClock } from '../src/model.js';
import { createFixture } from '../src/testing/helpers.js';
import { createRebalanceEvent, REBALANCE_TYPE } from '../src/rebalance.js';

test('broker session registry has a fixed capacity and evicts LRU sessions', () => {
  const clock = createMutableClock(0);
  const broker = new SimulatedBroker({ now: clock.now, maxSessions: 3, evictionLogCapacity: 8 });
  const first = broker.createSession({ partitions: ['t:0'], ttlMs: 1000 });
  const second = broker.createSession({ partitions: ['t:0'], ttlMs: 1000 });
  const third = broker.createSession({ partitions: ['t:0'], ttlMs: 1000 });

  assert.equal(broker.sessionMemoryStats().sessionCount, 3);

  const fourth = broker.createSession({ partitions: ['t:0'], ttlMs: 1000 });
  assert.equal(broker.sessions.has(first.sessionId), false);
  assert.equal(broker.sessions.has(fourth.sessionId), true);
  let stats = broker.sessionMemoryStats();
  assert.equal(stats.sessionCount, 3);
  assert.equal(stats.maxSessions, 3);
  assert.equal(stats.evictedCount, 1);
  assert.equal(stats.lruEvictionCount, 1);

  const touched = broker.fetch({
    sessionId: second.sessionId,
    epoch: second.epoch,
    partitions: [{ topic: 't', partition: 0, offset: 0 }],
  });
  assert.equal(touched.ok, true);

  const fifth = broker.createSession({ partitions: ['t:0'], ttlMs: 1000 });
  assert.equal(broker.sessions.has(third.sessionId), false);
  assert.equal(broker.sessions.has(second.sessionId), true);
  assert.equal(broker.sessions.has(fifth.sessionId), true);

  stats = broker.sessionMemoryStats();
  assert.equal(stats.sessionCount, 3);
  assert.equal(stats.evictedCount, 2);
  assert.ok(stats.evictionLog.some((entry) => entry.reason === 'lru-capacity'));
});

test('expired sessions are reclaimed before LRU eviction at capacity', () => {
  const clock = createMutableClock(0);
  const broker = new SimulatedBroker({ now: clock.now, maxSessions: 2 });
  const first = broker.createSession({ partitions: ['t:0'], ttlMs: 10 });
  const second = broker.createSession({ partitions: ['t:0'], ttlMs: 10 });

  clock.advance(11);
  const third = broker.createSession({ partitions: ['t:0'], ttlMs: 1000 });

  const stats = broker.sessionMemoryStats();
  assert.equal(stats.sessionCount, 1);
  assert.equal(broker.sessions.has(first.sessionId), false);
  assert.equal(broker.sessions.has(second.sessionId), false);
  assert.equal(broker.sessions.has(third.sessionId), true);
  assert.equal(stats.ttlEvictionCount, 2);
  assert.equal(stats.lruEvictionCount, 0);
});

test('coordinator diagnostic histories are bounded while cumulative counters remain exact', () => {
  const { broker } = createFixture({ partitions: 1, recordsPerPartition: 10, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, {
    maxRoundHistory: 3,
    maxRebalanceHistory: 2,
    maxRecoveryHistory: 2,
    maxDeliveredRecords: 5,
    maxDeliveryBytes: 1000,
    maxPendingEvents: 10,
  });
  validator.createSession(['orders:0']);

  for (let index = 0; index < 10; index += 1) validator.fetchRound({ maxBytes: 1000 });
  assert.equal(validator.rounds.length, 3);
  assert.equal(validator.stats.roundsStarted, 10);
  assert.equal(validator.stats.acceptedRounds, 10);

  for (let index = 0; index < 5; index += 1) {
    validator.ingestRebalance(
      createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, ['orders:0']),
    );
  }
  assert.equal(validator.rebalanceLog.length, 2);
  assert.equal(validator.stats.eventsIngested, 5);
  validator.fetchRound();
  assert.equal(validator.eventQueue.length, 0);

  for (let index = 0; index < 3; index += 1) {
    broker.expireSession(validator.session.sessionId);
    validator.runRoundWithRecovery({ maxBytes: 1000 });
  }
  assert.equal(validator.recoveries.length, 2);
  assert.equal(validator.stats.recoveries, 3);

  assert.equal(validator.deliveredRecords.length, 5);
  assert.equal(validator.stats.recordsDelivered, 10);
  assert.equal(validator.integrityReport().duplicateCount, 0);

  const memory = validator.memoryStats();
  assert.equal(memory.roundsRetained, 3);
  assert.equal(memory.maxRoundHistory, 3);
  assert.equal(memory.rebalanceLogRetained, 2);
  assert.equal(memory.recoveriesRetained, 2);
  assert.equal(memory.deliveredRecordsRetained, 5);
  assert.equal(memory.maxDeliveredRecords, 5);
  assert.equal(memory.broker.maxSessions, 64);
});

test('rebalance event queue applies backpressure instead of growing without bound', () => {
  const broker = new SimulatedBroker();
  const validator = new FetchSessionValidator(broker, { maxPendingEvents: 2 });
  validator.createSession(['orders:0']);
  validator.ingestRebalance(createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, ['orders:1']));
  validator.ingestRebalance(createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, ['orders:2']));
  assert.throws(
    () => validator.ingestRebalance(createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, ['orders:3'])),
    /queue is full/,
  );
  assert.equal(validator.eventQueue.length, 2);
});
