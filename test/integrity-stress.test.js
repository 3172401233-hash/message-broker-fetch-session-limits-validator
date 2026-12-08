import { test } from 'node:test';
import assert from 'node:assert/strict';
import { SimulatedBroker } from '../src/broker.js';
import { FetchSessionValidator } from '../src/validator.js';
import { auditDeliveryIntegrity } from '../src/integrity.js';
import { createMutableClock, makeRecord } from '../src/model.js';

function mulberry32(seed) {
  let state = seed;
  return function random() {
    state += 0x6d2b79f5;
    let value = state;
    value = Math.imul(value ^ (value >>> 15), value | 1);
    value ^= value + Math.imul(value ^ (value >>> 7), value | 61);
    return ((value ^ (value >>> 14)) >>> 0) / 4294967296;
  };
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

test('random expansion, byte truncation, epoch, deletion and TTL run has zero duplicates or omissions', () => {
  const random = mulberry32(72014);
  const clock = createMutableClock(0);
  const broker = new SimulatedBroker({ now: clock.now, maxSessions: 32 });
  const partitionCount = 12;
  const recordsPerPartition = 160;
  const allKeys = Array.from({ length: partitionCount }, (_, partition) => `orders:${partition}`);

  for (let partition = 0; partition < partitionCount; partition += 1) {
    const records = Array.from({ length: recordsPerPartition }, (offset) => {
      const size = 8 + Math.floor(random() * 57);
      return makeRecord(offset, { size, value: `orders-${partition}-${offset}-${size}` });
    });
    broker.seedPartition('orders', partition, records);
  }

  const validator = new FetchSessionValidator(broker, {
    maxBytes: 256,
    maxPartitions: 8,
    ttlMs: 1000,
    maxDeliveredRecords: 100_000,
    maxRoundHistory: 1000,
    maxRebalanceHistory: 1000,
    maxRecoveryHistory: 1000,
  });
  validator.createSession(['orders:0', 'orders:1', 'orders:2']);
  const requests = installRequestSpy(broker);
  const activePartitions = new Set([0, 1, 2]);

  for (let step = 0; step < 240; step += 1) {
    if ((step + 1) % 25 === 0) {
      clock.advance(1001);
      const recoveryRound = validator.runRoundWithRecovery({ maxBytes: 1000 });
      assert.equal(recoveryRound.valid, true);
    }

    const action = random();
    if (action < 0.18) {
      const inactive = allKeys
        .map((key, partition) => ({ key, partition }))
        .filter((entry) => !activePartitions.has(entry.partition));
      if (inactive.length > 0) {
        const selected = inactive[Math.floor(random() * inactive.length)];
        activePartitions.add(selected.partition);
        validator.expandPartitions([selected.key]);
      }
    } else if (action < 0.30 && activePartitions.size > 3) {
      const active = [...activePartitions];
      const partition = active[Math.floor(random() * active.length)];
      activePartitions.delete(partition);
      validator.shrinkPartitions([`orders:${partition}`]);
    } else if (action < 0.38) {
      broker.updateSession(validator.session.sessionId, validator.session.epoch, { add: [] });
    } else if (action < 0.46) {
      broker.expireSession(validator.session.sessionId);
    }

    const maxBytes = 64 + Math.floor(random() * 449);
    const round = validator.runRoundWithRecovery({ maxBytes });
    assert.equal(round.valid, true, `step ${step} produced invalid round ${round.status}: ${JSON.stringify(round.offsetErrors)}`);
  }

  for (const key of allKeys) {
    if (!validator.session.keys.includes(key)) validator.expandPartitions([key]);
  }

  const drain = validator.drain({ maxBytes: 4096, maxRounds: 2000 });
  assert.equal(drain.ok, true, JSON.stringify({
    status: drain.status,
    pending: drain.pending,
    roundCount: drain.roundCount,
  }));

  const audit = auditDeliveryIntegrity({ broker, deliveries: validator.deliveredRecords });
  assert.equal(audit.expectedCount, partitionCount * recordsPerPartition);
  assert.equal(audit.duplicateCount, 0, JSON.stringify(audit.duplicates));
  assert.equal(audit.missingCount, 0, JSON.stringify(audit.missing.slice(0, 20)));
  assert.equal(audit.unexpectedCount, 0, JSON.stringify(audit.unexpected));

  const integrity = validator.integrityReport();
  assert.equal(integrity.duplicateCount, 0);
  assert.equal(integrity.gapCount, 0);
  assert.equal(integrity.deliveredCount, partitionCount * recordsPerPartition);

  for (let partition = 0; partition < partitionCount; partition += 1) {
    assert.equal(validator.cursorOf(`orders:${partition}`), recordsPerPartition);
  }

  const previousOffsets = new Map();
  for (const request of requests) {
    for (const [key, offset] of Object.entries(request.offsets)) {
      const previous = previousOffsets.get(key);
      if (previous !== undefined) {
        assert.ok(offset >= previous, `offset jumped backward for ${key}: ${previous} -> ${offset}`);
      }
      previousOffsets.set(key, offset);
    }
  }
});
