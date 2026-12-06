// Shared in-memory fixtures for the node:test suite. This lives outside
// test/ on purpose: Node 24's default `node --test` discovery treats every
// .js file under test/ as a test file, so helpers are kept here.

import { SimulatedBroker } from '../broker.js';
import { createMutableClock, makeRecord } from '../model.js';

export function createFixture(options = {}) {
  const {
    partitions = 4,
    recordsPerPartition = 4,
    recordSize = 10,
    topic = 'orders',
    clock = null,
  } = options;
  const mutableClock = clock ?? createMutableClock(0);
  const broker = new SimulatedBroker({ now: mutableClock.now });
  for (let partition = 0; partition < partitions; partition += 1) {
    const records = Array.from({ length: recordsPerPartition }, (_, offset) =>
      makeRecord(offset, { size: recordSize, value: `${topic}-${partition}-${offset}` }),
    );
    broker.seedPartition(topic, partition, records);
  }
  return { broker, clock: mutableClock, topic };
}

export function offsetsByKey(validator) {
  return validator.deliveredRecords.reduce((acc, record) => {
    const key = record.partitionKey ?? record.key;
    if (!acc[key]) acc[key] = [];
    acc[key].push(record.offset);
    return acc;
  }, {});
}

export function fetchRefs(keys, offsetByKey = {}) {
  return keys.map((key) => {
    const [topic, partitionText] = key.split(':');
    return { topic, partition: Number(partitionText), offset: offsetByKey[key] ?? 0 };
  });
}
