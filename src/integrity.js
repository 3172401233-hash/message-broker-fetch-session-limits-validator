// Consumption-integrity accounting.
//
// Offset continuity is enforced inside `evaluateFetchRound`. These helpers
// provide the end-to-end evidence required by the task: across a complete
// partition expansion/rebalance/expiry run, every log record is delivered
// exactly once and no log offset is omitted.

import { partitionKey } from './model.js';

export function deliveryKey(record) {
  if (typeof record.partitionKey === 'string') return record.partitionKey;
  if (record.topic != null && Number.isInteger(record.partition)) {
    return partitionKey(record.topic, record.partition);
  }
  throw new TypeError('Delivery record must include partitionKey or topic/partition');
}

export function deliveryIdentity(record, key = deliveryKey(record)) {
  return `${key}#${record.offset}`;
}

function brokerPartitionEntries(broker) {
  const entries = [];
  if (!broker?.topics || typeof broker.topics.forEach !== 'function') return entries;
  for (const [topic, partitions] of broker.topics) {
    for (const [partition, records] of partitions) {
      entries.push({ key: partitionKey(topic, Number(partition)), records });
    }
  }
  return entries;
}

/**
 * Compare a delivery stream against every seeded broker log.
 *
 * `deliveries` may be the coordinator's retained record log or an independent
 * test sink. The result is intentionally plain data so it can be asserted in
 * tests and printed by the CLI.
 */
export function auditDeliveryIntegrity({ broker = null, deliveries = [] } = {}) {
  const expectedByKey = new Map();
  let expectedCount = 0;
  for (const entry of brokerPartitionEntries(broker)) {
    const offsets = new Set(entry.records.map((record) => record.offset));
    expectedByKey.set(entry.key, offsets);
    expectedCount += offsets.size;
  }

  const seen = new Set();
  const duplicates = [];
  const deliveredByKey = new Map();
  let deliveredCount = 0;

  for (const record of deliveries) {
    const key = deliveryKey(record);
    const identity = deliveryIdentity(record, key);
    deliveredCount += 1;
    deliveredByKey.set(key, (deliveredByKey.get(key) ?? 0) + 1);
    if (seen.has(identity)) {
      duplicates.push({ key, offset: record.offset, identity });
    } else {
      seen.add(identity);
    }
  }

  const missing = [];
  for (const [key, offsets] of expectedByKey) {
    for (const offset of offsets) {
      if (!seen.has(`${key}#${offset}`)) missing.push({ key, offset });
    }
  }

  const unexpected = [];
  for (const [key, count] of deliveredByKey) {
    const offsets = expectedByKey.get(key);
    if (!offsets) {
      unexpected.push({ key, deliveredCount: count });
      continue;
    }
    for (const record of deliveries) {
      if (deliveryKey(record) === key && !offsets.has(record.offset)) {
        unexpected.push({ key, offset: record.offset });
        break;
      }
    }
  }

  return {
    ok: duplicates.length === 0 && missing.length === 0 && unexpected.length === 0,
    expectedCount,
    deliveredCount,
    uniqueDeliveredCount: seen.size,
    duplicateCount: duplicates.length,
    missingCount: missing.length,
    unexpectedCount: unexpected.length,
    duplicates: duplicates.slice(0, 100),
    missing: missing.slice(0, 100),
    unexpected: unexpected.slice(0, 100),
  };
}

/**
 * Compact cross-round ledger. Unlike a full record log it stores only the next
 * expected offset per partition plus anomaly counters, so its size is O(active
 * partitions) rather than O(delivered records).
 */
export class ConsumptionLedger {
  constructor(initialWatermarks = new Map()) {
    this.watermarks = new Map(initialWatermarks);
    this.deliveredCount = 0;
    this.duplicateCount = 0;
    this.gapCount = 0;
    this.duplicates = [];
    this.gaps = [];
  }

  initialize(key, offset = 0) {
    if (!this.watermarks.has(key)) this.watermarks.set(key, offset);
    return this.watermarks.get(key);
  }

  observe(record, key = deliveryKey(record)) {
    const offset = Number(record?.offset);
    if (!Number.isInteger(offset) || offset < 0) {
      throw new RangeError(`Cannot observe invalid offset for ${key}: ${JSON.stringify(record?.offset)}`);
    }
    const expected = this.watermarks.get(key) ?? 0;
    this.deliveredCount += 1;

    if (offset < expected) {
      this.duplicateCount += 1;
      if (this.duplicates.length < 100) this.duplicates.push({ key, offset, expected });
    } else if (offset > expected) {
      this.gapCount += 1;
      if (this.gaps.length < 100) this.gaps.push({ key, expected, actual: offset });
      this.watermarks.set(key, offset + 1);
    } else {
      this.watermarks.set(key, offset + 1);
    }
  }

  observeResponse(response) {
    if (!response?.ok) return;
    for (const result of response.partitionResults ?? []) {
      for (const record of result.records ?? []) this.observe(record, result.key);
    }
  }

  snapshot() {
    return {
      deliveredCount: this.deliveredCount,
      duplicateCount: this.duplicateCount,
      gapCount: this.gapCount,
      watermarks: Object.fromEntries(this.watermarks),
      duplicates: [...this.duplicates],
      gaps: [...this.gaps],
    };
  }
}
