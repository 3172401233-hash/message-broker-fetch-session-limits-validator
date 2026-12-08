// Multi-consumer assignment/rebalance coordinator for the simulated broker.
//
// A partition expansion or rebalance is applied incrementally to the affected
// consumer sessions. Existing consumers keep their session id/epoch and their
// cursors; partitions that move are seeded from the group's committed offset,
// so the move neither restarts the whole group nor re-reads delivered prefixes.

import { FetchSessionValidator } from './validator.js';
import { auditDeliveryIntegrity } from './integrity.js';

export class ConsumerGroupCoordinator {
  constructor(broker, options = {}) {
    if (!broker || typeof broker.fetch !== 'function') {
      throw new TypeError('ConsumerGroupCoordinator requires a SimulatedBroker');
    }
    this.broker = broker;
    this.groupId = options.groupId ?? 'fetch-group';
    this.defaultMaxBytes = options.maxBytes ?? 4096;
    this.maxPartitions = options.maxPartitions ?? 8;
    this.ttlMs = options.ttlMs ?? 30_000;
    this.consumerOptions = options.consumerOptions ?? {};
    this.consumers = new Map();
    this.assignments = new Map();
    this.committedOffsets = new Map();
    this.rebalanceCount = 0;
  }

  addConsumer(consumerId, partitions = [], options = {}) {
    const id = String(consumerId);
    if (this.consumers.has(id)) {
      throw new Error(`Consumer ${id} already exists in group ${this.groupId}`);
    }
    const keys = partitions.map((partition) =>
      typeof partition === 'string' ? partition : `${partition.topic}:${partition.partition}`,
    );
    const maxBytes = options.maxBytes ?? this.defaultMaxBytes;
    const maxPartitions = options.maxPartitions ?? this.maxPartitions;
    const ttlMs = options.ttlMs ?? this.ttlMs;
    const validator = new FetchSessionValidator(this.broker, {
      ...this.consumerOptions,
      maxBytes,
      maxPartitions,
      ttlMs,
    });
    validator.createSession(keys, { maxBytes, startOffset: options.startOffset ?? 0 });
    this.consumers.set(id, validator);
    for (const key of keys) {
      this.assignments.set(key, id);
      if (!this.committedOffsets.has(key)) this.committedOffsets.set(key, validator.cursorOf(key));
    }
    return validator;
  }

  consumer(consumerId) {
    return this.consumers.get(String(consumerId)) ?? null;
  }

  ownerOf(key) {
    return this.assignments.get(key) ?? null;
  }

  syncCommittedOffsets() {
    for (const [key, consumerId] of this.assignments) {
      const validator = this.consumers.get(consumerId);
      if (validator) this.committedOffsets.set(key, validator.cursorOf(key));
    }
    return Object.fromEntries(this.committedOffsets);
  }

  /**
   * Apply a complete desired assignment map: `{ consumerId: ['topic:0', ...] }`.
   * Only moved partitions generate remove/add session updates.
   */
  rebalance(desiredAssignments, options = {}) {
    this.syncCommittedOffsets();
    this.rebalanceCount += 1;

    const desired = new Map();
    for (const [consumerId, partitions] of Object.entries(desiredAssignments)) {
      const id = String(consumerId);
      if (!this.consumers.has(id)) throw new Error(`Unknown consumer in rebalance: ${id}`);
      for (const partition of partitions) {
        const key = typeof partition === 'string' ? partition : `${partition.topic}:${partition.partition}`;
        desired.set(key, id);
      }
    }

    const addedByConsumer = new Map();
    const removedByConsumer = new Map();
    const collect = (map, consumerId, key) => {
      if (!map.has(consumerId)) map.set(consumerId, []);
      map.get(consumerId).push(key);
    };

    for (const [key, previousOwner] of this.assignments) {
      const nextOwner = desired.get(key);
      if (!nextOwner) collect(removedByConsumer, previousOwner, key);
      else if (nextOwner !== previousOwner) {
        collect(removedByConsumer, previousOwner, key);
        collect(addedByConsumer, nextOwner, key);
      }
    }
    for (const [key, nextOwner] of desired) {
      if (!this.assignments.has(key)) collect(addedByConsumer, nextOwner, key);
    }

    for (const [consumerId, keys] of removedByConsumer) {
      this.consumers.get(consumerId).shrinkPartitions(keys);
    }
    for (const [consumerId, keys] of addedByConsumer) {
      const validator = this.consumers.get(consumerId);
      for (const key of keys) {
        validator.setCursor(key, this.committedOffsets.get(key) ?? 0);
      }
      validator.expandPartitions(keys);
    }

    this.assignments.clear();
    for (const [key, consumerId] of desired) this.assignments.set(key, consumerId);
    this.syncCommittedOffsets();

    return {
      rebalanceCount: this.rebalanceCount,
      reason: options.reason ?? 'assignment-change',
      addedByConsumer: Object.fromEntries(addedByConsumer),
      removedByConsumer: Object.fromEntries(removedByConsumer),
      assignments: Object.fromEntries(this.assignments),
      committedOffsets: Object.fromEntries(this.committedOffsets),
    };
  }

  drainAll(options = {}) {
    const maxBytes = options.maxBytes ?? this.defaultMaxBytes;
    const results = [];
    for (const [consumerId, validator] of this.consumers) {
      const result = validator.drain({
        maxBytes,
        maxRounds: options.maxRounds ?? 512,
        waveSize: options.waveSize ?? validator.maxPartitions,
      });
      results.push({ consumerId, ...result });
      this.syncCommittedOffsets();
    }
    return {
      ok: results.every((result) => result.ok),
      results,
      committedOffsets: Object.fromEntries(this.committedOffsets),
      audit: this.auditDeliveries(),
    };
  }

  allDeliveredRecords() {
    return [...this.consumers.values()].flatMap((validator) => validator.deliveredRecords);
  }

  auditDeliveries() {
    return auditDeliveryIntegrity({ broker: this.broker, deliveries: this.allDeliveredRecords() });
  }

  memoryStats() {
    return {
      groupId: this.groupId,
      consumerCount: this.consumers.size,
      assignmentCount: this.assignments.size,
      committedOffsetCount: this.committedOffsets.size,
      rebalanceCount: this.rebalanceCount,
      consumers: Object.fromEntries(
        [...this.consumers.entries()].map(([id, validator]) => [id, validator.memoryStats()]),
      ),
      broker: this.broker.sessionMemoryStats?.() ?? null,
    };
  }
}
