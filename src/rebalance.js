// Rebalance events describe partition-set changes (add/remove/revoke) that the
// fetch-session client must consume and fold into its session epoch.

import { normalizePartitionRef, partitionKey } from './model.js';

export const REBALANCE_TYPE = Object.freeze({
  PARTITIONS_ADDED: 'partitions-added',
  PARTITIONS_REMOVED: 'partitions-removed',
  ASSIGNED: 'assigned',
  REVOKED: 'revoked',
  REBALANCE: 'rebalance',
});

let eventSequence = 0;

export function createRebalanceEvent(type, partitions = [], extra = {}) {
  const refs = partitions.map(normalizePartitionRef);
  eventSequence += 1;
  return Object.freeze({
    id: `rebalance-${eventSequence}`,
    ...extra,
    type,
    partitions: refs,
  });
}

export function normalizeRebalanceEvent(event) {
  if (!event || typeof event !== 'object') {
    throw new TypeError('Rebalance event must be an object');
  }
  const type = typeof event.type === 'string' ? event.type : REBALANCE_TYPE.REBALANCE;
  const partitions = (event.partitions ?? []).map(normalizePartitionRef);
  return { ...event, type, partitions };
}

function absorbKey(target, ref) {
  if (ref == null) return;
  if (typeof ref === 'string') {
    target.add(ref);
    return;
  }
  const normalized = normalizePartitionRef(ref);
  target.add(partitionKey(normalized.topic, normalized.partition));
}

export function summarizeRebalanceEvents(events = []) {
  const added = new Set();
  const removed = new Set();
  for (const event of events) {
    const normalized = normalizeRebalanceEvent(event);
    const isRemoval =
      normalized.type === REBALANCE_TYPE.PARTITIONS_REMOVED ||
      normalized.type === REBALANCE_TYPE.REVOKED;
    for (const ref of normalized.partitions) {
      absorbKey(isRemoval ? removed : added, ref);
    }
    for (const ref of event.added ?? []) absorbKey(added, ref);
    for (const ref of event.removed ?? []) absorbKey(removed, ref);
  }
  return { count: events.length, added: [...added].sort(), removed: [...removed].sort() };
}
