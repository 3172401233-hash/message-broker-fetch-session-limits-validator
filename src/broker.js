// Simulated broker side of a Kafka-style incremental fetch session.
//
// The broker enforces three independent limits per fetch round:
//   1. maxPartitions - how many session-registered partitions one round serves
//   2. maxBytes       - global byte budget for the returned records
//   3. session epoch/TTL - incremental session identity and expiration
//
// All logs, sessions and clocks are in-memory simulations; there is no
// network access and no real message broker.

import {
  assertPositiveInteger,
  normalizePartitionRef,
  partitionKey,
  recordByteSize,
} from './model.js';
import { BoundedArray, assertPositiveCapacity } from './bounded.js';

export const BROKER_ERROR = Object.freeze({
  SESSION_EXPIRED: 'SESSION_EXPIRED',
  SESSION_NOT_FOUND: 'SESSION_NOT_FOUND',
  STALE_EPOCH: 'STALE_EPOCH',
  BAD_REQUEST: 'BAD_REQUEST',
});

export class BrokerProtocolError extends Error {
  constructor(code, message, details = {}) {
    super(message);
    this.name = 'BrokerProtocolError';
    this.code = code;
    this.details = details;
  }
}

class FetchSessionState {
  constructor({ id, epoch, refs, maxBytes, maxPartitions, ttlMs, now }) {
    this.id = id;
    this.epoch = epoch;
    this.partitions = new Map(
      refs.map((ref) => [partitionKey(ref.topic, ref.partition), ref]),
    );
    this.maxBytes = maxBytes;
    this.maxPartitions = maxPartitions;
    this.ttlMs = ttlMs;
    this.createdAt = now;
    this.lastActiveAt = now;
    this.expiresAt = now + ttlMs;
  }

  touch(now) {
    this.lastActiveAt = now;
    this.expiresAt = now + this.ttlMs;
  }

  isExpired(now) {
    return now >= this.expiresAt;
  }

  keyList() {
    return [...this.partitions.keys()].sort();
  }

  snapshot() {
    return { sessionId: this.id, epoch: this.epoch, partitions: this.keyList() };
  }
}

function errorEnvelope(code, sessionId, epoch, message, details = {}) {
  return {
    ok: false,
    errorCode: code,
    sessionId,
    epoch,
    message,
    ...details,
  };
}

export class SimulatedBroker {
  constructor(options = {}) {
    this.nowFn = typeof options.now === 'function' ? options.now : () => Date.now();
    this.topics = new Map();
    this.sessions = new Map();
    this.sessionSequence = 0;
    this.fetchCount = 0;
    this.updateCount = 0;
    this.defaultMaxBytes = options.defaultMaxBytes ?? 1024 * 1024;
    this.defaultMaxPartitions = options.defaultMaxPartitions ?? 64;
    this.defaultTtlMs = options.defaultTtlMs ?? 30_000;
    this.maxSessions = assertPositiveCapacity(options.maxSessions ?? 64, 'maxSessions');
    this.evictionLog = new BoundedArray(options.evictionLogCapacity ?? 64);
    this.sessionStats = {
      createdCount: 0,
      evictedCount: 0,
      ttlEvictionCount: 0,
      lruEvictionCount: 0,
      manualDeleteCount: 0,
    };
  }

  now() {
    return this.nowFn();
  }

  _recordEviction(sessionId, reason, details = {}) {
    this.sessionStats.evictedCount += 1;
    if (reason === 'ttl-expired') this.sessionStats.ttlEvictionCount += 1;
    if (reason === 'lru-capacity') this.sessionStats.lruEvictionCount += 1;
    this.evictionLog.push({ at: this.now(), sessionId, reason, ...details });
  }

  _deleteSession(sessionId, reason, details = {}) {
    const session = this.sessions.get(sessionId);
    if (!session) return false;
    this.sessions.delete(sessionId);
    if (reason === 'manual') this.sessionStats.manualDeleteCount += 1;
    else this._recordEviction(sessionId, reason, details);
    return true;
  }

  _noteSessionUse(sessionId) {
    const session = this.sessions.get(sessionId);
    if (!session) return;
    // Map insertion order is the LRU order; move a used session to the end.
    this.sessions.delete(sessionId);
    this.sessions.set(sessionId, session);
  }

  sweepExpiredSessions(now = this.now()) {
    let removed = 0;
    for (const [sessionId, session] of this.sessions) {
      if (session.isExpired(now)) {
        this._deleteSession(sessionId, 'ttl-expired', { epoch: session.epoch });
        removed += 1;
      }
    }
    return removed;
  }

  _acquireSessionSlot(now) {
    if (this.sessions.size < this.maxSessions) return;
    this.sweepExpiredSessions(now);
    if (this.sessions.size >= this.maxSessions) {
      const oldestSessionId = this.sessions.keys().next().value;
      const oldest = this.sessions.get(oldestSessionId);
      this._deleteSession(oldestSessionId, 'lru-capacity', {
        epoch: oldest?.epoch ?? null,
        partitionCount: oldest?.partitions.size ?? 0,
      });
    }
  }

  sessionMemoryStats() {
    let registeredPartitions = 0;
    for (const session of this.sessions.values()) {
      registeredPartitions += session.partitions.size;
    }
    return {
      sessionCount: this.sessions.size,
      maxSessions: this.maxSessions,
      registeredPartitionCount: registeredPartitions,
      evictionLogLength: this.evictionLog.length,
      evictionLogCapacity: this.evictionLog.capacity,
      evictionLog: this.evictionLog.toArray(),
      ...this.sessionStats,
    };
  }

  addTopic(topic) {
    if (!this.topics.has(topic)) this.topics.set(topic, new Map());
    return this;
  }

  seedPartition(topic, partition, records = []) {
    this.addTopic(topic);
    const byPartition = this.topics.get(topic);
    const normalized = records
      .map((record, index) => ({
        ...record,
        offset: Number.isInteger(record.offset) ? record.offset : index,
      }))
      .sort((a, b) => a.offset - b.offset);
    byPartition.set(partition, normalized);
    return this;
  }

  appendRecords(topic, partition, records = []) {
    const existing = this.topics.get(topic)?.get(partition) ?? [];
    let nextOffset = existing.length;
    const appended = records.map((record) => ({
      ...record,
      offset: Number.isInteger(record.offset) ? record.offset : nextOffset++,
    }));
    return this.seedPartition(topic, partition, [...existing, ...appended]);
  }

  getLog(topic, partition) {
    return this.topics.get(topic)?.get(partition) ?? [];
  }

  createSession(options = {}) {
    const refs = (options.partitions ?? []).map(normalizePartitionRef);
    const maxBytes = options.maxBytes ?? this.defaultMaxBytes;
    const maxPartitions = options.maxPartitions ?? this.defaultMaxPartitions;
    const ttlMs = options.ttlMs ?? this.defaultTtlMs;
    assertPositiveInteger(maxBytes, 'maxBytes');
    assertPositiveInteger(maxPartitions, 'maxPartitions');
    if (!Number.isInteger(ttlMs) || ttlMs < 0) {
      throw new RangeError('ttlMs must be a non-negative integer');
    }
    const now = this.now();
    this._acquireSessionSlot(now);
    const sessionId = ++this.sessionSequence;
    const session = new FetchSessionState({
      id: sessionId,
      epoch: 1,
      refs,
      maxBytes,
      maxPartitions,
      ttlMs,
      now,
    });
    this.sessions.set(sessionId, session);
    this.sessionStats.createdCount += 1;
    return {
      ...session.snapshot(),
      maxBytes,
      maxPartitions,
      ttlMs,
      expiresAt: session.expiresAt,
    };
  }

  updateSession(sessionId, epoch, changes = {}) {
    const session = this.sessions.get(sessionId);
    if (!session) {
      throw new BrokerProtocolError(
        BROKER_ERROR.SESSION_NOT_FOUND,
        `session ${sessionId} does not exist`,
      );
    }
    const now = this.now();
    if (session.isExpired(now)) {
      this._deleteSession(sessionId, 'ttl-expired', { epoch: session.epoch });
      throw new BrokerProtocolError(BROKER_ERROR.SESSION_EXPIRED, `session ${sessionId} expired`, {
        epoch: session.epoch,
      });
    }
    if (epoch !== session.epoch) {
      throw new BrokerProtocolError(
        BROKER_ERROR.STALE_EPOCH,
        `epoch ${epoch} is stale; current epoch is ${session.epoch}`,
        { currentEpoch: session.epoch },
      );
    }
    for (const ref of changes.remove ?? []) {
      const normalized = normalizePartitionRef(ref);
      session.partitions.delete(partitionKey(normalized.topic, normalized.partition));
    }
    for (const ref of changes.add ?? []) {
      const normalized = normalizePartitionRef(ref);
      session.partitions.set(partitionKey(normalized.topic, normalized.partition), normalized);
    }
    session.epoch += 1;
    session.touch(now);
    this._noteSessionUse(sessionId);
    this.updateCount += 1;
    return session.snapshot();
  }

  expireSession(sessionId) {
    return this._deleteSession(sessionId, 'manual');
  }

  clearSessions() {
    this.sessions.clear();
    this.evictionLog.clear();
  }

  fetch(request = {}) {
    this.fetchCount += 1;
    const { sessionId, epoch } = request;
    const session = this.sessions.get(sessionId);
    if (!session) {
      return errorEnvelope(
        BROKER_ERROR.SESSION_NOT_FOUND,
        sessionId,
        null,
        `fetch session ${String(sessionId)} not found`,
      );
    }
    const now = this.now();
    if (session.isExpired(now)) {
      this._deleteSession(sessionId, 'ttl-expired', { epoch: session.epoch });
      return errorEnvelope(
        BROKER_ERROR.SESSION_EXPIRED,
        sessionId,
        session.epoch,
        `fetch session ${sessionId} expired at clock ${now}`,
      );
    }
    if (!Number.isInteger(epoch) || epoch !== session.epoch) {
      return errorEnvelope(
        BROKER_ERROR.STALE_EPOCH,
        sessionId,
        session.epoch,
        `request epoch ${String(epoch)} does not match session epoch ${session.epoch}`,
      );
    }

    const maxBytes =
      Number.isInteger(request.maxBytes) && request.maxBytes > 0
        ? request.maxBytes
        : session.maxBytes;
    const maxPartitionBytes =
      request.maxPartitionBytes != null ? request.maxPartitionBytes : maxBytes;
    session.touch(now);
    this._noteSessionUse(sessionId);

    const requested = [];
    const seenKeys = new Set();
    for (const raw of request.partitions ?? []) {
      const ref = normalizePartitionRef(raw);
      const key = partitionKey(ref.topic, ref.partition);
      if (seenKeys.has(key)) continue;
      seenKeys.add(key);
      const offset = Number.isInteger(raw.offset) && raw.offset >= 0 ? raw.offset : 0;
      requested.push({ ...ref, key, offset });
    }
    requested.sort((a, b) => (a.key < b.key ? -1 : a.key > b.key ? 1 : 0));

    const unknownSessionKeys = [];
    const candidates = [];
    for (const req of requested) {
      if (session.partitions.has(req.key)) candidates.push(req);
      else unknownSessionKeys.push(req.key);
    }

    const cap = session.maxPartitions;
    const wave = candidates.slice(0, cap);
    const omittedKeys = candidates.slice(cap).map((req) => req.key);

    const partitionResults = [];
    let totalBytes = 0;
    let byteTruncated = false;

    for (const req of wave) {
      const log = this.getLog(req.topic, req.partition);
      const result = {
        topic: req.topic,
        partition: req.partition,
        key: req.key,
        startOffset: req.offset,
        records: [],
        nextOffset: req.offset,
        logEndOffset: log.length,
        bytes: 0,
        truncated: false,
        hasMore: false,
        reason: null,
      };
      let partitionBytes = 0;

      for (const record of log) {
        if (record.offset < req.offset) continue;
        const size = record.size ?? recordByteSize(record);
        const fitsGlobalBudget = totalBytes + size <= maxBytes;
        const fitsPartitionBudget = partitionBytes + size <= maxPartitionBytes;
        if (!fitsGlobalBudget || !fitsPartitionBudget) {
          result.truncated = true;
          result.reason = !fitsGlobalBudget ? 'max_bytes' : 'max_partition_bytes';
          break;
        }
        result.records.push({ ...record, topic: req.topic, partition: req.partition });
        result.bytes += size;
        partitionBytes += size;
        totalBytes += size;
        result.nextOffset = record.offset + 1;
      }

      // Log offsets are contiguous from 0, so nextOffset === log.length means
      // the partition is fully caught up. A break before the log end sets
      // truncated above and forces hasMore.
      result.hasMore = result.nextOffset < log.length;
      if (result.truncated) result.hasMore = true;
      if (result.records.length === 0 && result.truncated && result.reason === null) {
        result.reason = 'max_bytes';
      }
      if (result.truncated) byteTruncated = true;
      partitionResults.push(result);
    }

    return {
      ok: true,
      sessionId: session.id,
      epoch: session.epoch,
      maxBytes,
      maxPartitions: cap,
      bytes: totalBytes,
      partitionCount: partitionResults.length,
      partitionResults,
      servedKeys: partitionResults.map((result) => result.key),
      omittedKeys,
      unknownSessionKeys,
      truncated: byteTruncated || omittedKeys.length > 0,
      byteTruncated,
      partitionLimitTruncated: omittedKeys.length > 0,
      at: now,
    };
  }
}
