// Fetch-round validator and stateful client-side session coordinator.
//
// Consumes exactly the inputs called out by the task:
//   session id + epoch, partition set, max_bytes, returned records,
//   per-partition next offset and rebalance events.
//
// For every round it produces a verdict saying whether the round is complete
// and, when limits truncate the result, the exact continuation offset that must
// be used next. Empty partition responses are never interpreted as "no data"
// unless the broker explicitly reports the partition as caught up.

import { normalizePartitionRef, parsePartitionKey } from './model.js';
import {
  createRebalanceEvent,
  normalizeRebalanceEvent,
  REBALANCE_TYPE,
  summarizeRebalanceEvents,
} from './rebalance.js';
import { BROKER_ERROR } from './broker.js';
import { BoundedArray } from './bounded.js';
import { ConsumptionLedger } from './integrity.js';
import { recordByteSize } from './model.js';

export const FETCH_STATUS = Object.freeze({
  COMPLETE: 'complete',
  BYTES_TRUNCATED: 'bytes-truncated',
  PARTITION_LIMIT: 'partition-limit',
  PARTITION_SET_STALE: 'partition-set-stale',
  STALE_EPOCH: 'stale-epoch',
  SESSION_EXPIRED: 'session-expired',
  SESSION_NOT_FOUND: 'session-not-found',
  SESSION_MISMATCH: 'session-mismatch',
  OFFSET_ERROR: 'offset-error',
  MISSING_PARTITIONS: 'missing-partitions',
  PROTOCOL_ERROR: 'protocol-error',
});

const ERROR_STATUS = Object.freeze({
  [BROKER_ERROR.SESSION_EXPIRED]: FETCH_STATUS.SESSION_EXPIRED,
  [BROKER_ERROR.SESSION_NOT_FOUND]: FETCH_STATUS.SESSION_NOT_FOUND,
  [BROKER_ERROR.STALE_EPOCH]: FETCH_STATUS.STALE_EPOCH,
  [BROKER_ERROR.BAD_REQUEST]: FETCH_STATUS.PROTOCOL_ERROR,
});

export const RECOMMENDED_ACTIONS = Object.freeze({
  [FETCH_STATUS.COMPLETE]: [],
  [FETCH_STATUS.BYTES_TRUNCATED]: ['continue-fetch'],
  [FETCH_STATUS.PARTITION_LIMIT]: ['fetch-omitted-wave', 'continue-fetch'],
  [FETCH_STATUS.PARTITION_SET_STALE]: ['update-session-partition-set', 'continue-fetch'],
  [FETCH_STATUS.STALE_EPOCH]: ['adopt-epoch', 'continue-fetch'],
  [FETCH_STATUS.SESSION_EXPIRED]: ['create-session', 'continue-fetch'],
  [FETCH_STATUS.SESSION_NOT_FOUND]: ['create-session', 'continue-fetch'],
  [FETCH_STATUS.SESSION_MISMATCH]: ['reconcile-session'],
  [FETCH_STATUS.OFFSET_ERROR]: ['halt-and-inspect'],
  [FETCH_STATUS.MISSING_PARTITIONS]: ['inspect-missing-partitions'],
  [FETCH_STATUS.PROTOCOL_ERROR]: ['inspect-error'],
});

function buildSummary(status, counts) {
  switch (status) {
    case FETCH_STATUS.COMPLETE:
      return `round complete: ${counts.accounted}/${counts.requested} partitions drained, no truncation`;
    case FETCH_STATUS.BYTES_TRUNCATED:
      return `round truncated by byte/partition budget on ${counts.truncated} partition(s); continuation offsets preserved${
        counts.emptyWithData ? `; ${counts.emptyWithData} empty-but-has-data partition(s)` : ''
      }`;
    case FETCH_STATUS.PARTITION_LIMIT:
      return `partition-count limit omitted ${counts.omitted} partition(s); fetch the omitted wave next`;
    case FETCH_STATUS.PARTITION_SET_STALE:
      return `session partition set stale: ${counts.missing} requested partition(s) not registered; apply the rebalance update and bump epoch`;
    case FETCH_STATUS.STALE_EPOCH:
      return 'session epoch stale; adopt the broker epoch and retry';
    case FETCH_STATUS.SESSION_EXPIRED:
      return 'fetch session expired; create a new session while preserving client offsets';
    case FETCH_STATUS.SESSION_NOT_FOUND:
      return 'fetch session unknown to broker; create a new session while preserving client offsets';
    case FETCH_STATUS.SESSION_MISMATCH:
      return 'response session id/epoch does not match the client session view';
    case FETCH_STATUS.OFFSET_ERROR:
      return `offset accounting error(s): ${counts.offsetErrors}; do not advance cursors, inspect the response`;
    case FETCH_STATUS.MISSING_PARTITIONS:
      return `${counts.missing} requested partition(s) absent from the response without a known reason`;
    default:
      return 'round failed with an unclassified protocol error';
  }
}

/**
 * Evaluate one fetch round against the client's session view.
 *
 * @param {object} input
 * @param {{sessionId:(number|string), epoch:number, keys:string[]}} input.session
 * @param {number} input.maxBytes
 * @param {Array<{key:string, offset:number}>} input.requested
 * @param {object} input.response Broker `fetch()` response (ok or error envelope)
 * @param {Array<object>} [input.rebalanceEvents]
 * @returns {object} verdict with completeness flag, status and continuation cursors
 */
export function evaluateFetchRound(input) {
  const { session, maxBytes, requested = [], response, rebalanceEvents = [] } = input;
  const rebalance = summarizeRebalanceEvents(rebalanceEvents);
  const sessionId = session?.sessionId ?? null;
  const epoch = session?.epoch ?? null;
  const requestedKeys = requested.map((entry) => entry.key);

  if (!response || response.ok === false) {
    const code = response?.errorCode ?? BROKER_ERROR.BAD_REQUEST;
    const status = ERROR_STATUS[code] ?? FETCH_STATUS.PROTOCOL_ERROR;
    const cursors = {};
    const cursorUpdates = requested.map((entry) => {
      cursors[entry.key] = entry.offset;
      return {
        key: entry.key,
        from: entry.offset,
        to: entry.offset,
        advanced: false,
        delivered: 0,
        bytes: 0,
      };
    });
    return {
      complete: false,
      valid: false,
      status,
      sessionId,
      epoch,
      clientEpoch: epoch,
      responseErrorCode: code,
      responseEpoch: response?.epoch ?? null,
      maxBytes,
      rebalance,
      requestedKeys,
      accountedKeys: [],
      missingKeys: [],
      omittedKeys: [],
      unknownSessionKeys: [],
      truncatedKeys: [],
      emptyWithDataKeys: [],
      caughtUpEmptyKeys: [],
      cursorUpdates,
      cursors,
      offsetErrors: [],
      actions: RECOMMENDED_ACTIONS[status] ?? ['inspect-error'],
      nextRequest: null,
      recoveredFrom: null,
      summary: `round rejected by broker: ${code}`,
    };
  }

  const resultsByKey = new Map((response.partitionResults ?? []).map((result) => [result.key, result]));
  const omittedSet = new Set(response.omittedKeys ?? []);
  const unknownSet = new Set(response.unknownSessionKeys ?? []);
  const sessionKeys = new Set(session?.keys ?? []);

  const cursors = {};
  const cursorUpdates = [];
  const accountedKeys = [];
  const missingKeys = [];
  const truncatedKeys = [];
  const emptyWithDataKeys = [];
  const caughtUpEmptyKeys = [];
  const offsetErrors = [];

  for (const entry of requested) {
    const { key, offset: fromOffset } = entry;
    cursors[key] = fromOffset;
    const result = resultsByKey.get(key);
    if (!result) {
      missingKeys.push(key);
      cursorUpdates.push({
        key,
        from: fromOffset,
        to: fromOffset,
        advanced: false,
        delivered: 0,
        bytes: 0,
      });
      continue;
    }
    accountedKeys.push(key);

    let expectedOffset = result.startOffset ?? fromOffset;
    for (const record of result.records ?? []) {
      if (record.offset !== expectedOffset) {
        offsetErrors.push({
          key,
          code: 'NON_CONTIGUOUS_OFFSET',
          expected: expectedOffset,
          actual: record.offset,
          detail: `record offsets must be contiguous from ${result.startOffset ?? fromOffset}`,
        });
      }
      expectedOffset = record.offset + 1;
    }
    const records = result.records ?? [];
    const expectedNext =
      records.length > 0 ? records[records.length - 1].offset + 1 : (result.startOffset ?? fromOffset);
    if (result.nextOffset !== expectedNext) {
      offsetErrors.push({
        key,
        code: 'BAD_NEXT_OFFSET',
        expected: expectedNext,
        actual: result.nextOffset,
        detail:
          'nextOffset must equal last delivered offset + 1, or startOffset when no record was delivered',
      });
    }
    if (Number.isInteger(result.logEndOffset) && result.nextOffset > result.logEndOffset) {
      offsetErrors.push({
        key,
        code: 'NEXT_OFFSET_PAST_END',
        expected: result.logEndOffset,
        actual: result.nextOffset,
        detail: 'nextOffset points beyond the log end',
      });
    }

    const keyHasError = offsetErrors.some((error) => error.key === key);
    const continuationOffset = keyHasError ? fromOffset : result.nextOffset;
    cursors[key] = continuationOffset;
    cursorUpdates.push({
      key,
      from: fromOffset,
      to: continuationOffset,
      advanced: continuationOffset > fromOffset,
      delivered: records.length,
      bytes: result.bytes ?? 0,
    });

    if (records.length === 0) {
      if (result.truncated) emptyWithDataKeys.push(key);
      else caughtUpEmptyKeys.push(key);
    }
    if (result.truncated) truncatedKeys.push(key);
  }

  const sessionMismatch = response.sessionId !== sessionId || response.epoch !== epoch;

  let status = FETCH_STATUS.COMPLETE;
  if (offsetErrors.length > 0) {
    status = FETCH_STATUS.OFFSET_ERROR;
  } else if (sessionMismatch) {
    status = FETCH_STATUS.SESSION_MISMATCH;
  } else if (missingKeys.length > 0) {
    const allOmittedByPartitionCap = missingKeys.every((key) => omittedSet.has(key));
    const staleMembership = missingKeys.some(
      (key) => unknownSet.has(key) || !sessionKeys.has(key),
    );
    if (allOmittedByPartitionCap) status = FETCH_STATUS.PARTITION_LIMIT;
    else if (staleMembership) status = FETCH_STATUS.PARTITION_SET_STALE;
    else status = FETCH_STATUS.MISSING_PARTITIONS;
  } else if (truncatedKeys.length > 0) {
    status = FETCH_STATUS.BYTES_TRUNCATED;
  }

  const valid = offsetErrors.length === 0 && !sessionMismatch;
  const complete = status === FETCH_STATUS.COMPLETE;
  const nextRequest = valid
    ? {
        sessionId: response.sessionId,
        epoch: response.epoch,
        maxBytes: response.maxBytes ?? maxBytes,
        partitions: requested.map((entry) => ({ key: entry.key, offset: cursors[entry.key] })),
      }
    : null;

  return {
    complete,
    valid,
    status,
    sessionId: response.sessionId,
    epoch: response.epoch,
    clientEpoch: epoch,
    responseErrorCode: null,
    responseEpoch: response.epoch,
    maxBytes: response.maxBytes ?? maxBytes,
    rebalance,
    requestedKeys,
    accountedKeys,
    missingKeys,
    omittedKeys: [...(response.omittedKeys ?? [])],
    unknownSessionKeys: [...(response.unknownSessionKeys ?? [])],
    truncatedKeys,
    emptyWithDataKeys,
    caughtUpEmptyKeys,
    cursorUpdates,
    cursors,
    offsetErrors,
    actions: RECOMMENDED_ACTIONS[status] ?? ['inspect-error'],
    nextRequest,
    recoveredFrom: null,
    summary: buildSummary(status, {
      accounted: accountedKeys.length,
      requested: requested.length,
      truncated: truncatedKeys.length,
      emptyWithData: emptyWithDataKeys.length,
      missing: missingKeys.length,
      omitted: (response.omittedKeys ?? []).length,
      offsetErrors: offsetErrors.length,
    }),
  };
}

/**
 * Stateful client-side validator/coordinator. Owns the client's session view
 * and continuation cursors; the simulated broker owns server-side state.
 */
export class FetchSessionValidator {
  constructor(broker, options = {}) {
    if (!broker || typeof broker.fetch !== 'function') {
      throw new TypeError('FetchSessionValidator requires a SimulatedBroker');
    }
    this.broker = broker;
    this.defaultMaxBytes = options.maxBytes ?? 4096;
    this.maxPartitions = options.maxPartitions ?? 8;
    this.ttlMs = options.ttlMs ?? 30_000;
    this.session = null;
    this.cursors = new Map();
    this.maxRoundHistory = options.maxRoundHistory ?? 128;
    this.maxRebalanceHistory = options.maxRebalanceHistory ?? 64;
    this.maxRecoveryHistory = options.maxRecoveryHistory ?? 64;
    this.maxDeliveredRecords = options.maxDeliveredRecords ?? 10_000;
    this.maxDeliveryBytes = options.maxDeliveryBytes ?? 8 * 1024 * 1024;
    this.maxPendingEvents = options.maxPendingEvents ?? 1024;
    this.deliveredRecords = [];
    this.deliveredRecordBytes = 0;
    this.rebalanceLog = new BoundedArray(this.maxRebalanceHistory);
    this.eventQueue = [];
    this.rounds = new BoundedArray(this.maxRoundHistory);
    this.recoveries = new BoundedArray(this.maxRecoveryHistory);
    this.ledger = new ConsumptionLedger();
    this.stats = {
      roundsStarted: 0,
      acceptedRounds: 0,
      recordsDelivered: 0,
      recoveries: 0,
      eventsIngested: 0,
    };
  }

  get keys() {
    return this.session ? [...this.session.keys] : [];
  }

  cursorOf(key) {
    return this.cursors.get(key) ?? 0;
  }

  cursorSnapshot() {
    return Object.fromEntries(this.cursors);
  }

  setCursor(key, offset) {
    if (!Number.isInteger(offset) || offset < 0) {
      throw new RangeError(`Cursor offset for ${key} must be a non-negative integer, got ${JSON.stringify(offset)}`);
    }
    this.cursors.set(key, offset);
    this.ledger.initialize(key, offset);
    return offset;
  }

  createSession(partitions, options = {}) {
    const refs = partitions.map(normalizePartitionRef);
    const snapshot = this.broker.createSession({
      partitions: refs,
      maxBytes: options.maxBytes ?? this.defaultMaxBytes,
      maxPartitions: options.maxPartitions ?? this.maxPartitions,
      ttlMs: options.ttlMs ?? this.ttlMs,
    });
    this.session = {
      sessionId: snapshot.sessionId,
      epoch: snapshot.epoch,
      keys: [...snapshot.partitions],
    };
    const startOffset = options.startOffset ?? 0;
    for (const key of this.session.keys) {
      // Cursors are client-owned and survive session recreation.
      if (!this.cursors.has(key)) this.cursors.set(key, startOffset);
      this.ledger.initialize(key, this.cursors.get(key));
    }
    return { ...this.session };
  }

  ingestRebalance(event) {
    const normalized = normalizeRebalanceEvent(event);
    if (this.eventQueue.length >= this.maxPendingEvents) {
      throw new RangeError(
        `Rebalance event queue is full (${this.maxPendingEvents}); drain fetch rounds before ingesting more events`,
      );
    }
    this.rebalanceLog.push(normalized);
    this.eventQueue.push(normalized);
    this.stats.eventsIngested += 1;
    return normalized;
  }

  expandPartitions(partitions) {
    return this.applyRebalance(createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_ADDED, partitions));
  }

  shrinkPartitions(partitions) {
    return this.applyRebalance(createRebalanceEvent(REBALANCE_TYPE.PARTITIONS_REMOVED, partitions));
  }

  consumeRebalanceEvents() {
    return this.eventQueue.splice(0, this.eventQueue.length);
  }

  applyRebalance(event) {
    const normalized = normalizeRebalanceEvent(event);
    const alreadyLogged = this.rebalanceLog.some(
      (logged) => logged === normalized || (normalized.id != null && logged.id === normalized.id),
    );
    if (!alreadyLogged) this.rebalanceLog.push(normalized);

    const summary = summarizeRebalanceEvents([normalized]);
    for (const key of summary.added) {
      if (!this.cursors.has(key)) this.cursors.set(key, 0);
      this.ledger.initialize(key, this.cursors.get(key));
    }
    if (this.session) {
      const updated = this.broker.updateSession(this.session.sessionId, this.session.epoch, {
        add: summary.added.map(parsePartitionKey),
        remove: summary.removed.map(parsePartitionKey),
      });
      this.session.epoch = updated.epoch;
      this.session.keys = [...updated.partitions];
    }
    return normalized;
  }

  processQueuedRebalanceEvents() {
    const queued = this.consumeRebalanceEvents();
    for (const event of queued) this.applyRebalance(event);
    return queued;
  }

  fetchRound(options = {}) {
    if (!this.session) {
      throw new Error('FetchSessionValidator has no session; call createSession() first');
    }
    // Rebalance events are consumed before building the request so an
    // expanded partition set is reflected in this very round.
    const events = this.processQueuedRebalanceEvents();
    this.stats.roundsStarted += 1;
    const maxBytes = options.maxBytes ?? this.defaultMaxBytes;
    const keys = options.keys ? [...options.keys] : [...this.session.keys];
    const requested = keys.map((key) => ({ key, offset: this.cursors.get(key) ?? 0 }));
    const response = this.broker.fetch({
      sessionId: this.session.sessionId,
      epoch: this.session.epoch,
      maxBytes,
      partitions: requested.map((entry) => ({
        ...parsePartitionKey(entry.key),
        offset: entry.offset,
      })),
    });
    const verdict = evaluateFetchRound({
      session: this.session,
      maxBytes,
      requested,
      response,
      rebalanceEvents: events,
    });
    // A round with an offset/session accounting error is not accepted: do not
    // append its records to the delivery stream or move the continuation
    // cursors. Recoverable error envelopes contain no records anyway.
    if (verdict.valid) {
      this.recordDelivered(response);
      this.advanceCursors(verdict);
      this.stats.acceptedRounds += 1;
    }
    this.rounds.push(verdict);
    return verdict;
  }

  recordDelivered(response) {
    if (!response?.ok) return;
    for (const result of response.partitionResults ?? []) {
      for (const record of result.records ?? []) {
        // `record.key` is the message key; keep the partition key separate.
        const delivery = { ...record, partitionKey: result.key };
        this.deliveredRecords.push(delivery);
        this.deliveredRecordBytes += delivery.size ?? recordByteSize(delivery);
        this.stats.recordsDelivered += 1;
        this.ledger.observe(delivery, result.key);
      }
    }
    this.trimDeliveredRecords();
  }

  trimDeliveredRecords() {
    // The count cap is the hard memory bound. The byte cap additionally trims
    // old diagnostic records; one oversized retained record is allowed because
    // splitting a record is not part of the fetch protocol.
    while (
      this.deliveredRecords.length > 1 &&
      (this.deliveredRecords.length > this.maxDeliveredRecords ||
        this.deliveredRecordBytes > this.maxDeliveryBytes)
    ) {
      const removed = this.deliveredRecords.shift();
      this.deliveredRecordBytes -= removed.size ?? recordByteSize(removed);
    }
    if (this.deliveredRecordBytes < 0) this.deliveredRecordBytes = 0;
  }

  advanceCursors(verdict) {
    // Never advance on an accounting error; the old cursor remains the safe
    // continuation position and the caller must inspect the verdict.
    if (!verdict.valid || verdict.offsetErrors.length > 0) return;
    for (const update of verdict.cursorUpdates) {
      this.cursors.set(update.key, update.to);
    }
  }

  recordRecovery(entry) {
    this.recoveries.push(entry);
    this.stats.recoveries += 1;
    return entry;
  }

  integrityReport() {
    return {
      ...this.ledger.snapshot(),
      cursorCount: this.cursors.size,
      cursors: this.cursorSnapshot(),
      deliveredLogRetained: this.deliveredRecords.length,
      deliveredLogCapacity: this.maxDeliveredRecords,
      deliveredBytesRetained: this.deliveredRecordBytes,
      deliveredBytesCapacity: this.maxDeliveryBytes,
      coordinatorStats: { ...this.stats },
    };
  }

  memoryStats() {
    return {
      cursors: this.cursors.size,
      activePartitions: this.session?.keys.length ?? 0,
      eventQueue: this.eventQueue.length,
      maxPendingEvents: this.maxPendingEvents,
      roundsRetained: this.rounds.length,
      maxRoundHistory: this.rounds.capacity,
      rebalanceLogRetained: this.rebalanceLog.length,
      maxRebalanceHistory: this.rebalanceLog.capacity,
      recoveriesRetained: this.recoveries.length,
      maxRecoveryHistory: this.recoveries.capacity,
      deliveredRecordsRetained: this.deliveredRecords.length,
      maxDeliveredRecords: this.maxDeliveredRecords,
      deliveredBytesRetained: this.deliveredRecordBytes,
      maxDeliveryBytes: this.maxDeliveryBytes,
      ledger: this.ledger.snapshot(),
      coordinatorStats: { ...this.stats },
      broker: typeof this.broker.sessionMemoryStats === 'function'
        ? this.broker.sessionMemoryStats()
        : null,
    };
  }

  /**
   * One round plus automatic recovery for the three recoverable session
   * conditions: expiry/not-found (new session, cursors kept), stale epoch
   * (adopt broker epoch) and stale partition set (incremental update).
   */
  runRoundWithRecovery(options = {}) {
    const first = this.fetchRound(options);
    const failureStatus = first.status;

    if (
      failureStatus === FETCH_STATUS.SESSION_EXPIRED ||
      failureStatus === FETCH_STATUS.SESSION_NOT_FOUND
    ) {
      const previous = { sessionId: this.session.sessionId, epoch: this.session.epoch };
      this.createSession([...this.session.keys], { maxBytes: options.maxBytes });
      this.recordRecovery({
        type: 'create-session',
        reason: failureStatus,
        previous,
        current: { sessionId: this.session.sessionId, epoch: this.session.epoch },
      });
      const retry = this.fetchRound(options);
      retry.recoveredFrom = failureStatus;
      return retry;
    }

    if (failureStatus === FETCH_STATUS.STALE_EPOCH) {
      const nextEpoch = first.responseEpoch ?? this.session.epoch + 1;
      this.recordRecovery({
        type: 'adopt-epoch',
        previousEpoch: this.session.epoch,
        nextEpoch,
      });
      this.session.epoch = nextEpoch;
      const retry = this.fetchRound(options);
      retry.recoveredFrom = failureStatus;
      return retry;
    }

    if (failureStatus === FETCH_STATUS.PARTITION_SET_STALE) {
      const addedRefs = first.missingKeys.map(parsePartitionKey);
      const updated = this.broker.updateSession(this.session.sessionId, this.session.epoch, {
        add: addedRefs,
      });
      this.recordRecovery({
        type: 'update-session-partition-set',
        added: [...first.missingKeys],
      });
      this.session.epoch = updated.epoch;
      this.session.keys = [...updated.partitions];
      const retry = this.fetchRound(options);
      retry.recoveredFrom = failureStatus;
      return retry;
    }

    return first;
  }

  /**
   * Drain all active partitions in waves bounded by the session partition
   * cap and byte truncation. Returns every verdict plus the accumulated
   * cursors; stops after maxRounds safety iterations.
   */
  drain(options = {}) {
    this.processQueuedRebalanceEvents();
    const maxRounds = options.maxRounds ?? 256;
    const waveSize = options.waveSize ?? this.maxPartitions;
    const maxBytes = options.maxBytes;
    const remaining = new Set(options.keys ? [...options.keys] : [...this.session.keys]);
    const history = [];
    let guard = 0;

    while (remaining.size > 0 && guard < maxRounds) {
      guard += 1;
      // Deterministic wave selection from the keys still not fully drained.
      const wave = [...remaining].slice(0, waveSize);
      const verdict = this.runRoundWithRecovery({ maxBytes, keys: wave });
      history.push(verdict);

      if (!verdict.valid) {
        return {
          ok: false,
          exhausted: false,
          rounds: history,
          roundCount: history.length,
          pending: [...remaining],
          status: verdict.status,
          cursors: this.cursorSnapshot(),
          recoveries: [...this.recoveries],
        };
      }

      const stillPending = new Set([
        ...verdict.truncatedKeys,
        ...verdict.missingKeys,
        ...verdict.omittedKeys,
      ]);
      // A wave key is removed only when this round fully accounted for it
      // without truncation. Byte-truncated/omitted keys stay for the next
      // round with their advanced (or preserved) cursors.
      for (const key of wave) {
        if (!stillPending.has(key)) remaining.delete(key);
      }
    }

    return {
      ok: remaining.size === 0,
      exhausted: remaining.size === 0,
      rounds: history,
      roundCount: history.length,
      lastVerdict: history[history.length - 1] ?? null,
      pending: [...remaining],
      cursors: this.cursorSnapshot(),
      recoveries: [...this.recoveries],
    };
  }
}
