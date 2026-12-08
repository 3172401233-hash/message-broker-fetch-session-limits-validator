// Small, dependency-free latency baseline helper for the in-process fetch
// simulator. It measures wall-clock fetch calls and reports percentiles so the
// P99 regression guard can be executed by `node --test` and `npm run bench`.

import { performance as nodePerformance } from 'node:perf_hooks';
import { SimulatedBroker } from './broker.js';
import { makeRecord, partitionKey } from './model.js';
import { FetchSessionValidator } from './validator.js';
import { auditDeliveryIntegrity } from './integrity.js';

const timer = nodePerformance ?? globalThis.performance;

export function percentile(sortedValues, percentileValue) {
  if (!Array.isArray(sortedValues) || sortedValues.length === 0) {
    throw new RangeError('percentile requires at least one sample');
  }
  if (percentileValue < 0 || percentileValue > 100) {
    throw new RangeError('percentile must be between 0 and 100');
  }
  const sorted = [...sortedValues].sort((a, b) => a - b);
  const rank = Math.ceil((percentileValue / 100) * sorted.length);
  return sorted[Math.min(sorted.length - 1, Math.max(0, rank - 1))];
}

export function summarizeLatencies(values) {
  if (!values || values.length === 0) throw new RangeError('latency summary requires samples');
  const sorted = [...values].sort((a, b) => a - b);
  const sum = values.reduce((total, value) => total + value, 0);
  return {
    count: values.length,
    minMs: sorted[0],
    meanMs: sum / values.length,
    p50Ms: percentile(sorted, 50),
    p95Ms: percentile(sorted, 95),
    p99Ms: percentile(sorted, 99),
    maxMs: sorted[sorted.length - 1],
  };
}

export function measureLatency(fn, { warmup = 64, iterations = 512 } = {}) {
  if (!Number.isInteger(warmup) || warmup < 0) throw new RangeError('warmup must be a non-negative integer');
  if (!Number.isInteger(iterations) || iterations <= 0) throw new RangeError('iterations must be a positive integer');
  for (let index = 0; index < warmup; index += 1) fn();
  const samples = new Array(iterations);
  for (let index = 0; index < iterations; index += 1) {
    const started = timer.now();
    fn();
    samples[index] = timer.now() - started;
  }
  return summarizeLatencies(samples);
}

export function createFetchPerformanceWorkload(options = {}) {
  const partitions = options.partitions ?? 8;
  const recordsPerPartition = options.recordsPerPartition ?? 64;
  const recordSize = options.recordSize ?? 64;
  const maxBytes = options.maxBytes ?? partitions * recordsPerPartition * recordSize;
  const topic = options.topic ?? 'perf';
  const broker = new SimulatedBroker({ defaultMaxPartitions: partitions, defaultMaxBytes: maxBytes });
  const keys = [];
  const requestPartitions = [];

  for (let partition = 0; partition < partitions; partition += 1) {
    const key = partitionKey(topic, partition);
    keys.push(key);
    requestPartitions.push({ topic, partition, offset: 0 });
    broker.seedPartition(
      topic,
      partition,
      Array.from({ length: recordsPerPartition }, (offset) =>
        makeRecord(offset, { size: recordSize, value: `${topic}-${partition}-${offset}` }),
      ),
    );
  }

  const session = broker.createSession({ partitions: keys, maxBytes, maxPartitions: partitions });
  return { broker, keys, requestPartitions, session, maxBytes };
}

export function measureFetchP99(options = {}) {
  const iterations = options.iterations ?? 512;
  const warmup = options.warmup ?? 64;
  const absoluteP99LimitMs = options.absoluteP99LimitMs ?? 25;
  const relativeFactor = options.relativeFactor ?? 25;

  const workload = createFetchPerformanceWorkload(options);
  const candidate = measureLatency(
    () =>
      workload.broker.fetch({
        sessionId: workload.session.sessionId,
        epoch: workload.session.epoch,
        maxBytes: workload.maxBytes,
        partitions: workload.requestPartitions,
      }),
    { warmup, iterations },
  );

  const baselineBroker = new SimulatedBroker();
  baselineBroker.seedPartition('baseline', 0, [makeRecord(0, { size: 64, value: 'baseline-record' })]);
  const baselineSession = baselineBroker.createSession({
    partitions: ['baseline:0'],
    maxBytes: 1024,
    maxPartitions: 1,
  });
  const baseline = measureLatency(
    () =>
      baselineBroker.fetch({
        sessionId: baselineSession.sessionId,
        epoch: baselineSession.epoch,
        maxBytes: 1024,
        partitions: [{ topic: 'baseline', partition: 0, offset: 0 }],
      }),
    { warmup, iterations },
  );

  // The minimal baseline is sub-millisecond; a small absolute floor avoids
  // treating scheduler noise as a regression while retaining the factor guard.
  const baselineRelativeLimitMs = Math.max(baseline.p99Ms * relativeFactor, 5);
  const withinAbsoluteSlo = candidate.p99Ms <= absoluteP99LimitMs;
  const withinBaselineBudget = candidate.p99Ms <= baselineRelativeLimitMs;

  return {
    ok: withinAbsoluteSlo && withinBaselineBudget,
    candidate,
    baseline,
    limits: {
      absoluteP99Ms: absoluteP99LimitMs,
      relativeFactor,
      baselineRelativeP99LimitMs: baselineRelativeLimitMs,
    },
    workload: {
      partitions: options.partitions ?? 8,
      recordsPerPartition: options.recordsPerPartition ?? 64,
      recordSize: options.recordSize ?? 64,
      totalRecords: (options.partitions ?? 8) * (options.recordsPerPartition ?? 64),
    },
  };
}

/**
 * Measure every coordinator fetch round during a complete bounded drain.
 * This exercises request construction, broker filling, verdict validation,
 * cursor advancement and the compact integrity ledger.
 */
export function measureCoordinatorDrainP99(options = {}) {
  const partitions = options.partitions ?? 16;
  const recordsPerPartition = options.recordsPerPartition ?? 512;
  const recordSize = options.recordSize ?? 16;
  const maxBytes = options.maxBytes ?? 1024;
  const totalRecords = partitions * recordsPerPartition;
  const workload = createFetchPerformanceWorkload({
    partitions,
    recordsPerPartition,
    recordSize,
    maxBytes,
  });
  const validator = new FetchSessionValidator(workload.broker, {
    maxBytes,
    maxPartitions: partitions,
    maxDeliveryRecords: Math.max(totalRecords * 2, 10_000),
    maxRoundHistory: Math.max(10_000, partitions * 32),
  });
  validator.createSession(workload.keys, { maxBytes });

  const latencies = [];
  const originalFetchRound = validator.fetchRound.bind(validator);
  validator.fetchRound = (roundOptions = {}) => {
    const started = timer.now();
    const verdict = originalFetchRound(roundOptions);
    latencies.push(timer.now() - started);
    return verdict;
  };

  const drain = validator.drain({ maxBytes, maxRounds: options.maxRounds ?? 10_000 });
  const summary = summarizeLatencies(latencies);
  const audit = auditDeliveryIntegrity({
    broker: workload.broker,
    deliveries: validator.deliveredRecords,
  });

  return {
    ok: drain.ok && audit.ok && summary.p99Ms <= (options.p99LimitMs ?? 25),
    drainOk: drain.ok,
    roundCount: latencies.length,
    summary,
    audit,
    memory: validator.memoryStats(),
    limits: { p99LimitMs: options.p99LimitMs ?? 25 },
  };
}
