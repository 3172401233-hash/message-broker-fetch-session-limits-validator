import { test } from 'node:test';
import assert from 'node:assert/strict';
import { measureFetchP99, measureCoordinatorDrainP99 } from '../src/performance.js';

test('normal fetch P99 stays within the in-process baseline guard', () => {
  const micro = measureFetchP99({
    iterations: 256,
    warmup: 32,
    absoluteP99LimitMs: 50,
    relativeFactor: 100,
  });

  assert.equal(micro.ok, true, JSON.stringify({
    candidateP99: micro.candidate.p99Ms,
    baselineP99: micro.baseline.p99Ms,
    limits: micro.limits,
  }));
  assert.ok(micro.candidate.p99Ms <= 50, `fetch P99 ${micro.candidate.p99Ms}ms exceeds 50ms`);
  assert.ok(micro.candidate.p99Ms <= micro.limits.baselineRelativeP99LimitMs);
});

test('coordinator drain rounds keep P99 bounded and deliver all records once', () => {
  const report = measureCoordinatorDrainP99({
    partitions: 8,
    recordsPerPartition: 256,
    recordSize: 16,
    maxBytes: 1024,
    p99LimitMs: 50,
  });

  assert.equal(report.drainOk, true);
  assert.equal(report.audit.duplicateCount, 0);
  assert.equal(report.audit.missingCount, 0);
  assert.equal(report.audit.unexpectedCount, 0);
  assert.ok(report.roundCount > 0);
  assert.ok(
    report.summary.p99Ms <= 50,
    `coordinator round P99 ${report.summary.p99Ms}ms exceeds 50ms`,
  );
});
