#!/usr/bin/env node
// Deterministic in-process P99 baseline guard for the fetch-session simulator.
// Run: node bench/fetch-p99-benchmark.js [--iterations=1000] [--json]

import { measureFetchP99, measureCoordinatorDrainP99 } from '../src/performance.js';

function parseArgs(argv) {
  const options = { json: false, iterations: 1000, warmup: 100 };
  for (const arg of argv.slice(2)) {
    if (arg === '--json') {
      options.json = true;
    } else if (arg.startsWith('--iterations=')) {
      options.iterations = Number(arg.slice('--iterations='.length));
    } else if (arg.startsWith('--warmup=')) {
      options.warmup = Number(arg.slice('--warmup='.length));
    } else {
      throw new Error(`Unknown argument: ${arg}`);
    }
  }
  if (!Number.isInteger(options.iterations) || options.iterations <= 0) {
    throw new RangeError('--iterations must be a positive integer');
  }
  if (!Number.isInteger(options.warmup) || options.warmup < 0) {
    throw new RangeError('--warmup must be a non-negative integer');
  }
  return options;
}

function formatLatency(label, summary) {
  return `${label}: n=${summary.count} p50=${summary.p50Ms.toFixed(3)}ms ` +
    `p95=${summary.p95Ms.toFixed(3)}ms p99=${summary.p99Ms.toFixed(3)}ms max=${summary.maxMs.toFixed(3)}ms`;
}

const args = parseArgs(process.argv);
const micro = measureFetchP99({ iterations: args.iterations, warmup: args.warmup });
const endToEnd = measureCoordinatorDrainP99({});

const report = {
  ok: micro.ok && endToEnd.ok,
  microBenchmark: micro,
  coordinatorDrain: {
    ok: endToEnd.ok,
    drainOk: endToEnd.drainOk,
    roundCount: endToEnd.roundCount,
    latency: endToEnd.summary,
    integrity: {
      expectedCount: endToEnd.audit.expectedCount,
      deliveredCount: endToEnd.audit.deliveredCount,
      duplicateCount: endToEnd.audit.duplicateCount,
      missingCount: endToEnd.audit.missingCount,
    },
    limits: endToEnd.limits,
  },
};

if (args.json) {
  console.log(JSON.stringify(report, null, 2));
} else {
  console.log('Fetch session P99 baseline benchmark');
  console.log(formatLatency('normal broker fetch (8 partitions x 64 x 64B)', micro.candidate));
  console.log(formatLatency('minimal baseline fetch', micro.baseline));
  console.log(
    `baseline guard: absolute P99 <= ${micro.limits.absoluteP99Ms}ms; ` +
    `relative budget <= ${micro.limits.baselineRelativeP99LimitMs.toFixed(3)}ms -> ${micro.ok ? 'PASS' : 'FAIL'}`,
  );
  console.log(formatLatency('coordinator drain round', endToEnd.summary));
  console.log(
    `end-to-end drain: rounds=${endToEnd.roundCount}, ` +
    `records=${endToEnd.audit.expectedCount}, duplicates=${endToEnd.audit.duplicateCount}, ` +
    `missing=${endToEnd.audit.missingCount}, P99 limit=${endToEnd.limits.p99LimitMs}ms -> ${endToEnd.ok ? 'PASS' : 'FAIL'}`,
  );
}

if (!report.ok) {
  console.error('P99 baseline or consumption invariant check failed');
  process.exit(1);
}
