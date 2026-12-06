import { test } from 'node:test';
import assert from 'node:assert/strict';
import { evaluateFetchRound, FETCH_STATUS } from '../src/validator.js';

const clientSession = { sessionId: 7, epoch: 3, keys: ['t:0'] };

function evaluateWith(response, overrides = {}) {
  return evaluateFetchRound({
    session: clientSession,
    maxBytes: 100,
    requested: [{ key: 't:0', offset: 0 }],
    response,
    ...overrides,
  });
}

function partitionResult(overrides = {}) {
  return {
    key: 't:0',
    topic: 't',
    partition: 0,
    startOffset: 0,
    records: [{ offset: 0 }, { offset: 1 }],
    nextOffset: 2,
    logEndOffset: 2,
    bytes: 4,
    truncated: false,
    hasMore: false,
    reason: null,
    ...overrides,
  };
}

function successResponse(resultOverrides = {}, responseOverrides = {}) {
  return {
    ok: true,
    sessionId: 7,
    epoch: 3,
    maxBytes: 100,
    partitionResults: [partitionResult(resultOverrides)],
    servedKeys: ['t:0'],
    omittedKeys: [],
    unknownSessionKeys: [],
    ...responseOverrides,
  };
}

test('全部分区追到日志末端时 verdict 为 complete', () => {
  const verdict = evaluateWith(successResponse());
  assert.equal(verdict.complete, true);
  assert.equal(verdict.valid, true);
  assert.equal(verdict.status, FETCH_STATUS.COMPLETE);
  assert.equal(verdict.cursors['t:0'], 2);
  assert.deepEqual(verdict.actions, []);
});

test('nextOffset 与记录末尾不一致时判定 offset-error 且不推进游标', () => {
  const verdict = evaluateWith(
    successResponse({ records: [{ offset: 0 }], nextOffset: 5, logEndOffset: 5, bytes: 2 }),
  );
  assert.equal(verdict.valid, false);
  assert.equal(verdict.complete, false);
  assert.equal(verdict.status, FETCH_STATUS.OFFSET_ERROR);
  assert.equal(verdict.offsetErrors[0].code, 'BAD_NEXT_OFFSET');
  assert.equal(verdict.cursors['t:0'], 0);
  assert.deepEqual(verdict.actions, ['halt-and-inspect']);
  assert.equal(verdict.nextRequest, null);
});

test('记录 offset 出现空洞时判定 NON_CONTIGUOUS_OFFSET', () => {
  const verdict = evaluateWith(
    successResponse({
      records: [{ offset: 0 }, { offset: 2 }],
      nextOffset: 3,
      logEndOffset: 3,
      bytes: 4,
    }),
  );
  assert.equal(verdict.status, FETCH_STATUS.OFFSET_ERROR);
  assert.ok(verdict.offsetErrors.some((error) => error.code === 'NON_CONTIGUOUS_OFFSET'));
  assert.equal(verdict.cursors['t:0'], 0);
});

test('空响应且未截断表示追平日志末端，属于完整轮次', () => {
  const verdict = evaluateWith(
    successResponse({
      startOffset: 3,
      records: [],
      nextOffset: 3,
      logEndOffset: 3,
      bytes: 0,
      truncated: false,
      hasMore: false,
    }),
    { requested: [{ key: 't:0', offset: 3 }] },
  );
  assert.equal(verdict.complete, true);
  assert.deepEqual(verdict.caughtUpEmptyKeys, ['t:0']);
  assert.deepEqual(verdict.emptyWithDataKeys, []);
  assert.equal(verdict.cursors['t:0'], 3);
});

test('空响应但 truncated=true 是“有数据未读”，必须保留续读位置', () => {
  const verdict = evaluateWith(
    successResponse({
      startOffset: 2,
      records: [],
      nextOffset: 2,
      logEndOffset: 9,
      bytes: 0,
      truncated: true,
      hasMore: true,
      reason: 'max_bytes',
    }),
    { requested: [{ key: 't:0', offset: 2 }] },
  );
  assert.equal(verdict.complete, false);
  assert.equal(verdict.status, FETCH_STATUS.BYTES_TRUNCATED);
  assert.deepEqual(verdict.emptyWithDataKeys, ['t:0']);
  assert.deepEqual(verdict.truncatedKeys, ['t:0']);
  assert.equal(verdict.cursors['t:0'], 2);
  assert.equal(verdict.nextRequest.partitions[0].offset, 2);
  assert.deepEqual(verdict.actions, ['continue-fetch']);
});

test('过期与陈旧 epoch 错误信封映射到恢复动作且游标不变', () => {
  const expired = evaluateWith({ ok: false, errorCode: 'SESSION_EXPIRED', sessionId: 7, epoch: 3 });
  assert.equal(expired.status, FETCH_STATUS.SESSION_EXPIRED);
  assert.equal(expired.valid, false);
  assert.ok(expired.actions.includes('create-session'));
  assert.equal(expired.cursors['t:0'], 0);
  assert.equal(expired.nextRequest, null);

  const stale = evaluateWith({ ok: false, errorCode: 'STALE_EPOCH', sessionId: 7, epoch: 4 });
  assert.equal(stale.status, FETCH_STATUS.STALE_EPOCH);
  assert.equal(stale.responseEpoch, 4);
  assert.ok(stale.actions.includes('adopt-epoch'));
});

test('重平衡事件被汇总进 verdict 的 rebalance 字段', () => {
  const verdict = evaluateWith(successResponse(), {
    rebalanceEvents: [
      { type: 'partitions-added', partitions: ['t:1'] },
      { type: 'revoked', partitions: ['t:2'] },
    ],
  });
  assert.equal(verdict.rebalance.count, 2);
  assert.deepEqual(verdict.rebalance.added, ['t:1']);
  assert.deepEqual(verdict.rebalance.removed, ['t:2']);
});

test('分区被分区数上限省略时判定 partition-limit', () => {
  const verdict = evaluateFetchRound({
    session: { sessionId: 7, epoch: 3, keys: ['t:0', 't:1'] },
    maxBytes: 100,
    requested: [
      { key: 't:0', offset: 0 },
      { key: 't:1', offset: 0 },
    ],
    response: {
      ok: true,
      sessionId: 7,
      epoch: 3,
      maxBytes: 100,
      partitionResults: [partitionResult()],
      servedKeys: ['t:0'],
      omittedKeys: ['t:1'],
      unknownSessionKeys: [],
    },
  });
  assert.equal(verdict.status, FETCH_STATUS.PARTITION_LIMIT);
  assert.deepEqual(verdict.missingKeys, ['t:1']);
  assert.ok(verdict.actions.includes('fetch-omitted-wave'));
});

test('请求了 session 集合外的新分区时判定 partition-set-stale', () => {
  const verdict = evaluateFetchRound({
    session: { sessionId: 7, epoch: 3, keys: ['t:0'] },
    maxBytes: 100,
    requested: [
      { key: 't:0', offset: 0 },
      { key: 't:2', offset: 0 },
    ],
    response: {
      ok: true,
      sessionId: 7,
      epoch: 3,
      maxBytes: 100,
      partitionResults: [partitionResult()],
      servedKeys: ['t:0'],
      omittedKeys: [],
      unknownSessionKeys: ['t:2'],
    },
  });
  assert.equal(verdict.status, FETCH_STATUS.PARTITION_SET_STALE);
  assert.deepEqual(verdict.missingKeys, ['t:2']);
  assert.ok(verdict.actions.includes('update-session-partition-set'));
});
