import { test } from 'node:test';
import assert from 'node:assert/strict';
import { FetchSessionValidator, FETCH_STATUS, evaluateFetchRound } from '../src/validator.js';
import { createFixture, offsetsByKey } from '../src/testing/helpers.js';

test('session TTL 过期后 drain 自动重建 session 并从保留的游标续读', () => {
  const fixture = createFixture({ partitions: 2, recordsPerPartition: 4, recordSize: 10 });
  const { broker, clock } = fixture;
  const validator = new FetchSessionValidator(broker, {
    maxBytes: 4096,
    maxPartitions: 8,
    ttlMs: 1000,
  });
  validator.createSession(['orders:0', 'orders:1']);
  const originalSessionId = validator.session.sessionId;

  // A tight first round advances orders:0 by two records while orders:1
  // gets no bytes (budget consumed), so cursor preservation is exercised.
  const partial = validator.fetchRound({ maxBytes: 20 });
  assert.equal(partial.status, FETCH_STATUS.BYTES_TRUNCATED);
  assert.equal(validator.cursorOf('orders:0'), 2);
  assert.equal(validator.cursorOf('orders:1'), 0);

  clock.advance(1001);

  // Drain's first round observes the expired session; runRoundWithRecovery
  // rebuilds it while the client cursors are preserved.
  const drain = validator.drain({ maxBytes: 100 });
  assert.equal(drain.ok, true);

  const createRecovery = validator.recoveries.find((entry) => entry.type === 'create-session');
  assert.ok(createRecovery, 'expected a create-session recovery record');
  assert.equal(createRecovery.reason, FETCH_STATUS.SESSION_EXPIRED);
  assert.notEqual(validator.session.sessionId, originalSessionId);
  assert.equal(validator.session.epoch, 1);

  const delivered = offsetsByKey(validator);
  assert.deepEqual(delivered['orders:0'], [0, 1, 2, 3]);
  assert.deepEqual(delivered['orders:1'], [0, 1, 2, 3]);
  assert.equal(validator.deliveredRecords.length, 8);
  assert.equal(validator.cursorOf('orders:0'), 4);
  assert.equal(validator.cursorOf('orders:1'), 4);
});

test('过期轮次本身返回 SESSION_EXPIRED 且不推进任何游标', () => {
  const fixture = createFixture({ partitions: 2, recordsPerPartition: 4, recordSize: 10 });
  const { broker, clock } = fixture;
  const validator = new FetchSessionValidator(broker, { ttlMs: 1000 });
  validator.createSession(['orders:0', 'orders:1']);
  validator.fetchRound({ maxBytes: 20 });
  assert.equal(validator.cursorOf('orders:0'), 2);
  assert.equal(validator.cursorOf('orders:1'), 0);

  clock.advance(1001);
  const expiredRound = validator.fetchRound();
  assert.equal(expiredRound.status, FETCH_STATUS.SESSION_EXPIRED);
  assert.equal(expiredRound.valid, false);
  assert.equal(expiredRound.actions[0], 'create-session');
  assert.equal(validator.cursorOf('orders:0'), 2);
  assert.equal(validator.cursorOf('orders:1'), 0);
});

test('session 被 broker 直接删除时按 not-found 恢复', () => {
  const { broker } = createFixture({ partitions: 1, recordsPerPartition: 3, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { ttlMs: 60_000 });
  validator.createSession(['orders:0']);
  broker.expireSession(validator.session.sessionId);

  const verdict = validator.runRoundWithRecovery({ maxBytes: 100 });
  assert.equal(verdict.recoveredFrom, FETCH_STATUS.SESSION_NOT_FOUND);
  assert.equal(verdict.complete, true);
  assert.equal(validator.session.epoch, 1);
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1, 2]);
  assert.ok(validator.recoveries.some((entry) => entry.type === 'create-session'));
});

test('epoch 被外部递增后，协调器采纳新 epoch 并重试成功', () => {
  const { broker } = createFixture({ partitions: 1, recordsPerPartition: 3, recordSize: 10 });
  const validator = new FetchSessionValidator(broker, { ttlMs: 60_000 });
  validator.createSession(['orders:0']);

  // Another client/rebalance path bumps the broker session epoch.
  broker.updateSession(validator.session.sessionId, validator.session.epoch, { add: [] });
  assert.equal(validator.session.epoch, 1);

  const verdict = validator.runRoundWithRecovery({ maxBytes: 100 });
  assert.equal(verdict.recoveredFrom, FETCH_STATUS.STALE_EPOCH);
  assert.equal(verdict.complete, true);
  assert.equal(validator.session.epoch, 2);
  assert.ok(validator.recoveries.some((entry) => entry.type === 'adopt-epoch'));
  assert.deepEqual(offsetsByKey(validator)['orders:0'], [0, 1, 2]);
});

test('过期时钟下直接 evaluateFetchRound 输出可执行的重建动作', () => {
  const { broker, clock } = createFixture({ partitions: 1, recordsPerPartition: 1 });
  const session = broker.createSession({ partitions: ['orders:0'], ttlMs: 50 });
  clock.advance(51);
  const response = broker.fetch({
    sessionId: session.sessionId,
    epoch: session.epoch,
    maxBytes: 100,
    partitions: [{ topic: 'orders', partition: 0, offset: 0 }],
  });

  const verdict = evaluateFetchRound({
    session: { sessionId: session.sessionId, epoch: session.epoch, keys: ['orders:0'] },
    maxBytes: 100,
    requested: [{ key: 'orders:0', offset: 0 }],
    response,
  });
  assert.equal(verdict.status, FETCH_STATUS.SESSION_EXPIRED);
  assert.deepEqual(verdict.actions, ['create-session', 'continue-fetch']);
});
