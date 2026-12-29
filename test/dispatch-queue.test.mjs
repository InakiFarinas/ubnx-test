import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

test('idempotency is scoped by workspaceId and preserves original record', async () => {
  const q = createQueue({ dailyLimit: 10, publish: async () => {} });
  const a = q.enqueue({ workspaceId: 'w1', requestId: 'r1', destination: 'd1', scheduledAt: 100 });
  const replay = q.enqueue({ workspaceId: 'w1', requestId: 'r1', destination: 'd2', scheduledAt: 999 });
  const otherWs = q.enqueue({ workspaceId: 'w2', requestId: 'r1', destination: 'd3', scheduledAt: 100 });

  assert.equal(replay.id, a.id);
  assert.equal(replay.destination, 'd1');
  assert.equal(replay.scheduledAt, 100);
  assert.notEqual(otherWs.id, a.id);

  assert.equal(q.cancel(a.id), true);
  const afterCancel = q.enqueue({ workspaceId: 'w1', requestId: 'r1', destination: 'd4', scheduledAt: 50 });
  assert.equal(afterCancel.status, 'cancelled');
  assert.equal(afterCancel.destination, 'd1');
});

test('scheduling order, exact boundary, and cancelled exclusion', async () => {
  const sent = [];
  const q = createQueue({
    dailyLimit: 10,
    publish: async (job) => { sent.push(job.id); },
  });

  const j1 = q.enqueue({ workspaceId: 'w1', requestId: '1', destination: 'x', scheduledAt: 200 });
  const j2 = q.enqueue({ workspaceId: 'w1', requestId: '2', destination: 'x', scheduledAt: 100 });
  const j3 = q.enqueue({ workspaceId: 'w1', requestId: '3', destination: 'x', scheduledAt: 100 });
  const j4 = q.enqueue({ workspaceId: 'w1', requestId: '4', destination: 'x', scheduledAt: 100 });
  q.enqueue({ workspaceId: 'w1', requestId: '5', destination: 'x', scheduledAt: 300 });

  assert.equal(q.cancel(j3.id), true);
  await q.processDue(200);

  assert.deepEqual(sent, [j2.id, j4.id, j1.id]);
});

test('dailyLimit is per workspace and UTC day; failures do not consume quota', async () => {
  let failFirst = true;
  const published = [];
  const q = createQueue({
    dailyLimit: 1,
    publish: async (job) => {
      if (job.requestId === 'fail-once' && failFirst) {
        failFirst = false;
        throw new Error('temporary');
      }
      published.push(`${job.workspaceId}:${job.requestId}`);
    },
  });

  const day1 = Date.UTC(2026, 0, 1, 23, 0, 0);
  const day2 = Date.UTC(2026, 0, 2, 1, 0, 0);

  q.enqueue({ workspaceId: 'w1', requestId: 'fail-once', destination: 'a', scheduledAt: day1 });
  q.enqueue({ workspaceId: 'w1', requestId: 'ok-1', destination: 'a', scheduledAt: day1 });
  q.enqueue({ workspaceId: 'w2', requestId: 'ok-2', destination: 'b', scheduledAt: day1 });

  await q.processDue(day1);
  assert.deepEqual(published, ['w1:ok-1', 'w2:ok-2']);
  assert.equal(q.list().find(j => j.requestId === 'fail-once').status, 'queued');

  await q.processDue(day2);
  assert.deepEqual(published, ['w1:ok-1', 'w2:ok-2', 'w1:fail-once']);
});

test('retries up to 3 attempts, clears lastError on success, blocks cancel while sending', async () => {
  let attempts = 0;
  let releasePublish;
  const publishGate = new Promise((resolve) => { releasePublish = resolve; });

  const q = createQueue({
    dailyLimit: 5,
    publish: async () => {
      attempts += 1;
      if (attempts === 1) {
        await publishGate;
        throw new Error('boom-1');
      }
      if (attempts <= 4) {
        throw new Error(`boom-${attempts}`);
      }
    },
  });

  const job = q.enqueue({ workspaceId: 'w1', requestId: 'r1', destination: 'd', scheduledAt: 10 });
  const p1 = q.processDue(10);
  await new Promise((r) => setImmediate(r));
  assert.equal(q.cancel(job.id), false);

  releasePublish();
  await p1;
  assert.equal(q.list()[0].status, 'queued');
  assert.equal(q.list()[0].lastError, 'boom-1');

  await q.processDue(20);
  await q.processDue(30);
  assert.equal(q.list()[0].status, 'failed');
  assert.equal(q.list()[0].attempts, 3);

  let shouldFail = true;
  const q2 = createQueue({
    dailyLimit: 5,
    publish: async () => {
      if (shouldFail) throw new Error('err');
    },
  });
  const j = q2.enqueue({ workspaceId: 'w1', requestId: 'r2', destination: 'd', scheduledAt: 10 });
  await q2.processDue(10);
  assert.equal(q2.list()[0].lastError, 'err');
  shouldFail = false;
  await q2.processDue(20);
  assert.equal(q2.list()[0].status, 'sent');
  assert.equal(q2.list()[0].lastError, null);
});

test('overlapping processDue calls serialize and respect dailyLimit', async () => {
  let inFlight = 0;
  let maxInFlight = 0;
  const sent = [];

  const q = createQueue({
    dailyLimit: 1,
    publish: async (job) => {
      inFlight += 1;
      maxInFlight = Math.max(maxInFlight, inFlight);
      await new Promise((r) => setTimeout(r, 10));
      sent.push(job.id);
      inFlight -= 1;
    },
  });

  q.enqueue({ workspaceId: 'w1', requestId: '1', destination: 'd', scheduledAt: 1 });
  q.enqueue({ workspaceId: 'w1', requestId: '2', destination: 'd', scheduledAt: 2 });

  await Promise.all([q.processDue(10), q.processDue(10)]);
  assert.equal(maxInFlight, 1);
  assert.equal(sent.length, 1);
});