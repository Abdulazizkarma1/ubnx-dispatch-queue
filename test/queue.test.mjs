import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

const now = Date.UTC(2027, 0, 5, 10);

function request(requestId, workspaceId = 'studio-a', scheduledAt = now - 1) {
  return { workspaceId, requestId, destination: 'sample-channel', scheduledAt };
}

function recordingQueue(dailyLimit = 5) {
  const published = [];
  const queue = createQueue({ dailyLimit, publish: async job => published.push(job.id) });
  return { queue, published };
}

test('the same request ID in two workspaces creates two jobs', async () => {
  const { queue, published } = recordingQueue();
  const first = queue.enqueue(request('post', 'studio-a'));
  const second = queue.enqueue(request('post', 'studio-b'));

  assert.notEqual(first.id, second.id);
  assert.equal(second.workspaceId, 'studio-b');
  await queue.processDue(now);
  assert.deepEqual(published, [first.id, second.id]);
});

test('a replay preserves the original details before and after sending', async () => {
  const { queue, published } = recordingQueue();
  const first = queue.enqueue(request('post'));
  const replay = { ...request('post'), destination: 'other', scheduledAt: now + 10 };
  assert.deepEqual(queue.enqueue(replay), first);

  await queue.processDue(now);
  const sent = queue.enqueue(replay);
  assert.deepEqual(sent, { ...first, status: 'sent', attempts: 1, sentAt: now });
  await queue.processDue(now + 20);
  assert.equal(queue.list().length, 1);
  assert.deepEqual(published, [first.id]);
});

test('a job is due at its exact scheduled time', async () => {
  const { queue, published } = recordingQueue();
  const job = queue.enqueue(request('post', 'studio-a', now));
  await queue.processDue(now - 1);
  assert.deepEqual(published, []);
  await queue.processDue(now);
  assert.deepEqual(published, [job.id]);
  assert.equal(queue.list()[0].sentAt, now);
});

test('ties follow enqueue order and future jobs wait without changing list order', async () => {
  const { queue, published } = recordingQueue();
  const future = queue.enqueue(request('future', 'studio-a', now + 1));
  const early = queue.enqueue(request('early', 'studio-a', now - 5));
  const tied = queue.enqueue(request('tied', 'studio-b', now - 5));
  const first = queue.enqueue(request('first', 'studio-b', now - 10));

  await queue.processDue(now);
  assert.deepEqual(published, [first.id, early.id, tied.id]);
  assert.deepEqual(queue.list().map(job => job.id), [future.id, early.id, tied.id, first.id]);
  assert.equal(queue.list()[0].attempts, 0);
});

test('cancelled jobs stay cancelled on replay and use no quota', async () => {
  const { queue, published } = recordingQueue(1);
  const first = queue.enqueue(request('first'));
  const second = queue.enqueue(request('second'));
  assert.equal(queue.cancel('missing'), false);
  assert.equal(queue.cancel(first.id), true);
  assert.equal(queue.cancel(first.id), false);
  assert.deepEqual(queue.enqueue(request('first')), { ...first, status: 'cancelled' });

  await queue.processDue(now);
  assert.deepEqual(published, [second.id]);
  assert.equal(queue.list()[0].attempts, 0);
  assert.equal(queue.cancel(second.id), false);
});

test('a full workspace does not block another workspace or reset on the next call', async () => {
  const { queue, published } = recordingQueue(1);
  const first = queue.enqueue(request('first'));
  queue.enqueue(request('second'));
  const other = queue.enqueue(request('third', 'studio-b'));
  await queue.processDue(now);
  await queue.processDue(now + 1);

  assert.deepEqual(published, [first.id, other.id]);
  assert.equal(queue.list()[1].status, 'queued');
  assert.equal(queue.list()[1].attempts, 0);
});

test('the UTC day of the send determines quota even for overdue jobs', async () => {
  const { queue, published } = recordingQueue(1);
  const midnight = Date.UTC(2027, 0, 6);
  const overdue = Date.UTC(2027, 0, 4);
  const first = queue.enqueue(request('first', 'studio-a', overdue));
  const next = queue.enqueue(request('second', 'studio-a', overdue));

  await queue.processDue(midnight - 2);
  await queue.processDue(midnight - 1);
  assert.deepEqual(published, [first.id]);
  await queue.processDue(midnight);
  assert.deepEqual(published, [first.id, next.id]);
  assert.deepEqual(queue.list().map(job => job.sentAt), [midnight - 2, midnight]);
});

test('three rejections are terminal and a fourth pass cannot send the job', async () => {
  let calls = 0;
  const queue = createQueue({
    dailyLimit: 1,
    publish: async () => {
      calls += 1;
      throw new Error('failure ' + calls);
    },
  });
  const first = queue.enqueue(request('first'));
  for (let attempt = 1; attempt <= 3; attempt += 1) {
    await queue.processDue(now);
    const [job] = queue.list();
    assert.equal(job.attempts, attempt);
    assert.equal(job.lastError, 'failure ' + attempt);
    assert.equal(job.status, attempt === 3 ? 'failed' : 'queued');
    assert.equal(job.sentAt, null);
  }

  await queue.processDue(now + 1);
  assert.equal(calls, 3);
  assert.equal(queue.cancel(first.id), false);
  assert.deepEqual(queue.enqueue(request('first')), queue.list()[0]);
  assert.equal(queue.list().length, 1);
});

test('one rejection leaves room for the next job in the same pass', async () => {
  const calls = [];
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      calls.push(job.requestId);
      if (job.requestId === 'first') throw new Error('busy');
    },
  });
  queue.enqueue(request('first'));
  queue.enqueue(request('second'));
  await queue.processDue(now);

  assert.deepEqual(calls, ['first', 'second']);
  const [first, second] = queue.list();
  assert.equal(first.status, 'queued');
  assert.equal(first.lastError, 'busy');
  assert.equal(first.attempts, 1);
  assert.equal(second.status, 'sent');
});

test('a third attempt can succeed and clears the previous error', async () => {
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      if (job.attempts < 3) throw new Error('busy');
    },
  });
  const first = queue.enqueue(request('post'));
  await queue.processDue(now);
  await queue.processDue(now + 1);
  assert.equal(queue.list()[0].lastError, 'busy');
  await queue.processDue(now + 2);

  assert.deepEqual(queue.list()[0], { ...first, status: 'sent', attempts: 3, sentAt: now + 2 });
});

test('caller and publisher edits do not change stored jobs', async () => {
  const queue = createQueue({
    dailyLimit: 1,
    publish: async job => {
      job.destination.channel = 'publisher edit';
      job.attempts = 99;
    },
  });
  const input = { ...request('post'), destination: { channel: 'original' } };
  const first = queue.enqueue(input);
  input.destination.channel = 'input edit';
  first.destination.channel = 'enqueue edit';
  queue.enqueue(input).destination.channel = 'replay edit';
  const rows = queue.list();
  rows[0].status = 'cancelled';
  rows[0].destination.channel = 'list edit';
  rows.pop();

  assert.equal(queue.list()[0].destination.channel, 'original');
  await queue.processDue(now);
  const [sent] = queue.list();
  assert.equal(sent.status, 'sent');
  assert.equal(sent.attempts, 1);
  assert.equal(sent.destination.channel, 'original');
});

test('a limit of two includes earlier sends on the same day', async () => {
  const { queue, published } = recordingQueue(2);
  const first = queue.enqueue(request('first'));
  await queue.processDue(now);
  const second = queue.enqueue(request('second'));
  queue.enqueue(request('third'));
  const other = queue.enqueue(request('fourth', 'studio-b'));
  await queue.processDue(now + 1);

  assert.deepEqual(published, [first.id, second.id, other.id]);
  assert.equal(queue.list()[2].attempts, 0);
});

test('a queued retry can be cancelled before the next call', async () => {
  const queue = createQueue({
    dailyLimit: 1,
    publish: async () => {
      throw new Error('offline');
    },
  });
  const first = queue.enqueue(request('first'));
  await queue.processDue(now);
  assert.equal(queue.cancel(first.id), true);
  await queue.processDue(now + 1);
  const [job] = queue.list();
  assert.equal(job.status, 'cancelled');
  assert.equal(job.attempts, 1);
});
