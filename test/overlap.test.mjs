import test from 'node:test';
import assert from 'node:assert/strict';
import { createQueue } from '../queue.mjs';

const now = Date.UTC(2027, 0, 5, 10);

function request(requestId, scheduledAt = now - 1) {
  return { workspaceId: 'studio-a', requestId, destination: 'sample-channel', scheduledAt };
}

// Hold the first publish open until the test decides how it ends.
function pausedQueue(dailyLimit = 5) {
  const started = Promise.withResolvers();
  const release = Promise.withResolvers();
  const calls = [];
  const queue = createQueue({
    dailyLimit,
    publish: async job => {
      calls.push(job.requestId);
      if (calls.length === 1) {
        started.resolve();
        await release.promise;
      }
    },
  });
  return { queue, started: started.promise, release, calls };
}

test('the active job cannot be cancelled but a waiting job can', async () => {
  const { queue, started, release, calls } = pausedQueue();
  const first = queue.enqueue(request('first'));
  const second = queue.enqueue(request('second'));
  const pass = queue.processDue(now);
  await started;

  assert.equal(queue.list()[0].status, 'sending');
  assert.equal(queue.cancel(first.id), false);
  assert.equal(queue.cancel(second.id), true);
  release.resolve();
  await pass;

  assert.deepEqual(calls, ['first']);
  assert.equal(queue.list()[1].status, 'cancelled');
  assert.equal(queue.list()[1].attempts, 0);
});

test('overlapping calls share one quota slot and cannot duplicate a send', async () => {
  const { queue, started, release, calls } = pausedQueue(1);
  queue.enqueue(request('first'));
  queue.enqueue(request('second'));
  const first = queue.processDue(now);
  await started;
  const second = queue.processDue(now);
  const third = queue.processDue(now + 1);

  assert.deepEqual(calls, ['first']);
  release.resolve();
  await Promise.all([first, second, third]);
  assert.deepEqual(calls, ['first']);
  assert.deepEqual(queue.list().map(job => job.attempts), [1, 0]);
});

test('an overlapping call at the same time retries after the first pass', async () => {
  const { queue, started, release, calls } = pausedQueue();
  queue.enqueue(request('first'));
  queue.enqueue(request('second'));
  const first = queue.processDue(now);
  await started;
  const second = queue.processDue(now);

  assert.deepEqual(calls, ['first']);
  release.reject(new Error('busy'));
  await Promise.all([first, second]);
  assert.deepEqual(calls, ['first', 'second', 'first']);
  const [retried] = queue.list();
  assert.equal(retried.status, 'sent');
  assert.equal(retried.attempts, 2);
  assert.equal(retried.lastError, null);
});

test('each waiting call processes its own time and resolves after its send', async () => {
  const { queue, started, release, calls } = pausedQueue();
  queue.enqueue(request('first'));
  const first = queue.processDue(now);
  await started;

  queue.enqueue(request('second', now + 1));
  queue.enqueue(request('third', now + 2));
  const second = queue.processDue(now + 1).then(() => queue.list()[1].status);
  const third = queue.processDue(now + 2).then(() => queue.list()[2].status);
  release.resolve();

  await first;
  assert.equal(await second, 'sent');
  assert.equal(await third, 'sent');
  assert.deepEqual(calls, ['first', 'second', 'third']);
  assert.deepEqual(queue.list().map(job => job.sentAt), [now, now + 1, now + 2]);
});

test('overlapping calls across UTC midnight each get a daily slot', async () => {
  const { queue, started, release, calls } = pausedQueue(1);
  const midnight = Date.UTC(2027, 0, 6);
  queue.enqueue(request('first'));
  queue.enqueue(request('second'));
  const first = queue.processDue(midnight - 1);
  await started;
  const second = queue.processDue(midnight);
  release.resolve();
  await Promise.all([first, second]);

  assert.deepEqual(calls, ['first', 'second']);
  assert.deepEqual(queue.list().map(job => job.sentAt), [midnight - 1, midnight]);
});
