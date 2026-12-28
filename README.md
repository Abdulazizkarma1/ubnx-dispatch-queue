# Dispatch Queue

This exercise uses a mock publisher and keeps all jobs in memory.
It needs Node.js 22 or later. No third-party packages, accounts or credentials are required.

## Files

- `queue.mjs` contains the queue.
- `test/smoke.test.mjs` is the original example.
- `test/queue.test.mjs` covers scheduling, request identity, daily limits and retries.
- `test/overlap.test.mjs` covers overlapping calls and cancellation during a send.
- `FINDINGS.md` explains the fixes, tradeoffs and review method.

## Tests

The test command is `npm test`. It uses Node's built-in test runner.
The source and tests were reviewed statically. They have not been run.

## How it works

Create a queue with `createQueue({ dailyLimit, publish })`. Add a job with
`enqueue({ workspaceId, requestId, destination, scheduledAt })`.
Use UTC timestamps in milliseconds. Call `processDue(now)` to try due jobs.
Each call returns a promise. A rejected send can be tried again on a later call.

Use `list()` to read job snapshots in enqueue order. Use `cancel(id)` to
cancel a job while it is still queued.
