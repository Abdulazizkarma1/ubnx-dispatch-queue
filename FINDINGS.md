# Dispatch queue findings

I traced the starter and the changes by reading the source. The examples below
describe what the code would do. I did not run the starter or the tests.

## Request identity

Enqueue the same request ID in two workspaces. The starter returns the first
job twice because it checks only the request ID. I now compare both IDs.
The tests expect two different job IDs across workspaces and the original
job, destination and time on a replay within one workspace.

## Due time and order

Schedule a job for 10:00 and process it at exactly 10:00. The starter skips
it because it uses a strict comparison. I changed the check to `<=`.
The boundary test expects no call one millisecond early and one call at
10:00. A separate test checks ties, future jobs and the order of `list()`.

## Cancellation

Cancel a queued job, or cancel it while an earlier send is pending. The
starter includes cancelled rows and never checks them again. It also lets
a caller cancel a send already in progress. I select queued jobs, recheck
each one and mark it as sending before calling the publisher. The tests
check both cancel results and which jobs actually reach the mock.

## Daily limits

With a limit of one, queue A1, A2 and B1. The starter stops after A1 and
counts that send forever. I count successes by workspace on the UTC day of
`sentAt` and skip only the full workspace. The tests expect A1 and B1 today,
then check that capacity returns at midnight even for overdue jobs.

## Failures and retries

Reject the first send with another job waiting. The starter throws, so the
second job never gets its turn. It also waits for a fourth failure and keeps
old errors after success. I handle each rejection inside the loop, count
every attempt and stop on failure three. Each pass visits each job once.
Tests check that the next job can use the slot, a fourth pass cannot retry
a failed job, and a successful retry clears the error.

## Overlapping calls

Pause a send and start another pass. The starter can send the same job
twice using stale counts. I give callers separate turns in arrival order.
The overlap tests hold a promise open and check call order, attempts, quota
and send times, including a retry and a change of day.

## Snapshots

Edit a nested destination through a returned row. The starter's shallow
copies share that object. I copy the destination on input and use
`structuredClone` for outgoing rows. The test edits input, returned rows
and the publisher's copy and checks that the stored value stays unchanged.

## Tradeoff and tools

A slow publisher delays all workspaces in this queue. The publisher must
not wait for a new pass on the same queue, since that pass waits for it.
Recounting the day's sends scans the job history once per pass.

I used ChatGPT (Codex) to review the starter, write the changes and tests,
and draft these notes. The review compared each rule with the code and
traced the mock calls by hand. Acorn checked JavaScript syntax only.
Python checked the archive contents. No runtime results are claimed.
