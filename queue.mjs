const MAX_ATTEMPTS = 3;
const DAY_MS = 86_400_000;

function dayKey(time) {
  return Math.floor(time / DAY_MS);
}

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  const waiting = [];
  let processing = false;
  let nextId = 1;

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(job =>
      job.workspaceId === workspaceId && job.requestId === requestId
    );
    if (existing) return structuredClone(existing);

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination: structuredClone(destination),
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return structuredClone(job);
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (job?.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return structuredClone(jobs);
  }

  async function runPass(now) {
    const day = dayKey(now);
    const sent = new Map();
    for (const job of jobs) {
      if (job.status !== 'sent' || dayKey(job.sentAt) !== day) continue;
      sent.set(job.workspaceId, (sent.get(job.workspaceId) ?? 0) + 1);
    }

    const due = jobs
      .filter(job => job.status === 'queued' && job.scheduledAt <= now)
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

    for (const job of due) {
      // A caller may have cancelled this job while another publish was pending.
      if (job.status !== 'queued') continue;
      const count = sent.get(job.workspaceId) ?? 0;
      if (count >= dailyLimit) continue;

      job.status = 'sending';
      job.attempts += 1;
      try {
        await publish(structuredClone(job));
      } catch (error) {
        job.lastError = error instanceof Error ? error.message : String(error);
        job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
        continue;
      }

      job.status = 'sent';
      job.sentAt = now;
      job.lastError = null;
      sent.set(job.workspaceId, count + 1);
    }
  }

  async function processDue(now) {
    // Give each caller a separate pass, in arrival order, with its own time.
    if (processing) await new Promise(resolve => waiting.push(resolve));
    processing = true;
    try {
      await runPass(now);
    } finally {
      const next = waiting.shift();
      if (next) next();
      else processing = false;
    }
  }

  return { enqueue, cancel, list, processDue };
}
