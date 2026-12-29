const MAX_ATTEMPTS = 3;
const MS_PER_DAY = 86_400_000;

function utcDayIndex(ms) {
  return Math.floor(ms / MS_PER_DAY);
}

function cloneJob(job) {
  return { ...job };
}

export function createQueue({ dailyLimit, publish }) {
  const jobs = [];
  let nextId = 1;
  let passChain = Promise.resolve();

  function enqueue({ workspaceId, requestId, destination, scheduledAt }) {
    const existing = jobs.find(
      job => job.workspaceId === workspaceId && job.requestId === requestId
    );
    if (existing) return cloneJob(existing);

    const job = {
      id: String(nextId++),
      workspaceId,
      requestId,
      destination,
      scheduledAt,
      status: 'queued',
      attempts: 0,
      sentAt: null,
      lastError: null,
    };
    jobs.push(job);
    return cloneJob(job);
  }

  function cancel(id) {
    const job = jobs.find(row => row.id === id);
    if (!job || job.status !== 'queued') return false;
    job.status = 'cancelled';
    return true;
  }

  function list() {
    return jobs.map(cloneJob);
  }

  function countSentOnUtcDay(workspaceId, dayIndex) {
    return jobs.filter(
      job =>
        job.workspaceId === workspaceId &&
        job.status === 'sent' &&
        job.sentAt !== null &&
        utcDayIndex(job.sentAt) === dayIndex
    ).length;
  }

  async function runPass(now) {
    const dayIndex = utcDayIndex(now);
    const reservedPerWorkspace = new Map();

    const due = jobs
      .filter(job => job.status === 'queued' && job.scheduledAt <= now)
      .sort((a, b) => a.scheduledAt - b.scheduledAt || Number(a.id) - Number(b.id));

    for (const job of due) {
      if (job.status !== 'queued') continue;

      const alreadySent = countSentOnUtcDay(job.workspaceId, dayIndex);
      const reserved = reservedPerWorkspace.get(job.workspaceId) ?? 0;
      if (alreadySent + reserved >= dailyLimit) continue;

      reservedPerWorkspace.set(job.workspaceId, reserved + 1);
      job.status = 'sending';
      job.attempts += 1;

      try {
        await publish(cloneJob(job));
        job.status = 'sent';
        job.sentAt = now;
        job.lastError = null;
      } catch (error) {
        reservedPerWorkspace.set(job.workspaceId, reserved);
        job.lastError = error instanceof Error ? error.message : String(error);
        job.status = job.attempts >= MAX_ATTEMPTS ? 'failed' : 'queued';
      }
    }
  }

  function processDue(now) {
    const run = passChain.then(() => runPass(now));
    passChain = run.catch(() => {});
    return run;
  }

  return { enqueue, cancel, list, processDue };
}