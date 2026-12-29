# Findings — Dispatch Queue

## Issues fixed
1. **Workspace-scoped idempotency (`enqueue`)**
   - Reproduced: two workspaces enqueuing the same `requestId`, or replaying after cancel/send.
   - Expected/Observed: dedupe by `(workspaceId, requestId)` preserving original row; starter matched only `requestId`.
   - Fix: checked both `workspaceId` and `requestId`. Caught by `idempotency is scoped by workspaceId`.
2. **Scheduling boundary & status filter (`runPass`)**
   - Reproduced: job with `scheduledAt === now` or `status === 'cancelled'`.
   - Expected/Observed: run `queued` jobs with `scheduledAt <= now`; starter used `< now` and excluded only `sent`/`failed`.
   - Fix: filtered `status === 'queued' && scheduledAt <= now`. Caught by `scheduling order, exact boundary, and cancelled exclusion`.
3. **Per-workspace, per-UTC-day quota & non-blocking skip (`countSentOnUtcDay`, `runPass`)**
   - Reproduced: multiple workspaces or UTC day rollover (`23:00Z` -> `01:00Z`), or a rejected attempt.
   - Expected/Observed: count only `sent` rows matching `workspaceId` and UTC day; skip full workspaces without early `return`.
   - Fix: added `countSentOnUtcDay` and per-pass `reservedPerWorkspace`. Caught by `dailyLimit is per workspace and UTC day`.
4. **Retry threshold, error cleanup, and batch resilience (`runPass`)**
   - Reproduced: 3 rejections or a rejection followed by success.
   - Expected/Observed: fail terminally at `attempts >= 3`, clear `lastError` on success, do not abort `processDue` on error; starter used `> MAX_ATTEMPTS`, kept `lastError`, and rethrew.
   - Fix: updated status transition, cleared `lastError = null` on success, removed `throw error` from the loop. Caught by `retries up to 3 attempts`.
5. **In-flight state & overlapping `processDue` serialization (`processDue`, `runPass`)**
   - Reproduced: `cancel(id)` during `publish` or concurrent `Promise.all([q.processDue(t), q.processDue(t)])`.
   - Expected/Observed: mark `sending` before `publish` and serialize passes via `passChain`.
   - Fix: set `job.status = 'sending'` before awaiting `publish` and chained passes on `passChain`. Caught by `overlapping processDue calls`.

## Tradeoffs & uncovered cases
- Serializing `processDue` with `passChain` favors strict quota/ordering safety over cross-workspace parallelism.
- Unbounded in-memory `jobs` array (no eviction/TTL) and no persistence.
- Ambiguous vendor timeouts remain out of scope per spec.

## Tools & verification
- GitHub Codespaces, Node.js `node --test` (`npm test`), and AI assistance for drafting/reviewing code and tests; verified manually by running the full test suite (`smoke.test.mjs` + `dispatch-queue.test.mjs`).