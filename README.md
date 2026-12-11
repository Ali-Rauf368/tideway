# Tideway

A durable workflow engine on PostgreSQL. You write long-running business processes as plain `async` TypeScript. Tideway makes them survive crashes, deploys and restarts: work continues from the exact step it stopped at, without repeating finished steps.

```ts
export const order: WorkflowFn<Order> = async (ctx, o) => {
  const saga = new Saga();
  try {
    const reservation = await ctx.activity("reserveStock", o);
    saga.add("releaseStock", () => ctx.activity("releaseStock", { reservation }));
    const charge = await ctx.activity("chargeCard", o, { maxAttempts: 5 });
    saga.add("refund", () => ctx.activity("refund", { charge }));
    const approval = await ctx.waitForSignal("approval", { timeoutMs: 24 * 3600_000 }); // a day: durably
    if (!approval?.approved) throw ApplicationFailure.nonRetryable("not approved");
    return await ctx.child("shipping", { orderId: o.orderId });
  } catch (e) {
    await saga.compensate(); // refund, then release: in reverse order
    throw e;
  }
};
```

## How it works

```
 Client ──start/signal/cancel──► workflows + events (append-only history, one row lock per workflow)
                                     │  NOTIFY
        ┌────────────────────────────┼─────────────────────────────┐
        ▼                            ▼                             ▼
 workflow tasks               activity tasks                    timers
 replay code against          claim (SKIP LOCKED) + lease,      due → TimerFired
 history → new commands       retry with backoff + jitter,
 (activities, timers,         heartbeat, at-least-once
 children) or close
```

- **Event sourcing and deterministic replay** ([src/replay.ts](src/replay.ts)). A workflow is never kept in memory between steps. Each workflow task reruns the code from the top. Every operation gets a sequence number. Recorded results are fed back in their original order, and the microtask queue is drained between events. The code's own `await`s then pick up exactly as before, and only commands the history hasn't seen yet are new.
- **Non-determinism detection.** If a deploy changes the code so it issues different operations than its history recorded, the workflow fails with `NonDeterminismError` instead of silently doing something different.
- **Deterministic helpers.** `ctx.now()` (the time of the event being replayed), `ctx.random()` and `ctx.uuid()` (seeded by the workflow id), and `ctx.sleep()` (a durable timer).
- **Signals** are buffered until the code waits for them. A signal racing its timeout is settled by history order, so replay always gives the same result.
- **Cancellation** rejects every pending operation with `CancelledError`. The workflow can catch it and compensate (operations issued after the cancel still run). Cancellation also reaches child workflows.
- **Activities** run at least once. Each attempt holds a lease. If a worker crashes or hangs, the lease expires and another worker retries the task. A late result from the stale attempt is discarded. `ApplicationFailure.nonRetryable` stops retrying immediately.

## Evolving and long-running workflows

- **Versioning with `ctx.patched(id)`.** You can deploy changed workflow code while old executions are still running:

  ```ts
  await ctx.activity("charge", o);
  if (ctx.patched("fraud-check")) await ctx.activity("fraudCheck", o); // added in v2
  ```

  An execution that reaches this point on the new code records a `PatchRecorded` marker and takes the new branch on every later replay. An execution that had already passed this point on the old code replays as `false` and keeps its old path. Once no old executions remain, delete the `if`.
- **Continue-as-new.** `ctx.continueAsNew(nextInput)` ends the current run and starts a fresh one with the same id and an empty history. Use it for endless loops (subscriptions, pollers, aggregators). The finished run's history is archived in `workflow_runs` (`GET /workflows/:id/history?run=N`). Signals the old run never handled are carried over. Late results from the old run's activities and children are dropped (children record the run that started them).
- **Determinism sandbox** ([src/sandbox.ts](src/sandbox.ts)). Workflow code runs inside an `AsyncLocalStorage` context that follows it across every `await`:
  - In there, `Date.now()`, `new Date()` and `Math.random()` return the replay-safe values, so code that accidentally reads the clock still replays identically.
  - `setTimeout`, `setInterval`, `setImmediate` and `fetch` throw `DeterminismViolation`.
  - Activities and everything else in the process are unaffected, even when interleaved on the same event loop.

## Correctness by construction

| Concern | Mechanism |
|---|---|
| Two workers running the same workflow | A workflow task holds the workflow's row lock (`FOR UPDATE SKIP LOCKED`) for its whole transaction. A crash rolls back and releases it. |
| Lost wake-ups | Every history writer (activity result, timer, signal, child completion) locks the workflow row first and then sets `needs_task`. Writers are therefore serialised with the task, which never overwrites newer state. |
| Deadlocks | One lock order everywhere: workflow row first. Timers take it with `SKIP LOCKED`. Child → parent is safe because a parent never locks an existing child. |
| Duplicate results | Partial unique indexes: each operation is scheduled once and resolved once per workflow. |
| Stale activity attempts | Results are only accepted if the `attempt` still matches the current lease. |
| Hot-looping on infrastructure errors | A failed workflow task backs off exponentially (`task_failures`). |

## Run it

Needs Node 22 and PostgreSQL 14+.

```bash
npm install
export TIDEWAY_DATABASE_URL=postgresql://user@localhost:5432/tideway   # default: local cluster on :55434
npm run demo        # API + dashboard + 2 workers + sample orders → http://localhost:4300
npm test            # 29 tests: replay unit tests + engine tests against Postgres (TIDEWAY_TEST_DATABASE_URL)
```

In the demo, one order of 5000 waits for approval. Send it from the dashboard: signal `approval` with payload `{"approved":true,"by":"me"}`. Another order's approval times out after 4 s, and you can watch it refund and release in its history.

### HTTP API

| Method | Path | |
|---|---|---|
| `POST` | `/workflows` | `{type, input?, id?}`. Idempotent on `id` (201 created, 200 existing) |
| `GET` | `/workflows?status=&type=&limit=` | list |
| `GET` | `/workflows/:id` | state, pending activities and timers |
| `GET` | `/workflows/:id/history` | the event log |
| `POST` | `/workflows/:id/signals/:name` | body is the payload |
| `POST` | `/workflows/:id/cancel` | `{reason?}`, propagates to children |
| `GET` | `/stats` | counts by status, workflow task backlog |

### Embedding

```ts
import { Client, Worker, createPool, migrate } from "./src/index.js";
const pool = createPool(); await migrate(pool);
await new Worker({ pool, workflows: { order, shipping }, activities, workflowConcurrency: 4, activityConcurrency: 16 }).start();
const { id } = await new Client(pool).start("order", input, { id: `order-${input.orderId}` });
```

Workers can run in any number of processes. Workers that only register activities scale independently of workflow workers.

## What's tested

- **Replay**: continuing from history, parallel fan-out resolved in history order, non-determinism (changed and removed operations), typed activity failures, buffered signals, signal vs. timeout races, cancellation with compensation, logs suppressed only for replayed work, deterministic time, randomness and ids, `patched()` on new, in-flight and recorded executions, continue-as-new carrying unhandled signals, the clock and `Math.random` made replay-safe inside workflows only, and real timers rejected.
- **Engine**: a saga with a child workflow, idempotent start, retries with backoff, non-retryable failure with reverse compensation, durable human approval, approval timeout with rollback, cancellation propagating to children, a **worker crash mid-workflow** finished by a fresh worker without re-running finished steps, a **hung activity** retried after its lease expires, an **incompatible deploy** detected, a **patched deploy** where an in-flight execution keeps the old branch while a new one takes the new branch, an endless loop that **continues as new** through 4 archived runs, and **30 workflows across 3 competing workers** with no duplicate events.

## Limits and next steps

- The sandbox catches the common mistakes (clock, randomness, timers, fetch), not every one: module-level mutable state or a direct database client inside workflow code would still break replay. A V8-isolate sandbox would close that gap.
- Archiving and retention for *closed* workflows, workflow queries, and search over workflow attributes aren't implemented yet.
- Timers are polled (the poll interval is the timer precision). Workflow and activity work is pushed through `LISTEN/NOTIFY`.
