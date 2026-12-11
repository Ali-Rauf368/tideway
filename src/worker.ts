import type pg from "pg";
import crypto from "node:crypto";
import { replay, type Command, type HistoryEvent, type WorkflowFn } from "./replay.js";
import { ActivityTimeoutError, ApplicationFailure, CancelledError, serializeError } from "./errors.js";
import { appendEvent, CLOSED_CHANNEL, lockWorkflow, tx, WORK_CHANNEL } from "./store.js";

export interface ActivityContext {
  workflowId: string;
  attempt: number;
  /** aborted when the attempt times out or the lease is lost */
  signal: AbortSignal;
  /** extends the lease; long activities call it periodically. Returns false if the lease was lost. */
  heartbeat(): Promise<boolean>;
}
export type ActivityFn<I = any, O = any> = (input: I, ctx: ActivityContext) => Promise<O>; // eslint-disable-line @typescript-eslint/no-explicit-any

export interface WorkerOptions {
  pool: pg.Pool;
  workflows?: Record<string, WorkflowFn>;
  activities?: Record<string, ActivityFn>;
  /** parallel workflow tasks and activity executions in this process */
  workflowConcurrency?: number;
  activityConcurrency?: number;
  /** idle poll interval; notifications wake workers sooner */
  pollMs?: number;
  id?: string;
  log?: (...args: unknown[]) => void;
}

/**
 * Executes workflow tasks (replay + persist the new commands), activities (at-least-once, with retries and
 * leases) and timers. Run any number of workers in any number of processes; Postgres row locks with
 * SKIP LOCKED hand each piece of work to exactly one of them at a time.
 */
export class Worker {
  readonly id: string;
  private running = false;
  private loops: Promise<void>[] = [];
  private wakers = new Set<() => void>();
  private listener: pg.PoolClient | null = null;
  private readonly pollMs: number;
  private readonly log: (...args: unknown[]) => void;
  private readonly workflows: Record<string, WorkflowFn>;
  private readonly activities: Record<string, ActivityFn>;
  private readonly pool: pg.Pool;
  readonly metrics = { workflowTasks: 0, activityAttempts: 0, activityFailures: 0, timersFired: 0, taskErrors: 0 };

  constructor(private opts: WorkerOptions) {
    this.pool = opts.pool;
    this.workflows = opts.workflows ?? {};
    this.activities = opts.activities ?? {};
    this.pollMs = opts.pollMs ?? 500;
    this.id = opts.id ?? `worker-${crypto.randomBytes(3).toString("hex")}`;
    this.log = opts.log ?? (() => {});
  }

  async start() {
    if (this.running) return;
    this.running = true;
    this.listener = await this.pool.connect();
    this.listener.on("notification", this.onNotify);
    await this.listener.query(`LISTEN ${WORK_CHANNEL}`);
    const spawn = (n: number, tick: () => Promise<boolean>) => { for (let i = 0; i < n; i++) this.loops.push(this.loop(tick)); };
    if (Object.keys(this.workflows).length) spawn(this.opts.workflowConcurrency ?? 4, () => this.workflowTick());
    if (Object.keys(this.activities).length) spawn(this.opts.activityConcurrency ?? 8, () => this.activityTick());
    spawn(1, () => this.timerTick());
  }

  /** Stops taking work and waits for in-flight work to finish. */
  async stop() {
    if (!this.running) return;
    this.running = false;
    this.wakeAll();
    await Promise.all(this.loops);
    this.loops = [];
    if (this.listener) {
      await this.listener.query(`UNLISTEN ${WORK_CHANNEL}`).catch(() => {});
      this.listener.off("notification", this.onNotify); // the connection goes back to the pool
      this.listener.release();
      this.listener = null;
    }
  }

  private onNotify = () => this.wakeAll();
  private wakeAll() { for (const w of [...this.wakers]) w(); }

  private async loop(tick: () => Promise<boolean>) {
    while (this.running) {
      let didWork = false;
      try { didWork = await tick(); }
      catch (e) { this.metrics.taskErrors++; this.log("tideway worker error:", (e as Error).message); }
      if (didWork || !this.running) continue;
      await new Promise<void>((resolve) => {
        const done = () => { clearTimeout(t); this.wakers.delete(done); resolve(); };
        const t = setTimeout(done, this.pollMs);
        this.wakers.add(done);
      });
    }
  }

  // ---------------------------------------------------------------- workflow tasks

  private async workflowTick(): Promise<boolean> {
    const c = await this.pool.connect();
    let claimed: { id: string } | null = null;
    try {
      await c.query("BEGIN");
      // the row lock is the claim: held for the whole task, released by commit or by a crash
      const { rows: [wf] } = await c.query(
        `SELECT * FROM workflows WHERE needs_task AND status = 'running' AND task_after <= now() AND type = ANY($1)
         ORDER BY task_after LIMIT 1 FOR UPDATE SKIP LOCKED`, [Object.keys(this.workflows)]);
      if (!wf) { await c.query("ROLLBACK"); return false; }
      claimed = wf;
      await this.runWorkflowTask(c, wf);
      await c.query("COMMIT");
      this.metrics.workflowTasks++;
      return true;
    } catch (e) {
      await c.query("ROLLBACK").catch(() => {});
      if (claimed) {
        // infrastructure error (not a workflow failure): back off instead of spinning on the same workflow
        this.metrics.taskErrors++;
        this.log(`workflow task ${claimed.id} errored:`, (e as Error).message);
        await this.pool.query("UPDATE workflows SET task_failures = task_failures + 1, task_after = now() + make_interval(secs => LEAST(60, 0.1 * 2 ^ LEAST(task_failures, 10))) WHERE id = $1", [claimed.id]).catch(() => {});
        return true;
      }
      throw e;
    } finally {
      c.release();
    }
  }

  private async runWorkflowTask(c: pg.PoolClient, wf: { id: string; type: string; parent_id: string | null; parent_seq: number | null; parent_run: number | null; run_no: number; last_event_id: number | null }) {
    const { rows: history } = await c.query<HistoryEvent>("SELECT id, type, data, at FROM events WHERE workflow_id = $1 ORDER BY id", [wf.id]);
    const outcome = await replay(wf.id, this.workflows[wf.type], history, this.log, Number(wf.last_event_id ?? 0));

    if (outcome.status === "blocked") {
      for (const cmd of outcome.commands) await this.schedule(c, wf, cmd);
      await c.query("UPDATE workflows SET needs_task = false, task_failures = 0, updated_at = now(), last_event_id = (SELECT max(id) FROM events WHERE workflow_id = $1) WHERE id = $1", [wf.id]);
      return;
    }

    if (outcome.status === "continued") {
      // archive this run, then start the next one in place: same id, fresh history, new input
      await c.query(`INSERT INTO workflow_runs (workflow_id, run_no, input, events)
        SELECT $1, $2, (SELECT input FROM workflows WHERE id = $1), COALESCE(jsonb_agg(jsonb_build_object('id', id, 'type', type, 'data', data, 'at', at) ORDER BY id), '[]'::jsonb)
        FROM events WHERE workflow_id = $1`, [wf.id, wf.run_no]);
      await c.query("DELETE FROM events WHERE workflow_id = $1", [wf.id]);
      await c.query("DELETE FROM activity_tasks WHERE workflow_id = $1", [wf.id]); // late results of the old run find no task and are dropped
      await c.query("DELETE FROM timers WHERE workflow_id = $1", [wf.id]);
      await c.query("UPDATE workflows SET run_no = run_no + 1, input = $2, needs_task = true, task_after = now(), task_failures = 0, last_event_id = NULL, updated_at = now() WHERE id = $1",
        [wf.id, JSON.stringify(outcome.input ?? null)]);
      await appendEvent(c, wf.id, "WorkflowStarted", { type: wf.type, input: outcome.input ?? null, continuedFromRun: wf.run_no });
      for (const sig of outcome.signals) await appendEvent(c, wf.id, "SignalReceived", { ...sig, carriedOver: true });
      await c.query("SELECT pg_notify($1, 'workflow')", [WORK_CHANNEL]);
      this.log(`[${wf.id}] continued as run ${wf.run_no + 1}`);
      return;
    }

    // closed: record the outcome, drop outstanding work, tell the parent
    const closing = outcome.status === "completed"
      ? { status: "completed", event: "WorkflowCompleted", data: { result: outcome.result ?? null }, result: outcome.result ?? null, error: null }
      : outcome.status === "cancelled"
        ? { status: "cancelled", event: "WorkflowCancelled", data: { reason: outcome.reason }, result: null, error: serializeError(new CancelledError(outcome.reason)) }
        : { status: "failed", event: "WorkflowFailed", data: { error: serializeError(outcome.error) }, result: null, error: serializeError(outcome.error) };
    await appendEvent(c, wf.id, closing.event, closing.data);
    await c.query("UPDATE workflows SET status = $2, result = $3, error = $4, needs_task = false, closed_at = now(), updated_at = now() WHERE id = $1",
      [wf.id, closing.status, JSON.stringify(closing.result), closing.error ? JSON.stringify(closing.error) : null]);
    await c.query("UPDATE activity_tasks SET status = 'cancelled' WHERE workflow_id = $1 AND status = 'scheduled'", [wf.id]);
    await c.query("DELETE FROM timers WHERE workflow_id = $1 AND NOT fired", [wf.id]);
    await c.query("SELECT pg_notify($1, $2)", [CLOSED_CHANNEL, wf.id]);
    if (wf.parent_id) {
      // lock order child → parent is safe: a parent task never locks an existing child row
      const parent = await lockWorkflow(c, wf.parent_id);
      if (parent?.run_no !== (wf.parent_run ?? 1)) { this.log(`[${wf.id}] parent moved to a new run; result not delivered`); return; }
      const resolution = closing.status === "completed" ? "ChildCompleted" : "ChildFailed";
      await c.query(`INSERT INTO events (workflow_id, type, data) VALUES ($1, $2, $3) ON CONFLICT DO NOTHING`,
        [wf.parent_id, resolution, JSON.stringify({ seq: wf.parent_seq, childId: wf.id, result: closing.result, error: closing.error })]);
      await c.query("UPDATE workflows SET needs_task = true, task_after = now(), updated_at = now() WHERE id = $1 AND status = 'running'", [wf.parent_id]);
      await c.query("SELECT pg_notify($1, 'workflow')", [WORK_CHANNEL]);
    }
    this.log(`[${wf.id}] ${closing.status}`);
  }

  private async schedule(c: pg.PoolClient, wf: { id: string; run_no: number }, cmd: Command) {
    const workflowId = wf.id;
    switch (cmd.kind) {
      case "marker":
        await appendEvent(c, workflowId, "PatchRecorded", { patch: cmd.patch });
        break;
      case "activity": {
        const o = cmd.options;
        await appendEvent(c, workflowId, "ActivityScheduled", { seq: cmd.seq, name: cmd.name, input: cmd.input, options: o });
        await c.query(`INSERT INTO activity_tasks (workflow_id, seq, name, input, max_attempts, timeout_ms, backoff_ms, backoff_max_ms) VALUES ($1,$2,$3,$4,$5,$6,$7,$8)`,
          [workflowId, cmd.seq, cmd.name, JSON.stringify(cmd.input), o.maxAttempts, o.timeoutMs, o.backoffMs, o.backoffMaxMs]);
        await c.query("SELECT pg_notify($1, 'activity')", [WORK_CHANNEL]);
        break;
      }
      case "timer": {
        const { rows: [t] } = await c.query("INSERT INTO timers (workflow_id, seq, fire_at) VALUES ($1, $2, now() + make_interval(secs => $3::double precision / 1000)) RETURNING fire_at", [workflowId, cmd.seq, cmd.ms]);
        await appendEvent(c, workflowId, "TimerStarted", { seq: cmd.seq, ms: cmd.ms, fireAt: t.fire_at });
        break;
      }
      case "child": {
        await appendEvent(c, workflowId, "ChildStarted", { seq: cmd.seq, name: cmd.name, childId: cmd.childId, input: cmd.input });
        const { rows } = await c.query("INSERT INTO workflows (id, type, input, parent_id, parent_seq, parent_run) VALUES ($1,$2,$3,$4,$5,$6) ON CONFLICT (id) DO NOTHING RETURNING id",
          [cmd.childId, cmd.name, JSON.stringify(cmd.input), workflowId, cmd.seq, wf.run_no]);
        if (rows.length) await appendEvent(c, cmd.childId, "WorkflowStarted", { type: cmd.name, input: cmd.input, parentId: workflowId });
        else await appendEvent(c, workflowId, "ChildFailed", { seq: cmd.seq, childId: cmd.childId, error: { name: "WorkflowExists", message: `a workflow with id ${cmd.childId} already exists` } }, { wake: true });
        await c.query("SELECT pg_notify($1, 'workflow')", [WORK_CHANNEL]);
        break;
      }
    }
  }

  // ---------------------------------------------------------------- activities

  private async activityTick(): Promise<boolean> {
    // claim a due task, or one whose lease expired (its worker died or hung): at-least-once execution
    const { rows: [task] } = await this.pool.query(
      `UPDATE activity_tasks SET status = 'running', attempt = attempt + 1, locked_by = $2,
              locked_until = now() + make_interval(secs => timeout_ms::double precision / 1000)
       WHERE id = (SELECT id FROM activity_tasks
                   WHERE name = ANY($1) AND ((status = 'scheduled' AND run_after <= now()) OR (status = 'running' AND locked_until < now()))
                   ORDER BY run_after LIMIT 1 FOR UPDATE SKIP LOCKED)
       RETURNING *`, [Object.keys(this.activities), this.id]);
    if (!task) return false;
    this.metrics.activityAttempts++;

    if (task.attempt > task.max_attempts) {
      // the last attempt's lease ran out without a result
      await this.finishActivity(task, false, serializeError(new ActivityTimeoutError(`no result after ${task.max_attempts} attempt(s); last lease expired`)));
      return true;
    }

    const abort = new AbortController();
    const timeout = setTimeout(() => abort.abort(new ActivityTimeoutError(`attempt ${task.attempt} exceeded ${task.timeout_ms} ms`)), task.timeout_ms);
    const ctx: ActivityContext = {
      workflowId: task.workflow_id,
      attempt: task.attempt,
      signal: abort.signal,
      heartbeat: async () => {
        const { rowCount } = await this.pool.query(
          "UPDATE activity_tasks SET locked_until = now() + make_interval(secs => timeout_ms::double precision / 1000) WHERE id = $1 AND attempt = $2 AND status = 'running'", [task.id, task.attempt]);
        if (!rowCount) abort.abort(new Error("lease lost"));
        return Boolean(rowCount);
      },
    };
    try {
      const aborted = new Promise<never>((_, reject) => abort.signal.addEventListener("abort", () => reject(abort.signal.reason), { once: true }));
      const result = await Promise.race([this.activities[task.name](task.input, ctx), aborted]);
      await this.finishActivity(task, true, result);
    } catch (e) {
      this.metrics.activityFailures++;
      const err = serializeError(e);
      const retryable = !(e instanceof ApplicationFailure && e.nonRetryable);
      if (retryable && task.attempt < task.max_attempts) {
        const delay = Math.min(task.backoff_max_ms, task.backoff_ms * 2 ** (task.attempt - 1)) * (0.8 + Math.random() * 0.4);
        await this.pool.query(
          "UPDATE activity_tasks SET status = 'scheduled', run_after = now() + make_interval(secs => $3::double precision / 1000), last_error = $4, locked_by = NULL WHERE id = $1 AND attempt = $2 AND status = 'running'",
          [task.id, task.attempt, delay, JSON.stringify(err)]);
        this.log(`[${task.workflow_id}] activity ${task.name} attempt ${task.attempt} failed (${err.message}); retrying in ${Math.round(delay)} ms`);
      } else await this.finishActivity(task, false, err);
    } finally {
      clearTimeout(timeout);
    }
    return true;
  }

  private async finishActivity(task: { id: number; workflow_id: string; seq: number; attempt: number; name: string }, ok: boolean, value: unknown) {
    await tx(this.pool, async (c) => {
      const wf = await lockWorkflow(c, task.workflow_id);
      // a stale attempt (its lease expired and another worker took over) must not report
      const { rowCount } = await c.query("UPDATE activity_tasks SET status = $3, last_error = $4, locked_until = NULL WHERE id = $1 AND attempt = $2 AND status = 'running'",
        [task.id, task.attempt, ok ? "completed" : "failed", ok ? null : JSON.stringify(value)]);
      if (!rowCount || wf?.status !== "running") return;
      await appendEvent(c, task.workflow_id, ok ? "ActivityCompleted" : "ActivityFailed", ok ? { seq: task.seq, result: value ?? null } : { seq: task.seq, error: value }, { wake: true });
    });
  }

  // ---------------------------------------------------------------- timers

  private async timerTick(): Promise<boolean> {
    const { rows: due } = await this.pool.query("SELECT workflow_id, seq FROM timers WHERE NOT fired AND fire_at <= now() ORDER BY fire_at LIMIT 50");
    let fired = 0;
    for (const t of due) {
      await tx(this.pool, async (c) => {
        // workflow first (the one lock order); skip it if a task holds it and try again next tick
        const wf = await lockWorkflow(c, t.workflow_id, { skipLocked: true });
        if (!wf) return;
        const { rowCount } = await c.query("UPDATE timers SET fired = true WHERE workflow_id = $1 AND seq = $2 AND NOT fired", [t.workflow_id, t.seq]);
        if (rowCount && wf.status === "running") { await appendEvent(c, t.workflow_id, "TimerFired", { seq: t.seq }, { wake: true }); fired++; }
      });
    }
    this.metrics.timersFired += fired;
    return fired > 0;
  }
}
