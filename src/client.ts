import type pg from "pg";
import crypto from "node:crypto";
import { appendEvent, lockWorkflow, tx, WORK_CHANNEL } from "./store.js";
import type { SerializedError } from "./errors.js";
import type { HistoryEvent } from "./replay.js";

export interface WorkflowInfo {
  id: string; type: string; status: "running" | "completed" | "failed" | "cancelled";
  input: unknown; result: unknown; error: SerializedError | null;
  parent_id: string | null; created_at: Date; updated_at: Date; closed_at: Date | null;
}

export class WorkflowNotFound extends Error { statusCode = 404; }
export class WorkflowClosed extends Error { statusCode = 409; }

export class WorkflowFailedError extends Error {
  constructor(readonly workflowId: string, readonly status: string, readonly failure: SerializedError | null) {
    super(`workflow ${workflowId} ${status}${failure ? `: ${failure.message}` : ""}`);
  }
}

/** Starts, signals, cancels and inspects workflows. Safe to use from any process. */
export class Client {
  constructor(private pool: pg.Pool) {}

  /** Idempotent on `id`: starting an id that exists returns it with created = false. */
  async start(type: string, input?: unknown, options: { id?: string } = {}) {
    const id = options.id ?? `${type}-${crypto.randomUUID()}`;
    return tx(this.pool, async (c) => {
      const { rows } = await c.query("INSERT INTO workflows (id, type, input) VALUES ($1, $2, $3) ON CONFLICT (id) DO NOTHING RETURNING id", [id, type, JSON.stringify(input ?? null)]);
      if (!rows.length) return { id, created: false };
      await appendEvent(c, id, "WorkflowStarted", { type, input: input ?? null });
      await c.query("SELECT pg_notify($1, 'workflow')", [WORK_CHANNEL]);
      return { id, created: true };
    });
  }

  async signal(id: string, name: string, payload?: unknown) {
    await tx(this.pool, async (c) => {
      const wf = await lockWorkflow(c, id);
      if (!wf) throw new WorkflowNotFound(`workflow ${id} not found`);
      if (wf.status !== "running") throw new WorkflowClosed(`workflow ${id} is ${wf.status}`);
      await appendEvent(c, id, "SignalReceived", { name, payload: payload ?? null }, { wake: true });
    });
  }

  /** Requests cancellation. The workflow sees CancelledError on its pending operations and may clean up. Children are cancelled too. */
  async cancel(id: string, reason = "cancelled by request") {
    const children = await tx(this.pool, async (c) => {
      const wf = await lockWorkflow(c, id);
      if (!wf) throw new WorkflowNotFound(`workflow ${id} not found`);
      if (wf.status !== "running") return [];
      const { rows: already } = await c.query("SELECT 1 FROM events WHERE workflow_id = $1 AND type = 'CancelRequested'", [id]);
      if (!already.length) await appendEvent(c, id, "CancelRequested", { reason }, { wake: true });
      // their promises are rejected now: don't start them
      await c.query("UPDATE activity_tasks SET status = 'cancelled' WHERE workflow_id = $1 AND status = 'scheduled'", [id]);
      const { rows } = await c.query("SELECT id FROM workflows WHERE parent_id = $1 AND status = 'running'", [id]);
      return rows.map((r) => r.id as string);
    });
    // separate transactions: children are locked after the parent is released (one lock order)
    for (const child of children) await this.cancel(child, `parent ${id} cancelled`);
  }

  async describe(id: string): Promise<WorkflowInfo & { pendingActivities: unknown[]; pendingTimers: unknown[] }> {
    const { rows } = await this.pool.query("SELECT id, type, status, run_no, input, result, error, parent_id, created_at, updated_at, closed_at FROM workflows WHERE id = $1", [id]);
    if (!rows[0]) throw new WorkflowNotFound(`workflow ${id} not found`);
    const { rows: acts } = await this.pool.query("SELECT seq, name, status, attempt, max_attempts, run_after, last_error FROM activity_tasks WHERE workflow_id = $1 AND status IN ('scheduled','running') ORDER BY seq", [id]);
    const { rows: timers } = await this.pool.query("SELECT seq, fire_at FROM timers WHERE workflow_id = $1 AND NOT fired ORDER BY fire_at", [id]);
    return { ...rows[0], pendingActivities: acts, pendingTimers: timers };
  }

  /** The current run's history, or an archived run's (continue-as-new) when `run` is given. */
  async history(id: string, { run }: { run?: number } = {}): Promise<HistoryEvent[]> {
    if (run !== undefined) {
      const { rows: [r] } = await this.pool.query("SELECT events FROM workflow_runs WHERE workflow_id = $1 AND run_no = $2", [id, run]);
      if (r) return r.events;
      const { rows: [cur] } = await this.pool.query("SELECT run_no FROM workflows WHERE id = $1", [id]);
      if (cur?.run_no !== run) throw new WorkflowNotFound(`run ${run} of ${id} not found`);
    }
    const { rows } = await this.pool.query("SELECT id, type, data, at FROM events WHERE workflow_id = $1 ORDER BY id", [id]);
    return rows;
  }

  async list({ status, type, limit = 50 }: { status?: string; type?: string; limit?: number } = {}): Promise<WorkflowInfo[]> {
    const { rows } = await this.pool.query(
      `SELECT id, type, status, input, result, error, parent_id, created_at, updated_at, closed_at FROM workflows
       WHERE ($1::text IS NULL OR status = $1) AND ($2::text IS NULL OR type = $2) ORDER BY created_at DESC LIMIT $3`, [status ?? null, type ?? null, Math.min(limit, 500)]);
    return rows;
  }

  async stats() {
    const { rows: wf } = await this.pool.query("SELECT status, count(*)::int AS n FROM workflows GROUP BY status");
    const { rows: act } = await this.pool.query("SELECT status, count(*)::int AS n FROM activity_tasks GROUP BY status");
    const { rows: [lag] } = await this.pool.query("SELECT COALESCE(EXTRACT(EPOCH FROM now() - min(task_after)) * 1000, 0)::int AS ms FROM workflows WHERE needs_task AND status = 'running'");
    return { workflows: Object.fromEntries(wf.map((r) => [r.status, r.n])), activities: Object.fromEntries(act.map((r) => [r.status, r.n])), taskBacklogMs: lag.ms };
  }

  /** Waits for the workflow to close. Resolves with its result; rejects with WorkflowFailedError if it failed or was cancelled. */
  async result<T = unknown>(id: string, { timeoutMs = 30_000, pollMs = 50 } = {}): Promise<T> {
    const deadline = Date.now() + timeoutMs;
    for (;;) {
      const { rows: [wf] } = await this.pool.query("SELECT status, result, error FROM workflows WHERE id = $1", [id]);
      if (!wf) throw new WorkflowNotFound(`workflow ${id} not found`);
      if (wf.status === "completed") return wf.result as T;
      if (wf.status !== "running") throw new WorkflowFailedError(id, wf.status, wf.error);
      if (Date.now() > deadline) throw new Error(`timed out waiting for workflow ${id}`);
      await new Promise((r) => setTimeout(r, pollMs));
    }
  }
}
