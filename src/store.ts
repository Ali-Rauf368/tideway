import fs from "node:fs";
import path from "node:path";
import { fileURLToPath } from "node:url";
import pg from "pg";

pg.types.setTypeParser(20, (v) => Number(v)); // BIGINT ids fit in a JS number

export const WORK_CHANNEL = "tideway_work";
export const CLOSED_CHANNEL = "tideway_closed";

export function createPool(connectionString = process.env.TIDEWAY_DATABASE_URL ?? "postgresql://rootline@127.0.0.1:55434/tideway") {
  const pool = new pg.Pool({ connectionString, max: 20 });
  pool.on("error", (e) => console.error("tideway pg pool:", e.message));
  return pool;
}

export async function migrate(pool: pg.Pool) {
  const here = path.dirname(fileURLToPath(import.meta.url));
  // serialise concurrent migrations (several processes starting at once)
  const c = await pool.connect();
  try {
    await c.query("SELECT pg_advisory_lock(72_617_001)");
    await c.query(fs.readFileSync(path.join(here, "schema.sql"), "utf8"));
  } finally {
    await c.query("SELECT pg_advisory_unlock(72_617_001)").catch(() => {});
    c.release();
  }
}

export async function tx<T>(pool: pg.Pool, fn: (c: pg.PoolClient) => Promise<T>): Promise<T> {
  const c = await pool.connect();
  try {
    await c.query("BEGIN");
    const r = await fn(c);
    await c.query("COMMIT");
    return r;
  } catch (e) {
    await c.query("ROLLBACK").catch(() => {});
    throw e;
  } finally {
    c.release();
  }
}

/** Locks a workflow row. Every writer of a workflow's history takes this lock first: one lock order, no deadlocks. */
export async function lockWorkflow(c: pg.PoolClient, id: string, { skipLocked = false } = {}) {
  const { rows } = await c.query(`SELECT * FROM workflows WHERE id = $1 FOR UPDATE${skipLocked ? " SKIP LOCKED" : ""}`, [id]);
  return rows[0] ?? null;
}

/** Appends an event to a locked workflow. `wake` marks a workflow task due and notifies workers. */
export async function appendEvent(c: pg.PoolClient, workflowId: string, type: string, data: unknown, { wake = false } = {}) {
  await c.query("INSERT INTO events (workflow_id, type, data) VALUES ($1, $2, $3)", [workflowId, type, JSON.stringify(data ?? {})]);
  if (wake) {
    await c.query("UPDATE workflows SET needs_task = true, task_after = now(), updated_at = now() WHERE id = $1 AND status = 'running'", [workflowId]);
    await c.query("SELECT pg_notify($1, 'workflow')", [WORK_CHANNEL]);
  }
}
