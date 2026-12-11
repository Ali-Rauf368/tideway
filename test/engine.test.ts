import { describe, it, expect, beforeAll, afterAll, beforeEach, afterEach } from "vitest";
import { Client, Worker, createPool, migrate, WorkflowFailedError, type WorkflowFn } from "../src/index.js";
import { order, shipping, fakeSystems, type Order } from "../examples/order.js";

const pool = createPool(process.env.TIDEWAY_TEST_DATABASE_URL ?? "postgresql://rootline@127.0.0.1:55434/tideway_test");
const client = new Client(pool);
let sys: ReturnType<typeof fakeSystems>;
let workers: Worker[] = [];

const newOrder = (n: string, over: Partial<Order> & { approvalTimeoutMs?: number } = {}): Order => ({ orderId: n, sku: "SKU-1", qty: 2, amount: 120, card: "4242", address: "1 Main St", ...over });
async function startWorkers(n = 1, extra: Record<string, WorkflowFn> = {}) {
  for (let i = 0; i < n; i++) {
    const w = new Worker({ pool, workflows: { order, shipping, ...extra }, activities: sys.activities, pollMs: 25, id: `w${i}` });
    await w.start();
    workers.push(w);
  }
}
const types = async (id: string) => (await client.history(id)).map((e) => e.type);

beforeAll(async () => { await migrate(pool); });
beforeEach(async () => {
  await pool.query("TRUNCATE workflows, events, activity_tasks, timers RESTART IDENTITY CASCADE");
  sys = fakeSystems();
});
afterEach(async () => { await Promise.all(workers.map((w) => w.stop())); workers = []; });
afterAll(async () => { await pool.end(); });

describe("engine", () => {
  it("runs a saga with a child workflow to completion, with a full audit history", async () => {
    await startWorkers();
    const { id } = await client.start("order", newOrder("o1"), { id: "order-o1" });
    const r = await client.result<{ status: string; tracking: string }>(id);
    expect(r).toMatchObject({ status: "fulfilled", tracking: "TRACK-bk-o1" });
    expect(await types(id)).toEqual(["WorkflowStarted", "ActivityScheduled", "ActivityCompleted", "ActivityScheduled", "ActivityCompleted", "ChildStarted", "ChildCompleted", "WorkflowCompleted"]);
    expect((await client.describe("order-o1/shipping-3")).status).toBe("completed");
  });

  it("start is idempotent on the workflow id", async () => {
    const a = await client.start("order", newOrder("o2"), { id: "dup" });
    const b = await client.start("order", newOrder("o2"), { id: "dup" });
    expect([a.created, b.created]).toEqual([true, false]);
  });

  it("retries a flaky activity with backoff", async () => {
    sys.faults.chargeFailuresLeft = 3;
    await startWorkers();
    const { id } = await client.start("order", newOrder("o3"));
    await client.result(id);
    expect(sys.ledger.calls.chargeCard).toBe(4);
    expect(sys.ledger.charged.get("o3")).toBe(120);
  });

  it("compensates in reverse order when a step fails for good", async () => {
    sys.faults.cardDeclined = true;
    await startWorkers();
    const { id } = await client.start("order", newOrder("o4"));
    await expect(client.result(id)).rejects.toThrow(/card declined/);
    expect(sys.ledger.calls.chargeCard).toBe(1); // non-retryable: no second attempt
    expect(sys.ledger.releases).toEqual(["res-o4"]);
    expect(sys.ledger.refunds).toEqual([]);
  });

  it("waits for a human signal, durably", async () => {
    await startWorkers();
    const { id } = await client.start("order", newOrder("o5", { amount: 5000 }));
    await waitFor(async () => (await client.describe(id)).pendingTimers.length === 1);
    await client.signal(id, "approval", { approved: true, by: "dana" });
    expect(await client.result(id)).toMatchObject({ status: "fulfilled" });
  });

  it("times out an approval and rolls back both charge and reservation", async () => {
    await startWorkers();
    const { id } = await client.start("order", newOrder("o6", { amount: 5000, approvalTimeoutMs: 150 }));
    await expect(client.result(id)).rejects.toThrow(/approval timed out/);
    expect(sys.ledger.refunds).toEqual(["ch-o6"]);
    expect(sys.ledger.releases).toEqual(["res-o6"]);
  });

  it("cancellation runs compensation and cancels child workflows", async () => {
    sys.faults.labelPolls = 1000; // shipping keeps polling
    await startWorkers();
    const { id } = await client.start("order", newOrder("o7"));
    await waitFor(async () => (await client.list({ type: "shipping" })).length === 1);
    await client.cancel(id, "customer changed their mind");
    const err = (await client.result(id).catch((e) => e)) as WorkflowFailedError;
    expect(err).toBeInstanceOf(WorkflowFailedError);
    expect(err.status).toBe("cancelled");
    expect(sys.ledger.refunds).toEqual(["ch-o7"]);
    await waitFor(async () => (await client.list({ type: "shipping" }))[0].status === "cancelled");
  });

  it("survives a worker crash mid-workflow: another worker replays and finishes", async () => {
    // worker A only knows workflows, so the run stalls with an activity scheduled; then it "dies"
    const a = new Worker({ pool, workflows: { order, shipping }, pollMs: 25 });
    await a.start();
    const { id } = await client.start("order", newOrder("o8"));
    await waitFor(async () => (await client.describe(id)).pendingActivities.length === 1);
    await a.stop();
    await startWorkers(); // a fresh process with no memory of the run
    expect(await client.result(id)).toMatchObject({ status: "fulfilled" });
    expect(sys.ledger.calls.reserveStock).toBe(1); // completed steps are not re-executed on replay
  });

  it("re-runs an activity whose worker hung past its lease (at-least-once)", async () => {
    sys.faults.hangReserveOnce = true;
    const slow: WorkflowFn = async (ctx) => ctx.activity("reserveStock", { orderId: "o9", qty: 1 }, { timeoutMs: 200, backoffMs: 10 });
    await startWorkers(1, { slow });
    const { id } = await client.start("slow", null);
    expect(await client.result(id, { timeoutMs: 10_000 })).toBe("res-o9");
    expect(sys.ledger.calls.reserveStock).toBe(2);
  });

  it("fails a workflow whose code changed incompatibly under it", async () => {
    let v = 1;
    const evolving: WorkflowFn = async (ctx) => { await ctx.activity(v === 1 ? "reserveStock" : "chargeCard", { orderId: "o10", qty: 1, amount: 1 }); await ctx.sleep(60_000); };
    await startWorkers(1, { evolving });
    const { id } = await client.start("evolving", null);
    await waitFor(async () => (await client.describe(id)).pendingTimers.length === 1);
    v = 2; // "deploy" new code, then wake the workflow
    await client.signal(id, "poke");
    await expect(client.result(id)).rejects.toThrow(/NonDeterminism|operation #1/);
  });

  it("processes many workflows across competing workers exactly once per step", async () => {
    await startWorkers(3);
    const ids = await Promise.all(Array.from({ length: 30 }, (_, i) => client.start("order", newOrder(`m${i}`)).then((r) => r.id)));
    const results = await Promise.all(ids.map((id) => client.result(id, { timeoutMs: 60_000 })));
    expect(results.every((r) => (r as { status: string }).status === "fulfilled")).toBe(true);
    expect(sys.ledger.calls.reserveStock).toBe(30);
    expect(sys.ledger.calls.chargeCard).toBe(30);
    const { rows } = await pool.query("SELECT workflow_id, type, data->>'seq' AS seq, count(*) FROM events GROUP BY 1,2,3 HAVING count(*) > 1 AND type NOT IN ('SignalReceived')");
    expect(rows.filter((r) => r.seq !== null)).toEqual([]);
    expect(workers.filter((w) => w.metrics.workflowTasks > 0).length).toBeGreaterThan(1);
  }, 90_000);
});

describe("evolving and long-running workflows", () => {
  it("deploys a patched version without breaking executions already past the change", async () => {
    let version = 1;
    const billing: WorkflowFn = async (ctx, n: string) => {
      await ctx.activity("chargeCard", { orderId: n, amount: 10 });
      if (version >= 2 && ctx.patched("refund-check")) await ctx.activity("refund", { charge: `audit-${n}` });
      return ctx.waitForSignal("done");
    };
    await startWorkers(1, { billing });
    const old = await client.start("billing", "old");
    await waitFor(async () => (await types(old.id)).includes("ActivityCompleted"));
    await new Promise((r) => setTimeout(r, 100)); // let the task that saw the completion finish
    version = 2; // deploy
    const fresh = await client.start("billing", "new");
    await waitFor(async () => (await types(fresh.id)).includes("PatchRecorded"));
    for (const id of [old.id, fresh.id]) await client.signal(id, "done", id);
    expect(await client.result(old.id)).toBe(old.id);
    expect(await client.result(fresh.id)).toBe(fresh.id);
    expect(await types(old.id)).not.toContain("PatchRecorded");
    expect(sys.ledger.refunds).toEqual(["audit-new"]);
  });

  it("continue-as-new keeps an endless loop's history bounded and archives each run", async () => {
    const counter: WorkflowFn = async (ctx, s: { total: number; rounds: number }) => {
      let total = s.total;
      for (let i = 0; i < 3; i++) { total += await ctx.activity<number>("bookCarrier", { orderId: "x" }).then(() => 1); await ctx.sleep(5); }
      if (s.rounds + 1 >= 4) return total;
      ctx.continueAsNew({ total, rounds: s.rounds + 1 });
    };
    await startWorkers(1, { counter });
    const { id } = await client.start("counter", { total: 0, rounds: 0 });
    expect(await client.result(id, { timeoutMs: 20_000 })).toBe(12);
    expect((await client.describe(id) as unknown as { run_no: number }).run_no).toBe(4);
    const run1 = await client.history(id, { run: 1 });
    expect(run1.at(-1)!.type).toBe("TimerFired");
    const current = await client.history(id);
    expect(current[0].data.continuedFromRun).toBe(3);
    expect(current.length).toBeLessThan(16);
  });
});

async function waitFor(cond: () => Promise<boolean>, timeoutMs = 10_000) {
  const end = Date.now() + timeoutMs;
  while (!(await cond())) {
    if (Date.now() > end) throw new Error("condition not met in time");
    await new Promise((r) => setTimeout(r, 25));
  }
}
