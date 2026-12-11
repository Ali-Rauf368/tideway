import { describe, it, expect } from "vitest";
import { replay, NonDeterminismError, CancelledError, ActivityFailure, type HistoryEvent, type WorkflowFn } from "../src/index.js";

let id = 0;
const t0 = new Date("2026-01-01T00:00:00Z").getTime();
const ev = (type: string, data: object = {}, sec = id): HistoryEvent => ({ id: ++id, type, data, at: new Date(t0 + sec * 1000) });
const started = (input: unknown = null) => ev("WorkflowStarted", { input }, 0);

describe("replay", () => {
  const twoSteps: WorkflowFn = async (ctx, n: number) => {
    const a = await ctx.activity<number>("double", n);
    const b = await ctx.activity<number>("double", a);
    return b;
  };

  it("issues the first command, then continues from recorded results", async () => {
    const h = [started(3)];
    const o1 = await replay("w", twoSteps, h);
    expect(o1).toMatchObject({ status: "blocked", commands: [{ kind: "activity", seq: 1, name: "double", input: 3 }] });

    h.push(ev("ActivityScheduled", { seq: 1, name: "double" }), ev("ActivityCompleted", { seq: 1, result: 6 }));
    const o2 = await replay("w", twoSteps, h);
    expect(o2).toMatchObject({ status: "blocked", commands: [{ seq: 2, input: 6 }] });

    h.push(ev("ActivityScheduled", { seq: 2, name: "double" }), ev("ActivityCompleted", { seq: 2, result: 12 }));
    expect(await replay("w", twoSteps, h)).toMatchObject({ status: "completed", result: 12, commands: [] });
  });

  it("schedules parallel work together and resolves it in history order", async () => {
    const order: string[] = [];
    const fan: WorkflowFn = async (ctx) => Promise.all(["a", "b", "c"].map(async (x) => { const r = await ctx.activity<string>(x); order.push(r); return r; }));
    const h = [started()];
    expect((await replay("w", fan, h)).commands.map((c) => ("seq" in c ? c.seq : 0))).toEqual([1, 2, 3]);
    h.push(...[1, 2, 3].map((s) => ev("ActivityScheduled", { seq: s, name: "abc"[s - 1] })), ev("ActivityCompleted", { seq: 3, result: "C" }), ev("ActivityCompleted", { seq: 1, result: "A" }), ev("ActivityCompleted", { seq: 2, result: "B" }));
    expect(await replay("w", fan, h)).toMatchObject({ status: "completed", result: ["A", "B", "C"] });
    expect(order).toEqual(["C", "A", "B"]);
  });

  it("detects code that no longer matches its history", async () => {
    const changed: WorkflowFn = async (ctx) => ctx.activity("triple", 1);
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "double" })];
    const o = await replay("w", changed, h);
    expect(o.status).toBe("failed");
    expect((o as { error: unknown }).error).toBeInstanceOf(NonDeterminismError);

    const fewer: WorkflowFn = async () => "done";
    expect(((await replay("w", fewer, h)) as { error: unknown }).error).toBeInstanceOf(NonDeterminismError);
  });

  it("rebuilds activity failures as typed errors the workflow can catch", async () => {
    const wf: WorkflowFn = async (ctx) => { try { await ctx.activity("pay"); } catch (e) { return (e as ActivityFailure).failure.message; } };
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "pay" }), ev("ActivityFailed", { seq: 1, error: { name: "ApplicationFailure", message: "declined" } })];
    expect(await replay("w", wf, h)).toMatchObject({ status: "completed", result: "declined" });
  });

  it("buffers signals that arrive before the code waits for them", async () => {
    const wf: WorkflowFn = async (ctx) => { await ctx.activity("slow"); return ctx.waitForSignal("go"); };
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "slow" }), ev("SignalReceived", { name: "go", payload: 42 }), ev("ActivityCompleted", { seq: 1 })];
    expect(await replay("w", wf, h)).toMatchObject({ status: "completed", result: 42 });
  });

  it("races a signal against its timeout deterministically", async () => {
    const wf: WorkflowFn = async (ctx) => ctx.waitForSignal("ok", { timeoutMs: 1000 });
    const base = [started(), ev("TimerStarted", { seq: 1, ms: 1000 })];
    expect(await replay("w", wf, [...base, ev("TimerFired", { seq: 1 }), ev("SignalReceived", { name: "ok", payload: "late" })])).toMatchObject({ status: "completed", result: null });
    expect(await replay("w", wf, [...base, ev("SignalReceived", { name: "ok", payload: "yes" }), ev("TimerFired", { seq: 1 })])).toMatchObject({ status: "completed", result: "yes" });
  });

  it("cancellation rejects pending work and lets the code compensate", async () => {
    const wf: WorkflowFn = async (ctx) => {
      await ctx.activity("charge");
      try { await ctx.sleep(60_000); } catch (e) { if (e instanceof CancelledError) await ctx.activity("refund"); throw e; }
    };
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "charge" }), ev("ActivityCompleted", { seq: 1 }), ev("TimerStarted", { seq: 2, ms: 60000 }), ev("CancelRequested", { reason: "user" })];
    expect(await replay("w", wf, h)).toMatchObject({ status: "blocked", commands: [{ kind: "activity", seq: 3, name: "refund" }] });
    h.push(ev("ActivityScheduled", { seq: 3, name: "refund" }), ev("ActivityCompleted", { seq: 3 }));
    expect(await replay("w", wf, h)).toMatchObject({ status: "cancelled", reason: "user" });
  });

  it("logs only for new progress, not while replaying what an earlier task saw", async () => {
    const lines: string[] = [];
    const wf: WorkflowFn = async (ctx) => { ctx.log("start"); await ctx.activity("a"); ctx.log("after a"); await ctx.activity("b"); };
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "a" }), ev("ActivityCompleted", { seq: 1 })];
    await replay("w", wf, h, (...a) => lines.push(String(a[1])), h[1].id); // the earlier task saw up to the scheduling
    expect(lines).toEqual(["after a"]);
  });

  it("gives deterministic time, randomness and ids", async () => {
    const wf: WorkflowFn = async (ctx) => { const a = ctx.now().toISOString(); await ctx.sleep(5); return [a, ctx.now().toISOString(), ctx.random(), ctx.uuid()]; };
    const h = [started(), ev("TimerStarted", { seq: 1, ms: 5 }, 1), ev("TimerFired", { seq: 1 }, 7)];
    const a = await replay("same", wf, h), b = await replay("same", wf, h), c = await replay("other", wf, h);
    expect(a).toEqual(b);
    const r = (a as { result: unknown[] }).result;
    expect(r.slice(0, 2)).toEqual(["2026-01-01T00:00:00.000Z", "2026-01-01T00:00:07.000Z"]);
    expect(r[3]).toMatch(/^[0-9a-f]{8}-[0-9a-f]{4}-4[0-9a-f]{3}-[89ab][0-9a-f]{3}-[0-9a-f]{12}$/);
    expect((c as { result: unknown[] }).result[2]).not.toBe(r[2]);
  });
});

describe("versioning, continue-as-new and the determinism sandbox", () => {
  const v2: WorkflowFn = async (ctx) => {
    await ctx.activity("a");
    if (ctx.patched("add-b")) await ctx.activity("b");
    return ctx.waitForSignal("go");
  };

  it("new executions take the patched branch and record it", async () => {
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "a" }), ev("ActivityCompleted", { seq: 1 })];
    expect(await replay("w", v2, h)).toMatchObject({ status: "blocked", commands: [{ kind: "marker", patch: "add-b" }, { kind: "activity", name: "b" }] });
  });

  it("executions that passed the point on old code keep the old branch", async () => {
    // old code: a, then wait for "go". An earlier task already processed a's completion.
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "a" }), ev("ActivityCompleted", { seq: 1 })];
    expect(await replay("w", v2, h, undefined, h[2].id)).toMatchObject({ status: "blocked", commands: [] });
    h.push(ev("SignalReceived", { name: "go", payload: "old path" }));
    expect(await replay("w", v2, h, undefined, h[2].id)).toMatchObject({ status: "completed", result: "old path" });
  });

  it("a recorded patch keeps the new branch on every later replay", async () => {
    const h = [started(), ev("ActivityScheduled", { seq: 1, name: "a" }), ev("ActivityCompleted", { seq: 1 }), ev("PatchRecorded", { patch: "add-b" }), ev("ActivityScheduled", { seq: 2, name: "b" })];
    expect(await replay("w", v2, h, undefined, h.at(-1)!.id)).toMatchObject({ status: "blocked", commands: [] });
  });

  it("continue-as-new carries the new input and unhandled signals", async () => {
    const loop: WorkflowFn = async (ctx, n: number) => { await ctx.sleep(1); ctx.continueAsNew(n + 1); };
    const h = [started(4), ev("TimerStarted", { seq: 1, ms: 1 }), ev("SignalReceived", { name: "add", payload: 7 }), ev("TimerFired", { seq: 1 })];
    expect(await replay("w", loop, h)).toEqual({ status: "continued", input: 5, signals: [{ name: "add", payload: 7 }], commands: [] });
  });

  it("makes ambient clock and randomness replay-safe inside workflows only", async () => {
    const wf: WorkflowFn = async (ctx) => { await ctx.sleep(1); return [Date.now(), new Date().getTime(), ctx.now().getTime(), Math.random()]; };
    const h = [started(), ev("TimerStarted", { seq: 1, ms: 1 }, 1), ev("TimerFired", { seq: 1 }, 9)];
    const a = (await replay("w", wf, h)) as { result: number[] }, b = (await replay("w", wf, h)) as { result: number[] };
    expect(a.result[0]).toBe(t0 + 9000);
    expect(a.result[1]).toBe(t0 + 9000);
    expect(a.result[2]).toBe(t0 + 9000);
    expect(a.result).toEqual(b.result);
    expect(Math.abs(Date.now() - new Date().getTime())).toBeLessThan(1000); // outside: the real clock
    expect(Date.now()).toBeGreaterThan(t0);
  });

  it("rejects real timers and I/O in workflow code", async () => {
    const bad: WorkflowFn = async () => { await new Promise((r) => setTimeout(r, 1)); };
    const o = await replay("w", bad, [started()]);
    expect(o.status).toBe("failed");
    expect((o as { error: Error }).error.name).toBe("DeterminismViolation");
    await new Promise((r) => setTimeout(r, 1)); // still fine outside
  });
});
