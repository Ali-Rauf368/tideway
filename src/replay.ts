import { runInSandbox } from "./sandbox.js";
import { ActivityFailure, CancelledError, ChildWorkflowFailure, NonDeterminismError, type SerializedError } from "./errors.js";

/**
 * Deterministic replay. A workflow is ordinary async code; it never runs "for a long time". Each workflow
 * task re-runs it from the top against its history:
 *
 *  1. Every operation (activity, timer, child workflow) gets a sequence number in the order the code issues it.
 *     If history already has that operation scheduled, it must be the same kind and name (otherwise the code
 *     changed under a running workflow: NonDeterminismError). If not, it is a new command for the engine.
 *  2. History events are fed back one by one, in their original order, resolving the matching promises; the
 *     microtask queue is drained between events, so the code observes results in exactly the original order.
 *  3. When history runs out, the workflow either finished or is blocked on promises only new events can settle.
 *
 * Workflow code must therefore be deterministic: no I/O, Date.now(), Math.random() or real timers. Use the
 * context's activity(), now(), random(), uuid() and sleep() instead.
 */

export interface HistoryEvent { id: number; type: string; data: any; at: Date | string } // eslint-disable-line @typescript-eslint/no-explicit-any

export interface ActivityOptions {
  /** total attempts, including the first (default 3) */
  maxAttempts?: number;
  /** per-attempt timeout; also the lease a crashed worker holds the task for (default 30 s) */
  timeoutMs?: number;
  /** first retry delay, doubled per attempt with jitter (default 200 ms) */
  backoffMs?: number;
  backoffMaxMs?: number;
}
export const ACTIVITY_DEFAULTS: Required<ActivityOptions> = { maxAttempts: 3, timeoutMs: 30_000, backoffMs: 200, backoffMaxMs: 60_000 };

export type Command =
  | { kind: "activity"; seq: number; name: string; input: unknown; options: Required<ActivityOptions> }
  | { kind: "timer"; seq: number; ms: number }
  | { kind: "child"; seq: number; name: string; input: unknown; childId: string }
  /** records that this execution took the new branch of ctx.patched(id) */
  | { kind: "marker"; patch: string };

export interface WorkflowContext {
  readonly workflowId: string;
  /** true once cancellation was requested; pending operations have been rejected with CancelledError */
  readonly cancelled: boolean;
  /** true while re-running code against old history (use it to avoid duplicate logs) */
  readonly isReplaying: boolean;
  activity<T = unknown>(name: string, input?: unknown, options?: ActivityOptions): Promise<T>;
  sleep(ms: number): Promise<void>;
  child<T = unknown>(type: string, input?: unknown, options?: { id?: string }): Promise<T>;
  waitForSignal<T = unknown>(name: string): Promise<T>;
  waitForSignal<T = unknown>(name: string, options: { timeoutMs: number }): Promise<T | null>;
  /** deterministic clock: the time of the event being replayed */
  now(): Date;
  /** deterministic PRNG seeded by the workflow id */
  random(): number;
  uuid(): string;
  log(...args: unknown[]): void;
  /**
   * Versioning for running workflows. Returns true for executions that reach this point on the new code, false
   * for executions that already went past it on the old code (so they replay the old branch):
   *   if (ctx.patched("send-receipt")) await ctx.activity("sendReceipt", o);
   */
  patched(id: string): boolean;
  /** Ends this run and starts a fresh one with the same id, an empty history and this input. Unhandled signals carry over. */
  continueAsNew(input: unknown): never;
}

/** Thrown by ctx.continueAsNew; the engine turns it into a new run. Don't catch it. */
export class ContinueAsNew extends Error {
  override name = "ContinueAsNew";
  constructor(readonly input: unknown) { super("continue as new"); }
}

export type WorkflowFn<I = any, O = any> = (ctx: WorkflowContext, input: I) => Promise<O>; // eslint-disable-line @typescript-eslint/no-explicit-any

export type Outcome =
  | { status: "blocked"; commands: Command[] }
  | { status: "completed"; result: unknown; commands: Command[] }
  | { status: "failed"; error: unknown; commands: Command[] }
  | { status: "cancelled"; reason: string; commands: Command[] }
  | { status: "continued"; input: unknown; signals: { name: string; payload: unknown }[]; commands: Command[] };

const SCHEDULED: Record<string, Command["kind"]> = { ActivityScheduled: "activity", TimerStarted: "timer", ChildStarted: "child" };

/** Lets every promise continuation that is already runnable run (all microtasks drain before a macrotask). */
const realSetImmediate = setImmediate;
const drain = () => new Promise<void>((r) => realSetImmediate(r));

/**
 * @param seenUpTo id of the last event an earlier workflow task already processed: code running for events up to it
 *   is a replay (ctx.isReplaying, logs suppressed); code reacting to later events is new progress.
 */
export async function replay(workflowId: string, fn: WorkflowFn, history: HistoryEvent[], log: (...a: unknown[]) => void = () => {}, seenUpTo = 0): Promise<Outcome> {
  const started = history[0];
  if (started?.type !== "WorkflowStarted") throw new Error(`history of ${workflowId} does not begin with WorkflowStarted`);

  const scheduled = new Map<number, HistoryEvent>();
  for (const ev of history) if (SCHEDULED[ev.type]) scheduled.set(ev.data.seq, ev);

  type Pending = { resolve: (v: unknown) => void; reject: (e: unknown) => void; name: string };
  const pending = new Map<number, Pending>();
  const commands: Command[] = [];
  let seq = 0;
  let now = new Date(started.at);
  let replaying = seenUpTo >= started.id;
  let cancelled: string | null = null;
  let nondeterminism: NonDeterminismError | null = null;
  const nextRandom = mulberry32(hash(workflowId));
  const patches = new Set<string>(history.filter((e) => e.type === "PatchRecorded").map((e) => e.data.patch));
  const maxScheduled = Math.max(0, ...scheduled.keys());

  type Waiter = { resolve: (v: unknown) => void; reject: (e: unknown) => void };
  const signalBuffer = new Map<string, unknown[]>();
  const waiters = new Map<string, Waiter[]>();

  function issue<T>(cmd: Exclude<Command, { kind: "marker" }>): Promise<T> {
    const prior = scheduled.get(cmd.seq);
    if (prior) {
      const kind = SCHEDULED[prior.type];
      const name = "name" in cmd ? cmd.name : undefined;
      if (kind !== cmd.kind || (name !== undefined && prior.data.name !== name))
        nondeterminism ??= new NonDeterminismError(`operation #${cmd.seq} was ${kind}${prior.data.name ? ` "${prior.data.name}"` : ""} in history but the code now issues ${cmd.kind}${name ? ` "${name}"` : ""}`);
    } else commands.push(cmd);
    return new Promise<T>((resolve, reject) => pending.set(cmd.seq, { resolve: resolve as (v: unknown) => void, reject, name: "name" in cmd ? cmd.name : "timer" }));
  }

  const sleep = (ms: number) => issue<void>({ kind: "timer", seq: ++seq, ms: Math.max(0, Math.round(ms)) });

  function waitForSignal(name: string, options?: { timeoutMs: number }): Promise<unknown> {
    const buffered = signalBuffer.get(name);
    if (buffered?.length) return Promise.resolve(buffered.shift());
    return new Promise((resolve, reject) => {
      const queue = waiters.get(name) ?? [];
      const w: Waiter = { resolve, reject };
      queue.push(w);
      waiters.set(name, queue);
      if (options) {
        const remove = () => { const i = queue.indexOf(w); if (i >= 0) { queue.splice(i, 1); return true; } return false; };
        sleep(options.timeoutMs).then(() => { if (remove()) resolve(null); }, (e) => { if (remove()) reject(e); });
      }
    });
  }

  const ctx: WorkflowContext = {
    workflowId,
    get cancelled() { return cancelled !== null; },
    get isReplaying() { return replaying; },
    activity: (name, input, options) => issue({ kind: "activity", seq: ++seq, name, input: input ?? null, options: { ...ACTIVITY_DEFAULTS, ...options } }),
    sleep,
    child: (type, input, options) => { const s = ++seq; return issue({ kind: "child", seq: s, name: type, input: input ?? null, childId: options?.id ?? `${workflowId}/${type}-${s}` }); },
    waitForSignal: waitForSignal as WorkflowContext["waitForSignal"],
    now: () => new Date(now),
    random: nextRandom,
    uuid: () => uuidFrom(nextRandom),
    log: (...a) => { if (!replaying) log(`[${workflowId}]`, ...a); },
    patched(id) {
      if (patches.has(id)) return true;
      // an earlier workflow task already executed this point on the old code (or later operations exist in history)
      if (replaying || maxScheduled > seq) return false;
      patches.add(id);
      commands.push({ kind: "marker", patch: id });
      return true;
    },
    continueAsNew(input) { throw new ContinueAsNew(input); },
  };

  let done = false, result: unknown, error: unknown;
  runInSandbox({ now: () => now.getTime(), random: nextRandom }, () => Promise.resolve().then(() => fn(ctx, started.data.input))).then((r) => { done = true; result = r; }, (e) => { done = true; error = e; });
  await drain();

  const settle = (s: number, ok: boolean, value: unknown) => {
    const p = pending.get(s);
    if (!p) return; // already rejected by cancellation
    pending.delete(s);
    if (ok) p.resolve(value); else p.reject(value);
  };

  for (const ev of history.slice(1)) {
    if (done || nondeterminism) break;
    now = new Date(ev.at);
    replaying = ev.id <= seenUpTo;
    const d = ev.data;
    switch (ev.type) {
      case "ActivityCompleted": case "TimerFired": case "ChildCompleted": settle(d.seq, true, d.result ?? undefined); break;
      case "ActivityFailed": settle(d.seq, false, new ActivityFailure(pending.get(d.seq)?.name ?? "?", d.error as SerializedError)); break;
      case "ChildFailed": settle(d.seq, false, d.error?.name === "CancelledError" ? new CancelledError(d.error.message) : new ChildWorkflowFailure(d.childId, d.error)); break;
      case "SignalReceived": {
        const w = waiters.get(d.name)?.shift();
        if (w) w.resolve(d.payload);
        else signalBuffer.set(d.name, [...(signalBuffer.get(d.name) ?? []), d.payload]);
        break;
      }
      case "CancelRequested": {
        if (cancelled !== null) break;
        cancelled = d.reason ?? "cancelled";
        const err = () => new CancelledError(cancelled!);
        for (const [s, p] of [...pending]) { pending.delete(s); p.reject(err()); }
        for (const queue of waiters.values()) for (const w of queue.splice(0)) w.reject(err());
        break;
      }
    }
    await drain();
  }
  replaying = false;
  await drain();

  // deterministic code replayed over the same history reaches every operation it issued before
  const missing = [...scheduled.keys()].filter((s) => s > seq);
  if (!nondeterminism && missing.length) nondeterminism = new NonDeterminismError(`history has operation #${missing[0]} that the code no longer issues`);
  if (nondeterminism) return { status: "failed", error: nondeterminism, commands: [] };
  if (!done) return { status: "blocked", commands };
  if (error !== undefined) {
    if (error instanceof ContinueAsNew) {
      const signals = [...signalBuffer].flatMap(([name, payloads]) => payloads.map((payload) => ({ name, payload })));
      return { status: "continued", input: error.input, signals, commands: [] };
    }
    if (error instanceof CancelledError && cancelled !== null) return { status: "cancelled", reason: cancelled, commands };
    return { status: "failed", error, commands };
  }
  return { status: "completed", result, commands };
}

/** Helper for compensating transactions: register an undo step after each successful step. */
export class Saga {
  private steps: { name: string; undo: () => Promise<unknown> }[] = [];
  add(name: string, undo: () => Promise<unknown>) { this.steps.push({ name, undo }); }
  /** Runs the undo steps in reverse order. Every step is attempted; failures are collected, not thrown midway. */
  async compensate() {
    const failures: { name: string; error: unknown }[] = [];
    for (const s of this.steps.reverse()) { try { await s.undo(); } catch (error) { failures.push({ name: s.name, error }); } }
    this.steps = [];
    return failures;
  }
}

function hash(s: string) {
  let h = 2166136261;
  for (let i = 0; i < s.length; i++) h = Math.imul(h ^ s.charCodeAt(i), 16777619);
  return h >>> 0;
}
function mulberry32(seed: number) {
  let a = seed;
  return () => {
    a = (a + 0x6d2b79f5) | 0;
    let t = Math.imul(a ^ (a >>> 15), 1 | a);
    t = (t + Math.imul(t ^ (t >>> 7), 61 | t)) ^ t;
    return ((t ^ (t >>> 14)) >>> 0) / 4294967296;
  };
}
function uuidFrom(rand: () => number) {
  const b = Array.from({ length: 16 }, () => Math.floor(rand() * 256));
  b[6] = (b[6] & 0x0f) | 0x40; b[8] = (b[8] & 0x3f) | 0x80;
  const h = b.map((x) => x.toString(16).padStart(2, "0")).join("");
  return `${h.slice(0, 8)}-${h.slice(8, 12)}-${h.slice(12, 16)}-${h.slice(16, 20)}-${h.slice(20)}`;
}
