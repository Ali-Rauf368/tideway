import { AsyncLocalStorage } from "node:async_hooks";

/**
 * Determinism sandbox. Workflow code runs inside an AsyncLocalStorage context that follows it across every
 * `await`. While it is active:
 *   - Date.now(), new Date() and Math.random() return the replay-safe values (ctx.now(), ctx.random()),
 *     so code that "accidentally" reads the clock still replays identically;
 *   - setTimeout / setInterval / setImmediate / fetch throw: real timers and I/O belong in activities.
 * Outside a workflow (activities, the engine itself, other code in the process) everything behaves normally,
 * even when interleaved on the same event loop.
 */
export class DeterminismViolation extends Error {
  override name = "DeterminismViolation";
}

interface Scope { now: () => number; random: () => number }
const als = new AsyncLocalStorage<Scope>();
let installed = false;

export function inWorkflow() { return als.getStore() !== undefined; }

export function runInSandbox<T>(scope: Scope, fn: () => T): T {
  install();
  return als.run(scope, fn);
}

function install() {
  if (installed) return;
  installed = true;
  const RealDate = Date;
  const realNow = RealDate.now.bind(RealDate);
  const realRandom = Math.random.bind(Math);

  RealDate.now = () => als.getStore()?.now() ?? realNow();
  Math.random = () => als.getStore()?.random() ?? realRandom();
  globalThis.Date = new Proxy(RealDate, {
    construct(target, args, newTarget) {
      const s = als.getStore();
      return Reflect.construct(target, s && args.length === 0 ? [s.now()] : args, newTarget);
    },
    apply(target, thisArg, args) {
      const s = als.getStore();
      return s ? new target(s.now()).toString() : Reflect.apply(target, thisArg, args);
    },
  });

  const forbid = <K extends "setTimeout" | "setInterval" | "setImmediate" | "fetch">(name: K, hint: string) => {
    const real = globalThis[name] as (...a: unknown[]) => unknown;
    if (typeof real !== "function") return;
    const guarded = function (this: unknown, ...args: unknown[]) {
      if (als.getStore()) throw new DeterminismViolation(`${name}() is not allowed in workflow code: ${hint}`);
      return real.apply(this, args);
    };
    Object.assign(guarded, real); // keep e.g. setTimeout[util.promisify.custom]
    (globalThis as Record<string, unknown>)[name] = guarded;
  };
  forbid("setTimeout", "use ctx.sleep()");
  forbid("setInterval", "use a loop with ctx.sleep()");
  forbid("setImmediate", "use ctx.sleep(0)");
  forbid("fetch", "do I/O in an activity");
}
