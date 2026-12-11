import { ApplicationFailure, Saga, type ActivityFn, type WorkflowFn } from "../src/index.js";

/**
 * Order fulfilment as a saga:
 *   reserve stock → charge card → (manager approval for large orders, 24 h timeout) → ship (child workflow)
 * Any failure or a cancellation refunds and releases what was done so far, in reverse order.
 */
export interface Order { orderId: string; sku: string; qty: number; amount: number; card: string; address: string }

export const order: WorkflowFn<Order> = async (ctx, o) => {
  const saga = new Saga();
  try {
    const reservation = await ctx.activity<string>("reserveStock", { orderId: o.orderId, sku: o.sku, qty: o.qty });
    saga.add("releaseStock", () => ctx.activity("releaseStock", { reservation }));

    const charge = await ctx.activity<string>("chargeCard", { orderId: o.orderId, card: o.card, amount: o.amount }, { maxAttempts: 5, backoffMs: 20 });
    saga.add("refund", () => ctx.activity("refund", { charge, amount: o.amount }));

    if (o.amount >= 1000) {
      ctx.log(`waiting for approval of ${o.amount}`);
      const approval = await ctx.waitForSignal<{ approved: boolean; by: string }>("approval", { timeoutMs: approvalTimeoutMs(o) });
      if (!approval) throw ApplicationFailure.nonRetryable("approval timed out");
      if (!approval.approved) throw ApplicationFailure.nonRetryable(`rejected by ${approval.by}`);
    }

    const tracking = await ctx.child<string>("shipping", { orderId: o.orderId, address: o.address });
    return { status: "fulfilled", reservation, charge, tracking, at: ctx.now().toISOString() };
  } catch (e) {
    const failures = await saga.compensate();
    if (failures.length) ctx.log("compensation failures:", failures.map((f) => f.name));
    throw e;
  }
};
// tests shrink the approval window through the input; production keeps 24 h
const approvalTimeoutMs = (o: Order & { approvalTimeoutMs?: number }) => o.approvalTimeoutMs ?? 24 * 3600_000;

/** Child workflow: book a carrier, then poll until the label exists (durable sleep between polls). */
export const shipping: WorkflowFn<{ orderId: string; address: string }, string> = async (ctx, s) => {
  const booking = await ctx.activity<string>("bookCarrier", s);
  for (let i = 0; i < 10; i++) {
    const label = await ctx.activity<string | null>("labelStatus", { booking });
    if (label) return label;
    await ctx.sleep(30);
  }
  throw ApplicationFailure.nonRetryable("carrier never produced a label");
};

/** In-memory "external systems" so tests can inject faults and count side effects. */
export function fakeSystems() {
  const ledger = { reserved: new Map<string, number>(), charged: new Map<string, number>(), refunds: [] as string[], releases: [] as string[], calls: {} as Record<string, number> };
  const faults = { chargeFailuresLeft: 0, cardDeclined: false, labelPolls: 1, hangReserveOnce: false };
  const count = (n: string) => { ledger.calls[n] = (ledger.calls[n] ?? 0) + 1; };
  const activities: Record<string, ActivityFn> = {
    reserveStock: async (i: { orderId: string; qty: number }, ctx) => {
      count("reserveStock");
      if (faults.hangReserveOnce && ctx.attempt === 1) { faults.hangReserveOnce = false; await new Promise((r) => setTimeout(r, 10_000)); }
      ledger.reserved.set(i.orderId, i.qty);
      return `res-${i.orderId}`;
    },
    releaseStock: async (i: { reservation: string }) => { count("releaseStock"); ledger.releases.push(i.reservation); return true; },
    chargeCard: async (i: { orderId: string; amount: number }) => {
      count("chargeCard");
      if (faults.cardDeclined) throw ApplicationFailure.nonRetryable("card declined");
      if (faults.chargeFailuresLeft > 0) { faults.chargeFailuresLeft--; throw new Error("payment gateway 503"); }
      ledger.charged.set(i.orderId, i.amount);
      return `ch-${i.orderId}`;
    },
    refund: async (i: { charge: string }) => { count("refund"); ledger.refunds.push(i.charge); return true; },
    bookCarrier: async (i: { orderId: string }) => { count("bookCarrier"); return `bk-${i.orderId}`; },
    labelStatus: async (i: { booking: string }) => { count("labelStatus"); return ledger.calls.labelStatus >= faults.labelPolls ? `TRACK-${i.booking}` : null; },
  };
  return { ledger, faults, activities };
}
