import { describe, it, expect, beforeAll, afterAll } from "vitest";
import { createPool, migrate } from "../src/index.js";
import { buildServer } from "../src/server.js";

const pool = createPool(process.env.TIDEWAY_TEST_DATABASE_URL ?? "postgresql://rootline@127.0.0.1:55434/tideway_test");
let app: Awaited<ReturnType<typeof buildServer>>;
beforeAll(async () => { await migrate(pool); await pool.query("TRUNCATE workflows, events, activity_tasks, timers CASCADE"); app = await buildServer(pool); });
afterAll(async () => { await app.close(); await pool.end(); });

describe("HTTP API", () => {
  it("starts idempotently, signals, cancels and reports history", async () => {
    const start = () => app.inject({ method: "POST", url: "/workflows", payload: { type: "order", id: "api-1", input: { amount: 1 } } });
    expect((await start()).statusCode).toBe(201);
    expect((await start()).statusCode).toBe(200);
    expect((await app.inject({ method: "POST", url: "/workflows", payload: {} })).statusCode).toBe(400);
    expect((await app.inject({ method: "POST", url: "/workflows/api-1/signals/approval", payload: { approved: true } })).statusCode).toBe(202);
    expect((await app.inject({ method: "POST", url: "/workflows/api-1/cancel", payload: {} })).statusCode).toBe(202);
    const h = (await app.inject({ url: "/workflows/api-1/history" })).json();
    expect(h.map((e: { type: string }) => e.type)).toEqual(["WorkflowStarted", "SignalReceived", "CancelRequested"]);
    expect((await app.inject({ url: "/workflows/nope" })).statusCode).toBe(404);
    expect((await app.inject({ url: "/stats" })).json().workflows.running).toBe(1);
    expect((await app.inject({ url: "/" })).body).toContain("Tideway");
  });
});
