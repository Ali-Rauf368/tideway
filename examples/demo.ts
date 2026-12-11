/**
 * One-process demo: API + dashboard + two workers, and a few orders that exercise every path.
 *   npm run demo   →   open http://localhost:4300
 * One order of 5000 waits for an approval signal: send it from the dashboard ("approval", {"approved":true,"by":"me"}).
 */
import { Client, Worker, createPool, migrate } from "../src/index.js";
import { buildServer } from "../src/server.js";
import { order, shipping, fakeSystems } from "./order.js";

const pool = createPool();
await migrate(pool);
const sys = fakeSystems();
sys.faults.chargeFailuresLeft = 2;
sys.faults.labelPolls = 3;
const log = (...a: unknown[]) => console.log(new Date().toISOString().slice(11, 23), ...a);
const workers = ["alpha", "beta"].map((id) => new Worker({ pool, workflows: { order, shipping }, activities: sys.activities, id, log, pollMs: 200 }));
for (const w of workers) await w.start();

const app = await buildServer(pool);
const port = Number(process.env.PORT ?? 4300);
await app.listen({ port, host: "127.0.0.1" });
log(`dashboard: http://localhost:${port}`);

const client = new Client(pool);
const stamp = Date.now().toString(36);
const base = { sku: "SKU-7", qty: 1, card: "4242", address: "1 Main St" };
await client.start("order", { ...base, orderId: `${stamp}-a`, amount: 80 }, { id: `order-${stamp}-a` });
await client.start("order", { ...base, orderId: `${stamp}-b`, amount: 5000 }, { id: `order-${stamp}-b-needs-approval` });
await client.start("order", { ...base, orderId: `${stamp}-c`, amount: 5000, approvalTimeoutMs: 4000 }, { id: `order-${stamp}-c-approval-times-out` });

process.on("SIGINT", async () => {
  log("stopping workers…");
  await Promise.all(workers.map((w) => w.stop()));
  await app.close();
  await pool.end();
  process.exit(0);
});
