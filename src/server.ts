import Fastify from "fastify";
import type pg from "pg";
import { fileURLToPath } from "node:url";
import path from "node:path";
import { Client } from "./client.js";
import { createPool, migrate } from "./store.js";

/** HTTP API and a small live dashboard. Workers run separately (see examples/demo.ts). */
export async function buildServer(pool: pg.Pool) {
  const client = new Client(pool);
  const app = Fastify({ logger: false });
  app.setErrorHandler((e: Error & { statusCode?: number }, _req, reply) => reply.status(e.statusCode ?? 500).send({ error: e.message }));

  app.post<{ Body: { type: string; input?: unknown; id?: string } }>("/workflows", {
    schema: { body: { type: "object", required: ["type"], properties: { type: { type: "string", minLength: 1 }, id: { type: "string", minLength: 1, maxLength: 200 }, input: {} } } },
  }, async (req, reply) => {
    const r = await client.start(req.body.type, req.body.input, { id: req.body.id });
    return reply.status(r.created ? 201 : 200).send(r);
  });
  app.get<{ Querystring: { status?: string; type?: string; limit?: number } }>("/workflows", async (req) => client.list(req.query));
  app.get<{ Params: { id: string } }>("/workflows/:id", async (req) => client.describe(req.params.id));
  app.get<{ Params: { id: string }; Querystring: { run?: string } }>("/workflows/:id/history", async (req) => client.history(req.params.id, { run: req.query.run ? Number(req.query.run) : undefined }));
  app.post<{ Params: { id: string; name: string }; Body: unknown }>("/workflows/:id/signals/:name", async (req, reply) => {
    await client.signal(req.params.id, req.params.name, req.body ?? null);
    return reply.status(202).send({ ok: true });
  });
  app.post<{ Params: { id: string }; Body: { reason?: string } | null }>("/workflows/:id/cancel", async (req, reply) => {
    await client.cancel(req.params.id, req.body?.reason);
    return reply.status(202).send({ ok: true });
  });
  app.get("/stats", async () => client.stats());
  app.get("/healthz", async () => { await pool.query("SELECT 1"); return { ok: true }; });
  app.get("/", async (_req, reply) => reply.type("text/html").send(DASHBOARD));
  return app;
}

const DASHBOARD = `<!doctype html><html lang="en"><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1">
<title>Tideway</title>
<style>
:root{color-scheme:light dark;--b:#8884;--m:#888}body{font:14px/1.45 system-ui,sans-serif;margin:0;display:grid;grid-template-columns:minmax(280px,420px) 1fr;height:100vh}
aside{border-right:1px solid var(--b);overflow:auto}main{overflow:auto;padding:16px 20px}h1{font-size:16px;margin:12px 14px}
.row{padding:8px 14px;border-top:1px solid var(--b);cursor:pointer}.row:hover,.row.sel{background:#8881}.id{font-family:ui-monospace,monospace;font-size:12px;word-break:break-all}
.s{font-size:11px;padding:1px 6px;border-radius:9px;border:1px solid var(--b)}.completed{color:#2a7}.failed{color:#d44}.cancelled{color:#c80}.running{color:#38f}
table{border-collapse:collapse;width:100%}td{border-top:1px solid var(--b);padding:4px 6px;vertical-align:top}td.t{white-space:nowrap;color:var(--m);font-variant-numeric:tabular-nums}
pre{margin:0;white-space:pre-wrap;font-size:12px}#stats{color:var(--m);margin:0 14px 10px;font-size:12px}button{margin-right:6px}
@media (max-width:700px){body{grid-template-columns:1fr;height:auto}aside{border-right:0;max-height:45vh}}
</style>
<aside><h1>Tideway workflows</h1><div id="stats"></div><div id="list"></div></aside><main id="detail"><p style="color:var(--m)">Select a workflow.</p></main>
<script>
let sel=null;const esc=s=>String(s).replace(/[&<>"]/g,c=>({"&":"&amp;","<":"&lt;",">":"&gt;",'"':"&quot;"}[c]));
const j=(u,o)=>fetch(u,o).then(r=>r.json());
async function refresh(){
  const [ws,st]=await Promise.all([j("/workflows?limit=100"),j("/stats")]);
  document.getElementById("stats").textContent=Object.entries(st.workflows).map(([k,v])=>k+" "+v).join(" · ")+" · task backlog "+st.taskBacklogMs+" ms";
  document.getElementById("list").innerHTML=ws.map(w=>'<div class="row'+(w.id===sel?' sel':'')+'" data-id="'+esc(w.id)+'"><span class="s '+w.status+'">'+w.status+'</span> <b>'+esc(w.type)+'</b><div class="id">'+esc(w.id)+'</div></div>').join("");
  if(sel)show(sel,false);
}
document.getElementById("list").onclick=e=>{const r=e.target.closest(".row");if(r){sel=r.dataset.id;show(sel,true);refresh();}};
async function show(id){
  const [w,h]=await Promise.all([j("/workflows/"+encodeURIComponent(id)),j("/workflows/"+encodeURIComponent(id)+"/history")]);
  const t0=new Date(h[0]?.at).getTime();
  document.getElementById("detail").innerHTML='<h2 class="id">'+esc(w.id)+'</h2><p><span class="s '+w.status+'">'+w.status+'</span> '+esc(w.type)+
   (w.status==="running"?' <button id="cx">Cancel</button><button id="sg">Send signal…</button>':'')+'</p>'+
   (w.error?'<pre class="failed">'+esc(JSON.stringify(w.error,null,2))+'</pre>':'')+
   (w.result!=null?'<pre>'+esc(JSON.stringify(w.result,null,2))+'</pre>':'')+
   '<h3>History</h3><table>'+h.map(e=>'<tr><td class="t">+'+(new Date(e.at).getTime()-t0)+' ms</td><td><b>'+esc(e.type)+'</b></td><td><pre>'+esc(JSON.stringify(e.data))+'</pre></td></tr>').join("")+'</table>';
  const cx=document.getElementById("cx");if(cx)cx.onclick=()=>fetch("/workflows/"+encodeURIComponent(id)+"/cancel",{method:"POST",headers:{"content-type":"application/json"},body:"{}"}).then(refresh);
  const sg=document.getElementById("sg");if(sg)sg.onclick=()=>{const n=prompt("Signal name","approval");if(!n)return;const p=prompt("JSON payload",'{"approved":true,"by":"me"}');
    fetch("/workflows/"+encodeURIComponent(id)+"/signals/"+encodeURIComponent(n),{method:"POST",headers:{"content-type":"application/json"},body:p||"null"}).then(refresh);};
}
refresh();setInterval(refresh,1500);
</script></html>`;

if (process.argv[1] && path.resolve(process.argv[1]) === fileURLToPath(import.meta.url)) {
  const pool = createPool();
  await migrate(pool);
  const app = await buildServer(pool);
  const port = Number(process.env.PORT ?? 4300);
  await app.listen({ port, host: "127.0.0.1" });
  console.log(`tideway API and dashboard on http://localhost:${port}`);
}
