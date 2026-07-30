// Sync-latency bench over real HTTP on localhost: time from mutate() on
// client A until the row is visible in client B'"'"'s view (poke -> pull path).

import { writeFileSync, mkdirSync } from "node:fs";
import { ClientStore } from "../client/store.ts";
import { Connector } from "../client/connector.ts";
import { SyncHttpServer } from "../server/http.ts";

const N = Number(process.env.N ?? 300);
const PORT = 8971;

function pct(xs: number[], p: number): number {
  const s = [...xs].sort((a, b) => a - b);
  return s[Math.min(s.length - 1, Math.floor((p / 100) * s.length))]!;
}

const srv = new SyncHttpServer({ port: PORT, pokeCoalesceMs: 5, pullBucket: { capacity: 20, refillPerSec: 200 } });
await srv.listen();
const base = `http://localhost:${PORT}`;

const a = new ClientStore("bench-a", "u1");
const b = new ClientStore("bench-b", "u1");
const ca = new Connector(base, a, { jitterMs: 2 });
const cb = new Connector(base, b, { jitterMs: 2 });
await ca.connect();
await cb.connect();

a.mutate("createBoard", { id: "B", title: "bench" });
a.mutate("createColumn", { id: "C", boardId: "B", title: "col", order: 0 });
await new Promise((ok) => setTimeout(ok, 300));
if (!b.get("column/C")) throw new Error("warmup failed: b did not sync");

const samples: number[] = [];
for (let i = 0; i < N; i++) {
  const id = `k${i}`;
  const t0 = performance.now();
  const seen = new Promise<void>((ok) => {
    const un = b.onChange(() => {
      if (b.get(`card/${id}`)) {
        un();
        ok();
      }
    });
  });
  a.mutate("createCard", { id, boardId: "B", columnId: "C", title: `card ${i}`, order: i });
  await seen;
  samples.push(performance.now() - t0);
}

const out = {
  n: N,
  transport: "HTTP push + SSE poke + pull, localhost",
  p50_ms: +pct(samples, 50).toFixed(2),
  p95_ms: +pct(samples, 95).toFixed(2),
  p99_ms: +pct(samples, 99).toFixed(2),
  max_ms: +Math.max(...samples).toFixed(2),
};
console.log(JSON.stringify(out, null, 2));
mkdirSync("results", { recursive: true });
writeFileSync("results/latency.json", JSON.stringify(out, null, 2));

ca.disconnect();
cb.disconnect();
await srv.close();