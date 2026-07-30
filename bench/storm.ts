// Fleet backpressure bench, two phases:
//
//  A. WRITE BURST while a fleet of clients is connected: without poke
//     coalescing every mutation pokes every client (mutations x clients pull
//     pressure); with coalescing bursts collapse into a handful of pokes.
//  B. RECONNECT STORM: the whole fleet drops, misses a burst, and reconnects
//     at the same instant. Jitter + per-client token buckets keep the
//     thundering herd bounded; each client still converges in one pull.
//
// "Converged" = every client sees the last card of the burst.

import { writeFileSync, mkdirSync } from "node:fs";
import { ClientStore } from "../client/store.ts";
import { Connector } from "../client/connector.ts";
import { SyncHttpServer } from "../server/http.ts";

const CLIENTS = Number(process.env.CLIENTS ?? 100);
const BURST = Number(process.env.BURST ?? 60);

interface Config {
  name: string;
  pokeCoalesceMs: number;
  pullBucket: { capacity: number; refillPerSec: number } | null;
  jitterMs: number;
}

const configs: Config[] = [
  { name: "naive (no coalescing, no limit, no jitter)", pokeCoalesceMs: 0, pullBucket: null, jitterMs: 0 },
  { name: "protected (25ms coalesce + token bucket + jitter)", pokeCoalesceMs: 25, pullBucket: { capacity: 5, refillPerSec: 10 }, jitterMs: 60 },
];

async function converged(clients: { s: ClientStore }[], lastCard: string, timeoutMs: number): Promise<number> {
  const t0 = performance.now();
  const deadline = t0 + timeoutMs;
  const done = new Set<number>();
  while (done.size < clients.length && performance.now() < deadline) {
    for (let i = 0; i < clients.length; i++) {
      if (!done.has(i) && clients[i]!.s.get(`card/${lastCard}`)) done.add(i);
    }
    await new Promise((ok) => setTimeout(ok, 5));
  }
  if (done.size < clients.length) throw new Error(`only ${done.size}/${clients.length} converged`);
  return performance.now() - t0;
}

async function run(cfg: Config, port: number) {
  const srv = new SyncHttpServer({ port, pokeCoalesceMs: cfg.pokeCoalesceMs, pullBucket: cfg.pullBucket });
  await srv.listen();
  const base = `http://localhost:${port}`;

  const w = new ClientStore("writer", "u1");
  const cw = new Connector(base, w, { jitterMs: 1 });
  await cw.connect();
  w.mutate("createBoard", { id: "B", title: "storm" });
  w.mutate("createColumn", { id: "C", boardId: "B", title: "col", order: 0 });
  await new Promise((ok) => setTimeout(ok, 200));

  const clients = Array.from({ length: CLIENTS }, (_, i) => {
    const s = new ClientStore(`storm-${i}`, "u1");
    return { s, c: new Connector(base, s, { jitterMs: cfg.jitterMs }) };
  });
  await Promise.all(clients.map((x) => x.c.connect()));
  await converged(clients, "s-seed", 10_000).catch(() => {}); // no such card; just settle
  await new Promise((ok) => setTimeout(ok, 400));

  // ---- phase A: write burst with the fleet CONNECTED ----
  let pulls0 = srv.sync.pullsServed;
  let pokes0 = srv.pokesSent;
  const tA = performance.now();
  for (let i = 0; i < BURST; i++) {
    w.mutate("createCard", { id: `a${i}`, boardId: "B", columnId: "C", title: `burst ${i}`, order: i });
    await new Promise((ok) => setTimeout(ok, 2));
  }
  const convergeA = await converged(clients, `a${BURST - 1}`, 30_000);
  const phaseA = {
    burstToAllConverged_ms: +(performance.now() - tA).toFixed(0),
    lastMutationToAllConverged_ms: +convergeA.toFixed(0),
    pokesSent: srv.pokesSent - pokes0,
    pullsServed: srv.sync.pullsServed - pulls0,
    pulls429: clients.reduce((n, x) => n + x.c.pulls429, 0),
  };

  // ---- phase B: full-fleet reconnect storm after an offline burst ----
  for (const x of clients) x.c.disconnect();
  for (let i = 0; i < BURST; i++) {
    w.mutate("createCard", { id: `b${i}`, boardId: "B", columnId: "C", title: `dark ${i}`, order: i });
  }
  await new Promise((ok) => setTimeout(ok, 200));
  for (const x of clients) x.c.pulls429 = 0;
  pulls0 = srv.sync.pullsServed;
  pokes0 = srv.pokesSent;
  const tB = performance.now();
  await Promise.all(clients.map((x) => x.c.connect()));
  const convergeB = await converged(clients, `b${BURST - 1}`, 30_000);
  const phaseB = {
    reconnectToAllConverged_ms: +(performance.now() - tB).toFixed(0),
    pullsServed: srv.sync.pullsServed - pulls0,
    pokesSent: srv.pokesSent - pokes0,
    pulls429: clients.reduce((n, x) => n + x.c.pulls429, 0),
  };

  for (const x of clients) x.c.disconnect();
  cw.disconnect();
  await srv.close();
  return { config: cfg.name, clients: CLIENTS, burstMutations: BURST, writeBurst: phaseA, reconnectStorm: phaseB };
}

const results = [];
for (let i = 0; i < configs.length; i++) {
  results.push(await run(configs[i]!, 9000 + i));
}
console.log(JSON.stringify(results, null, 2));
mkdirSync("results", { recursive: true });
writeFileSync("results/storm.json", JSON.stringify(results, null, 2));
