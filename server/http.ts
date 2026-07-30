// HTTP sync server on node:http — zero runtime dependencies.
//
//   POST /push   apply a mutation batch (server-authoritative order)
//   POST /pull   CVR-diffed partial replica delta
//   GET  /poke   SSE stream; a coalesced "sync now" hint after any push
//   GET  /*      static kanban demo
//
// Backpressure (reconnection storms):
//   - pokes are COALESCED: any number of pushes within POKE_COALESCE_MS
//     produce one poke per connected listener, so a write burst does not
//     multiply into a pull burst per client;
//   - pulls are rate-limited per clientID by a token bucket; over-budget
//     clients get 429 + retry-after-ms and back off client-side with jitter.

import { createServer, type IncomingMessage, type Server, type ServerResponse } from "node:http";
import { readFileSync, existsSync } from "node:fs";
import { join, normalize } from "node:path";
import { ServerDB } from "./db.ts";
import { SyncServer } from "./sync.ts";
import type { PullRequest, PushRequest } from "../shared/types.ts";

export interface HttpOptions {
  port: number;
  pokeCoalesceMs?: number; // 0 = poke immediately per push
  pullBucket?: { capacity: number; refillPerSec: number } | null; // null = no limit
  staticDir?: string;
}

interface Bucket {
  tokens: number;
  last: number;
}

export class SyncHttpServer {
  readonly db = new ServerDB();
  readonly sync = new SyncServer(this.db);
  private server: Server;
  private pokeListeners = new Set<ServerResponse>();
  private pokeTimer: ReturnType<typeof setTimeout> | null = null;
  private pokeDirty = false;
  private buckets = new Map<string, Bucket>();
  private opts: Required<Pick<HttpOptions, "pokeCoalesceMs">> & HttpOptions;
  pokesSent = 0;
  pullsRejected = 0;

  constructor(opts: HttpOptions) {
    this.opts = { pokeCoalesceMs: 25, pullBucket: { capacity: 5, refillPerSec: 10 }, ...opts };
    this.server = createServer((req, res) => this.route(req, res));
  }

  listen(): Promise<void> {
    return new Promise((ok) => this.server.listen(this.opts.port, ok));
  }
  close(): Promise<void> {
    for (const l of this.pokeListeners) l.end();
    if (this.pokeTimer) clearTimeout(this.pokeTimer);
    return new Promise((ok) => this.server.close(() => ok()));
  }

  private async route(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const url = new URL(req.url ?? "/", "http://x");
    try {
      if (req.method === "POST" && url.pathname === "/push") return await this.handlePush(req, res);
      if (req.method === "POST" && url.pathname === "/pull") return await this.handlePull(req, res);
      if (req.method === "GET" && url.pathname === "/poke") return this.handlePoke(res);
      if (req.method === "GET") return this.handleStatic(url.pathname, res);
      res.writeHead(405).end();
    } catch (e) {
      res.writeHead(500, { "content-type": "application/json" });
      res.end(JSON.stringify({ error: String(e) }));
    }
  }

  private async body<T>(req: IncomingMessage): Promise<T> {
    const chunks: Buffer[] = [];
    for await (const c of req) chunks.push(c as Buffer);
    return JSON.parse(Buffer.concat(chunks).toString("utf8")) as T;
  }

  private async handlePush(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const p = await this.body<PushRequest>(req);
    const out = this.db.applyPush(p.clientID, p.userID, p.mutations);
    if (out.changed) this.schedulePoke();
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify({ lastMutationID: out.lastMutationID }));
  }

  private async handlePull(req: IncomingMessage, res: ServerResponse): Promise<void> {
    const p = await this.body<PullRequest>(req);
    if (!this.takeToken(p.clientID)) {
      this.pullsRejected++;
      res.writeHead(429, { "content-type": "application/json", "retry-after-ms": "500" });
      res.end(JSON.stringify({ error: "rate limited" }));
      return;
    }
    const resp = this.sync.pull(p);
    res.writeHead(200, { "content-type": "application/json" });
    res.end(JSON.stringify(resp));
  }

  private takeToken(clientID: string): boolean {
    const cfg = this.opts.pullBucket;
    if (!cfg) return true;
    const now = Date.now();
    let b = this.buckets.get(clientID);
    if (!b) {
      b = { tokens: cfg.capacity, last: now };
      this.buckets.set(clientID, b);
    }
    b.tokens = Math.min(cfg.capacity, b.tokens + ((now - b.last) / 1000) * cfg.refillPerSec);
    b.last = now;
    if (b.tokens < 1) return false;
    b.tokens -= 1;
    return true;
  }

  private handlePoke(res: ServerResponse): void {
    res.writeHead(200, {
      "content-type": "text/event-stream",
      "cache-control": "no-cache",
      connection: "keep-alive",
    });
    res.write("event: hello\ndata: {}\n\n");
    this.pokeListeners.add(res);
    res.on("close", () => this.pokeListeners.delete(res));
  }

  private schedulePoke(): void {
    if (this.opts.pokeCoalesceMs === 0) return this.firePoke();
    this.pokeDirty = true;
    if (this.pokeTimer) return; // a flush is already scheduled: coalesce
    this.pokeTimer = setTimeout(() => {
      this.pokeTimer = null;
      if (this.pokeDirty) {
        this.pokeDirty = false;
        this.firePoke();
      }
    }, this.opts.pokeCoalesceMs);
  }

  private firePoke(): void {
    for (const l of this.pokeListeners) {
      l.write("event: poke\ndata: {}\n\n");
      this.pokesSent++;
    }
  }

  private handleStatic(pathname: string, res: ServerResponse): void {
    const dir = this.opts.staticDir;
    if (!dir) {
      res.writeHead(404).end();
      return;
    }
    const rel = pathname === "/" ? "index.html" : pathname.slice(1);
    const file = normalize(join(dir, rel));
    if (!file.startsWith(normalize(dir)) || !existsSync(file)) {
      res.writeHead(404).end();
      return;
    }
    const type = file.endsWith(".html") ? "text/html" : file.endsWith(".js") ? "text/javascript" : "text/plain";
    res.writeHead(200, { "content-type": type });
    res.end(readFileSync(file));
  }
}
