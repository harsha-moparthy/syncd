// Network connector for a ClientStore: pushes on local mutation, listens to
// the SSE poke stream, and schedules pulls. Works in both the browser (demo)
// and bun (benches) — SSE is consumed via fetch streaming, no EventSource.
//
// Reconnect discipline (the storm-taming half that lives client-side):
//   - single-flight push and pull (never two in the air);
//   - pull requests are scheduled with random jitter so a fleet of clients
//     reconnecting together does not synchronize into pull waves;
//   - HTTP 429 respects retry-after-ms plus jitter;
//   - while offline, mutations queue in the store; on reconnect: push, pull.

import type { ClientStore } from "./store.ts";
import type { PullResponse, PushResponse } from "../shared/types.ts";

export interface ConnectorOptions {
  jitterMs?: number; // max random delay added before a pull
  onStatus?: (s: string) => void;
}

export class Connector {
  private base: string;
  private store: ClientStore;
  private jitterMs: number;
  private onStatus: (s: string) => void;

  online = false;
  private pushing = false;
  private pulling = false;
  private pullQueued = false;
  private pullTimer: ReturnType<typeof setTimeout> | null = null;
  private pokeAbort: AbortController | null = null;
  private stopped = false;
  pulls429 = 0;

  constructor(base: string, store: ClientStore, opts: ConnectorOptions = {}) {
    this.base = base;
    this.store = store;
    this.jitterMs = opts.jitterMs ?? 50;
    this.onStatus = opts.onStatus ?? (() => {});
    store.onChange(() => {
      if (this.online && this.store.pending.length > 0) void this.push();
    });
  }

  async connect(): Promise<void> {
    this.online = true;
    this.stopped = false;
    this.onStatus("online");
    void this.listenPokes();
    await this.push();
    await this.pullNow();
  }

  disconnect(): void {
    this.online = false;
    this.stopped = true;
    this.pokeAbort?.abort();
    if (this.pullTimer) clearTimeout(this.pullTimer);
    this.pullTimer = null;
    this.onStatus("offline");
  }

  // ---- push ----

  async push(): Promise<void> {
    if (!this.online || this.pushing) return;
    const req = this.store.pushPayload();
    if (!req) return;
    this.pushing = true;
    try {
      const res = await fetch(`${this.base}/push`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(req),
      });
      if (res.ok) {
        (await res.json()) as PushResponse;
        this.schedulePull(); // learn ack + authoritative results
      }
    } catch {
      // offline or server down; queue stays, retry on next change/reconnect
    } finally {
      this.pushing = false;
    }
    // anything queued while the request was in flight
    if (this.online && this.store.pushPayload()) void this.push();
  }

  // ---- pull ----

  schedulePull(): void {
    if (!this.online || this.pullTimer) return;
    this.pullTimer = setTimeout(() => {
      this.pullTimer = null;
      void this.pullNow();
    }, Math.random() * this.jitterMs);
  }

  async pullNow(): Promise<void> {
    if (!this.online) return;
    if (this.pulling) {
      this.pullQueued = true;
      return;
    }
    this.pulling = true;
    try {
      const res = await fetch(`${this.base}/pull`, {
        method: "POST",
        headers: { "content-type": "application/json" },
        body: JSON.stringify(this.store.pullPayload()),
      });
      if (res.status === 429) {
        this.pulls429++;
        const wait = Number(res.headers.get("retry-after-ms") ?? 500);
        this.pullTimer = setTimeout(() => {
          this.pullTimer = null;
          void this.pullNow();
        }, wait + Math.random() * this.jitterMs);
        return;
      }
      if (res.ok) {
        const resp = (await res.json()) as PullResponse;
        this.store.applyPull(resp);
      }
    } catch {
      // dropped; poke or reconnect will reschedule
    } finally {
      this.pulling = false;
      if (this.pullQueued) {
        this.pullQueued = false;
        this.schedulePull();
      }
    }
  }

  // ---- pokes (SSE via fetch streaming) ----

  private async listenPokes(): Promise<void> {
    while (!this.stopped) {
      this.pokeAbort = new AbortController();
      try {
        const res = await fetch(`${this.base}/poke`, { signal: this.pokeAbort.signal });
        const reader = res.body!.getReader();
        const dec = new TextDecoder();
        let buf = "";
        for (;;) {
          const { done, value } = await reader.read();
          if (done) break;
          buf += dec.decode(value, { stream: true });
          let i;
          while ((i = buf.indexOf("\n\n")) >= 0) {
            const frame = buf.slice(0, i);
            buf = buf.slice(i + 2);
            if (frame.includes("event: poke")) this.schedulePull();
          }
        }
      } catch {
        // aborted or dropped
      }
      if (this.stopped) return;
      await new Promise((ok) => setTimeout(ok, 200 + Math.random() * 300)); // reconnect backoff
    }
  }
}
