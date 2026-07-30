// The TypeScript client store: a local-first replica with optimistic
// mutations and rebase.
//
// State = (snapshot, pending):
//   snapshot : the last server-confirmed partial replica (patched by pulls)
//   pending  : local mutations not yet acknowledged by the server
//   view     : DERIVED = pending replayed on top of snapshot; this is what
//              the UI reads, so local edits are visible instantly and
//              rejected/reordered edits disappear the moment the server says so
//
// On every pull: apply the patch to snapshot, drop pending entries with
// seq <= lastMutationID (the server has them, applied or denied), then
// rebuild view by replaying the remaining pending mutations. Mutators are
// deterministic and no-op on conflict, so a rebase can never throw.

import { mutators, type Tx } from "../shared/mutators.ts";
import {
  clone,
  type Key,
  type Mutation,
  type PullResponse,
  type PushRequest,
  type RowData,
  type Subscription,
  type UserID,
  SCHEMA_VERSION,
  type PullRequest,
} from "../shared/types.ts";

function makeTx(userID: UserID, map: Map<Key, RowData>): Tx {
  return {
    userID,
    authoritative: false,
    get: (k) => map.get(k),
    put: (k, v) => void map.set(k, v),
    del: (k) => void map.delete(k),
    scanPrefix(prefix) {
      const out: Array<[Key, RowData]> = [];
      for (const [k, v] of map) if (k.startsWith(prefix)) out.push([k, v]);
      return out;
    },
  };
}

export class ClientStore {
  readonly clientID: string;
  readonly userID: UserID;
  sub: Subscription | undefined;

  cookie = 0;
  private nextSeq = 1;
  snapshot = new Map<Key, RowData>();
  pending: Mutation[] = [];
  view = new Map<Key, RowData>();

  private listeners = new Set<() => void>();

  constructor(clientID: string, userID: UserID, sub?: Subscription) {
    this.clientID = clientID;
    this.userID = userID;
    this.sub = sub;
  }

  // ---- reads ----

  get(k: Key): RowData | undefined {
    return this.view.get(k);
  }
  scanPrefix(prefix: string): Array<[Key, RowData]> {
    const out: Array<[Key, RowData]> = [];
    for (const [k, v] of this.view) if (k.startsWith(prefix)) out.push([k, v]);
    return out;
  }
  onChange(fn: () => void): () => void {
    this.listeners.add(fn);
    return () => this.listeners.delete(fn);
  }
  private notify() {
    for (const fn of this.listeners) fn();
  }

  // ---- optimistic writes ----

  mutate(name: string, args: unknown): Mutation {
    const m: Mutation = { seq: this.nextSeq++, name, args };
    this.pending.push(m);
    mutators[name]?.(makeTx(this.userID, this.view), m.args); // optimistic
    this.notify();
    return m;
  }

  // ---- sync protocol payloads ----

  pushPayload(): PushRequest | undefined {
    if (this.pending.length === 0) return undefined;
    return { clientID: this.clientID, userID: this.userID, mutations: clone(this.pending) };
  }

  pullPayload(): PullRequest {
    return {
      clientID: this.clientID,
      userID: this.userID,
      cookie: this.cookie,
      schemaVersion: SCHEMA_VERSION,
      sub: this.sub,
    };
  }

  applyPull(resp: PullResponse): void {
    for (const op of resp.patch) {
      if (op.op === "clear") this.snapshot.clear();
      else if (op.op === "put") this.snapshot.set(op.key, op.value);
      else this.snapshot.delete(op.key);
    }
    this.cookie = resp.cookie;
    this.pending = this.pending.filter((m) => m.seq > resp.lastMutationID);
    this.rebase();
    this.notify();
  }

  private rebase(): void {
    this.view = clone(this.snapshot);
    const tx = makeTx(this.userID, this.view);
    for (const m of this.pending) mutators[m.name]?.(tx, m.args);
  }

  // ---- persistence (offline restart survival) ----

  serialize(): string {
    return JSON.stringify({
      clientID: this.clientID,
      userID: this.userID,
      sub: this.sub,
      cookie: this.cookie,
      nextSeq: this.nextSeq,
      snapshot: [...this.snapshot],
      pending: this.pending,
    });
  }

  static restore(json: string): ClientStore {
    const s = JSON.parse(json);
    const c = new ClientStore(s.clientID, s.userID, s.sub);
    c.cookie = s.cookie;
    c.nextSeq = s.nextSeq;
    c.snapshot = new Map(s.snapshot);
    c.pending = s.pending;
    (c as any).rebase();
    return c;
  }
}