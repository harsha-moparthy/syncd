// Simulation harness: N ClientStores talking to one SyncServer through a
// simulated network (per-client online flag, explicit push/pull steps), so a
// property test can explore arbitrary interleavings of edits, syncs, offline
// windows, permission changes, and adversarial writes — deterministically.

import { ClientStore } from "../client/store.ts";
import { ServerDB } from "../server/db.ts";
import { SyncServer, visibleMap } from "../server/sync.ts";
import type { Key, PatchOp, RowData, Subscription } from "../shared/types.ts";
import { Rng } from "./prng.ts";

export class SimClient {
  store: ClientStore;
  online = true;
  constructor(clientID: string, userID: string, sub?: Subscription) {
    this.store = new ClientStore(clientID, userID, sub);
  }
}

export interface PullAudit {
  userID: string;
  sub: Subscription | undefined;
  patch: PatchOp[];
}

export class Sim {
  db = new ServerDB();
  server: SyncServer;
  clients: SimClient[] = [];
  // Every pull response ever sent, for leak auditing.
  onPull?: (audit: PullAudit) => void;

  constructor() {
    this.server = new SyncServer(this.db);
  }

  addClient(clientID: string, userID: string, sub?: Subscription): SimClient {
    const c = new SimClient(clientID, userID, sub);
    this.clients.push(c);
    return c;
  }

  push(c: SimClient): boolean {
    if (!c.online) return false;
    const req = c.store.pushPayload();
    if (!req) return true;
    this.db.applyPush(req.clientID, req.userID, req.mutations);
    return true;
  }

  pull(c: SimClient): boolean {
    if (!c.online) return false;
    const req = c.store.pullPayload();
    const resp = this.server.pull(req);
    this.onPull?.({ userID: req.userID, sub: req.sub, patch: resp.patch });
    c.store.applyPull(resp);
    // Rebase invariant: an unacknowledged optimistic createBoard must stay
    // visible in the local view across every pull until the server acks it.
    for (const m of c.store.pending) {
      if (m.name === "createBoard" && !c.store.get(`board/${(m.args as any).id}`)) {
        throw new Error(`rebase lost optimistic ${m.name} ${(m.args as any).id}`);
      }
    }
    return true;
  }

  // Bring the whole system to quiescence: everyone online, all pending
  // pushed, then one pull each (server state is fixed by then).
  drain(): void {
    for (const c of this.clients) c.online = true;
    for (const c of this.clients) this.push(c);
    for (const c of this.clients) this.pull(c);
  }

  // What the server says this user/subscription should replicate.
  expectedReplica(userID: string, sub?: Subscription): Map<Key, RowData> {
    const out = new Map<Key, RowData>();
    for (const k of visibleMap(this.db, userID, sub).keys()) {
      out.set(k, this.db.rows.get(k)!.data);
    }
    return out;
  }
}

export function mapsEqual(a: Map<Key, RowData>, b: Map<Key, RowData>): boolean {
  if (a.size !== b.size) return false;
  for (const [k, v] of a) {
    const w = b.get(k);
    if (!w || JSON.stringify(v) !== JSON.stringify(w)) return false;
  }
  return true;
}

// ---- random schedule generator ----

export interface ScheduleStats {
  mutations: number;
  pulls: number;
  pushes: number;
  offlineToggles: number;
  permChanges: number;
  adversarial: number;
}

let uid = 0;
const fresh = (p: string) => `${p}${++uid}`;
export const resetUid = () => void (uid = 0);

// One random step against one random client. Mutations are drawn from the
// full mutator surface, including membership changes (permission churn) and
// — when `adversarial` — writes that target boards the user cannot see.
export function randomStep(sim: Sim, rng: Rng, stats: ScheduleStats, adversarial: boolean): void {
  const c = rng.pick(sim.clients);
  const s = c.store;
  const roll = rng.next();

  if (roll < 0.55) {
    stats.mutations++;
    const boards = s.scanPrefix("board/").map(([, v]) => v) as any[];
    const columns = s.scanPrefix("column/").map(([, v]) => v) as any[];
    const cards = s.scanPrefix("card/").map(([, v]) => v) as any[];
    const kind = rng.next();
    if (kind < 0.08 || boards.length === 0) {
      s.mutate("createBoard", { id: fresh("b"), title: fresh("board ") });
    } else if (kind < 0.2 || columns.length === 0) {
      s.mutate("createColumn", {
        id: fresh("col"),
        boardId: rng.pick(boards).id,
        title: fresh("col "),
        order: rng.int(100),
      });
    } else if (kind < 0.45 || cards.length === 0) {
      const col = rng.pick(columns);
      s.mutate("createCard", {
        id: fresh("card"),
        boardId: col.boardId,
        columnId: col.id,
        title: fresh("card "),
        order: rng.int(100),
      });
    } else if (kind < 0.6) {
      s.mutate("moveCard", { id: rng.pick(cards).id, columnId: rng.pick(columns).id, order: rng.int(100) });
    } else if (kind < 0.72) {
      s.mutate("editCard", { id: rng.pick(cards).id, title: fresh("edit ") });
    } else if (kind < 0.8) {
      s.mutate("deleteCard", { id: rng.pick(cards).id });
    } else if (kind < 0.86) {
      stats.permChanges++;
      const users = sim.clients.map((x) => x.store.userID);
      s.mutate("addMember", { boardId: rng.pick(boards).id, userID: rng.pick(users) });
    } else if (kind < 0.92) {
      stats.permChanges++;
      const users = sim.clients.map((x) => x.store.userID);
      s.mutate("removeMember", { boardId: rng.pick(boards).id, userID: rng.pick(users) });
    } else if (kind < 0.96) {
      s.mutate("renameColumn", { id: rng.pick(columns).id, title: fresh("ren ") });
    } else {
      s.mutate("deleteColumn", { id: rng.pick(columns).id });
    }
  } else if (roll < 0.7) {
    stats.pushes++;
    sim.push(c);
  } else if (roll < 0.85) {
    stats.pulls++;
    sim.pull(c);
  } else if (roll < 0.93) {
    stats.offlineToggles++;
    c.online = !c.online;
  } else if (adversarial) {
    // Forge a write against SOME board on the server, visible or not —
    // including boards of OTHER users. The server must deny the invisible
    // ones; none of this may ever cause a foreign row to replicate.
    stats.adversarial++;
    const all = [...sim.db.rows.keys()].filter((k) => k.startsWith("board/"));
    if (all.length > 0) {
      const boardId = rng.pick(all).slice("board/".length);
      const target = rng.pick(["renameBoard", "addMember", "createColumn"]);
      if (target === "renameBoard") s.mutate("renameBoard", { id: boardId, title: "pwned" });
      else if (target === "addMember") s.mutate("addMember", { boardId, userID: s.userID });
      else s.mutate("createColumn", { id: fresh("colx"), boardId, title: "pwned", order: 0 });
    }
  } else {
    stats.pulls++;
    sim.pull(c);
  }
}
