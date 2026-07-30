// Partial replication via Client View Records (CVR).
//
// The server never streams the raw mutation log to clients. Instead, each
// pull (a) computes the set of rows this user may see RIGHT NOW, intersected
// with the client-requested subscription, and (b) diffs it against a stored
// record of exactly what this client was last sent (key -> row version).
//
//   put  <- visible now, and (new to the client OR changed since last sent)
//   del  <- previously sent, no longer visible (deleted OR access revoked
//           OR unsubscribed)
//
// Leak-freedom argument (tested, not just asserted): every `put` is drawn
// from visibleMap(), which applies the permission filter server-side at pull
// time — there is no other code path that emits row data. Revocation
// completeness: any row a client holds is recorded in its CVR, so the pull
// after a revocation necessarily emits a `del` for it.

import type { ServerDB } from "./db.ts";
import {
  SCHEMA_VERSION,
  clone,
  type BoardRow,
  type CardRow,
  type ColumnRow,
  type Key,
  type PatchOp,
  type PullRequest,
  type PullResponse,
  type Subscription,
  type UserID,
} from "../shared/types.ts";

// Rows `userID` is permitted to see, intersected with the subscription.
// This is THE single permission filter for replication.
export function visibleMap(db: ServerDB, userID: UserID, sub?: Subscription): Map<Key, number> {
  const want = sub?.boardIds ? new Set(sub.boardIds) : undefined;
  const boards = new Set<string>();
  const vis = new Map<Key, number>();
  for (const [k, r] of db.rows) {
    if (r.deleted || !k.startsWith("board/")) continue;
    const b = r.data as BoardRow;
    if (b.ownerId !== userID && !b.members.includes(userID)) continue;
    if (want && !want.has(b.id)) continue;
    boards.add(b.id);
    vis.set(k, r.version);
  }
  for (const [k, r] of db.rows) {
    if (r.deleted || k.startsWith("board/")) continue;
    const boardId = (r.data as ColumnRow | CardRow).boardId;
    if (boards.has(boardId)) vis.set(k, r.version);
  }
  return vis;
}

interface CVR {
  cookie: number;
  entries: Map<Key, number>; // exactly what this client holds, key -> version
}

export class SyncServer {
  db: ServerDB;
  private cvrs = new Map<string, CVR>(); // clientID -> CVR
  pullsServed = 0;

  constructor(db: ServerDB) {
    this.db = db;
  }

  pull(req: PullRequest): PullResponse {
    this.pullsServed++;
    let cvr = this.cvrs.get(req.clientID);
    const patch: PatchOp[] = [];

    // Fresh client, cookie mismatch (client lost local state), or a client
    // running a different schema: reset to a full, filtered snapshot. This is
    // also the client-side schema-migration path — see docs/design.md.
    if (!cvr || cvr.cookie !== req.cookie || req.schemaVersion !== SCHEMA_VERSION) {
      cvr = { cookie: req.cookie, entries: new Map() };
      patch.push({ op: "clear" });
    }

    const vis = visibleMap(this.db, req.userID, req.sub);
    for (const [k, ver] of vis) {
      if (cvr.entries.get(k) !== ver) {
        patch.push({ op: "put", key: k, value: clone(this.db.rows.get(k)!.data) });
      }
    }
    for (const k of cvr.entries.keys()) {
      if (!vis.has(k)) patch.push({ op: "del", key: k });
    }

    const cookie = cvr.cookie + 1;
    this.cvrs.set(req.clientID, { cookie, entries: vis });
    return {
      cookie,
      lastMutationID: this.db.lastMutationID.get(req.clientID) ?? 0,
      patch,
    };
  }
}