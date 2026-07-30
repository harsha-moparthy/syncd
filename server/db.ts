// Server-side store: an in-memory versioned row table plus the
// server-authoritative mutation log bookkeeping (lastMutationID per client).
//
// Every write bumps a global version counter and stamps the row with it.
// Deletes are tombstones (kept so nothing silently disappears from the delta
// computation), but tombstoned rows are invisible to reads and to pulls: the
// CVR diff turns their absence into `del` patch ops.

import { MutationDenied, mutators, type Tx } from "../shared/mutators.ts";
import type { Key, Mutation, RowData, UserID } from "../shared/types.ts";

export interface StoredRow {
  data: RowData;
  version: number;
  deleted: boolean;
}

export class ServerDB {
  version = 0;
  rows = new Map<Key, StoredRow>();
  lastMutationID = new Map<string, number>(); // clientID -> seq
  mutationsApplied = 0;
  mutationsDenied = 0;

  get(k: Key): RowData | undefined {
    const r = this.rows.get(k);
    return r && !r.deleted ? r.data : undefined;
  }

  private tx(userID: UserID): Tx {
    const db = this;
    return {
      userID,
      authoritative: true,
      get: (k) => db.get(k),
      put(k, value) {
        db.version++;
        db.rows.set(k, { data: value, version: db.version, deleted: false });
      },
      del(k) {
        const r = db.rows.get(k);
        if (!r || r.deleted) return;
        db.version++;
        db.rows.set(k, { data: r.data, version: db.version, deleted: true });
      },
      scanPrefix(prefix) {
        const out: Array<[Key, RowData]> = [];
        for (const [k, r] of db.rows) {
          if (!r.deleted && k.startsWith(prefix)) out.push([k, r.data]);
        }
        return out;
      },
    };
  }

  // Applies a batch of client mutations in server order. Exactly-once per
  // seq: duplicates (seq <= lastMutationID) are skipped, gaps are refused.
  // A MutationDenied still ADVANCES lastMutationID: the client learns its
  // optimistic write was rejected and rolls it back on the next rebase.
  applyPush(clientID: string, userID: UserID, muts: Mutation[]): { lastMutationID: number; changed: boolean } {
    let last = this.lastMutationID.get(clientID) ?? 0;
    const before = this.version;
    for (const m of muts) {
      if (m.seq <= last) continue; // duplicate delivery (retry): drop
      if (m.seq > last + 1) break; // gap: refuse to reorder, wait for retry
      const fn = mutators[m.name];
      if (fn) {
        try {
          fn(this.tx(userID), m.args);
          this.mutationsApplied++;
        } catch (e) {
          if (!(e instanceof MutationDenied)) throw e;
          this.mutationsDenied++;
        }
      }
      last = m.seq;
    }
    this.lastMutationID.set(clientID, last);
    return { lastMutationID: last, changed: this.version !== before };
  }
}