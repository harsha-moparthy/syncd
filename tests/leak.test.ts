// Zero-leak suite (runs in CI): permission-scoped subscriptions must NEVER
// replicate a row the user is not permitted to see — under random permission
// churn, adversarial forged mutations, offline windows, and subscription
// narrowing. Three invariants are audited:
//
//  A. Every `put` in every pull response is permitted for that user AT THAT
//     INSTANT (recomputed independently of the sync path), and within the
//     requested subscription.
//  B. After revocation + one pull, no row of the revoked board remains in the
//     client snapshot (revocation completeness).
//  C. At quiescence, every client snapshot is a subset of its permitted set.

import { expect, test } from "bun:test";
import { writeFileSync, mkdirSync } from "node:fs";
import { Sim, mapsEqual, randomStep, resetUid, type ScheduleStats } from "./sim.ts";
import { Rng } from "./prng.ts";
import type { BoardRow } from "../shared/types.ts";
import type { ServerDB } from "../server/db.ts";

// Independent permission oracle: written directly against the raw row table,
// sharing NO code with the replication path it audits.
function oraclePermitted(db: ServerDB, userID: string): Set<string> {
  const myBoards = new Set<string>();
  for (const [k, r] of db.rows) {
    if (r.deleted || !k.startsWith("board/")) continue;
    const b = r.data as BoardRow;
    if (b.ownerId === userID || b.members.includes(userID)) myBoards.add(b.id);
  }
  const ok = new Set<string>();
  for (const [k, r] of db.rows) {
    if (r.deleted) continue;
    if (k.startsWith("board/")) {
      if (myBoards.has(k.slice(6))) ok.add(k);
    } else if (myBoards.has((r.data as any).boardId)) ok.add(k);
  }
  return ok;
}

const SCHEDULES = Number(process.env.LEAK_SCHEDULES ?? 300);

test(`zero-leak over ${SCHEDULES} adversarial schedules with permission churn`, () => {
  let putsAudited = 0;
  let pullsAudited = 0;
  let leaks = 0;
  const totals: ScheduleStats = { mutations: 0, pulls: 0, pushes: 0, offlineToggles: 0, permChanges: 0, adversarial: 0 };

  for (let seed = 1; seed <= SCHEDULES; seed++) {
    resetUid();
    const rng = new Rng(seed * 0x9e3779b9);
    const sim = new Sim();
    const nClients = 3 + rng.int(3);
    for (let i = 0; i < nClients; i++) sim.addClient(`c${i}`, `u${i}`); // distinct users
    sim.onPull = (audit) => {
      pullsAudited++;
      // Invariant A: recompute permission truth with the independent oracle.
      const permitted = oraclePermitted(sim.db, audit.userID);
      const requested = audit.sub?.boardIds ? new Set(audit.sub.boardIds) : undefined;
      for (const op of audit.patch) {
        if (op.op !== "put") continue;
        putsAudited++;
        if (!permitted.has(op.key)) leaks++;
        if (requested) {
          const boardId = op.key.startsWith("board/")
            ? op.key.slice("board/".length)
            : (op.value as any).boardId;
          if (!requested.has(boardId)) leaks++;
        }
      }
    };

    const steps = 60 + rng.int(120);
    const stats: ScheduleStats = { mutations: 0, pulls: 0, pushes: 0, offlineToggles: 0, permChanges: 0, adversarial: 0 };
    for (let i = 0; i < steps; i++) {
      randomStep(sim, rng, stats, true); // adversarial forged writes ON
      // Occasionally narrow a random client to a random subset of boards.
      if (rng.chance(0.02)) {
        const c = rng.pick(sim.clients);
        const all = [...sim.db.rows.keys()].filter((k) => k.startsWith("board/")).map((k) => k.slice(6));
        c.store.sub = all.length > 0 && rng.chance(0.7) ? { boardIds: all.filter(() => rng.chance(0.5)) } : undefined;
      }
    }

    sim.drain();

    // Invariant C: quiescent snapshots contain only permitted rows.
    for (const c of sim.clients) {
      const permitted = oraclePermitted(sim.db, c.store.userID);
      for (const k of c.store.snapshot.keys()) {
        if (!permitted.has(k)) leaks++;
      }
      expect(mapsEqual(c.store.view, sim.expectedReplica(c.store.userID, c.store.sub))).toBe(true);
    }
    for (const k of Object.keys(totals) as (keyof ScheduleStats)[]) totals[k] += stats[k];
  }

  expect(leaks).toBe(0);

  if (process.env.RESULTS) {
    mkdirSync("results", { recursive: true });
    writeFileSync(
      "results/leaks.json",
      JSON.stringify({ schedules: SCHEDULES, pullsAudited, putsAudited, leaks, totals }, null, 2),
    );
  }
});

// Invariant B, deterministically: revoke access mid-flight and prove the
// next pull removes every row of that board from the replica — even rows the
// revoked user itself created.
test("revocation completeness: removed member loses every row of the board on next pull", () => {
  resetUid();
  const sim = new Sim();
  const owner = sim.addClient("o", "alice");
  const guest = sim.addClient("g", "bob");

  owner.store.mutate("createBoard", { id: "B", title: "roadmap" });
  owner.store.mutate("addMember", { boardId: "B", userID: "bob" });
  owner.store.mutate("createColumn", { id: "C", boardId: "B", title: "todo", order: 0 });
  sim.push(owner);
  sim.pull(guest);
  guest.store.mutate("createCard", { id: "K", boardId: "B", columnId: "C", title: "bob card", order: 0 });
  sim.push(guest);
  sim.pull(guest);
  expect(guest.store.get("card/K")).toBeDefined();

  owner.store.mutate("removeMember", { boardId: "B", userID: "bob" });
  sim.push(owner);
  sim.pull(guest);

  expect(guest.store.scanPrefix("board/").length).toBe(0);
  expect(guest.store.scanPrefix("column/").length).toBe(0);
  expect(guest.store.scanPrefix("card/").length).toBe(0);
  // ...and bob writing into the board after revocation is denied server-side.
  guest.store.mutate("createCard", { id: "K2", boardId: "B", columnId: "C", title: "sneak", order: 0 });
  sim.push(guest);
  sim.pull(guest);
  expect(sim.db.get("card/K2")).toBeUndefined();
  expect(guest.store.get("card/K2")).toBeUndefined(); // rolled back locally too
  // owner never sees it either
  sim.pull(owner);
  expect(owner.store.get("card/K2")).toBeUndefined();
});

// Subscription narrowing is enforced server-side, not by client goodwill:
// a permitted-but-unsubscribed board never replicates, and un-narrowing
// brings it back.
test("subscription narrowing filters server-side and is reversible", () => {
  resetUid();
  const sim = new Sim();
  const a = sim.addClient("a", "u");
  a.store.mutate("createBoard", { id: "B1", title: "one" });
  a.store.mutate("createBoard", { id: "B2", title: "two" });
  sim.push(a);

  a.store.sub = { boardIds: ["B1"] };
  sim.pull(a);
  expect(a.store.get("board/B1")).toBeDefined();
  expect(a.store.get("board/B2")).toBeUndefined();

  a.store.sub = undefined;
  sim.pull(a);
  expect(a.store.get("board/B2")).toBeDefined();
});