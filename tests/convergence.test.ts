// Convergence property test: over random schedules of concurrent edits,
// offline windows, permission churn and arbitrary push/pull interleavings,
// every client replica converges to exactly the server-side visible state for
// its user once the system quiesces — and a quiescent pull is empty.

import { expect, test } from "bun:test";
import { writeFileSync, mkdirSync } from "node:fs";
import { Sim, mapsEqual, randomStep, resetUid, type ScheduleStats } from "./sim.ts";
import { Rng } from "./prng.ts";

const SCHEDULES = Number(process.env.SCHEDULES ?? 400);

test(`convergence over ${SCHEDULES} random concurrent-edit schedules`, () => {
  const totals: ScheduleStats = { mutations: 0, pulls: 0, pushes: 0, offlineToggles: 0, permChanges: 0, adversarial: 0 };
  let converged = 0;
  let clientReplicasChecked = 0;

  for (let seed = 1; seed <= SCHEDULES; seed++) {
    resetUid();
    const rng = new Rng(seed * 2654435761);
    const sim = new Sim();
    const nClients = 2 + rng.int(4); // 2..5 clients
    const nUsers = 1 + rng.int(nClients); // some users run multiple devices
    for (let i = 0; i < nClients; i++) {
      sim.addClient(`c${i}`, `u${rng.int(nUsers)}`);
    }
    const steps = 40 + rng.int(120);
    const stats: ScheduleStats = { mutations: 0, pulls: 0, pushes: 0, offlineToggles: 0, permChanges: 0, adversarial: 0 };
    for (let i = 0; i < steps; i++) randomStep(sim, rng, stats, false);

    sim.drain();

    for (const c of sim.clients) {
      const expected = sim.expectedReplica(c.store.userID, c.store.sub);
      if (!mapsEqual(c.store.view, expected)) {
        throw new Error(`seed ${seed}: client ${c.store.clientID} (user ${c.store.userID}) diverged from server`);
      }
      expect(c.store.pending.length).toBe(0);
      // Quiescent pull must be a no-op: nothing left to converge.
      const before = c.store.cookie;
      const resp = sim.server.pull(c.store.pullPayload());
      expect(resp.patch.length).toBe(0);
      expect(resp.cookie).toBe(before + 1);
      c.store.applyPull(resp);
      clientReplicasChecked++;
    }
    converged++;
    for (const k of Object.keys(totals) as (keyof ScheduleStats)[]) totals[k] += stats[k];
  }

  expect(converged).toBe(SCHEDULES);

  if (process.env.RESULTS) {
    mkdirSync("results", { recursive: true });
    writeFileSync(
      "results/convergence.json",
      JSON.stringify({ schedules: SCHEDULES, converged, clientReplicasChecked, totals }, null, 2),
    );
  }
});

// Same-key conflict determinism: two clients that concurrently edit the SAME
// field converge to the server push order, on every replica, regardless of
// which client pulls first.
test("concurrent same-field edits resolve by server order on all replicas", () => {
  for (const pushOrder of [
    [0, 1],
    [1, 0],
  ]) {
    resetUid();
    const sim = new Sim();
    const a = sim.addClient("a", "u1");
    const b = sim.addClient("b", "u1");
    a.store.mutate("createBoard", { id: "B", title: "t" });
    a.store.mutate("createColumn", { id: "C", boardId: "B", title: "todo", order: 0 });
    a.store.mutate("createCard", { id: "K", boardId: "B", columnId: "C", title: "orig", order: 0 });
    sim.push(a);
    sim.pull(a);
    sim.pull(b);

    a.store.mutate("editCard", { id: "K", title: "from-a" });
    b.store.mutate("editCard", { id: "K", title: "from-b" });
    const order = pushOrder.map((i) => [a, b][i]!);
    sim.push(order[0]!);
    sim.push(order[1]!);
    sim.drain();

    const winner = order[1] === a ? "from-a" : "from-b";
    for (const c of [a, b]) {
      expect((c.store.get("card/K") as any).title).toBe(winner);
    }
  }
});