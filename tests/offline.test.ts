// Offline-first behaviors: queued edits survive going offline AND an app
// restart (persisted store), merge cleanly on reconnect, and are applied
// exactly once even when the client re-pushes the same queue after a crash.

import { expect, test } from "bun:test";
import { ClientStore } from "../client/store.ts";
import { Sim, mapsEqual, resetUid } from "./sim.ts";

test("conflicting offline edits from two clients merge to server order", () => {
  resetUid();
  const sim = new Sim();
  const a = sim.addClient("a", "u1");
  const b = sim.addClient("b", "u1");
  a.store.mutate("createBoard", { id: "B", title: "t" });
  a.store.mutate("createColumn", { id: "C1", boardId: "B", title: "todo", order: 0 });
  a.store.mutate("createColumn", { id: "C2", boardId: "B", title: "doing", order: 1 });
  a.store.mutate("createCard", { id: "K", boardId: "B", columnId: "C1", title: "task", order: 0 });
  sim.push(a);
  sim.pull(a);
  sim.pull(b);

  // Both go offline and move the SAME card to different columns.
  a.online = false;
  b.online = false;
  a.store.mutate("moveCard", { id: "K", columnId: "C2", order: 0 });
  b.store.mutate("deleteCard", { id: "K" });
  // Each sees its own optimistic result while offline.
  expect((a.store.get("card/K") as any).columnId).toBe("C2");
  expect(b.store.get("card/K")).toBeUndefined();

  // Reconnect: a first, then b. Server order = [move, delete] -> card gone.
  a.online = true;
  b.online = true;
  sim.push(a);
  sim.push(b);
  sim.drain();
  expect(a.store.get("card/K")).toBeUndefined();
  expect(b.store.get("card/K")).toBeUndefined();
  expect(mapsEqual(a.store.view, b.store.view)).toBe(true);
});

test("offline queue survives app restart via serialize/restore", () => {
  resetUid();
  const sim = new Sim();
  const a = sim.addClient("a", "u1");
  a.store.mutate("createBoard", { id: "B", title: "t" });
  sim.push(a);
  sim.pull(a);

  a.online = false;
  a.store.mutate("createColumn", { id: "C", boardId: "B", title: "todo", order: 0 });
  a.store.mutate("renameBoard", { id: "B", title: "renamed offline" });

  // App \"restarts\" while offline: state round-trips through JSON.
  const disk = a.store.serialize();
  a.store = ClientStore.restore(disk);
  expect(a.store.pending.length).toBe(2);
  expect((a.store.get("board/B") as any).title).toBe("renamed offline"); // optimistic view rebuilt

  a.online = true;
  sim.push(a);
  sim.pull(a);
  expect(a.store.pending.length).toBe(0);
  expect((sim.db.get("board/B") as any).title).toBe("renamed offline");
  expect(mapsEqual(a.store.view, sim.expectedReplica("u1"))).toBe(true);
});

test("crash-retry double push applies each mutation exactly once", () => {
  resetUid();
  const sim = new Sim();
  const a = sim.addClient("a", "u1");
  a.store.mutate("createBoard", { id: "B", title: "t" });
  a.store.mutate("createColumn", { id: "C", boardId: "B", title: "todo", order: 0 });
  a.store.mutate("createCard", { id: "K", boardId: "B", columnId: "C", title: "once", order: 0 });

  const req = a.store.pushPayload()!;
  // The response to the first push is lost; the client retries the same batch.
  sim.db.applyPush(req.clientID, req.userID, req.mutations);
  sim.db.applyPush(req.clientID, req.userID, req.mutations);

  expect(sim.db.mutationsApplied).toBe(3); // not 6
  sim.pull(a);
  expect(a.store.pending.length).toBe(0);
  expect(a.store.scanPrefix("card/").length).toBe(1);
});

test("denied optimistic write rolls back on next pull (rebase drops it)", () => {
  resetUid();
  const sim = new Sim();
  const owner = sim.addClient("o", "alice");
  const outsider = sim.addClient("x", "mallory");
  owner.store.mutate("createBoard", { id: "B", title: "private" });
  sim.push(owner);
  // mallory somehow guesses the board id and edits it optimistically —
  // her replica does not contain it, so even the optimistic write no-ops.
  outsider.store.mutate("renameBoard", { id: "B", title: "pwned" });
  sim.push(outsider);
  sim.pull(outsider);
  sim.pull(owner);
  expect(outsider.store.pending.length).toBe(0);
  expect((sim.db.get("board/B") as any).title).toBe("private");
  expect((owner.store.get("board/B") as any).title).toBe("private");
  expect(outsider.store.get("board/B")).toBeUndefined();
});