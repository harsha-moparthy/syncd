// Kanban demo over the sync engine. State lives in the ClientStore (a
// local-first replica persisted to localStorage); the UI is a dumb render of
// store.view. Offline mode just disconnects the connector: every edit keeps
// working instantly against the local replica and rebases on reconnect.

import { ClientStore } from "../../client/store.ts";
import { Connector } from "../../client/connector.ts";
import type { CardRow, ColumnRow } from "../../shared/types.ts";

const params = new URLSearchParams(location.search);
const userSel = document.getElementById("user") as HTMLSelectElement;
userSel.value = params.get("user") ?? "alice";
const user = userSel.value;
userSel.onchange = () => location.assign(`?user=${userSel.value}`);

const diskKey = `syncd-${user}`;
const saved = localStorage.getItem(diskKey);
const store = saved ? ClientStore.restore(saved) : new ClientStore(`web-${user}-${Math.random().toString(36).slice(2, 8)}`, user);
const conn = new Connector(location.origin, store, {
  onStatus: (s) => {
    const el = document.getElementById("status")!;
    el.textContent = s;
    el.classList.toggle("off", s !== "online");
  },
});

const offlineBox = document.getElementById("offline") as HTMLInputElement;
offlineBox.onchange = () => (offlineBox.checked ? conn.disconnect() : void conn.connect());

function seed() {
  if (user !== "alice" || store.scanPrefix("board/").length > 0) return;
  store.mutate("createBoard", { id: "demo", title: "demo board" });
  store.mutate("addMember", { boardId: "demo", userID: "bob" });
  for (const [i, t] of ["Todo", "Doing", "Done"].entries()) {
    store.mutate("createColumn", { id: `col-${t.toLowerCase()}`, boardId: "demo", title: t, order: i });
  }
  const samples: Array<[string, string]> = [
    ["col-todo", "write design doc"],
    ["col-todo", "leak-test the CVR diff"],
    ["col-doing", "rebase pending mutations"],
    ["col-done", "ship the mutation log"],
  ];
  for (const [i, [colId, title]] of samples.entries()) {
    store.mutate("createCard", { id: `seed-${i}`, boardId: "demo", columnId: colId, title, order: i });
  }
}

function render() {
  localStorage.setItem(diskKey, store.serialize());
  document.getElementById("pending")!.textContent = `${store.pending.length} pending`;
  const root = document.getElementById("board")!;
  root.innerHTML = "";
  const cols = (store.scanPrefix("column/").map(([, v]) => v) as ColumnRow[]).sort((a, b) => a.order - b.order);
  const cards = store.scanPrefix("card/").map(([, v]) => v) as CardRow[];
  for (const col of cols) {
    const el = document.createElement("div");
    el.className = "col";
    const h = document.createElement("h2");
    h.textContent = col.title;
    el.appendChild(h);
    for (const card of cards.filter((c) => c.columnId === col.id).sort((a, b) => a.order - b.order)) {
      const cd = document.createElement("div");
      cd.className = "card";
      const t = document.createElement("div");
      t.className = "t";
      t.textContent = card.title;
      cd.appendChild(t);
      const mk = (label: string, fn: () => void) => {
        const b = document.createElement("button");
        b.textContent = label;
        b.onclick = fn;
        cd.appendChild(b);
        cd.append(" ");
      };
      const idx = cols.findIndex((c) => c.id === col.id);
      if (idx > 0) mk("◀", () => store.mutate("moveCard", { id: card.id, columnId: cols[idx - 1]!.id, order: Date.now() }));
      if (idx < cols.length - 1) mk("▶", () => store.mutate("moveCard", { id: card.id, columnId: cols[idx + 1]!.id, order: Date.now() }));
      mk("edit", () => {
        const title = prompt("title", card.title);
        if (title) store.mutate("editCard", { id: card.id, title });
      });
      mk("✕", () => store.mutate("deleteCard", { id: card.id }));
      el.appendChild(cd);
    }
    const add = document.createElement("div");
    add.className = "add";
    const input = document.createElement("input");
    input.type = "text";
    input.placeholder = "add a card…";
    const btn = document.createElement("button");
    btn.textContent = "+";
    btn.onclick = () => {
      if (!input.value.trim()) return;
      store.mutate("createCard", {
        id: `c-${Date.now()}-${Math.random().toString(36).slice(2, 6)}`,
        boardId: col.boardId,
        columnId: col.id,
        title: input.value.trim(),
        order: Date.now(),
      });
      input.value = "";
    };
    add.append(input, btn);
    el.appendChild(add);
    root.appendChild(el);
  }
  if (cols.length === 0) {
    const p = document.createElement("p");
    p.style.padding = "16px";
    p.textContent = user === "mallory" ? "No boards are shared with you. (That is the point.)" : "Waiting for the board to sync…";
    root.appendChild(p);
  }
}

store.onChange(render);
await conn.connect();
seed();
render();
