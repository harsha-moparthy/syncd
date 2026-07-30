// Shared mutators: the SAME code runs optimistically on the client (over its
// partial replica) and authoritatively on the server (over the full store).
//
// Rules that make rebase safe:
//  - Mutators are deterministic given (tx state, args, userID).
//  - On the SERVER a permission failure throws MutationDenied: the mutation is
//    skipped but its seq is still acknowledged, so the client rolls the
//    optimistic effect back on the next pull-and-rebase.
//  - On the CLIENT a missing referenced row is NOT an error (the replica is
//    partial); the mutator no-ops and the server decides authoritatively.
//  - Structural conflicts (target row deleted concurrently, column moved to a
//    different board, ...) resolve as no-ops rather than errors, so replaying
//    a pending mutation on a newer snapshot never crashes the rebase.

import {
  key,
  type BoardRow,
  type CardRow,
  type ColumnRow,
  type Key,
  type RowData,
  type UserID,
} from "./types.ts";

export class MutationDenied extends Error {}

export interface Tx {
  readonly userID: UserID;
  readonly authoritative: boolean; // true on the server
  get(k: Key): RowData | undefined;
  put(k: Key, value: RowData): void;
  del(k: Key): void;
  scanPrefix(prefix: string): Array<[Key, RowData]>;
}

function board(tx: Tx, boardId: string): BoardRow | undefined {
  return tx.get(key("board", boardId)) as BoardRow | undefined;
}

function isMember(b: BoardRow, u: UserID): boolean {
  return b.ownerId === u || b.members.includes(u);
}

// Returns the board if the caller may write to it. On the server, an
// unknown board or a non-member caller is a hard denial. On the client the
// board may simply be outside the replica: no-op (undefined).
function requireMember(tx: Tx, boardId: string): BoardRow | undefined {
  const b = board(tx, boardId);
  if (!b) {
    if (tx.authoritative) throw new MutationDenied(`no such board ${boardId}`);
    return undefined;
  }
  if (!isMember(b, tx.userID)) {
    if (tx.authoritative) throw new MutationDenied(`${tx.userID} not a member of ${boardId}`);
    return undefined;
  }
  return b;
}

function requireOwner(tx: Tx, boardId: string): BoardRow | undefined {
  const b = board(tx, boardId);
  if (!b) {
    if (tx.authoritative) throw new MutationDenied(`no such board ${boardId}`);
    return undefined;
  }
  if (b.ownerId !== tx.userID) {
    if (tx.authoritative) throw new MutationDenied(`${tx.userID} does not own ${boardId}`);
    return undefined;
  }
  return b;
}

export type MutatorFn = (tx: Tx, args: any) => void;

export const mutators: Record<string, MutatorFn> = {
  createBoard(tx, args: { id: string; title: string }) {
    if (tx.get(key("board", args.id))) return; // idempotent
    const b: BoardRow = {
      id: args.id,
      title: args.title,
      ownerId: tx.userID,
      members: [tx.userID],
    };
    tx.put(key("board", args.id), b);
  },

  renameBoard(tx, args: { id: string; title: string }) {
    const b = requireMember(tx, args.id);
    if (!b) return;
    tx.put(key("board", b.id), { ...b, title: args.title });
  },

  deleteBoard(tx, args: { id: string }) {
    const b = requireOwner(tx, args.id);
    if (!b) return;
    for (const [k, v] of tx.scanPrefix("card/")) {
      if ((v as CardRow).boardId === b.id) tx.del(k);
    }
    for (const [k, v] of tx.scanPrefix("column/")) {
      if ((v as ColumnRow).boardId === b.id) tx.del(k);
    }
    tx.del(key("board", b.id));
  },

  addMember(tx, args: { boardId: string; userID: UserID }) {
    const b = requireOwner(tx, args.boardId);
    if (!b) return;
    if (b.members.includes(args.userID)) return;
    tx.put(key("board", b.id), { ...b, members: [...b.members, args.userID] });
  },

  removeMember(tx, args: { boardId: string; userID: UserID }) {
    const b = requireOwner(tx, args.boardId);
    if (!b) return;
    if (args.userID === b.ownerId) return; // owner cannot be removed
    if (!b.members.includes(args.userID)) return;
    tx.put(key("board", b.id), {
      ...b,
      members: b.members.filter((m) => m !== args.userID),
    });
  },

  createColumn(tx, args: { id: string; boardId: string; title: string; order: number }) {
    const b = requireMember(tx, args.boardId);
    if (!b) return;
    if (tx.get(key("column", args.id))) return; // idempotent
    const c: ColumnRow = { id: args.id, boardId: b.id, title: args.title, order: args.order };
    tx.put(key("column", args.id), c);
  },

  renameColumn(tx, args: { id: string; title: string }) {
    const col = tx.get(key("column", args.id)) as ColumnRow | undefined;
    if (!col) return; // deleted concurrently or outside replica: no-op
    if (!requireMember(tx, col.boardId)) return;
    tx.put(key("column", col.id), { ...col, title: args.title });
  },

  deleteColumn(tx, args: { id: string }) {
    const col = tx.get(key("column", args.id)) as ColumnRow | undefined;
    if (!col) return;
    if (!requireMember(tx, col.boardId)) return;
    for (const [k, v] of tx.scanPrefix("card/")) {
      if ((v as CardRow).columnId === col.id) tx.del(k);
    }
    tx.del(key("column", col.id));
  },

  createCard(tx, args: { id: string; boardId: string; columnId: string; title: string; order: number }) {
    const b = requireMember(tx, args.boardId);
    if (!b) return;
    const col = tx.get(key("column", args.columnId)) as ColumnRow | undefined;
    if (!col || col.boardId !== b.id) return; // column vanished: no-op
    if (tx.get(key("card", args.id))) return; // idempotent
    const c: CardRow = {
      id: args.id,
      boardId: b.id,
      columnId: col.id,
      title: args.title,
      order: args.order,
    };
    tx.put(key("card", args.id), c);
  },

  moveCard(tx, args: { id: string; columnId: string; order: number }) {
    const card = tx.get(key("card", args.id)) as CardRow | undefined;
    if (!card) return; // deleted concurrently: no-op
    if (!requireMember(tx, card.boardId)) return;
    const col = tx.get(key("column", args.columnId)) as ColumnRow | undefined;
    if (!col || col.boardId !== card.boardId) return; // cross-board move: no-op
    tx.put(key("card", card.id), { ...card, columnId: col.id, order: args.order });
  },

  editCard(tx, args: { id: string; title: string }) {
    const card = tx.get(key("card", args.id)) as CardRow | undefined;
    if (!card) return;
    if (!requireMember(tx, card.boardId)) return;
    tx.put(key("card", card.id), { ...card, title: args.title });
  },

  deleteCard(tx, args: { id: string }) {
    const card = tx.get(key("card", args.id)) as CardRow | undefined;
    if (!card) return;
    if (!requireMember(tx, card.boardId)) return;
    tx.del(key("card", card.id));
  },
};