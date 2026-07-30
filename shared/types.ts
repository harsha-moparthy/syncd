// Shared protocol and data-model types for the sync engine.
// The same types are used by the server, the TypeScript client store,
// the property-test harness, and the kanban demo.

export type UserID = string;
export type Table = "board" | "column" | "card";
export type Key = string; // `${table}/${id}`

export const key = (t: Table, id: string): Key => `${t}/${id}`;
export const tableOf = (k: Key): Table => k.split("/", 1)[0] as Table;

export interface BoardRow {
  id: string;
  title: string;
  ownerId: UserID;
  members: UserID[]; // always includes ownerId
}
export interface ColumnRow {
  id: string;
  boardId: string;
  title: string;
  order: number;
}
export interface CardRow {
  id: string;
  boardId: string;
  columnId: string;
  title: string;
  order: number;
}
export type RowData = BoardRow | ColumnRow | CardRow;

// ---- mutations (client -> server, server-authoritative order) ----

export interface Mutation {
  seq: number; // per-client, contiguous, starts at 1
  name: string;
  args: unknown;
}

export interface PushRequest {
  clientID: string;
  userID: string;
  mutations: Mutation[]; // ordered by seq
}
export interface PushResponse {
  lastMutationID: number;
}

// ---- pull (partial replica sync via CVR diff) ----

// Partial-replication subscription. `boardIds` narrows the replica to a
// subset of boards; permissions are ALWAYS intersected on top, server-side.
export interface Subscription {
  boardIds?: string[];
}

export interface PullRequest {
  clientID: string;
  userID: string;
  cookie: number; // last cookie the client received; 0 = fresh client
  schemaVersion: number;
  sub?: Subscription;
}

export type PatchOp =
  | { op: "clear" }
  | { op: "put"; key: Key; value: RowData }
  | { op: "del"; key: Key };

export interface PullResponse {
  cookie: number;
  lastMutationID: number; // per requesting client, for pending-queue pruning
  patch: PatchOp[];
}

export const SCHEMA_VERSION = 1;

export function clone<T>(v: T): T {
  return structuredClone(v);
}