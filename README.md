# syncd

A local-first sync engine — server-authoritative mutation log with client
rebase and **permission-scoped partial replication** — in ~1.8k lines of
zero-runtime-dependency TypeScript. The claims are property-tested, not
asserted:

- **Convergence**: 400 random concurrent-edit schedules (22,451 mutations,
  offline windows, membership churn, arbitrary push/pull interleavings) —
  **400/400 replicas converge byte-for-byte** to the server-computed visible
  state, and a quiescent pull is always empty.
- **Zero leaks**: 300 adversarial schedules with permission churn and 2,567
  forged mutations against foreign boards — **11,144 replicated rows audited
  against an independent permission oracle, 0 leaks**, and revoking a member
  provably removes every row of the board from their replica on the next pull.
- **Offline**: conflicting offline edits merge to server order; the pending
  queue survives an app restart; a crash-retry double push applies **exactly
  once**.
- **Latency**: mutate on client A -> visible on client B (HTTP push + SSE
  poke + pull, localhost): **p50 10.6ms / p95 18.4ms / p99 29.1ms** (n=300).
- **Backpressure**: 100 connected clients under a 60-mutation burst: poke
  coalescing + jitter + per-client token buckets cut server traffic
  **3232 -> 707 pokes (4.6x) and 2272 -> 510 pulls (4.5x)** and converge the
  fleet **1.7x faster** (1315ms -> 765ms). A full-fleet reconnect after an offline
  burst costs exactly **one pull per client** (CVR sends the net delta,
  never the log).

Everything regenerates with `bash scripts/run_all.sh`; the property suites
run in CI on every push.

![two users converging on the kanban demo](docs/kanban.png)

## Why this design

Linear-style local-first: reads never touch the network (the UI reads a local
replica), writes apply optimistically and sync in the background. The engine
is a **server-authoritative mutation log with client rebase** (the
Linear/Replicache/Zero model) rather than a CRDT store — the deciding factor
is that per-user visibility needs an authority anyway: revocation must
actually *remove* rows from replicas, and "the server said no" has no CRDT
analogue. The full argument, including what CRDTs would have bought and cost,
is in [docs/design.md](docs/design.md).

```
client                                server
  view = rebase(pending, snapshot)      rows: key -> {data, version, deleted}
  mutate() ── optimistic, instant       lastMutationID per client (dedup)
     │ push {clientID, seq, name, args}   │ apply in arrival order,
     ▼                                    ▼ permission checks throw -> skip
  pull {cookie, sub} ◀────────────── CVR diff: visibleMap(user, sub)
  patch: put/del/clear                    vs what this client holds
  prune acked pending, replay rest      poke (SSE, coalesced): "sync soon"
```

The same mutator code runs three ways — optimistically on the client,
authoritatively on the server, and as the rebase replayer — so conflict
semantics ("move of a deleted card is a no-op", "only the owner edits
membership") are ordinary application `if`s, written once.

**Partial replication** uses client view records (CVR): each pull computes
the permission-filtered visible set server-side and diffs it against exactly
what this client was last sent. `put`s can only come from the visible set;
anything the client holds that is no longer visible (deleted, revoked,
unsubscribed) becomes a `del`. Subscriptions (`{boardIds: [...]}`) narrow the
replica further and are enforced server-side, never by client goodwill.

## Results

### Convergence property suite ([results/convergence.json](results/convergence.json))

| schedules | clients | mutations | offline toggles | membership changes | converged |
|---|---|---|---|---|---|
| 400 | 2-5 (multi-device users) | 22,451 | 3,321 | 1,993 | **400/400, 1,422 replicas checked** |

### Zero-leak suite ([results/leaks.json](results/leaks.json), runs in CI)

| schedules | forged foreign-board writes | rows audited | pulls audited | leaks |
|---|---|---|---|---|
| 300 | 2,567 | 11,144 | 4,400 | **0** |

Every `put` in every pull response is checked against a permission oracle
written independently of the sync path, at the instant it was sent.

### Suite validation by mutation testing

A test suite that never fails proves nothing, so the engine was deliberately
broken four ways:

| seeded bug | caught by |
|---|---|
| revocation `del`s disabled | zero-leak + convergence (4 tests) |
| rebase replay of pending disabled | rebase-liveness invariant + restart test (3 tests) |
| permission filter removed from replication | zero-leak, via the independent oracle |
| push dedup removed | exactly-once crash-retry test |

### Sync latency ([results/latency.json](results/latency.json))

Client A `mutate()` -> row visible in client B's view, over real HTTP +
SSE on localhost, n=300: **p50 10.6ms, p95 18.4ms, p99 29.1ms, max 47.3ms**.

### Reconnect storms ([results/storm.json](results/storm.json))

100 clients, 60-mutation write burst while connected:

| config | pokes | pulls served | burst -> fleet converged |
|---|---|---|---|
| naive (no coalescing / limit / jitter) | 3,232 | 2,272 | 1,315ms |
| protected (25ms coalesce + token bucket + jitter) | **707** | **510** | **765ms** |

Full-fleet simultaneous reconnect after missing a 60-mutation burst: 100-105
pulls total (~one per client), all converged in under 150ms, in both configs — a
reconnect never replays history, it fetches the CVR-diffed net delta.

## Kanban demo (offline mode included)

```
bun install
bun run build:demo
bun run serve          # http://localhost:8484
```

Open two windows as different users (`?user=alice`, `?user=bob`). Toggle
“work offline”, keep editing — edits queue in the local replica (persisted to
localStorage, they survive a tab restart) — then reconnect and watch them
rebase and converge. `?user=mallory` demonstrates the other half: she gets an
empty replica because the server never replicates rows she cannot see.

## Run everything

```
bun install
bun x tsc --noEmit          # typecheck
bun test                    # property suites (CI size: 400 + 300 schedules)
bash scripts/run_all.sh     # regenerate all results/ artifacts
```

## Layout

```
shared/    protocol types + the mutators (run on client AND server)
server/    versioned row store, mutation log, CVR pull, HTTP/SSE server
client/    ClientStore (snapshot + pending + rebase), HTTP connector
tests/     deterministic sim harness + convergence / leak / offline suites
bench/     latency + reconnect-storm benches (real HTTP)
demo/      kanban board on the engine
docs/      design.md — CRDT-vs-log argument, CVR correctness, backpressure
```

## Honest limitations

- In-memory server store; durability is out of scope (the interesting parts
  here are the replication protocol and its proofs, not disk formats).
- Poke fan-out is broadcast (any change pokes all listeners); production
  would scope pokes to affected users. Pokes are hints only — correctness
  never depends on them.
- `visibleMap` scans all rows per pull (fine at demo scale); an indexed
  implementation would keep per-board key sets.
- Toy auth: the user is a request field. Real auth is orthogonal to the
  replication problem this project is about.
