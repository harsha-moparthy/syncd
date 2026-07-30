# Design

## Why a server-authoritative mutation log, not a CRDT store

The spec allows either. This engine uses the Linear/Replicache/Zero model —
a server-authoritative mutation log with client rebase — for three reasons:

1. **Permissions need an authority anyway.** The hard requirement here is not
   convergence, it is *permission-scoped partial replication*: each client may
   hold only rows it is allowed to see, and revocation must actually remove
   data from replicas. A pure CRDT model has no single place to enforce that;
   the moment you add a server that filters what replicates (as every
   production "CRDT" product does), you have re-introduced an authority — so
   let it also order mutations and collect the simplicity payoff.
2. **Conflict semantics live in ordinary application code.** A mutator is a
   deterministic function that runs twice: optimistically on the client
   replica, authoritatively on the server. "Move to a deleted card is a
   no-op", "only the owner can remove members" are one `if` each — not a
   bespoke merge lattice per field. CRDTs buy you convergence for free but
   make every non-commutative business rule (permission checks, cross-row
   invariants like "a card belongs to a column of the same board") painful.
3. **Rollback of unauthorized writes falls out.** A denied mutation still
   advances `lastMutationID`; the client prunes it on the next pull and the
   rebase makes its optimistic effect vanish. There is no CRDT analogue of
   "the server said no" that does not amount to server authority.

The cost is that offline peers cannot merge peer-to-peer without the server.
For a product with per-user visibility (kanban, issue tracker, CRM) that is a
non-feature: replicas *must not* gossip rows to each other anyway.

Convergence here is a *theorem about the protocol shape* — every replica is
`rebase(pending, snapshot(server prefix))`, and snapshots of the same prefix
are equal — but implementations drift from theorems, so it is enforced by
property tests over random schedules instead of by assertion.

## State model

```
server:  rows: key -> {data, version, deleted}     (version = global counter)
         lastMutationID: clientID -> seq           (exactly-once per client)
         CVR: clientID -> {cookie, key -> version} (what this client holds)

client:  snapshot: key -> data     (last confirmed partial replica)
         pending:  [mutation]      (unacked, seq-ordered)
         view:     rebase(pending onto snapshot)   (what the UI reads)
```

### Push

`POST /push {clientID, userID, mutations[]}`. Mutations apply in server
arrival order. `seq <= lastMutationID` is a duplicate (crash-retry) and is
dropped — this is what makes re-pushing the whole queue after a restart safe.
A gap (`seq > last+1`) refuses to apply out of order. Permission failures
throw `MutationDenied`, are counted, and still consume the seq.

### Pull: CVR-diffed partial replication

Each pull computes `visibleMap(user, subscription)` — the permission filter —
and diffs it against the client view record:

```
put <- visible now  AND  version != what the client holds
del <- held by client AND no longer visible
       (row deleted | membership revoked | unsubscribed)
```

Leak-freedom is structural: `put`s are drawn *only* from `visibleMap`, which
is the single permission filter, evaluated server-side at pull time. There is
no second code path that emits row data. Revocation completeness is
structural too: everything a client holds is in its CVR, so a row leaving the
visible set necessarily produces a `del` on the next pull. The test suite
still audits both with an independently written permission oracle, because
"structural" arguments have a way of decaying under refactoring.

A cookie mismatch (client lost state) or a schema-version mismatch resets the
CVR and replays a full filtered snapshot (`clear` + puts). Client-side schema
migration is therefore "bump `SCHEMA_VERSION`, reconnect, refetch" — pending
mutations survive because they rebase onto the fresh snapshot.

### Rebase

`view = clone(snapshot); for m in pending: mutators[m.name](view, m.args)`.

Mutators never throw on the client: missing rows (partial replica), deleted
targets, and cross-board moves are no-ops. That single discipline is what
lets one codebase serve as optimistic executor, authoritative executor, and
rebase replayer.

## Reconnect backpressure

Two server-side mechanisms and one client-side:

- **Poke coalescing**: pokes are "sync soon" hints carrying no data, so any
  number of pushes inside a 25ms window collapse into one poke per listener.
  Measured (100 clients, 60-mutation burst): 3232 pokes / 2272 pulls naive
  vs 707 pokes / 510 pulls protected, and the fleet converges 1.7x faster
  because the server is not busy serving redundant pulls.
- **Per-client token bucket on /pull** (burst 5, 10/s refill): a hot or
  buggy client gets 429 + retry-after-ms instead of a server seizure.
- **Client jitter + single-flight**: at most one pull in the air, scheduled
  with random jitter so a fleet reconnecting together does not synchronize
  into pull waves.

A full-fleet reconnect after an offline write burst costs exactly one pull
per client regardless of how many mutations were missed — the CVR diff sends
the net delta, never the log.

## What the property tests actually check

- **Convergence** (400 random schedules): random interleavings of mutations
  (including membership churn), pushes, pulls, offline windows across 2-5
  clients / 1-N users; at quiescence every replica equals the server-computed
  visible state for its user, byte for byte, and one more pull is empty.
- **Rebase liveness** (every simulated pull): an unacked optimistic create
  stays visible across pulls until acked.
- **Zero-leak** (300 adversarial schedules): every `put` ever sent is checked
  against an independent permission oracle at that instant; forged mutations
  against foreign boards are injected throughout; quiescent replicas are
  subsets of the permitted set. Plus deterministic revocation-completeness
  and subscription-narrowing tests.
- **Offline** : conflicting offline edits merge to server order; the queue
  survives an app restart (serialize/restore); a crash-retry double push
  applies exactly once.

The suites were validated by mutation testing: disabling revocation `del`s,
disabling rebase replay, removing the permission filter, and removing push
dedup each make the corresponding suite fail (see README).
