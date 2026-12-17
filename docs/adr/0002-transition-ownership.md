# ADR-0002: Ownership of State Transitions

## Status

Accepted. Refines ADR-0001; does not replace it.

## Context

ADR-0001 chose PostgreSQL as the authoritative source of workflow execution
state and ruled out Temporal-style deterministic replay. The implementation
that followed honoured the first half of that decision for *ownership* — claims,
leases, fencing tokens and expiry recovery all live in SQL functions operating on
database time — but left the ownership of *transitions* unstated.

The result was two independent implementations of one state machine:

- `flow-domain` encodes the legal edges in `ActivityState::can_transition_to`
  and `WorkflowState::can_transition_to`, exercised by unit and property tests;
- `db/migrations/0001_init.sql` encodes them implicitly, in the `WHERE`
  predicates of `claim_activity`, `heartbeat_activity`, `finish_activity`,
  `recover_expired` and `release_due_retries`, plus a column `CHECK` that
  constrains the set of *values* but says nothing about edges.

Only the SQL half ever executed. `flow-storage-pg` and `flow-worker` import the
identifier newtypes, `Attempt`, `ActivityState` and `ActivityOutcome`; nothing
outside `flow-domain` constructs the `Activity`, `Workflow` or `Lease` entities
or calls their transition methods. The Rust state machine was a specification
that nothing checked against the thing it specified.

The two halves had already diverged, in the place where it mattered most:

- `can_transition_to` permits `Ambiguous -> Succeeded`, `Ambiguous -> Failed`
  and `Ambiguous -> RetryWaiting`;
- `0001_init.sql` provided no function capable of leaving `Ambiguous`.
  `recover_expired` could place a `RequiresReconciliation` activity there, and
  nothing could ever take it out.

First-class ambiguous outcomes are the central safety claim of ADR-0001. That
claim was false in the persisted model: `Ambiguous` was a terminal black hole,
and the engine's own documentation and tests asserted otherwise.

A second gap followed from the same omission. Because transitions were enforced
only inside the operation functions, a direct `UPDATE aegis.activities SET state
= 'Succeeded'` was accepted by the database from any state. Workflow transitions
had no database-side enforcement whatsoever. "PostgreSQL is authoritative" was
true of ownership and aspirational about transitions.

## Decision

### 1. PostgreSQL is authoritative for persisted state transitions

The database rejects any state change that is not a legal edge, regardless of
which client attempts it and regardless of whether it goes through an operation
function. `0002_execution_model_consolidation.sql` adds a `BEFORE UPDATE OF
state` trigger to `aegis.activities` and `aegis.workflows`, each carrying the
allow-list of legal edges and raising SQLSTATE `P2003` on anything else.

An `UPDATE` that does not change `state` is not a transition. `heartbeat_activity`
legitimately rewrites `lease_until` on Running rows, so both triggers are guarded
by `WHEN (OLD.state IS DISTINCT FROM NEW.state)`. Self-edges are therefore never
evaluated by the database, which is consistent with the domain declaring no
self-edges at all.

### 2. Rust domain types are the specification and policy layer

`flow-domain` stays authoritative for what the rules *are*, not for applying them
to persisted rows. Its responsibilities:

- the transition tables, as the human-readable and test-readable specification;
- typed identifiers and `Attempt`, which keep SQL's `UUID` and `BIGINT` columns
  from being interchangeable in Rust;
- outcome and resolution vocabularies (`ActivityOutcome`, `Reconciliation`,
  `ExternalEffectPolicy`) that the SQL contract mirrors as text labels;
- pure policy decisions that need no row and no clock.

The in-memory entities (`Activity`, `Workflow`, `Lease`) remain as an executable
model of those rules. They are explicitly **not** on the persistence path, and
nothing may read a row into them, mutate it and write it back: that would
reintroduce a read-modify-write race that the SQL functions exist to prevent.

### 3. Conformance tests pin the two together

`crates/flow-storage-pg/tests/conformance.rs` runs against a real PostgreSQL
database and makes drift a test failure rather than a production surprise. Two
complementary passes, both exhaustive by construction rather than by sampling:

- **Guard pass** — every off-diagonal cell of both 6x6 matrices (30 activity
  edges, 30 workflow edges) is probed with a direct `UPDATE`. The database must
  accept exactly the edges `can_transition_to` accepts, and reject every other
  one with `P2003`.
- **Operation pass** — a table maps each legal activity edge to the one storage
  operation that performs it. The test asserts the table is a bijection with the
  domain's legal edges, so a legal edge cannot be left without an
  implementation, and then executes each operation against a fixture and
  verifies the resulting persisted state.

The guard pass alone would be satisfied by a database that rejects everything;
the operation pass alone would be satisfied by a database that permits
everything. Together they bound the persisted machine from both sides.

Fixtures are built only by real storage operations, so a fixture can never sit
in a state the production path cannot produce.

### 4. Reconciliation is a first-class storage operation

`aegis.reconcile_activity(activity_id, resolution, retry_delay)` closes the
`Ambiguous` exit, with `flow-storage-pg`'s `PgStorage::reconcile_activity` as its
typed counterpart. It accepts the three resolutions `Reconciliation` can express,
transitions only from `Ambiguous`, clears lease ownership fields, computes retry
availability from `clock_timestamp()`, and writes an `ActivityReconciled` audit
event.

Reconciliation takes **no fencing token**, deliberately. A fencing token fences
an owner, and an `Ambiguous` activity has no owner: the
`lease_fields_match_state` CHECK guarantees that any non-Running row carries
`worker_id`, `lease_token` and `lease_until` as NULL. Concurrent reconciliation
is made safe instead by the row lock plus the `state = 'Ambiguous'` predicate —
the first caller wins, the second observes a changed state and returns `false`.
The function therefore clears ownership fields that are already NULL; the writes
are redundant by construction and kept as an explicit statement that
reconciliation never returns an activity to an owner.

`false` means the activity was absent or no longer `Ambiguous`. It is never
evidence about the external system.

### 5. `events` is an audit log only

`aegis.events` is append-only, enforced by trigger. Its purpose is audit,
debugging, observability and recovery evidence.

State is **never** reconstructed from `events`. The current-state rows in
`aegis.activities` and `aegis.workflows` are the only source of truth for what
happens next. No code may replay the event log to derive state, and no feature
may be designed on the assumption that it can.

This is not event sourcing. The event log is a projection of decisions already
committed to state rows, not the ledger those rows are derived from.

### 6. No deterministic replay

Aegis Flow does not reconstruct user code by replaying history, and does not
impose determinism constraints or workflow versioning on activity
implementations. ADR-0001 deferred this; ADR-0002 states it as a standing
constraint rather than a not-yet.

## Trade-offs

### What this costs

- **The transition table now exists in three places**: the domain's `matches!`
  arms, each SQL trigger's allow-list, and the conformance test's operation
  table. The triplication is deliberate and bounded: the conformance test fails
  if any two disagree, so the cost is maintenance in a known location rather than
  silent divergence. The alternative — one place — was available only by giving
  up either database-side enforcement or the Rust specification.
- **A trigger on the hot path.** Every state-changing `UPDATE` now evaluates a
  string comparison against a nine-element `IN` list. The cost is negligible
  relative to the row lock and WAL write already involved, and it only fires when
  `state` actually changes, which excludes heartbeats.
- **The domain entities remain unused by production code.** They are kept as an
  executable model, which is a real maintenance cost for a non-shipping artefact.
  The alternative was deleting them, which would have discarded the clearest
  statement of the rules the project has.
- **Raw UPDATEs in tests.** The guard pass must bypass the operation functions
  to measure the guard, and writes lease columns to match the target state so
  that `lease_fields_match_state` does not mask the guard's verdict with a CHECK
  violation. That is test-only machinery and does not exist in the adapter.

### What this buys

- The persisted state machine cannot be bypassed by a buggy future function, a
  migration script, or an operator with a `psql` session.
- `Ambiguous` has a documented, tested exit, so ADR-0001's central safety claim
  is now true of the implementation.
- Drift between the specification and the database fails in CI-visible tests
  instead of in production.
- Workflow transitions are enforced at all, which they previously were not.

## Rejected alternatives

### Make the Rust domain authoritative and the SQL dumb

Read a row, decide in Rust, write it back with a conditional `UPDATE`. This
would have made the domain entities load-bearing and testable without a
database.

Rejected because it dissolves the property the project was built around.
`claim_activity` is atomic because selection, state change, attempt increment,
token generation and the audit event happen in one statement under
`FOR UPDATE SKIP LOCKED`. Splitting that into read-decide-write reintroduces the
race and makes the engine's correctness depend on getting optimistic retry loops
right in every client, forever. It would also put lease decisions back on client
clocks, contradicting ADR-0001.

### Delete the Rust transition tables

Keep only identifiers and enums; let the SQL triggers be the single definition.

Rejected because the specification is worth more than the duplication costs. The
`Ambiguous` divergence was found by reading the Rust table against the SQL
functions; with no Rust table there would have been nothing to read it against,
and the gap would have surfaced as an activity stuck forever in production. The
conformance tests convert the duplication from a liability into a check.

### Generate the SQL triggers from the Rust table

A build step emitting the allow-lists from `can_transition_to`, giving one
definition and no drift by construction.

Rejected for now as disproportionate: it adds a code generation step, a
generated-artefact review problem and a migration-authoring constraint, in order
to remove a nine-line list that a test already pins. Worth revisiting if the
transition table grows substantially or gains per-edge conditions.

### Enforce transitions with a CHECK constraint instead of a trigger

A `CHECK` cannot see `OLD`, so it cannot express an edge. Only a trigger can.
Not a real alternative; recorded because the existing schema's state `CHECK`
reads as if it were one.

### Reconcile through the fencing token

Require the token of the attempt that became ambiguous.

Rejected because the token is already NULL by the time a row is `Ambiguous`, and
because it describes the wrong actor. Reconciliation is performed by whoever
checked the external system — an operator, a reconciliation job, a later
activity — not by the worker whose lease lapsed. Requiring a token would mean a
crashed worker's ambiguity could never be resolved, which is precisely the case
the state exists for.

## Consequences

- `0002_execution_model_consolidation.sql` must be applied to databases already
  holding `0001_init.sql`. Migrations are append-only from this point: `0001` is
  no longer edited in place, and all test scripts apply `db/migrations/*.sql` in
  order.
- New state-changing SQL must perform legal edges only, or it will raise `P2003`
  against its own trigger.
- A new state added to either Rust enum fails `flow-domain`'s exhaustiveness
  tests and the conformance matrix until both the SQL allow-list and the
  operation table are updated.
- Workflow *creation* state is still unconstrained: a workflow may be inserted
  directly as `Running`, because no write path exists yet. Enforcing the initial
  state belongs with the write-path milestone.

## Validation

`scripts/conformance-test.sh` provisions a disposable database, applies all
migrations and runs the conformance suite. The suite was verified to fail — not
merely to pass — by mutation: removing a legal edge from the SQL allow-list,
adding an illegal one, and adding an edge to the Rust table that SQL does not
implement each produce a failing test.
