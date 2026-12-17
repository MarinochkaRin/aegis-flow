# PostgreSQL storage boundary — Step 6A

**Status:** first executable storage prototype; not a production-ready workflow engine.

After the in-memory domain model, the first persistence contract needs to enforce the invariants **inside PostgreSQL**, not only in Rust. The server's clock is authoritative for lease expiry; worker wall clocks are not.

## Initial storage model

- `aegis.workflows`: current state of a workflow. Terminal transition rules remain a domain concern and must also be guarded in the future storage adapter. Direct application SQL writes are **not** the intended API.
- `aegis.activities`: an activity's state, its parent workflow, persisted external-effect policy, durable eligibility timestamp, attempts, and active lease fields. Running activities have a complete lease; non-running activities have none.
- `aegis.events`: append-only audit events. These are not Temporal-style deterministic replay history.

All UUIDs line up with the public `flow-domain` newtypes. `attempt=0` in storage means never attempted; it becomes `Attempt::new(1)` on the first claim. Activity policy strings match `ExternalEffectPolicy::{SafeToRetry, RequiresReconciliation}`.

## Operations in this milestone

`aegis.claim_activity(worker, queue, lease_duration_us)` atomically selects one due activity -- `Pending` or `RetryWaiting`, in that queue, with a Running parent workflow and attempts remaining -- using `FOR UPDATE OF a SKIP LOCKED`. It assigns a fresh UUID lease token, increments attempt, sets the attempt's `execution_deadline`, changes to Running and records an event. An empty result is **not** an error: no claimable work is available. Execution must begin **after** the transaction commits, never while holding the row lock. See [activity data model](activity-data-model.md).

`aegis.heartbeat_activity(id, token, duration_us)` renews a live lease without shortening it, and never past the attempt's `execution_deadline`; a stale token, an expired lease or a passed deadline gets NULL. Heartbeating therefore cannot keep a hung attempt alive.

`aegis.finish_activity(id, token, outcome, result, error_kind, error_message, retry_delay_us)` accepts results only while the matching lease is live, and stores the durable result or error atomically with the state change. It returns the resulting state, or NULL for a stale/expired worker, and writes an event. A `RetryableFailure` becomes `RetryWaiting` while the activity's persisted `max_attempts` allows another attempt and `Failed` once it does not: the engine owns that boundary, not the worker.

`aegis.recover_expired(delay_us, queue)` processes up to 100 lapsed rows per call, optionally within one queue, using each activity's originally persisted effect policy: safe work becomes RetryWaiting, side-effecting work becomes Ambiguous. A lapsed lease covers both a dead worker and an attempt that ran past its execution deadline, since the deadline caps the lease; the recorded error distinguishes the two. Expiry is never evidence that an external effect failed.

`aegis.create_workflow`, `aegis.start_workflow`, `aegis.enqueue_activity` and `aegis.complete_workflow` (added in `0003`) are the write path; `BEFORE INSERT` guards reject rows created any other way. `aegis.release_due_retries` was **removed** in `0003`: a due `RetryWaiting` activity is now claimed directly, so no sweeper stands between "due" and "claimable".

`aegis.reconcile_activity(id, resolution, retry_delay)` (added in `0002`) is the only exit from `Ambiguous`. It accepts `ConfirmedSuccess`, `ConfirmedFailure` or `SafeToRetry`, transitions only from `Ambiguous`, and derives retry availability from `clock_timestamp()`. It takes no lease token: an `Ambiguous` activity has no owner, so there is nothing to fence. Concurrency is settled by the row lock plus the `state = 'Ambiguous'` predicate, so the first caller wins and the second gets `false`. A `false` result never means the external system was checked and found unchanged.

Both tables also carry `BEFORE UPDATE OF state` triggers (added in `0002`) that reject any edge outside the transition table with SQLSTATE `P2003`, including edges attempted by a direct UPDATE rather than through these functions. See ADR-0002.

## Boundaries and unresolved work

1. These SQL functions are a small executable contract for storage behavior, **not** a substitute for the next Rust `flow-storage-pg` adapter. Tests must eventually use real overlapping worker transactions to establish concurrency guarantees in practice.
2. `0003` added activity payloads, idempotency keys, error details, attempt budgets, exponential backoff and execution timeouts. Still absent: executable code, workflow-stage orchestration, per-queue concurrency limits and schedule-to-close deadlines.
3. The retry delay is computed by the worker from the activity's persisted policy (`flow-domain::RetryPolicy`), while PostgreSQL enforces the attempt budget at claim and at completion.
4. Reconciliation is implemented as of `0002` (`aegis.reconcile_activity`), but the *evidence* behind a resolution remains an application responsibility: neither lease expiry nor a simple timeout is proof of external failure. Who is allowed to reconcile, and how the evidence is recorded beyond the audit event, is still open.
5. The events trigger rejects UPDATE/DELETE for ordinary use, but a production deployment also needs separate database ownership, least-privilege roles, migrations, and operational backup/recovery policies.
6. SQL functions execute within the caller's transaction. Any claim transaction must be short and committed **before** any external work. Since DB time is sampled at statement execution, callers must not start work after an unbounded delay between claim and commit.
7. `clock_timestamp()` is read once per SQL statement in each operation for deadline comparisons and changes; external services must not independently decide lease validity.

## Local tests

`db/tests/smoke.sql` uses a transaction that rolls back its sample rows after checking the creation guards, the write path, idempotent enqueue, queue scoping, single-worker claim exclusivity, fencing of stale tokens, heartbeat bounds, expiry-to-Ambiguous, reconciliation evidence, direct retry claiming, the attempt budget, immutability and audit events. This is a **smoke test**, not a concurrent multi-process test.

See `INSTALL.md` for the local Docker commands. The PostgreSQL dev container is bound to localhost:55432 to avoid colliding with an existing PostgreSQL service.
