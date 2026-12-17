# PostgreSQL worker adapter (Step 6C)

## Why this crate exists

`flow-domain` owns in-memory rules. PostgreSQL is authoritative for worker
ownership and deadlines: the same token-and-deadline predicate must guard
state changes atomically in the database. Recomputing lease validity with a
worker's local clock would undermine the concurrency guarantees tested in 6B.

`flow-storage-pg` is a deliberately narrow bridge between the two. It maps
UUIDs to `WorkflowId`, `ActivityId` and `LeaseToken`; maps the database's
nonzero attempt to `Attempt`; and preserves PostgreSQL's actual deadline.
It does **not** reconstruct the full `Activity` entity from a row or run any
external action. Hydration, an activity registry, workflow orchestration,
connection pooling and production retry policy are later milestones.

## Implemented API

- `create_workflow(id) -> bool`
- `start_workflow(id) -> bool`
- `complete_workflow(id, terminal_state) -> bool`
- `enqueue_activity(workflow_id, &ActivitySpec) -> EnqueuedActivity`
- `claim_activity(worker_id, queue, lease_duration) -> Option<ClaimedActivity>`
- `heartbeat_activity(id, token, extension) -> Option<UTC timestamp>`
- `finish_activity(id, token, &ActivityCompletion) -> Option<ActivityState>`
- `reconcile_activity(id, &ReconciliationOutcome) -> bool`
- `recover_expired(retry_delay, queue) -> count`

A `None` from heartbeat or `false` from completion means the DB rejected the
operation (possibly because of expiry). It does **not** establish whether
some external side effect occurred. A worker must reconcile ambiguous effects
rather than treating a lost lease as a safe retry.

Durations are passed as **`BIGINT` microseconds** and multiplied by
`INTERVAL '1 microsecond'` inside PostgreSQL; no interval is built by string
formatting. PostgreSQL's clock, not the Rust clock, decides whether a lease is
still valid or when a retry becomes due.

Payload and outcome are paired by type: `ActivityCompletion` carries a result
only for `Success` and an error for every failure, and `ReconciliationOutcome`
does the same for the three resolutions, so "succeeded with no recorded result"
and "failed with no recorded reason" are unrepresentable.

`PgStorage::new` takes a `tokio_postgres::Client`. Its caller must drive the
separate connection future; see the integration test for an example. This
initial single-connection API intentionally avoids silently adding a pool.

## Testing boundaries

The SQL test and the two-session Python test establish the PostgreSQL
claim/fencing contract, including overlapping SQL transactions. The Rust
integration tests check that **independent Tokio PostgreSQL clients** observe
the same behaviour through the adapter -- ID/attempt mapping, payload mapping,
heartbeat bounds, stale completion rejection and queue isolation -- and
`tests/write_path.rs` covers the creation guards, idempotent enqueue, durable
results/errors and the execution timeout.

`scripts/pg-rust-test.sh` creates a temporary, disposable database, applies
every checked-in migration in `db/migrations`, runs the integration test and
drops the temporary database even if the test command fails. It does not reset
the normal `aegis_flow` development database.

`scripts/conformance-test.sh` and `scripts/write-path-test.sh` do the same for
the conformance and write-path suites. All four suite scripts share
`scripts/lib/temp-db.sh`. Each suite gets its own database so that schema-level
assertions (row counts, recovery batch sizes) stay independent; within a suite,
each test owns a queue, which is why `serial_test` is no longer needed.

Running ordinary `cargo test --workspace` without `AEGIS_TEST_DATABASE_URL`
skips the live PostgreSQL integration test. For a meaningful storage check,
run `bash scripts/pg-rust-test.sh` explicitly. Do not describe ordinary Cargo
test alone as proof that the database adapter works.

## Explicitly out of scope

- TLS, connection pooling, retry-on-connection-failure and graceful shutdown
- Mapping snapshots into full in-memory domain entities
- A live worker poll/execute loop or scheduler cadence
- Cross-transaction idempotency for external effects

Those are separate design and validation tasks. In particular, an SQL claim
committing is **not** proof that an external operation executed exactly once.
