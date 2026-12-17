# ADR-0003: Activity Data Model, Write Path and Execution Bounds

## Status

Accepted. Builds on ADR-0001 (execution model) and ADR-0002 (transition
ownership).

## Context

After ADR-0002 the engine could claim work, fence it, recover it and reconcile
it. It still could not *run* anything. An activity was a leased row with a state
and nothing else:

- no `activity_type`, so no handler could be selected;
- no `input`, so there was nothing to execute against;
- nowhere to put a `result` or an `error`, so an attempt's outcome survived only
  as a state label;
- no correlation key, which made the `Ambiguous` state that ADR-0001 is built
  around unusable in practice: an exit existed, but a reconciler had nothing to
  ask the external system about;
- retry delay lived in `WorkerConfig`, so the retry policy belonged to whichever
  worker happened to pick the work up, and nothing bounded the number of
  attempts;
- nothing bounded how long an attempt could run: a hung-but-heartbeating worker
  owned its row forever;
- a single global FIFO, so every worker competed for the same head of the same
  queue, and integration tests needed `serial_test` to stop one test's worker
  taking another test's activity;
- workflows and activities could only be created by direct `INSERT`, so the
  state machine 0002 enforces on UPDATE had no guarded entrance.

## Decisions

### 1. The activity row carries everything an attempt needs

| Column | Null | Default | Written | Mutable after | In claim? |
|---|---|---|---|---|---|
| `activity_type` | no | - | enqueue | never | yes |
| `queue` | no | `'default'` | enqueue | never | yes |
| `input` | no | `'{}'` | enqueue | never | yes |
| `idempotency_key` | no | - | enqueue | never | yes |
| `max_attempts` | no | 3 | enqueue | never | yes |
| `backoff_base_us` | no | 1s | enqueue | never | yes |
| `backoff_cap_us` | no | 1h | enqueue | never | yes |
| `execution_timeout_us` | no | 5min | enqueue | never | yes |
| `result` | yes | NULL | completion | only by a completion | no |
| `error` | yes | NULL | completion/recovery | only by a completion | no |
| `execution_deadline` | yes | NULL | claim | claim/completion | yes |

Identity and policy are immutable: a trigger rejects any update to
`activity_type`, `queue`, `input`, `idempotency_key`, `workflow_id`, the retry
policy or the execution timeout with SQLSTATE `P2004`. A retry must not be able
to change what the work is, where it runs or how often it may be attempted,
which is the same reasoning that already made `effect_policy` immutable in 0001.

`result` and `error` are deliberately absent from the claim: they are outputs,
and an executor that could read the previous attempt's result would be tempted
to branch on it, which is orchestration logic the engine does not yet have.

### 2. `activity_type` is opaque to the engine

A routing key, by convention `namespace.action` (`http.request`,
`bitcoin.broadcast_transaction`). The engine never parses it, never enumerates
valid values and contains no domain-specific type. The convention is documented
but not enforced by a regex, so an application can organise its own namespace.

### 3. Queue routing replaces the global FIFO

`claim_activity(worker_id, queue, lease_duration_us)` considers exactly one
queue. The claimable index is `(queue, available_at, created_at, id)`, so queue
scoping is an index prefix rather than a filter applied after the fact.
`recover_expired` takes an optional queue, so recovery can be limited to one
class of work instead of sweeping everything.

This has the same shape as the test-isolation problem: the integration suites no
longer need `serial_test`, because each test owns a queue and a claim cannot
reach across queues. The serialization was a symptom of the missing routing
dimension, not a test-harness problem.

### 4. The `idempotency_key` is caller-supplied and globally unique

The key is the caller's assertion that two enqueue calls describe the same
logical operation. `UNIQUE (idempotency_key)` across the whole table, because
the stored value is handed to the external provider verbatim: two activities
sharing a key would be deduplicated by the provider into one effect.

`enqueue_activity` is therefore idempotent on the key -- a replayed enqueue
returns the existing activity and reports `created = false` -- which matters
because an enqueue can itself be retried after a timeout, and without this a
retried enqueue would create a second activity and hence a second external
effect.

The cost is that callers must namespace their keys (`payments:tx:8f3a...`, not
`broadcast`); a naive key collides across workflows. Scoping the key by
`workflow_id` was rejected because the provider-facing identity would then have
to be *derived* by every handler, and a handler that forgot to derive it would
silently share one external effect between two workflows. A footgun that fails
loudly at enqueue beats one that fails silently at the provider.

The engine does not generate the key: a generated key would be fresh on every
enqueue, which defeats the deduplication the key exists for.

**The key does not make external operations exactly-once.** It makes them
*answerable*: a provider that supports idempotency can deduplicate, and a
reconciler can ask "did the effect with key X happen?". Providers that support
neither remain at-least-once, exactly as ADR-0001 states.

### 5. `error` has an engine-defined shape

`{kind, message}`, built by the SQL contract from two scalars rather than
accepted as free-form JSON, with `kind` at most 100 characters and `message` at
most 2000 (`flow-domain`'s `ActivityFailure` enforces the same bounds before the
value is sent). A `CHECK` constraint rejects anything else.

Two consequences are intended: a handler cannot pour a stack trace, a request
body or a credential into a column that ends up in operator output, and
failures stay aggregatable by `kind`.

There is no `retryable` flag. Retryability is already carried by the outcome the
worker reports, and a second independent signal could contradict it.

`error` holds the *most recent* failure and is cleared by a success. The history
of earlier failures lives in `events`, which ADR-0002 fixed as the audit trail.

### 6. Retry policy is persisted per activity; the engine owns exhaustion

`max_attempts`, `backoff_base_us` and `backoff_cap_us` live on the row.
`flow-domain::RetryPolicy::next_delay(completed_attempt)` is a pure function
returning `None` when the budget is spent, with equal jitter available through
`next_delay_jittered`. A worker reads the policy out of its own claim, computes
the delay, and sends it with the completion; it never decides the policy.

The *boundary* is enforced by PostgreSQL, not by the worker:

- `claim_activity` refuses an activity whose `attempt >= max_attempts`;
- `finish_activity` with a retryable failure parks the activity in
  `RetryWaiting` while attempts remain and moves it to `Failed` when they do
  not, whatever delay the worker supplied.

A worker computes the delay because that is a pure calculation that benefits
from property tests; the engine decides the terminal boundary because that is a
persisted invariant and must hold even for a buggy worker. The conformance suite
asserts the two agree on where the boundary is.

Jitter is derived from the activity ID mixed with the attempt, not from an RNG
and not from the lease token. Jitter exists to decorrelate *different*
activities that failed together, which the activity ID already achieves, and
keeping it a pure function of the claim means no RNG dependency and reproducible
tests. The lease token is deliberately not used: it is a fencing value.

Equal jitter (`delay/2 + random*delay/2`) rather than full jitter, so a provider
outage cannot be converted into a retry storm by a delay that jitters to near
zero.

### 7. Execution timeout is start-to-close, enforced by capping the lease

A lease answers "may this worker still own this activity?". An execution timeout
answers "may this activity still be running at all?". 0003 adds the second as
`execution_timeout_us` on the row and `execution_deadline` on the attempt,
computed from database time at claim.

The enforcement mechanism is the important part: **`claim_activity` caps
`lease_until` at the execution deadline, and `heartbeat_activity` refuses to
renew past it.** Nothing else is needed. A hung attempt's lease lapses at its
deadline and the ordinary expiry path takes over -- `recover_expired` applies the
activity's immutable effect policy exactly as it does for a dead worker,
recording `engine.execution_timeout` rather than `engine.lease_expired` so the
two are distinguishable. No new state, no new sweeper, no new transition.

A timed-out attempt is spent, not refunded: `attempt` was incremented at claim,
so repeated timeouts exhaust the budget and the activity fails permanently
instead of timing out forever.

**Start-to-close, not schedule-to-close.** The budget applies to one attempt.
A total budget across attempts needs a deadline that survives retries and
interacts with the attempt budget (which wins when both would fire?), and that
interaction is not worth designing before there is a workflow-level deadline to
hang it on. Recorded as deferred, not rejected.

### 8. Creation is an operation

`BEFORE INSERT` triggers reject any workflow not born in `Created`, and any
activity not born in `Pending` with zero attempts and no result or error
(SQLSTATE `P2005`). The write path is:

- `create_workflow(id)` -- creates in `Created`; `false` if it already existed;
- `enqueue_activity(...)` -- adds work to a non-terminal workflow;
- `start_workflow(id)` -- `Created -> Running`, making the work claimable;
- `complete_workflow(id, state)` -- a guarded terminal transition.

**Creation and start are separate operations.** `Created` is the window in which
a workflow's initial activities are enqueued without being claimable: a claim
requires a `Running` parent, so a single create-as-Running operation would let a
worker pick up the first activity while the rest were still being enqueued.
Collapsing them would make `Created` unreachable and therefore pointless.

`complete_workflow` permits `Completed` only when **every activity is in
`Succeeded`**. `Completed` asserts that the work succeeded, not merely that it
stopped: a single `Failed` activity means the workflow did not succeed and
belongs in `Failed`, and an `Ambiguous` activity must not be buried under a
completed workflow at all.

`Failed` and `Cancelled` are the outcomes for everything else and are always
permitted -- they abandon outstanding work rather than claiming it finished, and
a non-`Running` parent stops producing claims either way. Neither may be
masqueraded as `Completed`; that is the whole point of the restriction.

A workflow with **no activities completes**. The rule is "no activity is in a
state other than `Succeeded`", which holds vacuously. The alternative --
requiring at least one activity -- would leave `Cancelled` as the only exit for a
legitimately empty workflow, which is exactly the masquerading this rule exists
to prevent. The engine cannot distinguish a deliberately empty workflow from one
whose enqueue was forgotten, and `complete_workflow` is an explicit assertion by
its caller rather than an inference by the engine.

The check **locks** the activity rows rather than merely counting them. Because
`claim_activity` uses `SKIP LOCKED`, holding those locks for the rest of the
transaction stops a concurrent claim from starting an activity in the window
between the check and the workflow's state change, which would otherwise leave a
`Completed` workflow with a `Running` activity.

### 9. `release_due_retries` is removed

`claim_activity` now accepts `state IN ('Pending', 'RetryWaiting')` with
`available_at <= now`, and the `RetryWaiting -> Pending` edge is replaced by
`RetryWaiting -> Running` in both the domain table and the SQL guard.

The sweeper existed only to make a due retry visible to a claim, and cost a
background process whose liveness had to be monitored, a write and an audit
event per retried activity, and the latency between "due" and "claimable". The
information it recomputed -- "is this retry due?" -- was already in
`available_at`.

`RetryWaiting` survives as a state because it carries real information that
`Pending` does not: this activity has been attempted and is waiting. Only its
eligibility stopped being a separate transition.

### 10. Durations cross the SQL boundary as microseconds

Every function takes `BIGINT` microseconds and multiplies by
`INTERVAL '1 microsecond'`. The previous `format!("{micros} microseconds")`
followed by `$n::text::interval` is gone, along with the class of bug that
produced (a `String` bound to an `INTERVAL` parameter was a real runtime failure
in 7A). `flow-domain` keeps using `std::time::Duration`; the conversion is two
total functions in the adapter.

## Trade-offs

### What this costs

- **The claim result got much wider.** Thirteen columns instead of five, and
  `ClaimedActivity` is no longer `Copy`. The executor signature became
  `execute(&ClaimedActivity)` so payloads are not cloned per attempt.
- **Global idempotency keys push a naming burden onto callers.** Documented, and
  a collision fails loudly at enqueue rather than quietly at the provider, but it
  is a real constraint on application design.
- **`max_attempts` now exists in two places at once:** the row (authoritative)
  and the `RetryPolicy` the worker reads from its claim. They cannot diverge
  within one attempt, because the policy comes from the claim itself, and the
  conformance suite asserts the exhaustion boundary matches.
- **A workflow's completion check is a count over its activities.** Cheap at
  current scale, and it is only paid when a workflow is completed, but it is a
  scan that will want the `activities_workflow_idx` to stay selective.
- **`0003` is a large migration.** It alters a table, replaces a constraint,
  drops two indexes, drops six functions and creates eleven. It is written to
  preserve existing rows (`activity_type` backfilled as `legacy.unspecified`,
  `idempotency_key` as the activity ID), and the upgrade was tested against a
  database holding pre-0003 rows, but it is not a trivial deployment.

### What this buys

- A handler registry is now writable: `activity_type`, `input` and
  `idempotency_key` reach the executor.
- Reconciliation is usable rather than merely reachable: an `Ambiguous` activity
  retains the type, input, correlation key, attempt and failure context needed to
  interrogate the external system.
- Retries terminate. An activity cannot be retried forever, and the delay comes
  from the activity rather than from whichever worker claimed it.
- A hung attempt cannot own its row forever, however diligently it heartbeats.
- Workers can be partitioned by workload, and the test suite stopped needing
  global serialization.
- No test and no operator action creates rows outside the write path.

## Rejected alternatives

### Compute the backoff in SQL

Put `next_delay` into `finish_activity` so a worker cannot influence scheduling
at all. Rejected because it would move an arithmetic decision that benefits from
property tests into plpgsql, and because it would be a third implementation of
logic ADR-0002 is already working to keep in one place. The compromise -- worker
computes the delay, engine owns the terminal boundary -- puts each half where it
can be verified.

### Let `ActivityOutcome` carry the payload

Make the domain enum `Success { result }`, `PermanentFailure { error }`, and so
on. Rejected because `ActivityOutcome` is part of the ADR-0002 conformance
vocabulary: it maps one-to-one onto states and is used as a table key. Payload
belongs with the storage API, so `ActivityCompletion` lives in `flow-storage-pg`
and `ActivityOutcome` stays a plain enum.

### Store durations as `INTERVAL` columns

More readable in `psql`. Rejected because `tokio-postgres` has no native
`INTERVAL` mapping, so every read would need a hand-rolled conversion -- and the
retry policy must be read back on every claim.

### Keep `release_due_retries` alongside direct claiming

Rejected explicitly: two mechanisms for the same eligibility decision is how
they drift apart. See decision 9.

### Enforce the activity's creation state with a `CHECK`

A `CHECK` cannot distinguish an insert from an update, and 0002 already needs
`state` to change on update. Only a `BEFORE INSERT` trigger can express "born in
exactly this state".

## Consequences

- `0003_activity_data_model.sql` must be applied to databases holding 0001 and
  0002. Migrations remain append-only.
- Every test and script now creates data through the write path; a direct
  `INSERT` raises `P2005`.
- `WorkerConfig` gained a queue and lost its retry delay. A worker serves one
  queue.
- `finish_activity` returns the resulting state (or NULL when rejected) rather
  than a boolean, so a caller can tell `RetryWaiting` from `Failed`.
- A new activity state still fails `flow-domain`'s exhaustiveness tests and the
  conformance matrix until the SQL allow-list and the operation table agree.

## Deferred

- Schedule-to-close deadlines (decision 7).
- A handler registry keyed by `activity_type`, which this migration exists to
  make possible.
- Linking one activity's `result` to the next activity's `input`: the data is
  now durable, but nothing reads it, because there is no orchestration layer.
- Reconciliation as a running process rather than an operation someone calls.
- Queue-level concurrency limits and priorities: `queue` makes them expressible
  but 0003 implements neither.
