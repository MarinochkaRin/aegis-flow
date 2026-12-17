# Activity data model

What an activity is after migration `0003`, and the rules that govern each part
of it. Decisions and their rationale are in [ADR-0003](../adr/0003-activity-data-model.md);
this is the reference.

## Persisted shape

```text
aegis.activities
  id                     UUID      PK
  workflow_id            UUID      FK -> workflows, immutable
  state                  TEXT      Pending | Running | RetryWaiting
                                   | Succeeded | Failed | Ambiguous
  effect_policy          TEXT      SafeToRetry | RequiresReconciliation, immutable
  activity_type          TEXT      handler selector, immutable
  queue                  TEXT      routing/isolation, immutable
  input                  JSONB     opaque payload, immutable
  idempotency_key        TEXT      globally UNIQUE, immutable
  max_attempts           INT       1..1_000_000, immutable
  backoff_base_us        BIGINT    > 0, immutable
  backoff_cap_us         BIGINT    >= base, <= 24h, immutable
  execution_timeout_us   BIGINT    > 0, <= 24h, immutable
  result                 JSONB     NULL unless Succeeded
  error                  JSONB     {kind, message}; most recent failure
  attempt                BIGINT    0 before the first claim
  available_at           TIMESTAMPTZ  eligibility, moved by retries
  worker_id              TEXT      \
  lease_token            UUID       |  NULL unless Running
  lease_until            TIMESTAMPTZ|  (lease_fields_match_state)
  execution_deadline     TIMESTAMPTZ/
  created_at, updated_at TIMESTAMPTZ
```

"Immutable" is enforced, not advisory: `activities_identity_immutable` raises
`P2004` on any attempt to change those columns, and
`activities_effect_policy_immutable` raises `P2001` for the effect policy.

## Queue routing

A worker claims from exactly one queue. `claim_activity(worker_id, queue,
lease_duration_us)` never looks outside it, and the claimable index is
`(queue, available_at, created_at, id) WHERE state IN ('Pending','RetryWaiting')`
so the queue is an index prefix.

`recover_expired(retry_delay_us, queue)` takes an optional queue; `NULL` sweeps
every queue.

What queues give you now: workload isolation (a saturated or poisoned class of
work cannot starve another) and test isolation (each integration test owns a
queue, which is why `serial_test` is gone). What they do not give you yet:
per-queue concurrency limits or priorities.

## Idempotency

The key is the **caller's assertion of logical identity**, created before any
external effect and stable across every attempt of the activity.

- Globally `UNIQUE`. The stored value is handed to the provider verbatim, so two
  activities sharing a key would be deduplicated into one external effect.
- Caller-supplied. The engine does not generate it: a generated key would be
  fresh on every enqueue, defeating the deduplication it exists for.
- Namespace your keys. `payments:tx:8f3a…`, not `broadcast`. A bare verb will
  collide across workflows, and the collision surfaces as a non-creating
  enqueue, not as an error.
- `enqueue_activity` is idempotent on it: a replayed call returns the existing
  activity with `created = false` and creates nothing.

The key does **not** make an external operation exactly-once. It makes it
answerable: a provider that supports idempotency keys can deduplicate, and a
reconciler can ask whether the effect with this key happened. Against a provider
that supports neither, execution stays at-least-once.

## Retry semantics

Policy lives on the activity. The calculation lives in `flow-domain`:

```text
RetryPolicy::next_delay(completed_attempt) -> Option<Duration>
    None                              when completed_attempt >= max_attempts
    min(base * 2^(attempt-1), cap)    otherwise, saturating at cap

RetryPolicy::next_delay_jittered(completed_attempt, jitter)
    delay/2 + jitter * delay/2        equal jitter, never collapses to zero
```

Overflow saturates at the cap rather than wrapping, so a large base or a large
attempt number can never produce a short delay.

The worker computes the delay from the policy in its own claim and sends it with
the completion. The **engine** decides where retrying stops:

- `claim_activity` skips any activity with `attempt >= max_attempts`;
- `finish_activity` with `RetryableFailure` yields `RetryWaiting` while attempts
  remain and `Failed` once they do not, whatever delay the worker sent.

Jitter is derived from the activity ID mixed with the attempt — a pure function
of the claim, so no RNG is involved and tests stay reproducible. It decorrelates
different activities that failed together, which is what jitter is for.

A due `RetryWaiting` activity is claimed directly. There is no sweeper and no
`RetryWaiting -> Pending` transition; eligibility is `available_at`.

## Timeout semantics

Two different questions, two different mechanisms:

| | Question | Mechanism |
|---|---|---|
| Lease | May this worker still own this activity? | `lease_until`, renewed by heartbeat |
| Execution timeout | May this activity still be running at all? | `execution_deadline`, fixed at claim |

`execution_timeout_us` is **start-to-close**: the budget for one attempt, not for
the activity's whole life.

Enforcement is deliberately indirect:

1. `claim_activity` sets `lease_until = LEAST(now + lease, now + timeout)`, so a
   lease never outlives the attempt's budget.
2. `heartbeat_activity` clamps renewal to `execution_deadline` and refuses
   entirely once it has passed.
3. A hung attempt's lease therefore lapses at its deadline, and
   `recover_expired` handles it through the ordinary expiry path, applying the
   immutable effect policy.

So heartbeating cannot grant immortality, and no new state or sweeper was
needed. Recovery records `engine.execution_timeout` instead of
`engine.lease_expired` so the two causes stay distinguishable.

A timed-out attempt is spent, not refunded: `attempt` was already incremented at
claim, so repeated timeouts exhaust the budget and the activity fails
permanently.

## Results and errors

`result` is written only by a completion that moves the activity to `Succeeded`,
and a `CHECK` enforces that it exists nowhere else. It is opaque to the engine.

`error` is `{kind, message}` built by the SQL contract from two scalars, with
`kind` ≤ 100 and `message` ≤ 2000 characters (`ActivityFailure` enforces the same
bounds before the values are sent). It holds the **most recent** failure and is
cleared by a success; the history is in `events`.

There is no `retryable` flag: retryability is carried by the outcome the worker
reports.

Both are written atomically with the state change, in the same statement that
checks the fencing token.

## Write path

```text
create_workflow(id)                      -> bool      Created; false if it existed
enqueue_activity(id, workflow, type,     -> (id,      adds work to a non-terminal
                 queue, input, key,          created)  workflow; idempotent on key
                 effect_policy, policy,
                 timeout, delay)
start_workflow(id)                       -> bool      Created -> Running
complete_workflow(id, terminal_state)    -> bool      Completed requires every
                                                     activity Succeeded
```

Creation and start are separate so that `Created` is a usable window: a claim
requires a `Running` parent, so initial activities can be enqueued without a
worker picking up the first one mid-setup.

`complete_workflow` allows `Completed` only when **every activity is
`Succeeded`**:

| Activities | `Completed` |
|---|---|
| `[]` | allowed — vacuously, nothing in it failed |
| `[Succeeded]` | allowed |
| `[Succeeded, Succeeded]` | allowed |
| `[Succeeded, Failed]` | **refused** |
| `[Failed]` | **refused** |
| anything `Pending` / `RetryWaiting` / `Running` / `Ambiguous` | **refused** |

`Completed` asserts success, not termination. `Failed` is the terminal state for
a workflow whose execution ended unsuccessfully, and `Cancelled` for one that was
abandoned; both are always allowed, and neither may be masqueraded as
`Completed`.

The check locks the activity rows instead of counting them, so a concurrent
claim — which uses `SKIP LOCKED` — cannot start work between the check and the
workflow's state change.

Direct `INSERT` is rejected: `P2005` for a workflow not born in `Created` or an
activity not born in `Pending` with zero attempts and no outputs. `P2006` for an
enqueue into a terminal or nonexistent workflow.

## Reconciliation prerequisites

An `Ambiguous` activity retains everything needed to interrogate the external
system:

- `activity_type` — which external system, and therefore how to ask;
- `input` — what was requested;
- `idempotency_key` — the correlation handle to ask about;
- `attempt` — how many times this may already have been submitted;
- `error` — why the outcome became uncertain (`rpc.timeout`,
  `engine.execution_timeout`, …).

`reconcile_activity` then records the evidence: a result for
`ConfirmedSuccess`, an error for `ConfirmedFailure`, or a delay for
`SafeToRetry`. It takes no fencing token, because an `Ambiguous` activity has no
owner (ADR-0002).

What does not exist yet: a process that performs reconciliation. The data model
supports asking the question; asking it is still a manual or application-level
act.

## Durations

Every duration crosses the SQL boundary as `BIGINT` microseconds and becomes an
interval by multiplication inside PostgreSQL. No interval is built by string
formatting. `flow-domain` and the adapter use `std::time::Duration`; the whole
conversion is `micros` and `duration_from_micros` in `flow-storage-pg`.
