-- Aegis Flow: activity data model and write path (ADR-0003).
-- Requires PostgreSQL 16. Applied ONCE to a database holding 0001 and 0002.
--
-- 0001 and 0002 made an activity a leased row with a state. It had no type, no
-- input, nowhere to put a result, no correlation key for an external effect, no
-- retry policy and no bound on how long it could run. Workflows and activities
-- could only be created by direct INSERT, so the state machine had no entrance.
--
-- This migration gives an activity an executable shape, moves retry policy and
-- execution timeout into the row, routes work by queue, and replaces every raw
-- INSERT with an operation.
--
-- Existing rows are preserved: the new required columns are backfilled before
-- they become NOT NULL. `activity_type` is backfilled as 'legacy.unspecified'
-- and `idempotency_key` as the activity id, which is unique by construction.
BEGIN;

-- ---------------------------------------------------------------------------
-- Columns
-- ---------------------------------------------------------------------------

ALTER TABLE aegis.activities
    -- Selects the handler able to execute this activity. The engine never
    -- interprets it; it is an opaque routing key by convention shaped
    -- `namespace.action` (e.g. `http.request`). Written once at enqueue.
    ADD COLUMN activity_type TEXT,
    -- Routing and isolation. A worker claims from one queue, so an overloaded
    -- or poisoned class of work cannot starve another.
    ADD COLUMN queue TEXT NOT NULL DEFAULT 'default',
    -- Durable input, opaque to the engine. Written once at enqueue.
    ADD COLUMN input JSONB NOT NULL DEFAULT '{}'::jsonb,
    -- Durable success output, opaque to the engine. Written only by a
    -- completion that moves the activity to Succeeded.
    ADD COLUMN result JSONB,
    -- Most recent failure, with an engine-defined shape: {kind, message}. Built
    -- by the engine from two scalars so arbitrary debug payloads and secrets
    -- cannot be poured in through this column. A success clears it; earlier
    -- failures stay in `events`, which is the audit trail.
    ADD COLUMN error JSONB,
    -- Caller-supplied assertion of logical identity, globally unique and
    -- immutable. Created BEFORE any external effect and stable across every
    -- attempt, so a provider can deduplicate and a reconciler can ask whether
    -- the effect with this key happened. It does NOT make external operations
    -- exactly-once; it only makes them answerable.
    ADD COLUMN idempotency_key TEXT,
    -- Retry policy, persisted per activity rather than configured per worker.
    ADD COLUMN max_attempts INTEGER NOT NULL DEFAULT 3,
    ADD COLUMN backoff_base_us BIGINT NOT NULL DEFAULT 1000000,
    ADD COLUMN backoff_cap_us BIGINT NOT NULL DEFAULT 3600000000,
    -- Start-to-close budget for one attempt. Set at enqueue.
    ADD COLUMN execution_timeout_us BIGINT NOT NULL DEFAULT 300000000,
    -- Deadline for the current attempt, computed from database time at claim.
    -- A heartbeat may never extend a lease past it, so heartbeating cannot keep
    -- a hung attempt alive forever.
    ADD COLUMN execution_deadline TIMESTAMPTZ;

UPDATE aegis.activities
   SET activity_type = COALESCE(activity_type, 'legacy.unspecified'),
       idempotency_key = COALESCE(idempotency_key, id::text);

ALTER TABLE aegis.activities
    ALTER COLUMN activity_type SET NOT NULL,
    ALTER COLUMN idempotency_key SET NOT NULL;

ALTER TABLE aegis.activities
    ADD CONSTRAINT activity_type_shape
        CHECK (length(btrim(activity_type)) > 0 AND length(activity_type) <= 200),
    ADD CONSTRAINT queue_shape
        CHECK (length(btrim(queue)) > 0 AND length(queue) <= 100),
    ADD CONSTRAINT idempotency_key_shape
        CHECK (length(btrim(idempotency_key)) > 0 AND length(idempotency_key) <= 200),
    ADD CONSTRAINT input_is_object
        CHECK (jsonb_typeof(input) = 'object'),
    -- A result exists only where a result can mean something.
    ADD CONSTRAINT result_only_when_succeeded
        CHECK (result IS NULL OR state = 'Succeeded'),
    ADD CONSTRAINT error_shape
        CHECK (
            error IS NULL
            OR (jsonb_typeof(error) = 'object'
                AND error ? 'kind' AND error ? 'message'
                AND jsonb_typeof(error -> 'kind') = 'string'
                AND jsonb_typeof(error -> 'message') = 'string'
                AND length(error::text) <= 4096)
        ),
    ADD CONSTRAINT retry_policy_shape
        CHECK (max_attempts BETWEEN 1 AND 1000000
               AND backoff_base_us > 0
               AND backoff_cap_us >= backoff_base_us
               AND backoff_cap_us <= 86400000000),
    ADD CONSTRAINT execution_timeout_positive
        CHECK (execution_timeout_us > 0 AND execution_timeout_us <= 86400000000);

-- The execution deadline belongs to an attempt, exactly like the lease.
ALTER TABLE aegis.activities
    DROP CONSTRAINT lease_fields_match_state,
    ADD CONSTRAINT lease_fields_match_state CHECK (
        (state = 'Running' AND worker_id IS NOT NULL
             AND lease_token IS NOT NULL AND lease_until IS NOT NULL
             AND execution_deadline IS NOT NULL)
        OR
        (state <> 'Running' AND worker_id IS NULL
             AND lease_token IS NULL AND lease_until IS NULL
             AND execution_deadline IS NULL)
    );

-- Global uniqueness: the stored key is handed to the external provider verbatim,
-- so two activities sharing one key would be deduplicated into one effect.
CREATE UNIQUE INDEX activities_idempotency_key_idx
    ON aegis.activities (idempotency_key);

-- Pending and RetryWaiting are now one claimable set ordered by availability,
-- partitioned by queue. The former separate Pending/RetryWaiting indexes and the
-- release_due_retries sweep between them are gone.
DROP INDEX aegis.activities_due_idx;
DROP INDEX aegis.activities_retry_idx;
CREATE INDEX activities_claimable_idx
    ON aegis.activities (queue, available_at, created_at, id)
    WHERE state IN ('Pending', 'RetryWaiting');

-- ---------------------------------------------------------------------------
-- Immutability and creation guards
-- ---------------------------------------------------------------------------

CREATE FUNCTION aegis.prevent_identity_change()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'Activity identity and policy cannot be changed after creation'
        USING ERRCODE = 'P2004';
END;
$$;
-- Retrying an activity must not be able to change what it is, where it runs,
-- what it was given, which external effect it correlates with, or how often it
-- may be attempted.
CREATE TRIGGER activities_identity_immutable
    BEFORE UPDATE OF activity_type, queue, input, idempotency_key,
                     max_attempts, backoff_base_us, backoff_cap_us,
                     execution_timeout_us, workflow_id
    ON aegis.activities
    FOR EACH ROW
    WHEN (OLD.activity_type IS DISTINCT FROM NEW.activity_type
          OR OLD.queue IS DISTINCT FROM NEW.queue
          OR OLD.input IS DISTINCT FROM NEW.input
          OR OLD.idempotency_key IS DISTINCT FROM NEW.idempotency_key
          OR OLD.max_attempts IS DISTINCT FROM NEW.max_attempts
          OR OLD.backoff_base_us IS DISTINCT FROM NEW.backoff_base_us
          OR OLD.backoff_cap_us IS DISTINCT FROM NEW.backoff_cap_us
          OR OLD.execution_timeout_us IS DISTINCT FROM NEW.execution_timeout_us
          OR OLD.workflow_id IS DISTINCT FROM NEW.workflow_id)
    EXECUTE FUNCTION aegis.prevent_identity_change();

-- Creation is an operation, not an INSERT. Without these guards a caller could
-- place a workflow straight into Running, or an activity straight into Running
-- with a forged lease, bypassing the state machine 0002 enforces on UPDATE.
CREATE FUNCTION aegis.enforce_workflow_insert()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state <> 'Created' THEN
        RAISE EXCEPTION 'workflows must be created in state Created, not %', NEW.state
            USING ERRCODE = 'P2005';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER workflows_insert_guard
    BEFORE INSERT ON aegis.workflows
    FOR EACH ROW EXECUTE FUNCTION aegis.enforce_workflow_insert();

CREATE FUNCTION aegis.enforce_activity_insert()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF NEW.state <> 'Pending' THEN
        RAISE EXCEPTION 'activities must be created in state Pending, not %', NEW.state
            USING ERRCODE = 'P2005';
    END IF;
    IF NEW.attempt <> 0 THEN
        RAISE EXCEPTION 'activities must be created with zero attempts'
            USING ERRCODE = 'P2005';
    END IF;
    IF NEW.result IS NOT NULL OR NEW.error IS NOT NULL THEN
        RAISE EXCEPTION 'activities must be created without a result or error'
            USING ERRCODE = 'P2005';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER activities_insert_guard
    BEFORE INSERT ON aegis.activities
    FOR EACH ROW EXECUTE FUNCTION aegis.enforce_activity_insert();

-- ---------------------------------------------------------------------------
-- Transition table: RetryWaiting is claimable directly
-- ---------------------------------------------------------------------------

-- `release_due_retries` existed only to move a due RetryWaiting row to Pending
-- so that claim could see it. Claim now accepts both states when
-- `available_at` has passed, which removes a background sweeper, a write per
-- retried activity and the latency between "due" and "claimable". RetryWaiting
-- survives as the distinction between "never attempted" and "attempted and
-- waiting", which matters for operators and for the retry policy.
DROP FUNCTION aegis.release_due_retries();

CREATE OR REPLACE FUNCTION aegis.enforce_activity_transition()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.state || '->' || NEW.state) NOT IN (
        'Pending->Running',
        'RetryWaiting->Running',
        'Running->Succeeded',
        'Running->RetryWaiting',
        'Running->Failed',
        'Running->Ambiguous',
        'Ambiguous->Succeeded',
        'Ambiguous->RetryWaiting',
        'Ambiguous->Failed'
    ) THEN
        RAISE EXCEPTION 'illegal activity transition: % -> %', OLD.state, NEW.state
            USING ERRCODE = 'P2003';
    END IF;
    RETURN NEW;
END;
$$;

-- ---------------------------------------------------------------------------
-- Write path
-- ---------------------------------------------------------------------------

-- Creation and start are separate on purpose. `Created` is the window in which
-- a workflow's initial activities are enqueued without being claimable:
-- `claim_activity` requires a Running parent, so collapsing the two would let a
-- worker pick up the first activity while the rest are still being enqueued.
CREATE FUNCTION aegis.create_workflow(p_workflow_id UUID)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
BEGIN
    INSERT INTO aegis.workflows(id) VALUES (p_workflow_id)
    ON CONFLICT (id) DO NOTHING;
    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO aegis.events(workflow_id, event_type) VALUES (p_workflow_id, 'WorkflowCreated');
    RETURN true;
END;
$$;

CREATE FUNCTION aegis.start_workflow(p_workflow_id UUID)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE started BOOLEAN;
BEGIN
    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at)
    UPDATE aegis.workflows AS w SET state = 'Running', updated_at = t.now_at
    FROM db_time AS t
    WHERE w.id = p_workflow_id AND w.state = 'Created'
    RETURNING true INTO started;

    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO aegis.events(workflow_id, event_type) VALUES (p_workflow_id, 'WorkflowStarted');
    RETURN true;
END;
$$;

-- `Completed` asserts that the workflow's work SUCCEEDED, so it is permitted
-- only when every activity is in `Succeeded`. A single `Failed` activity means
-- the workflow did not succeed, and its terminal state is `Failed`; an
-- unresolved external effect (`Ambiguous`) must not be buried under a completed
-- workflow at all. `Failed` and `Cancelled` are the outcomes for everything
-- else, are always permitted, and must not be masqueraded as `Completed`: a
-- non-Running parent stops producing claims either way.
--
-- A workflow with no activities completes. The rule is "no activity is in a
-- state other than Succeeded", and with nothing enqueued that holds vacuously.
-- The alternative -- requiring at least one activity -- would make a
-- legitimately empty workflow completable only by `Cancelled`, which is exactly
-- the masquerading this function is meant to prevent. The engine cannot tell a
-- deliberately empty workflow from one whose enqueue was forgotten, and
-- `complete_workflow` is an explicit assertion by its caller.
CREATE FUNCTION aegis.complete_workflow(p_workflow_id UUID, p_state TEXT)
RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE unsucceeded INTEGER;
BEGIN
    IF p_state NOT IN ('Completed', 'Failed', 'Cancelled') THEN
        RAISE EXCEPTION 'workflow completion state must be terminal, got %', p_state;
    END IF;

    IF p_state = 'Completed' THEN
        -- The rows are locked, not merely counted. `claim_activity` uses
        -- SKIP LOCKED, so holding these locks for the rest of this transaction
        -- stops a concurrent claim from starting an activity in the window
        -- between the check and the workflow's state change -- which would
        -- otherwise leave a Completed workflow with a Running activity.
        WITH locked AS (
            SELECT a.state
            FROM aegis.activities AS a
            WHERE a.workflow_id = p_workflow_id
            FOR UPDATE
        )
        SELECT count(*) INTO unsucceeded
        FROM locked WHERE state <> 'Succeeded';
        IF unsucceeded > 0 THEN
            RETURN false;
        END IF;
    END IF;

    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at)
    UPDATE aegis.workflows AS w SET state = p_state, updated_at = t.now_at
    FROM db_time AS t
    WHERE w.id = p_workflow_id AND w.state IN ('Created', 'Running', 'Waiting');

    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO aegis.events(workflow_id, event_type, details)
    VALUES (p_workflow_id, 'WorkflowCompleted', jsonb_build_object('state', p_state));
    RETURN true;
END;
$$;

-- Enqueue is idempotent on `idempotency_key`: a repeated call -- a retried
-- enqueue, a replayed request -- returns the existing activity and creates
-- nothing. Without that, the retry of an enqueue would create a second activity
-- and therefore a second external effect.
CREATE FUNCTION aegis.enqueue_activity(
    p_activity_id UUID,
    p_workflow_id UUID,
    p_activity_type TEXT,
    p_queue TEXT,
    p_input JSONB,
    p_idempotency_key TEXT,
    p_effect_policy TEXT,
    p_max_attempts INTEGER,
    p_backoff_base_us BIGINT,
    p_backoff_cap_us BIGINT,
    p_execution_timeout_us BIGINT,
    p_delay_us BIGINT DEFAULT 0
) RETURNS TABLE (activity_id UUID, created BOOLEAN) LANGUAGE plpgsql AS $$
DECLARE
    existing_id UUID;
    parent_state TEXT;
BEGIN
    IF p_delay_us IS NULL OR p_delay_us < 0 THEN
        RAISE EXCEPTION 'enqueue delay must be nonnegative';
    END IF;

    SELECT w.state INTO parent_state FROM aegis.workflows AS w WHERE w.id = p_workflow_id;
    IF parent_state IS NULL THEN
        RAISE EXCEPTION 'workflow % does not exist', p_workflow_id
            USING ERRCODE = 'P2006';
    END IF;
    -- Work may be added while a workflow is being set up or while it runs, but
    -- never to a workflow that has already reached a terminal state.
    IF parent_state NOT IN ('Created', 'Running', 'Waiting') THEN
        RAISE EXCEPTION 'cannot enqueue into a % workflow', parent_state
            USING ERRCODE = 'P2006';
    END IF;

    SELECT a.id INTO existing_id
    FROM aegis.activities AS a
    WHERE a.idempotency_key = p_idempotency_key;
    IF existing_id IS NOT NULL THEN
        RETURN QUERY SELECT existing_id, false;
        RETURN;
    END IF;

    INSERT INTO aegis.activities(
        id, workflow_id, activity_type, queue, input, idempotency_key,
        effect_policy, max_attempts, backoff_base_us, backoff_cap_us,
        execution_timeout_us, available_at
    ) VALUES (
        p_activity_id, p_workflow_id, p_activity_type, p_queue, p_input,
        p_idempotency_key, p_effect_policy, p_max_attempts, p_backoff_base_us,
        p_backoff_cap_us, p_execution_timeout_us,
        clock_timestamp() + p_delay_us * INTERVAL '1 microsecond'
    );

    INSERT INTO aegis.events(workflow_id, activity_id, event_type, details)
    VALUES (p_workflow_id, p_activity_id, 'ActivityEnqueued',
            jsonb_build_object('activity_type', p_activity_type, 'queue', p_queue));
    RETURN QUERY SELECT p_activity_id, true;
END;
$$;

-- ---------------------------------------------------------------------------
-- Worker-facing operations
-- ---------------------------------------------------------------------------

DROP FUNCTION aegis.claim_activity(TEXT, INTERVAL);
DROP FUNCTION aegis.heartbeat_activity(UUID, UUID, INTERVAL);
DROP FUNCTION aegis.finish_activity(UUID, UUID, TEXT, TIMESTAMPTZ);
DROP FUNCTION aegis.recover_expired(INTERVAL);
DROP FUNCTION aegis.reconcile_activity(UUID, TEXT, INTERVAL);

-- Durations arrive as microseconds and are turned into intervals by
-- multiplication. The previous text-to-interval round trip is gone.
CREATE FUNCTION aegis.claim_activity(
    p_worker_id TEXT, p_queue TEXT, p_lease_duration_us BIGINT
)
RETURNS TABLE (
    activity_id UUID,
    workflow_id UUID,
    activity_type TEXT,
    queue TEXT,
    input JSONB,
    idempotency_key TEXT,
    attempt BIGINT,
    max_attempts INTEGER,
    backoff_base_us BIGINT,
    backoff_cap_us BIGINT,
    lease_token UUID,
    lease_until TIMESTAMPTZ,
    execution_deadline TIMESTAMPTZ
)
LANGUAGE plpgsql AS $$
BEGIN
    IF p_worker_id IS NULL OR length(btrim(p_worker_id)) = 0 THEN
        RAISE EXCEPTION 'worker ID must not be empty';
    END IF;
    IF p_queue IS NULL OR length(btrim(p_queue)) = 0 THEN
        RAISE EXCEPTION 'queue must not be empty';
    END IF;
    IF p_lease_duration_us IS NULL OR p_lease_duration_us <= 0 THEN
        RAISE EXCEPTION 'lease duration must be positive';
    END IF;

    RETURN QUERY
    WITH db_time AS MATERIALIZED (
        SELECT clock_timestamp() AS now_at
    ), candidate AS (
        SELECT a.id
        FROM aegis.activities AS a
        JOIN aegis.workflows AS w ON w.id = a.workflow_id
        CROSS JOIN db_time AS t
        WHERE a.state IN ('Pending', 'RetryWaiting')
          AND a.queue = p_queue
          AND w.state = 'Running'
          AND a.available_at <= t.now_at
          -- Attempts are exhausted against the activity's own policy, so an
          -- activity that has used its budget is never handed out again.
          AND a.attempt < a.max_attempts
          AND a.attempt < 4294967295
        ORDER BY a.available_at, a.created_at, a.id
        FOR UPDATE OF a SKIP LOCKED
        LIMIT 1
    ), claimed AS (
        UPDATE aegis.activities AS a SET
            state = 'Running',
            attempt = a.attempt + 1,
            worker_id = p_worker_id,
            lease_token = gen_random_uuid(),
            -- Start-to-close: the budget for this attempt starts now, and the
            -- lease never outlives it. Capping here is what makes the execution
            -- timeout enforceable by the ordinary expiry path: a hung attempt's
            -- lease lapses at its deadline and `recover_expired` takes it.
            lease_until = LEAST(
                t.now_at + p_lease_duration_us * INTERVAL '1 microsecond',
                t.now_at + a.execution_timeout_us * INTERVAL '1 microsecond'
            ),
            execution_deadline =
                t.now_at + a.execution_timeout_us * INTERVAL '1 microsecond',
            updated_at = t.now_at
        FROM candidate AS c CROSS JOIN db_time AS t
        WHERE a.id = c.id
        RETURNING a.id, a.workflow_id, a.activity_type, a.queue, a.input,
                  a.idempotency_key, a.attempt, a.max_attempts, a.backoff_base_us,
                  a.backoff_cap_us, a.lease_token, a.lease_until, a.execution_deadline
    ), logged AS (
        INSERT INTO aegis.events AS e(workflow_id, activity_id, event_type, details)
        SELECT c.workflow_id, c.id, 'ActivityClaimed',
               jsonb_build_object('attempt', c.attempt, 'worker_id', p_worker_id,
                                  'queue', c.queue)
        FROM claimed AS c
        RETURNING e.activity_id
    )
    SELECT c.id, c.workflow_id, c.activity_type, c.queue, c.input, c.idempotency_key,
           c.attempt, c.max_attempts, c.backoff_base_us, c.backoff_cap_us,
           c.lease_token, c.lease_until, c.execution_deadline
    FROM claimed AS c JOIN logged AS l ON l.activity_id = c.id;
END;
$$;

-- NULL means no row matched: wrong token, wrong state, lease already expired,
-- or the attempt's execution deadline has passed. A heartbeat cannot shorten
-- the existing lease and cannot extend it beyond the execution deadline, so
-- heartbeating cannot keep a hung attempt alive indefinitely.
CREATE FUNCTION aegis.heartbeat_activity(
    p_activity_id UUID, p_lease_token UUID, p_duration_us BIGINT
) RETURNS TIMESTAMPTZ LANGUAGE plpgsql AS $$
DECLARE renewed_until TIMESTAMPTZ;
BEGIN
    IF p_duration_us IS NULL OR p_duration_us <= 0 THEN
        RAISE EXCEPTION 'heartbeat duration must be positive';
    END IF;

    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at)
    UPDATE aegis.activities AS a SET
        lease_until = LEAST(
            GREATEST(a.lease_until, t.now_at + p_duration_us * INTERVAL '1 microsecond'),
            a.execution_deadline
        ),
        updated_at = t.now_at
    FROM db_time AS t
    WHERE a.id = p_activity_id AND a.state = 'Running'
      AND a.lease_token = p_lease_token AND a.lease_until > t.now_at
      AND a.execution_deadline > t.now_at
    RETURNING a.lease_until INTO renewed_until;
    RETURN renewed_until;
END;
$$;

-- Returns the resulting state, or NULL when the completion was rejected.
-- A rejected completion is never evidence that an external effect did not
-- happen.
--
-- RetryableFailure consults the activity's persisted budget: with attempts
-- remaining it becomes RetryWaiting at `now + retry delay`, and with the budget
-- exhausted it becomes Failed. The engine, not the worker, decides that
-- boundary.
CREATE FUNCTION aegis.finish_activity(
    p_activity_id UUID,
    p_lease_token UUID,
    p_outcome TEXT,
    p_result JSONB DEFAULT NULL,
    p_error_kind TEXT DEFAULT NULL,
    p_error_message TEXT DEFAULT NULL,
    p_retry_delay_us BIGINT DEFAULT NULL
) RETURNS TEXT LANGUAGE plpgsql AS $$
DECLARE
    affected_workflow UUID;
    attempts_left BOOLEAN;
    new_state TEXT;
    failure JSONB;
BEGIN
    IF p_outcome NOT IN ('Success', 'RetryableFailure', 'PermanentFailure', 'Ambiguous') THEN
        RAISE EXCEPTION 'invalid activity outcome: %', p_outcome;
    END IF;
    IF p_result IS NOT NULL AND p_outcome <> 'Success' THEN
        RAISE EXCEPTION 'only Success carries a result';
    END IF;
    IF p_outcome = 'Success' AND (p_error_kind IS NOT NULL OR p_error_message IS NOT NULL) THEN
        RAISE EXCEPTION 'Success does not carry an error';
    END IF;
    IF p_outcome <> 'Success'
       AND (p_error_kind IS NULL OR p_error_message IS NULL) THEN
        RAISE EXCEPTION '% requires an error kind and message', p_outcome;
    END IF;
    IF (p_retry_delay_us IS NOT NULL AND p_outcome <> 'RetryableFailure')
       OR (p_retry_delay_us IS NOT NULL AND p_retry_delay_us < 0) THEN
        RAISE EXCEPTION 'only RetryableFailure accepts a nonnegative retry delay';
    END IF;

    failure := CASE WHEN p_error_kind IS NULL THEN NULL
                    ELSE jsonb_build_object('kind', p_error_kind,
                                            'message', p_error_message) END;

    SELECT a.attempt < a.max_attempts INTO attempts_left
    FROM aegis.activities AS a
    WHERE a.id = p_activity_id
    FOR UPDATE;
    IF NOT FOUND THEN
        RETURN NULL;
    END IF;

    new_state := CASE p_outcome
        WHEN 'Success' THEN 'Succeeded'
        WHEN 'PermanentFailure' THEN 'Failed'
        WHEN 'Ambiguous' THEN 'Ambiguous'
        WHEN 'RetryableFailure' THEN
            CASE WHEN attempts_left THEN 'RetryWaiting' ELSE 'Failed' END
    END;
    IF new_state = 'RetryWaiting' AND p_retry_delay_us IS NULL THEN
        RAISE EXCEPTION 'a retryable failure with attempts remaining requires a retry delay';
    END IF;

    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at)
    UPDATE aegis.activities AS a SET
        state = new_state,
        result = CASE WHEN new_state = 'Succeeded' THEN p_result ELSE a.result END,
        error = failure,
        worker_id = NULL,
        lease_token = NULL,
        lease_until = NULL,
        execution_deadline = NULL,
        available_at = CASE WHEN new_state = 'RetryWaiting'
                            THEN t.now_at + p_retry_delay_us * INTERVAL '1 microsecond'
                            ELSE a.available_at END,
        updated_at = t.now_at
    FROM db_time AS t
    WHERE a.id = p_activity_id
      AND a.state = 'Running'
      AND a.lease_token = p_lease_token
      AND a.lease_until > t.now_at
    RETURNING a.workflow_id INTO affected_workflow;

    IF NOT FOUND THEN
        RETURN NULL;
    END IF;
    INSERT INTO aegis.events AS e(workflow_id, activity_id, event_type, details)
    VALUES (affected_workflow, p_activity_id, 'ActivityFinished',
            jsonb_build_object('outcome', p_outcome, 'new_state', new_state,
                               'retries_exhausted',
                               p_outcome = 'RetryableFailure' AND NOT attempts_left));
    RETURN new_state;
END;
$$;

-- Reclaims up to 100 activities whose lease has lapsed, optionally within one
-- queue. A lapsed lease covers both a dead worker and an attempt that ran past
-- its execution deadline, because the deadline caps the lease: either way the
-- immutable effect policy decides whether the work may be retried or must be
-- reconciled. Expiry is never evidence that an external effect failed.
CREATE FUNCTION aegis.recover_expired(
    p_retry_delay_us BIGINT DEFAULT 0,
    p_queue TEXT DEFAULT NULL
) RETURNS INTEGER LANGUAGE plpgsql AS $$
DECLARE recovered INTEGER;
BEGIN
    IF p_retry_delay_us IS NULL OR p_retry_delay_us < 0 THEN
        RAISE EXCEPTION 'recovery delay must be nonnegative';
    END IF;

    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at),
    victims AS (
        SELECT a.id
        FROM aegis.activities AS a CROSS JOIN db_time AS t
        WHERE a.state = 'Running' AND a.lease_until <= t.now_at
          AND (p_queue IS NULL OR a.queue = p_queue)
        ORDER BY a.lease_until, a.id
        FOR UPDATE OF a SKIP LOCKED
        LIMIT 100
    ), recovered_rows AS (
        UPDATE aegis.activities AS a SET
            state = CASE a.effect_policy
                       WHEN 'SafeToRetry' THEN 'RetryWaiting'
                       ELSE 'Ambiguous' END,
            available_at = CASE WHEN a.effect_policy = 'SafeToRetry'
                                THEN t.now_at + p_retry_delay_us * INTERVAL '1 microsecond'
                                ELSE a.available_at END,
            error = jsonb_build_object(
                'kind', CASE WHEN a.execution_deadline <= t.now_at
                             THEN 'engine.execution_timeout'
                             ELSE 'engine.lease_expired' END,
                'message', 'the worker stopped renewing its lease'),
            worker_id = NULL,
            lease_token = NULL,
            lease_until = NULL,
            execution_deadline = NULL,
            updated_at = t.now_at
        FROM victims AS v CROSS JOIN db_time AS t
        WHERE a.id = v.id
        RETURNING a.id, a.workflow_id, a.state, a.attempt, a.max_attempts
    ), logged AS (
        INSERT INTO aegis.events AS e(workflow_id, activity_id, event_type, details)
        SELECT r.workflow_id, r.id, 'ActivityLeaseExpired',
               jsonb_build_object('recovered_state', r.state,
                                  'retries_exhausted', r.attempt >= r.max_attempts)
        FROM recovered_rows AS r
        RETURNING e.activity_id
    )
    SELECT count(*)::INTEGER INTO recovered FROM logged;
    RETURN recovered;
END;
$$;

-- Resolves an ambiguous external outcome using evidence the engine cannot
-- obtain by itself, and records the durable result or error that evidence
-- established. Takes no fencing token: an Ambiguous activity has no owner.
-- See ADR-0002.
CREATE FUNCTION aegis.reconcile_activity(
    p_activity_id UUID,
    p_resolution TEXT,
    p_result JSONB DEFAULT NULL,
    p_error_kind TEXT DEFAULT NULL,
    p_error_message TEXT DEFAULT NULL,
    p_retry_delay_us BIGINT DEFAULT NULL
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    affected_workflow UUID;
    new_state TEXT;
    failure JSONB;
BEGIN
    new_state := CASE p_resolution
        WHEN 'ConfirmedSuccess' THEN 'Succeeded'
        WHEN 'ConfirmedFailure' THEN 'Failed'
        WHEN 'SafeToRetry' THEN 'RetryWaiting'
        ELSE NULL
    END;
    IF new_state IS NULL THEN
        RAISE EXCEPTION 'invalid reconciliation result: %', p_resolution;
    END IF;
    IF p_result IS NOT NULL AND new_state <> 'Succeeded' THEN
        RAISE EXCEPTION 'only ConfirmedSuccess carries a result';
    END IF;
    IF new_state = 'RetryWaiting' THEN
        IF p_retry_delay_us IS NULL OR p_retry_delay_us < 0 THEN
            RAISE EXCEPTION 'SafeToRetry reconciliation requires a nonnegative retry delay';
        END IF;
    ELSIF p_retry_delay_us IS NOT NULL THEN
        RAISE EXCEPTION 'only SafeToRetry reconciliation accepts a retry delay';
    END IF;
    IF (p_error_kind IS NULL) <> (p_error_message IS NULL) THEN
        RAISE EXCEPTION 'an error needs both a kind and a message';
    END IF;

    failure := CASE WHEN p_error_kind IS NULL THEN NULL
                    ELSE jsonb_build_object('kind', p_error_kind,
                                            'message', p_error_message) END;

    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at)
    UPDATE aegis.activities AS a SET
        state = new_state,
        result = CASE WHEN new_state = 'Succeeded' THEN p_result ELSE a.result END,
        error = failure,
        -- Already NULL for any non-Running state; written explicitly so that
        -- reconciliation can never hand a resolved activity back to an owner.
        worker_id = NULL,
        lease_token = NULL,
        lease_until = NULL,
        execution_deadline = NULL,
        available_at = CASE WHEN new_state = 'RetryWaiting'
                            THEN t.now_at + p_retry_delay_us * INTERVAL '1 microsecond'
                            ELSE a.available_at END,
        updated_at = t.now_at
    FROM db_time AS t
    WHERE a.id = p_activity_id
      AND a.state = 'Ambiguous'
    RETURNING a.workflow_id INTO affected_workflow;

    IF NOT FOUND THEN
        RETURN false;
    END IF;
    INSERT INTO aegis.events AS e(workflow_id, activity_id, event_type, details)
    VALUES (affected_workflow, p_activity_id, 'ActivityReconciled',
            jsonb_build_object('resolution', p_resolution, 'new_state', new_state));
    RETURN true;
END;
$$;

COMMIT;
