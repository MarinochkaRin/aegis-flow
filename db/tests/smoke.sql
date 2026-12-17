-- SQL-level smoke test of the storage contract. Runs inside one transaction and
-- ROLLBACKs all test data. Requires a database initialized from db/migrations.
--
-- This checks the contract as PostgreSQL exposes it, independently of the Rust
-- adapter: creation guards, write path, claim exclusivity, fencing, heartbeat
-- bounds, the attempt budget, expiry policy and the audit trail.
\set ON_ERROR_STOP on
BEGIN;
DO $$
DECLARE
    wf_id UUID := gen_random_uuid();
    activity_id UUID := gen_random_uuid();
    safe_id UUID := gen_random_uuid();
    sensitive_id UUID := gen_random_uuid();
    budget_id UUID := gen_random_uuid();
    pending_id UUID := gen_random_uuid();
    happy_id UUID := gen_random_uuid();
    happy_activity_id UUID := gen_random_uuid();
    empty_id UUID := gen_random_uuid();
    claim_result RECORD;
    retry_claim RECORD;
    enqueued RECORD;
    saved_token UUID;
    heartbeat_at TIMESTAMPTZ;
    current_state TEXT;
    current_error JSONB;
    current_result JSONB;
    n INTEGER;
    ok BOOLEAN;
    minute_us CONSTANT BIGINT := 60000000;
BEGIN
    -- Creation is an operation. A caller cannot place a workflow straight into
    -- Running and skip the state machine.
    BEGIN
        INSERT INTO aegis.workflows(id, state) VALUES (gen_random_uuid(), 'Running');
        RAISE EXCEPTION 'a workflow was inserted directly as Running';
    EXCEPTION WHEN SQLSTATE 'P2005' THEN
        NULL; -- expected creation guard
    END;

    IF NOT aegis.create_workflow(wf_id) THEN
        RAISE EXCEPTION 'create_workflow did not create the workflow';
    END IF;
    IF aegis.create_workflow(wf_id) THEN
        RAISE EXCEPTION 'creating the same workflow twice reported a creation';
    END IF;

    SELECT * INTO enqueued FROM aegis.enqueue_activity(
        activity_id, wf_id, 'smoke.echo', 'smoke', '{"n": 1}'::jsonb,
        'smoke:' || activity_id, 'SafeToRetry', 3, 1000000, minute_us, 300000000);
    IF NOT enqueued.created OR enqueued.activity_id <> activity_id THEN
        RAISE EXCEPTION 'enqueue did not create the activity: %', enqueued;
    END IF;

    -- Enqueue is idempotent on the key: a replayed call creates no second
    -- activity, and therefore no second external effect.
    SELECT * INTO enqueued FROM aegis.enqueue_activity(
        gen_random_uuid(), wf_id, 'smoke.echo', 'smoke', '{"n": 2}'::jsonb,
        'smoke:' || activity_id, 'SafeToRetry', 3, 1000000, minute_us, 300000000);
    IF enqueued.created OR enqueued.activity_id <> activity_id THEN
        RAISE EXCEPTION 'a replayed enqueue created a second activity: %', enqueued;
    END IF;

    -- Work in a Created workflow is not claimable; that is what Created is for.
    SELECT count(*) INTO n FROM aegis.claim_activity('worker-1', 'smoke', minute_us);
    IF n <> 0 THEN
        RAISE EXCEPTION 'work was claimed from a workflow that had not started';
    END IF;
    IF NOT aegis.start_workflow(wf_id) THEN
        RAISE EXCEPTION 'start_workflow failed';
    END IF;

    -- A claim only ever considers one queue.
    SELECT count(*) INTO n FROM aegis.claim_activity('worker-1', 'other-queue', minute_us);
    IF n <> 0 THEN
        RAISE EXCEPTION 'a worker claimed from a queue it did not ask for';
    END IF;

    SELECT * INTO claim_result FROM aegis.claim_activity('worker-1', 'smoke', minute_us);
    IF NOT FOUND OR claim_result.activity_id <> activity_id OR claim_result.attempt <> 1 THEN
        RAISE EXCEPTION 'initial claim did not assign attempt 1';
    END IF;
    IF claim_result.activity_type <> 'smoke.echo' OR claim_result.queue <> 'smoke'
       OR claim_result.input <> '{"n": 1}'::jsonb
       OR claim_result.idempotency_key <> 'smoke:' || activity_id THEN
        RAISE EXCEPTION 'the claim did not carry the activity payload: %', claim_result;
    END IF;
    IF claim_result.execution_deadline IS NULL
       OR claim_result.execution_deadline <= claim_result.lease_until THEN
        RAISE EXCEPTION 'a 300s budget must outlast a 60s lease: %', claim_result;
    END IF;
    saved_token := claim_result.lease_token;

    SELECT count(*) INTO n FROM aegis.claim_activity('worker-2', 'smoke', minute_us);
    IF n <> 0 THEN
        RAISE EXCEPTION 'a second worker claimed an already-claimed activity';
    END IF;

    SELECT aegis.heartbeat_activity(activity_id, gen_random_uuid(), minute_us)
        INTO heartbeat_at;
    IF heartbeat_at IS NOT NULL THEN
        RAISE EXCEPTION 'heartbeat with stale token succeeded';
    END IF;
    SELECT aegis.heartbeat_activity(activity_id, saved_token, 2 * minute_us)
        INTO heartbeat_at;
    IF heartbeat_at IS NULL OR heartbeat_at <= claim_result.lease_until THEN
        RAISE EXCEPTION 'valid heartbeat did not extend lease';
    END IF;
    IF heartbeat_at > claim_result.execution_deadline THEN
        RAISE EXCEPTION 'heartbeat extended the lease past the execution deadline';
    END IF;

    IF aegis.finish_activity(activity_id, gen_random_uuid(), 'Success') IS NOT NULL THEN
        RAISE EXCEPTION 'stale worker completed activity';
    END IF;
    SELECT aegis.finish_activity(activity_id, saved_token, 'Success',
                                 '{"echoed": 1}'::jsonb) INTO current_state;
    IF current_state <> 'Succeeded' THEN
        RAISE EXCEPTION 'current worker could not complete activity: %', current_state;
    END IF;
    SELECT state, result INTO current_state, current_result
    FROM aegis.activities WHERE id = activity_id;
    IF current_state <> 'Succeeded' OR current_result <> '{"echoed": 1}'::jsonb THEN
        RAISE EXCEPTION 'the durable result was not stored with the state: % %',
            current_state, current_result;
    END IF;

    -- A lost response to an externally side-effecting operation is ambiguous.
    PERFORM aegis.enqueue_activity(
        sensitive_id, wf_id, 'smoke.broadcast', 'smoke', '{"tx": "ff"}'::jsonb,
        'smoke:' || sensitive_id, 'RequiresReconciliation', 3, 1000000, minute_us, 300000000);
    SELECT * INTO claim_result FROM aegis.claim_activity('worker-3', 'smoke', minute_us);
    IF claim_result.activity_id <> sensitive_id THEN
        RAISE EXCEPTION 'sensitive activity was not claimed';
    END IF;
    saved_token := claim_result.lease_token;
    UPDATE aegis.activities SET lease_until = clock_timestamp() - INTERVAL '1 second'
    WHERE id = sensitive_id; -- simulate a dead worker (tests only)
    SELECT aegis.recover_expired(0, 'smoke') INTO n;
    IF n <> 1 THEN
        RAISE EXCEPTION 'expected one expired activity to recover, got %', n;
    END IF;
    SELECT state, error INTO current_state, current_error
    FROM aegis.activities WHERE id = sensitive_id;
    IF current_state <> 'Ambiguous' THEN
        RAISE EXCEPTION 'unsafe work was retried without reconciliation';
    END IF;
    IF current_error ->> 'kind' <> 'engine.lease_expired' THEN
        RAISE EXCEPTION 'recovery did not record why ownership was lost: %', current_error;
    END IF;
    IF aegis.finish_activity(sensitive_id, saved_token, 'Success') IS NOT NULL THEN
        RAISE EXCEPTION 'expired token modified recovered activity';
    END IF;

    -- Reconciliation is the only exit from Ambiguous and records its evidence.
    SELECT aegis.reconcile_activity(sensitive_id, 'ConfirmedSuccess',
                                    '{"txid": "abc"}'::jsonb) INTO ok;
    IF NOT ok THEN
        RAISE EXCEPTION 'reconciliation of an ambiguous activity failed';
    END IF;
    SELECT state, result, error INTO current_state, current_result, current_error
    FROM aegis.activities WHERE id = sensitive_id;
    IF current_state <> 'Succeeded' OR current_result ->> 'txid' <> 'abc'
       OR current_error IS NOT NULL THEN
        RAISE EXCEPTION 'reconciliation did not record its evidence: % % %',
            current_state, current_result, current_error;
    END IF;
    IF aegis.reconcile_activity(sensitive_id, 'ConfirmedFailure', NULL, 'x', 'y') THEN
        RAISE EXCEPTION 'a second reconciliation changed a finished activity';
    END IF;

    -- Safe work waits out its backoff and is then claimed straight out of
    -- RetryWaiting: migration 0003 removed the release sweep.
    PERFORM aegis.enqueue_activity(
        safe_id, wf_id, 'smoke.echo', 'smoke', '{}'::jsonb,
        'smoke:' || safe_id, 'SafeToRetry', 3, 1000000, minute_us, 300000000);
    SELECT * INTO claim_result FROM aegis.claim_activity('worker-4', 'smoke', minute_us);
    IF claim_result.activity_id <> safe_id THEN
        RAISE EXCEPTION 'retry-safe activity was not claimed';
    END IF;
    saved_token := claim_result.lease_token;
    SELECT aegis.finish_activity(safe_id, saved_token, 'RetryableFailure', NULL,
                                 'smoke.transient', 'deliberate', 0) INTO current_state;
    IF current_state <> 'RetryWaiting' THEN
        RAISE EXCEPTION 'a retryable failure with attempts left must wait: %', current_state;
    END IF;
    SELECT * INTO retry_claim FROM aegis.claim_activity('worker-5', 'smoke', minute_us);
    IF retry_claim.activity_id <> safe_id OR retry_claim.attempt <> 2
       OR retry_claim.lease_token = saved_token THEN
        RAISE EXCEPTION 'retry did not receive a fresh token and attempt';
    END IF;
    IF aegis.finish_activity(safe_id, saved_token, 'Success') IS NOT NULL THEN
        RAISE EXCEPTION 'previous attempt completed new lease';
    END IF;
    PERFORM aegis.finish_activity(safe_id, retry_claim.lease_token, 'PermanentFailure',
                                  NULL, 'smoke.permanent', 'done');

    -- The attempt budget is the engine's decision, not the worker's: a
    -- retryable failure with nothing left fails permanently.
    PERFORM aegis.enqueue_activity(
        budget_id, wf_id, 'smoke.echo', 'smoke', '{}'::jsonb,
        'smoke:' || budget_id, 'SafeToRetry', 1, 1000000, minute_us, 300000000);
    SELECT * INTO claim_result FROM aegis.claim_activity('worker-6', 'smoke', minute_us);
    IF claim_result.activity_id <> budget_id THEN
        RAISE EXCEPTION 'budget activity was not claimed';
    END IF;
    SELECT aegis.finish_activity(budget_id, claim_result.lease_token, 'RetryableFailure',
                                 NULL, 'smoke.transient', 'deliberate') INTO current_state;
    IF current_state <> 'Failed' THEN
        RAISE EXCEPTION 'an exhausted retryable failure must fail permanently: %', current_state;
    END IF;
    SELECT count(*) INTO n FROM aegis.claim_activity('worker-7', 'smoke', minute_us);
    IF n <> 0 THEN
        RAISE EXCEPTION 'an activity with no attempts left was claimed again';
    END IF;

    -- The policy cannot be secretly changed to make an unsafe retry appear safe,
    -- and neither can anything else that identifies the work.
    BEGIN
        UPDATE aegis.activities SET effect_policy = 'SafeToRetry'
        WHERE id = sensitive_id;
        RAISE EXCEPTION 'effect policy was unexpectedly mutable';
    EXCEPTION WHEN SQLSTATE 'P2001' THEN
        NULL; -- expected trigger rejection
    END;
    BEGIN
        UPDATE aegis.activities SET idempotency_key = 'smoke:tampered'
        WHERE id = sensitive_id;
        RAISE EXCEPTION 'the idempotency key was unexpectedly mutable';
    EXCEPTION WHEN SQLSTATE 'P2004' THEN
        NULL; -- expected trigger rejection
    END;

    -- Completion asserts SUCCESS, not mere termination. This workflow holds
    -- Failed activities, so Completed is refused and Failed is the honest
    -- terminal outcome.
    PERFORM aegis.enqueue_activity(
        pending_id, wf_id, 'smoke.echo', 'smoke', '{}'::jsonb,
        'smoke:' || pending_id, 'SafeToRetry', 3, 1000000, minute_us, 300000000);
    IF aegis.complete_workflow(wf_id, 'Completed') THEN
        RAISE EXCEPTION 'the workflow completed while an activity was still pending';
    END IF;
    SELECT * INTO claim_result FROM aegis.claim_activity('worker-8', 'smoke', minute_us);
    IF claim_result.activity_id <> pending_id THEN
        RAISE EXCEPTION 'the final activity was not claimed';
    END IF;
    PERFORM aegis.finish_activity(pending_id, claim_result.lease_token, 'PermanentFailure',
                                  NULL, 'smoke.cleanup', 'ending the test');
    IF aegis.complete_workflow(wf_id, 'Completed') THEN
        RAISE EXCEPTION 'a workflow holding Failed activities must not be Completed';
    END IF;
    IF NOT aegis.complete_workflow(wf_id, 'Failed') THEN
        RAISE EXCEPTION 'the workflow could not reach its honest terminal state';
    END IF;
    SELECT state INTO current_state FROM aegis.workflows WHERE id = wf_id;
    IF current_state <> 'Failed' THEN
        RAISE EXCEPTION 'the workflow state did not persist: %', current_state;
    END IF;

    -- A wholly successful workflow does complete.
    PERFORM aegis.create_workflow(happy_id);
    PERFORM aegis.enqueue_activity(
        happy_activity_id, happy_id, 'smoke.echo', 'smoke-happy', '{}'::jsonb,
        'smoke:' || happy_activity_id, 'SafeToRetry', 3, 1000000, minute_us, 300000000);
    PERFORM aegis.start_workflow(happy_id);
    SELECT * INTO claim_result FROM aegis.claim_activity('worker-9', 'smoke-happy', minute_us);
    PERFORM aegis.finish_activity(happy_activity_id, claim_result.lease_token, 'Success');
    IF NOT aegis.complete_workflow(happy_id, 'Completed') THEN
        RAISE EXCEPTION 'an all-succeeded workflow must be able to complete';
    END IF;

    -- A workflow with no activities completes vacuously: there is nothing in it
    -- that did not succeed.
    PERFORM aegis.create_workflow(empty_id);
    PERFORM aegis.start_workflow(empty_id);
    IF NOT aegis.complete_workflow(empty_id, 'Completed') THEN
        RAISE EXCEPTION 'an empty workflow has nothing unsuccessful in it';
    END IF;

    SELECT count(*) INTO n FROM aegis.events WHERE workflow_id = wf_id;
    IF n < 15 THEN
        RAISE EXCEPTION 'audit events missing: found %', n;
    END IF;
    RAISE NOTICE 'PASS: write path, claim, fencing, heartbeat bounds, retry budget, expiry policy, reconciliation, completion strictness, audit';
END;
$$;
ROLLBACK;
