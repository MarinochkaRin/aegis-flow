-- Aegis Flow: execution model consolidation (ADR-0002).
-- Requires PostgreSQL 16. Applied ONCE to a database already holding 0001_init.sql.
--
-- 0001 made PostgreSQL authoritative for *claim* ownership but left two gaps:
--   1. `Ambiguous` had no exit: recovery could enter it, nothing could leave it,
--      while flow-domain's transition table allowed three outgoing edges.
--   2. Legal state edges were enforced only implicitly, by the WHERE predicates
--      inside each operation function. A direct UPDATE could still write any
--      value permitted by the column CHECK, so the persisted state machine was
--      not actually enforced by the database.
--
-- This migration closes both. The transition tables below mirror
-- `ActivityState::can_transition_to` and `WorkflowState::can_transition_to`
-- edge for edge; crates/flow-storage-pg/tests/conformance.rs pins them together.
BEGIN;

-- An UPDATE that does not change `state` is not a transition. `heartbeat_activity`
-- legitimately writes Running rows without moving them, so both triggers below
-- fire only on an actual state change and self-edges are never evaluated.
CREATE FUNCTION aegis.enforce_activity_transition()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.state || '->' || NEW.state) NOT IN (
        'Pending->Running',
        'Running->Succeeded',
        'Running->RetryWaiting',
        'Running->Failed',
        'Running->Ambiguous',
        'RetryWaiting->Pending',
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
CREATE TRIGGER activities_transition_guard
    BEFORE UPDATE OF state ON aegis.activities
    FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state)
    EXECUTE FUNCTION aegis.enforce_activity_transition();

-- Workflow transitions had no database-side enforcement at all before this
-- migration. Creation state is still not constrained here: inserting a workflow
-- directly as 'Running' remains possible until the write path exists.
CREATE FUNCTION aegis.enforce_workflow_transition()
RETURNS TRIGGER LANGUAGE plpgsql AS $$
BEGIN
    IF (OLD.state || '->' || NEW.state) NOT IN (
        'Created->Running',
        'Created->Cancelled',
        'Running->Waiting',
        'Running->Completed',
        'Running->Failed',
        'Running->Cancelled',
        'Waiting->Running',
        'Waiting->Failed',
        'Waiting->Cancelled'
    ) THEN
        RAISE EXCEPTION 'illegal workflow transition: % -> %', OLD.state, NEW.state
            USING ERRCODE = 'P2003';
    END IF;
    RETURN NEW;
END;
$$;
CREATE TRIGGER workflows_transition_guard
    BEFORE UPDATE OF state ON aegis.workflows
    FOR EACH ROW
    WHEN (OLD.state IS DISTINCT FROM NEW.state)
    EXECUTE FUNCTION aegis.enforce_workflow_transition();

-- Resolve an ambiguous external outcome using evidence the engine cannot
-- obtain by itself. The caller has checked the external system; Aegis Flow
-- only records which of the three permitted resolutions was established.
--
-- No fencing token is required, and that is deliberate: an Ambiguous activity
-- has no owner. `lease_fields_match_state` guarantees its worker_id/lease_token/
-- lease_until are already NULL, so there is no lease to fence against. Two
-- concurrent reconciliations are made safe by the row lock plus the
-- `state = 'Ambiguous'` predicate: the first wins, the second returns false.
--
-- `false` means the activity was not found or was not Ambiguous. It never means
-- the external system was checked and found unchanged.
CREATE FUNCTION aegis.reconcile_activity(
    p_activity_id UUID,
    p_resolution TEXT,
    p_retry_delay INTERVAL DEFAULT NULL
) RETURNS BOOLEAN LANGUAGE plpgsql AS $$
DECLARE
    affected_workflow UUID;
    new_state TEXT;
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
    -- Retry scheduling stays on database time, as in finish_activity.
    IF new_state = 'RetryWaiting' THEN
        IF p_retry_delay IS NULL OR p_retry_delay < INTERVAL '0 seconds' THEN
            RAISE EXCEPTION 'SafeToRetry reconciliation requires a nonnegative retry delay';
        END IF;
    ELSIF p_retry_delay IS NOT NULL THEN
        RAISE EXCEPTION 'only SafeToRetry reconciliation accepts a retry delay';
    END IF;

    WITH db_time AS MATERIALIZED (SELECT clock_timestamp() AS now_at)
    UPDATE aegis.activities AS a SET
        state = new_state,
        -- Already NULL for any non-Running state; written explicitly so that
        -- reconciliation can never hand a resolved activity back to an owner.
        worker_id = NULL,
        lease_token = NULL,
        lease_until = NULL,
        available_at = CASE WHEN new_state = 'RetryWaiting'
                            THEN t.now_at + p_retry_delay ELSE a.available_at END,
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
