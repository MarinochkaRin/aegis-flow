#!/usr/bin/env bash
# Shared helper: run one Cargo test binary against a disposable database on the
# LOCAL dev Compose instance.
#
# Each integration suite gets its own database. Suites are queue-scoped since
# 0003, so they no longer need `serial_test` to avoid claiming each other's
# work, but a private database still keeps schema-level assertions (row counts,
# recovery batches) independent of whatever else has run.
#
# Source this file, then call:
#   aegis_run_with_temp_db <db-prefix> <cargo test arguments...>

aegis_require_tools() {
    command -v cargo >/dev/null || { echo 'cargo is required' >&2; exit 1; }
    command -v docker >/dev/null || { echo 'docker is required' >&2; exit 1; }
    [[ -f compose.postgres.yml && -d db/migrations ]] || {
        echo 'Run from an Aegis Flow repo with Compose and db/migrations' >&2
        exit 1
    }
}

aegis_psql() {
    local database="$1"
    shift
    docker compose -f compose.postgres.yml exec -T postgres \
        psql -X -v ON_ERROR_STOP=1 -U aegis_flow -d "$database" "$@"
}

aegis_wait_for_postgres() {
    docker compose -f compose.postgres.yml up -d postgres >/dev/null
    printf 'Waiting for PostgreSQL'
    for _ in $(seq 1 40); do
        if docker compose -f compose.postgres.yml exec -T postgres \
                pg_isready -U aegis_flow -d aegis_flow >/dev/null 2>&1; then
            echo ' ready'
            return 0
        fi
        printf '.'
        sleep 1
    done
    echo >&2
    echo 'PostgreSQL did not become ready' >&2
    exit 1
}

# Set by aegis_run_with_temp_db. Deliberately global: the EXIT trap runs after
# the function has returned, so a `local` would be out of scope by then and the
# database would leak.
AEGIS_TEMP_DB=""

aegis_drop_temp_db() {
    [[ -n "$AEGIS_TEMP_DB" ]] || return 0
    local database="$AEGIS_TEMP_DB"
    AEGIS_TEMP_DB=""
    if aegis_psql postgres \
            -c "DROP DATABASE IF EXISTS \"$database\" WITH (FORCE)" >/dev/null; then
        echo "Temporary test database removed: $database"
    else
        echo "WARNING: clean up test database manually: $database" >&2
    fi
}

aegis_run_with_temp_db() {
    local prefix="$1"
    shift
    aegis_require_tools
    aegis_wait_for_postgres

    local test_db="aegis_${prefix}_$(date +%s)_${RANDOM}${RANDOM}"
    [[ "$test_db" =~ ^aegis_[a-z_]+_[0-9_]+$ ]] || {
        echo "Unsafe test database name: $test_db" >&2
        exit 1
    }

    trap aegis_drop_temp_db EXIT
    aegis_psql postgres -c "CREATE DATABASE \"$test_db\"" >/dev/null
    AEGIS_TEMP_DB="$test_db"
    echo "Temporary test database created: $test_db"

    local migration
    for migration in db/migrations/*.sql; do
        echo "Applying $migration"
        aegis_psql "$test_db" < "$migration" >/dev/null
    done

    AEGIS_TEST_DATABASE_URL="host=127.0.0.1 port=55432 user=aegis_flow password=aegis_flow_dev_only dbname=$test_db" \
        cargo test "$@"
}
