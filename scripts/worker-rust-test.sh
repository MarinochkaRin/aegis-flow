#!/usr/bin/env bash
# Worker runtime tests against real PostgreSQL.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source scripts/lib/temp-db.sh
aegis_run_with_temp_db worker -p flow-worker --test worker_pg -- --nocapture
