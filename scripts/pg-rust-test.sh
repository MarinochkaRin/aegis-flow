#!/usr/bin/env bash
# Storage adapter fencing and concurrent-claim tests.
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source scripts/lib/temp-db.sh
aegis_run_with_temp_db storage -p flow-storage-pg --test pg_storage -- --nocapture
