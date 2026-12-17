#!/usr/bin/env bash
# Write path and activity data model tests (ADR-0003).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source scripts/lib/temp-db.sh
aegis_run_with_temp_db writepath -p flow-storage-pg --test write_path -- --nocapture
