#!/usr/bin/env bash
# Rust <-> PostgreSQL transition conformance tests (ADR-0002).
set -euo pipefail
ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$ROOT"
source scripts/lib/temp-db.sh
aegis_run_with_temp_db conformance -p flow-storage-pg --test conformance -- --nocapture
