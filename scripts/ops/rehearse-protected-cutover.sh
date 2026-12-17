#!/usr/bin/env bash
# Synthetic CI exercise of the exact schema-173 protected restore mode.
set -euo pipefail

if [[ "${GITHUB_ACTIONS:-}" != "true" || "${TEST_DATABASE_URL:-}" != "postgres://nostrmash:nostrmash@localhost:5432/nostrmash?sslmode=disable" ]]; then
  echo "Use only the dedicated ephemeral PostgreSQL service in hosted CI." >&2
  exit 1
fi

export DATABASE_URL="postgres://nostrmash:nostrmash@localhost:5432/postgres?sslmode=disable"
psql_args=("$DATABASE_URL" -X -v ON_ERROR_STOP=1)
scratch="$(mktemp -d)"
trap 'rm -rf -- "$scratch"' EXIT

start=$SECONDS
go test ./internal/dbmigrate -run '^TestPrepareProtectedRestoreRehearsalAt173$' -count=1
echo "Historical schema-173 fixture including startup and compilation elapsed $((SECONDS-start)) seconds."

python3 - "$scratch" <<'PY'
import json
from pathlib import Path
import sys

directory = Path(sys.argv[1])
stamp = "2026-12-01T00:00:00Z"
tables = {
    "trust_seeds": [{"pubkey": "79be667ef9dcbbac55a06295ce870b07029bfcdb2dce28d959f2815b16f81798", "is_active": True, "note": "synthetic seed",
                     "created_at": stamp, "updated_at": stamp}],
    "spam_accounts": [{"pubkey": "2" * 64}],
    "confirmed_reply_patterns": [{"author_pubkey": "3" * 64, "content_sha256": "4" * 64}],
    "curated_reads_topics": [{"topic": "fixture", "rank": 0}],
    "curated_featured_authors": [],
    "curated_recommended_reads": [],
    "curated_creator_paid_tiers": [],
}
document = {"schema": 173, "version": 1, "tables": tables}
(directory / "valid.json").write_text(json.dumps(document), encoding="utf-8")
tables["confirmed_reply_patterns"][0]["content_sha256"] = "invalid"
(directory / "invalid.json").write_text(json.dumps(document), encoding="utf-8")
PY

restore() {
  python3 scripts/ops/render-protected-restore.py --approved-empty-schema-173 < "$1" | psql "${psql_args[@]}"
}

expect_refusal() {
  local fixture="$1"
  local diagnostic="$2"
  if restore "$fixture" > "$scratch/failed.log" 2>&1 || ! grep -Fq "$diagnostic" "$scratch/failed.log"; then
    cat "$scratch/failed.log" >&2
    echo "Expected the restore to reject the fixture for the named reason." >&2
    exit 1
  fi
}

expect_refusal "$scratch/valid.json" 'expected the fresh schema-173 cutover database'
psql "${psql_args[@]}" -f scripts/ops/qualified-audience-pause.sql
expect_refusal "$scratch/invalid.json" 'violates check constraint'
counts="$(psql "${psql_args[@]}" -Atc 'SELECT (SELECT count(*) FROM trust_seeds), (SELECT count(*) FROM spam_accounts), (SELECT count(*) FROM confirmed_reply_patterns)')"
if [[ "$counts" != "0|0|0" ]]; then
  echo "Invalid restore partially committed." >&2
  exit 1
fi

start=$SECONDS
restore "$scratch/valid.json"
echo "Fence plus atomic recovery confirmed, successful restore elapsed $((SECONDS-start)) seconds."
expect_refusal "$scratch/valid.json" 'restore requires empty protected relation'

# The recovery artifact is intentionally schema-173. The subsequent service
# rehearsal runs the actual candidate release against the restored records.
go run ./cmd/migrate
