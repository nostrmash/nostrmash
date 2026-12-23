#!/usr/bin/env bash
set -euo pipefail
umask 077

mode=$1
before=$2
target=$3
reason=$4
[[ "$mode" == prepare || "$mode" == finalize ]]
[[ "$before" =~ ^[0-9a-f]{40}$ && "$target" =~ ^[0-9a-f]{40}$ && "$reason" == runtime ]]

pool=${NOSTRMASH_RELEASE_ARCHIVE_ROOT:?}
state=${NOSTRMASH_RELEASE_STATE:?}
lease=${NOSTRMASH_RELEASE_LEASE:?}
recovery=${NOSTRMASH_RELEASE_RECOVERY_DIR:?}
archive_tool=scripts/ops/release-rollback.py
schema=$(jq -er '.schema' "$pool/$before/release.json")
[[ "$schema" =~ ^migrations/[0-9]+_[a-zA-Z0-9_]+\.sql$ ]]
read -r pool_limit archive_limit < <(
  jq -er '[.archive_pool_limit_bytes, .maximum_compressed_capture_bytes] | @tsv' "$recovery/rollback-pool-policy.json"
)
[[ "$pool_limit" =~ ^[1-9][0-9]*$ && "$archive_limit" =~ ^[1-9][0-9]*$ ]]
reserve=212420000000
funding=3500000000
protected=()
if [[ -f "$state/retained-recovery-sets" ]]; then
  while IFS= read -r release_set; do
    [[ "$release_set" =~ ^[0-9a-f]{40}(\.[0-9a-f]{64})?$ ]]
    protected+=(--protect "$release_set")
  done < "$state/retained-recovery-sets"
fi

read_prior() {
  IFS= read -r previous < "$state/previous-recovery-set"
  [[ "$previous" =~ ^[0-9a-f]{40}(\.[0-9a-f]{64})?$ ]]
}

verify_archive() {
  local release_set=$1
  python3 -B "$archive_tool" verify "$pool/$release_set" \
    --source "${release_set%%.*}" --schema "$schema" > /dev/null
}

require_headroom() {
  python3 -B - "$lease" "$pool" "$reserve" "$funding" <<'PY'
from datetime import datetime, timezone
import json
from pathlib import Path
import shutil
import sys

lease, pool, reserve, funding = sys.argv[1:]
evidence = json.loads(Path(lease).read_text())
age = (datetime.now(timezone.utc) - datetime.fromisoformat(evidence["observed_at"])).total_seconds()
if evidence.get("allow") is not True or not 0 <= age < 15:
    raise SystemExit("Release capture requires the current permitting operating lease")
if shutil.disk_usage(pool).free < int(reserve) + int(funding):
    raise SystemExit("Release capture would exceed the funded physical headroom")
PY
}

if ! git diff --quiet "$before" "$target" -- migrations; then
  echo 'Use the existing schema compatibility and recovery procedure before publishing this revision.' >&2
  exit 1
fi
require_headroom

if [[ "$mode" == prepare ]]; then
  read_prior
  python3 -B "$archive_tool" inventory "$pool" --deployed "$before" --previous "$previous" \
    --schema "$schema" --verified-pair --pool-limit "$pool_limit" --next-archive-limit "$archive_limit" "${protected[@]}" |
    jq -e '.remaining_after_reservation >= 0 and (.staging | length == 0)' > /dev/null
  verify_archive "$before"
  verify_archive "$previous"
  exec "$recovery/verify-live" "$before" "$previous" "$schema"
fi

if [[ ! -f "$pool/$target/release.json" ]]; then
  # Keep the existing capture checks and host budget. Use the verified schema
  # of the preceding release for this migration-free rollout.
  sed "s|^schema=.*$|schema=$schema|" "$recovery/capture-verified-release.sh" |
    ionice -c3 nice -n 19 bash -s -- "$target" "$before" "${NOSTRMASH_RELEASE_PROFILE_WORKERS:?}" "$archive_limit"
fi
verify_archive "$target"
"$recovery/verify-live" "$target" "$before" "$schema"
python3 -B "$archive_tool" retire "$pool" --rotate --verified-pair --deployed "$target" --previous "$before" \
  --schema "$schema" --pool-limit "$pool_limit" --next-archive-limit "$archive_limit" \
  --lease "$lease" --reserve "$reserve" --verify-live "$recovery/verify-live" "${protected[@]}"
next=$(mktemp "$state/.previous-recovery-set.XXXXXX")
trap 'rm -f -- "$next"' EXIT
printf '%s\n' "$before" > "$next"
mv -- "$next" "$state/previous-recovery-set"
