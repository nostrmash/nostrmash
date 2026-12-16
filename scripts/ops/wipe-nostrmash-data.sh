#!/usr/bin/env bash
# The previous name-based volume deletion could include unrelated stores.
set -eu
printf '%s\n' 'Retired. Review the exact store allowlist and authorization gate in docs/design/pre-reset-evidence-and-storage-roadmap.md.' >&2
exit 2
