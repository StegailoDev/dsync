#!/usr/bin/env bash
# Prints the CHANGELOG.md section of a version; fails if there is none.
set -euo pipefail
cd "$(dirname "$0")/.."
notes=$(awk -v heading="## $1" '
    $0 == heading { on = 1; next }
    /^## / { on = 0 }
    on' CHANGELOG.md)
if [ -z "${notes//[[:space:]]/}" ]; then
    echo "CHANGELOG.md has no section \"## $1\"" >&2
    exit 1
fi
printf '%s\n' "$notes"
