#!/usr/bin/env bash
# Succeed only when today's formula backup is present on the data branch.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

DAY="$(date -u +%F)"
BACKUP="backups/formulas_pre_perf_${DAY}.json"

git fetch origin data
if git cat-file -e "origin/data:${BACKUP}" 2>/dev/null; then
  echo "Formula backup published: ${BACKUP}"
  exit 0
fi

echo "Formula backup ${BACKUP} is not on the data branch; migration will not run."
exit 1
