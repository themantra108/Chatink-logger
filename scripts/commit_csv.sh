#!/usr/bin/env bash
# Commit public CSV outputs as github-actions[bot]. No-op when nothing changed.
# Rebase onto origin/main and retry the push so overlapping jobs stay concurrency-safe.
set -euo pipefail

MSG="${1:-Update market data CSVs}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

git config user.name "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

git add data docs/backtests
if git diff --cached --quiet; then
  echo "No CSV changes"
  exit 0
fi

git commit -m "$MSG"

resolve_csv_conflicts() {
  local conflict
  conflict="$(git diff --name-only --diff-filter=U || true)"
  if [ -z "$conflict" ]; then
    return 0
  fi
  # During rebase, --theirs is the CSV commit being replayed.
  while IFS= read -r path; do
    case "$path" in
      data/*|docs/backtests/*)
        git checkout --theirs -- "$path"
        git add -- "$path"
        ;;
      *)
        echo "Unexpected rebase conflict: $path"
        git rebase --abort || true
        return 1
        ;;
    esac
  done <<< "$conflict"
  GIT_EDITOR=true git rebase --continue
}

for attempt in 1 2 3 4 5 6; do
  git fetch origin main
  if ! git rebase origin/main; then
    if ! resolve_csv_conflicts; then
      echo "CSV rebase failed"
      exit 1
    fi
  fi
  if git push origin HEAD:main; then
    echo "Pushed CSV commit"
    exit 0
  fi
  echo "Push retry $attempt"
  sleep $((attempt * 3))
done

echo "Could not push CSV commit"
exit 1
