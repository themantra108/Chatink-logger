#!/usr/bin/env bash
# Publish public CSV outputs to the unprotected `data` branch.
# The branch holds only the CSV files and a short README at its root.
# Fetch, update, commit if changed, and push. Never force-push.
set -euo pipefail

MSG="${1:-Update market data CSVs}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
cd "$ROOT"

git config user.name "github-actions[bot]"
git config user.email "41898282+github-actions[bot]@users.noreply.github.com"

WORKDIR="$(mktemp -d)"
cleanup() {
  git -C "$ROOT" worktree remove --force "$WORKDIR" >/dev/null 2>&1 || true
  rm -rf "$WORKDIR"
}
trap cleanup EXIT

if git ls-remote --exit-code --heads origin data >/dev/null 2>&1; then
  git fetch origin data
  git worktree add -B data "$WORKDIR" origin/data
else
  git worktree add --detach "$WORKDIR" HEAD
  git -C "$WORKDIR" checkout --orphan data
  git -C "$WORKDIR" rm -rf . >/dev/null 2>&1 || true
  find "$WORKDIR" -mindepth 1 -maxdepth 1 ! -name .git -exec rm -rf {} +
fi

shopt -s nullglob
copied=0
for src in "$ROOT"/data/*.csv "$ROOT"/docs/backtests/*.csv; do
  cp "$src" "$WORKDIR/$(basename "$src")"
  copied=1
done
if [ -d "$ROOT/data/backups" ]; then
  mkdir -p "$WORKDIR/backups"
  for src in "$ROOT"/data/backups/*.json; do
    cp "$src" "$WORKDIR/backups/$(basename "$src")"
    copied=1
  done
fi
if [ "$copied" -eq 0 ]; then
  echo "No CSV files to publish"
  exit 0
fi

cat > "$WORKDIR/README.md" <<'EOF'
# Market-data CSVs

This orphan branch holds the public CSV files written by GitHub Actions.
`main` is protected, so the jobs publish here instead.

Raw URL pattern:

https://raw.githubusercontent.com/themantra108/jeff-sun-nse-system/data/<file>.csv

Files contain market data and scan outputs only. Journal, positions, P&L, capital, and risk values are not written here.
EOF

git -C "$WORKDIR" add -A
if git -C "$WORKDIR" diff --cached --quiet; then
  echo "No CSV changes"
  exit 0
fi

git -C "$WORKDIR" commit -m "$MSG"

for attempt in 1 2 3 4 5 6; do
  if git -C "$WORKDIR" push origin HEAD:data; then
    echo "Pushed CSV commit to data"
    exit 0
  fi
  echo "Push retry $attempt"
  git fetch origin data
  git -C "$WORKDIR" pull --rebase origin data
  sleep $((attempt * 3))
done

echo "Could not push CSV commit to data"
exit 1
