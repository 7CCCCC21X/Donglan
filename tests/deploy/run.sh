#!/bin/bash
# Every test of the deployment's scripts, side by side: bash tests/deploy/run.sh (after cargo build --locked). Offline; each in
# a folder of its own, with stand-ins for the machines' tools.
set -u
cd "$(dirname "$0")" || exit 2
logs="$(mktemp -d)"
trap 'rm -rf "$logs"' EXIT
tests=(near commands settings setup backup)
for t in "${tests[@]}"; do
  (bash "$t.sh" > "$logs/$t" 2>&1; echo $? > "$logs/$t.exit") &
done
wait
bad=0
for t in "${tests[@]}"; do
  code="$(cat "$logs/$t.exit" 2>/dev/null)"
  if [ "$code" = 0 ]; then
    echo "$t: $(grep -c '^ok ' "$logs/$t") checks ok"
  else
    bad=1
    echo "$t: FAILED (exit ${code:-?})"
    sed 's/^/  /' "$logs/$t"
  fi
done
exit "$bad"
