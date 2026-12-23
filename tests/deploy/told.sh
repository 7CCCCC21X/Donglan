#!/bin/bash
# bash tests/deploy/told.sh FOLDER: what vm-setup.sh tells the build of the files in FOLDER (sent.sh put them there), by its own
# line — RULETAKER_BUILD=the commit's id. The tests must pass told it as well: the VM's always are.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
APP="$(cd "${1:?usage: told.sh FOLDER}" && pwd)"
eval "$(sed -n 's/^ *\(RULETAKER_BUILD="$(\)/\1/p' "$ROOT/deploy/gcp/vm-setup.sh")"
[[ "$RULETAKER_BUILD" =~ ^[0-9a-f]{9}\+?$ ]] || { echo "no commit's id: \"$RULETAKER_BUILD\"" >&2; exit 1; }
echo "RULETAKER_BUILD=$RULETAKER_BUILD"
