#!/bin/bash
# bash tests/deploy/sent.sh FOLDER: the files `rt.sh update` sends to the VM — by rt.sh's own function, its SSH replaced by an
# extraction here — into FOLDER (made; it must not hold any yet), and the commit's id it leaves beside them. What builds and passes
# there, told that id as vm-setup.sh tells the build (tests/deploy/told.sh), builds and passes on the VM.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
to="${1:?usage: sent.sh FOLDER}"
mkdir -p "$to"
[ -z "$(ls -A "$to")" ] || { echo "$to is not empty" >&2; exit 2; }
to="$(cd "$to" && pwd)"
eval "$(sed -n '/^upload_code() {/,/^}/p; /^build_id() {/,/^}/p' "$ROOT/deploy/gcp/rt.sh")"
ssh_to() {  # (name, zone, --command, what is done there: the id is in it)
  tar xzf - -C "$to"
  [[ "${4:-}" =~ echo\ \'([^\']*)\'\ \|\ sudo\ tee\ /opt/ruletaker/BUILD ]] || { echo "rt.sh names no commit any more" >&2; return 1; }
  echo "${BASH_REMATCH[1]}" > "$to/BUILD"
}
upload_code vm zone
