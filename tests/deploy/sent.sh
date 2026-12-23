#!/bin/bash
# bash tests/deploy/sent.sh FOLDER: the files `rt.sh update` sends to the VM — by rt.sh's own function, its SSH replaced by an
# extraction here — into FOLDER (made; it must not hold any yet). What builds and passes there builds and passes on the VM.
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/../.." && pwd)"
to="${1:?usage: sent.sh FOLDER}"
mkdir -p "$to"
[ -z "$(ls -A "$to")" ] || { echo "$to is not empty" >&2; exit 2; }
to="$(cd "$to" && pwd)"
eval "$(sed -n '/^upload_code() {/,/^}/p; /^build_id() {/,/^}/p' "$ROOT/deploy/gcp/rt.sh")"
ssh_to() { tar xzf - -C "$to"; }
upload_code vm zone
