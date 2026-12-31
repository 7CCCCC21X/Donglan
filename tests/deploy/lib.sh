# Sourced by the tests beside it. Each works in a folder of its own ($T), with stand-ins for what only the machines have (gcloud,
# systemd, sudo, curl): nothing outside that folder is read, written or reached. PROGRAM: the service's program to use — by
# default the newest this repository's target/ holds.
# shellcheck shell=bash
set -u
REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)"
GCP="$REPO/deploy/gcp"
# shellcheck disable=SC2012
PROGRAM="${PROGRAM:-$(ls -t "$REPO"/target/release/ruletaker "$REPO"/target/debug/ruletaker 2>/dev/null | head -1)}"
[ -x "$PROGRAM" ] || { echo "no program to test with: cargo build --locked first, or PROGRAM=path"; exit 2; }
T="$(mktemp -d)"
trap 'rm -rf "$T"' EXIT
bad=0
out=""

check() {  # check WHAT TEST: TEST (a shell expression; $out is the last command's output, $code its exit) said to hold or not
  if eval "$2"; then
    echo "ok   $1"
  else
    echo "FAIL $1"
    printf '%s\n' "$out" | tail -15 | sed 's/^/     | /'
    bad=1
  fi
}

run() {  # run COMMAND...: its output in $out, its exit in $code
  out="$("$@" 2>&1)"
  code=$?
}

stub() {  # stub NAME SCRIPT: a stand-in for a command, first in the PATH
  mkdir -p "$T/bin"
  printf '#!/bin/bash\n%s\n' "$2" > "$T/bin/$1"
  chmod +x "$T/bin/$1"
}

page() {  # page JSON: what the service's /status.json answers from now on ("" : no connection; "403": refused)
  printf '%s' "$1" > "$T/status.json"
}

stub_curl() {  # curl, as vm-call.sh and vm-key.sh call it: /status.json from page(), /healthz while $T/healthy is there —
  # $T/other_page: the port answers, with an error (another program's page: curl's own 22 with -f, 0 without). What it was
  # called with goes to $T/curl.log
  # shellcheck disable=SC2016
  stub curl 'out=/dev/null; url="${*: -1}"; fail=0; echo "$*" >> "'"$T"'/curl.log"
while [ $# -gt 0 ]; do [ "$1" = -o ] && out="$2"; [ "$1" != -f ] || fail=1; shift; done
case "$url" in
  */healthz) if [ -e "'"$T"'/other_page" ]; then [ "$fail" = 0 ] || exit 22; exit 0; fi; [ -e "'"$T"'/healthy" ]; exit ;;
esac
body="$(cat "'"$T"'/status.json" 2>/dev/null)"
case "$body" in
  "") printf 000; exit 7 ;;
  403) printf 403 ;;
  *) printf "%s" "$body" > "$out"; printf 200 ;;
esac'
}

finish() {
  [ "$bad" = 0 ] && echo "ALL OK"
  exit "$bad"
}
