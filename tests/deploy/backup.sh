#!/bin/bash
# rt.sh backup against a stand-in for gcloud that runs the "remote" command here, /var/lib/ruletaker replaced by a folder
. "$(dirname "$0")/lib.sh"
mkdir -p "$T/vm" "$T/home"
stub sudo 'exec "$@"'
# shellcheck disable=SC2016
stub gcloud 'case "$*" in
  "auth list"*) echo someone; exit 0 ;;
  "config get-value"*) echo proj; exit 0 ;;
  "compute firewall-rules describe"*) exit 1 ;;
esac
[ ! -f "$T_DOWN" ] || { echo "ssh: connect refused" >&2; exit 255; }
while [ $# -gt 0 ]; do [ "$1" = --command ] && { cmd="$2"; break; }; shift; done
cmd="${cmd//\/var\/lib\/ruletaker/$T_VM}"
if [ -f "$T_CUT" ] && [[ "$cmd" == *"cat "* ]]; then bash -c "$cmd" | head -c 1000; exit 0; fi
exec bash -c "$cmd"'
export PATH="$T/bin:$PATH" HOME="$T/home" T_VM="$T/vm" T_DOWN="$T/down" T_CUT="$T/cut"
rt() { bash "$GCP/rt.sh" "$@"; }
run rt backup
check "none there" '[ $code = 1 ] && [[ "$out" == *"还没有备份"* ]]'
mkdir "$T/vm/backup"
for d in 2026-12-21 2026-12-22 2026-12-23; do head -c 200000 /dev/urandom > "$T/vm/backup/ruletaker-$d.sqlite3"; done
echo x > "$T/vm/backup/ruletaker.part"; echo x > "$T/vm/backup/zz.sqlite3"; echo x > "$T/vm/backup/ruletaker-2026-12-24.sqlite3.bad"
run rt backup
check "the newest brought, whole" '[ $code = 0 ] && cmp -s "$T/vm/backup/ruletaker-2026-12-23.sqlite3" "$T/home/ruletaker-backup/ruletaker-2026-12-23.sqlite3" && [ "$(ls "$T/home/ruletaker-backup" | wc -l)" = 1 ]'
check "private here" '[ "$(stat -c %a "$T/home/ruletaker-backup")" = 700 ] && [ "$(stat -c %a "$T/home/ruletaker-backup/ruletaker-2026-12-23.sqlite3")" = 600 ]'
run rt backup "$T/my dir"
check "a folder of one's own, with a space" '[ $code = 0 ] && [ -f "$T/my dir/ruletaker-2026-12-23.sqlite3" ]'
touch "$T/cut"; run rt backup "$T/cutdir"; rm "$T/cut"
check "cut on the way: nothing left" '[ $code = 1 ] && [[ "$out" == *"没拷完整"* ]] && [ -z "$(ls "$T/cutdir")" ]'
touch "$T/down"; run rt backup; rm "$T/down"
check "the VM out of reach" '[ $code = 1 ] && [[ "$out" == *"连不上虚拟机"* ]]'
run rt help
check "named in the help" '[[ "$out" == *"rt.sh backup [文件夹]"* ]]'
finish
