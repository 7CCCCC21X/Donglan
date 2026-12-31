#!/bin/bash
# vm-key.sh put / edit / apply / restart / start / booted / quiet / rollback against stand-ins for systemd, curl and the
# service's program
. "$(dirname "$0")/lib.sh"
stub_curl
mkdir -p "$T/store" "$T/db"
# systemd-run: the command as it is (after --), with STATE_DB set
# shellcheck disable=SC2016
stub sdrun 'while [ $# -gt 0 ]; do case "$1" in -p) shift 2 ;; -*) shift ;; *) break ;; esac; done
STATE_DB="$STATE_DB_T" exec "$@"'
# shellcheck disable=SC2016
stub systemctl 'echo "$*" >> "$T_LOG"
case "$1" in
  restart) echo active > "$T_STATE"; [ ! -f "$T_FAILS" ] || cp "$T_FAILS" "$T_STATE"; ! grep -qs "^# dies" "$RT_BIN" || echo failed > "$T_STATE" ;;
  is-active) [ "$(cat "$T_STATE")" = active ] ;;
esac'
export STATE_DB_T="$T/db/s.sqlite3" T_LOG="$T/log" T_STATE="$T/state" T_FAILS="$T/fails"
echo active > "$T/state"; : > "$T/log"; touch "$T/healthy"
page '{"busy_in_s":null}'
F="$T/env"
printf 'RULE_TAKER=paper\nPREDICT_API_KEY=k\nRULE_GOLD_SHARES=100\n' > "$F"
export RT_ENV="$F" RT_STORE="$T/store/key" RT_SSTORE="$T/store/secrets" RT_UNIT="$T/unit" RT_SYSTEMD_RUN="$T/bin/sdrun" \
  RT_SYSTEMCTL="$T/bin/systemctl" RT_CURL="$T/bin/curl" RT_AS="" RT_WAIT=1 RT_RUN="$PROGRAM" RT_BIN="$T/ruletaker" RT_LOCK="$T/lock"
export PATH="$T/bin:$PATH"
key() { bash "$GCP/vm-key.sh" "$@"; }
put() { printf '%s\n' "$2" | key put "$1"; }
restarted() { grep -q '^restart' "$T/log"; }

# -- one setting --
# a name the service does not know: refused before anything is written or restarted
run put RULE_GOLD_SHARE 30
check "unknown name refused" '[ $code = 2 ] && [[ "$out" == *"是不是 RULE_GOLD_SHARES"* ]] && ! grep -q GOLD_SHARE= "$F" && ! restarted'
run put RULE_GOLD_SHARES 120
check "known name written" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=120 "$F" && [[ "$out" == *"服务按新设置运行"* ]] && restarted'
run put RULE_GOLD_SHARES many
check "bad value put back" '[ $code = 1 ] && grep -qx RULE_GOLD_SHARES=120 "$F"'
# the bot has saved another value over it: said not in force
python3 - "$STATE_DB_T" <<'P'
import json, sqlite3, sys
c = sqlite3.connect(sys.argv[1]); c.execute("PRAGMA journal_mode=WAL")
c.execute("CREATE TABLE IF NOT EXISTS kv (key TEXT PRIMARY KEY, value TEXT NOT NULL)")
c.execute("INSERT OR REPLACE INTO kv VALUES (?, ?)", ("control:settings", json.dumps({"RULE_GOLD_SHARES": "300"}))); c.commit(); c.close()
P
run put RULE_GOLD_SHARES 90
check "overridden value said" '[ $code = 0 ] && [[ "$out" == *"实际用的是 300"* && "$out" == *"/reset RULE_GOLD_SHARES"* && "$out" == *"没有按设置文件的值生效"* && "$out" != *"服务按新设置运行"* ]]'
run key apply
check "apply names it too" '[ $code = 0 ] && [[ "$out" == *"已保存，服务按新设置运行"* && "$out" == *"实际用的是 300"* ]]'
rm -f "$STATE_DB_T"*

# -- one change at a time --
( flock 9; sleep 3 ) 9> "$RT_LOCK" & holder=$!; sleep 0.3
cp "$F" "$T/before"; : > "$T/log"
export RT_LOCK_WAIT=1; run put RULE_GOLD_SHARES 80; unset RT_LOCK_WAIT
check "another window's change too long: told, nothing done" '[ $code = 1 ] && [[ "$out" == *"另一个窗口正在改设置"* ]] && cmp -s "$F" "$T/before" && ! restarted'
run put RULE_GOLD_SHARES 80
check "waited for" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=80 "$F" && ! kill -0 "$holder" 2>/dev/null'
wait "$holder"
puts=()
for one in RULE_OIL_SHARES=31 RULE_PRESEND_SHARES=32 RULE_MAX_DAILY_LOSS_USD=33 RULE_WS_CONNECTIONS=2 RULE_GOLD_SHARES=35; do
  put "${one%=*}" "${one#*=}" > /dev/null 2>&1 & puts+=($!)
done
wait "${puts[@]}"; out="$(cat "$F")"
check "five at once: none lost" '[ "$(grep -cxE "RULE_OIL_SHARES=31|RULE_PRESEND_SHARES=32|RULE_MAX_DAILY_LOSS_USD=33|RULE_WS_CONNECTIONS=2|RULE_GOLD_SHARES=35" "$F")" = 5 ] && [ "$(wc -l < "$F")" = 7 ]'
export RT_LOCK="$T/none/lock"; run put RULE_GOLD_SHARES 36; export RT_LOCK="$T/lock"
check "no lock to be had: nothing done" '[ $code = 1 ] && [[ "$out" == *"锁文件"* ]] && grep -qx RULE_GOLD_SHARES=35 "$F"'

# -- the file edited --
# editor SCRIPT: what the editor does to the copy ($1) each time it is opened; $T/opened counts
editor() { rm -f "$T/opened"; printf '#!/bin/bash\nn=$(( $(cat "%s/opened" 2>/dev/null || echo 0) + 1 )); echo $n > "%s/opened"\n%s\n' "$T" "$T" "$1" > "$T/editor"; chmod +x "$T/editor"; }
export RT_EDITOR="$T/editor"
edit() { printf "${1:-}" | key edit; }
: > "$T/log"
editor ':'; run edit
check "edit: nothing changed, nothing restarted" '[ $code = 0 ] && [[ "$out" == *"设置没有改动"* ]] && ! restarted && [ ! -e "$F.edit" ]'
editor 'sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=41/ "$1"'; run edit
check "edit: taken" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=41 "$F" && [[ "$out" == *"服务按新设置运行"* ]] && restarted && [ ! -e "$F.edit" ] && [ ! -e "$F.prev" ]'
cp "$F" "$T/before"; : > "$T/log"
editor 'sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=many/ "$1"'; run edit 'q\n'
check "edit: a mistake given up" '[ $code = 1 ] && cmp -s "$F" "$T/before" && ! restarted && [ ! -e "$F.edit" ]'
# changed elsewhere while the editor was open (rt.sh set in another window): the newer file opened again, both kept
other="printf '77\n' | bash $GCP/vm-key.sh put RULE_OIL_SHARES > $T/other 2>&1"
editor '[ $n != 1 ] || '"$other"'; sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=42/ "$1"'; run edit '\n'
check "edit: changed elsewhere meanwhile: opened again" '[ $code = 0 ] && [ "$(cat "$T/opened")" = 2 ] && grep -qx RULE_GOLD_SHARES=42 "$F" && grep -qx RULE_OIL_SHARES=77 "$F" && [[ "$out" == *"在别处被改过（RULE_OIL_SHARES）"* && "$out" == *"你改过：RULE_GOLD_SHARES）"* ]]'
other="${other/77/78}"
editor '[ $n != 1 ] || '"$other"'; sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=43/ "$1"'; run edit 'y\n'
check "edit: ... or one's own copy on purpose" '[ $code = 0 ] && [ "$(cat "$T/opened")" = 1 ] && grep -qx RULE_GOLD_SHARES=43 "$F" && grep -qx RULE_OIL_SHARES=77 "$F"'
other="${other/78/79}"
editor '[ $n != 1 ] || '"$other"'; sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=44/ "$1"'; run edit 'q\n'
check "edit: ... or given up" '[ $code = 1 ] && grep -qx RULE_GOLD_SHARES=43 "$F" && grep -qx RULE_OIL_SHARES=79 "$F" && [ ! -e "$F.edit" ]'
# the question holds no lock: a change in another window goes through while it waits, and is told of in its turn
other="${other/79/80}"
editor '[ $n != 1 ] || '"$other"'; sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=44/ "$1"'
answers() {
  for _ in $(seq 100); do ! grep -q "在别处被改过" "$T/edit.out" || break; sleep 0.05; done
  put RULE_PRESEND_SHARES 61 > "$T/late" 2>&1
  printf 'y\ny\n'
}
: > "$T/edit.out"; export RT_LOCK_WAIT=1; answers | key edit > "$T/edit.out" 2>&1; code=$?; unset RT_LOCK_WAIT; out="$(cat "$T/late" "$T/edit.out")"
check "edit: ... another window's change goes through while it is asked, and is told of" '[ $code = 0 ] && grep -q "已写进设置文件" "$T/late" && [ "$(grep -c "在别处被改过" "$T/edit.out")" = 2 ] && grep -q "在别处被改过（RULE_OIL_SHARES RULE_PRESEND_SHARES）" "$T/edit.out" && grep -qx RULE_GOLD_SHARES=44 "$F" && grep -qx RULE_OIL_SHARES=79 "$F" && ! grep -qx RULE_PRESEND_SHARES=61 "$F"'
# the connection cut in the editor: nano keeps what was typed in NAME.save — opened again the next time; an old one is not
sed 's/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=45/' "$F" > "$F.edit.save"; touch -d '+2 seconds' "$F.edit.save"
editor ':'; run edit
check "edit: what a cut connection left is opened again" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=45 "$F" && [ ! -e "$F.edit.save" ]'
sed 's/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=46/' "$F" > "$F.edit.save"; touch -d '-1 hour' "$F.edit.save"; run edit
check "edit: ... not one older than the settings" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=45 "$F" && [ ! -e "$F.edit.save" ]'
# a race on by the time the editor is closed: taken, not restarted
page '{"busy_in_s":0,"next_buy":null,"quiet_at":"12-24 02:00"}'; : > "$T/log"
editor 'sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=47/ "$1"'; run edit
check "edit: in a race: kept for the next restart" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=47 "$F" && ! restarted && [[ "$out" == *"没有重启"* && "$out" == *"12-24 02:00"* ]]'
editor 'sed -i s/^RULE_GOLD_SHARES=.*/RULE_GOLD_SHARES=48/ "$1"'; export RT_NOW=1; run edit; unset RT_NOW
check "edit: ... unless told so" '[ $code = 0 ] && restarted'

# -- a race near --
run key quiet; check "quiet: a race on" '[ $code = 1 ] && [[ "$out" == *"抢单时段"* ]]'
page '{"busy_in_s":59}'; run key quiet; check "quiet: a minute off" '[ $code = 1 ]'
page '{"busy_in_s":60}'; run key quiet; check "quiet: further off" '[ $code = 0 ] && [ -z "$out" ]'
page ''; run key quiet; check "quiet: not running" '[ $code = 0 ]'
page '{"busy_in_s":null}'

# -- after a restart of the machine --
printf '#!/bin/bash\n# new\nexec %s "$@"\n' "$PROGRAM" > "$T/ruletaker"; chmod +x "$T/ruletaker"
export RT_BOOT_WAIT=5
: > "$T/log"; run key booted; check "booted: answers" '[ $code = 0 ] && [[ "$out" == *"服务已经重新运行（"*"3."* ]] && ! restarted'
rm "$T/healthy"; s=$SECONDS; run key booted; took=$((SECONDS - s)); check "booted: silent but active, after RT_WAIT" '[ $code = 0 ] && [ $took -ge 1 ]'
# (another program on the port, answering with an error: not taken for the service's page — waited out as a silent one is)
touch "$T/other_page"; s=$SECONDS; run key booted; took=$((SECONDS - s)); rm "$T/other_page"
check "booted: another program's page on the port is not the service's" '[ $code = 0 ] && [ $took -ge 1 ]'
touch "$T/healthy"; echo activating > "$T/state"; (sleep 1; echo active > "$T/state") & run key booted; wait $!
check "booted: the network not there yet: waited for" '[ $code = 0 ]'
echo activating > "$T/state"; export RT_BOOT_WAIT=1; run key booted; unset RT_BOOT_WAIT
check "booted: does not come up" '[ $code = 1 ] && [[ "$out" == *"服务没起来"* ]] && ! restarted'
echo active > "$T/state"

# -- restart, start --
: > "$T/log"; run key start; check "start: running already: left alone" '[ $code = 0 ] && [[ "$out" == *"本来就在运行"* ]] && ! restarted'
echo inactive > "$T/state"; run key start; check "start" '[ $code = 0 ] && restarted && [[ "$out" == *"现在运行的是："*"3."* ]]'
: > "$T/log"; run key restart
check "restart" '[ $code = 0 ] && restarted && [[ "$out" == *"服务已重启"* && "$out" == *"现在运行的是："*"3."* ]]'
echo failed > "$T/fails"; run key restart
check "restart: does not come up" '[ $code = 1 ] && [[ "$out" == *"服务没起来"* && "$out" != *rollback* ]]'
printf '#!/bin/bash\n# old\nexec %s "$@"\n' "$PROGRAM" > "$T/ruletaker.prev"; chmod +x "$T/ruletaker.prev"; run key restart
check "restart: ... and there is a version to go back to" '[ $code = 1 ] && [[ "$out" == *"rt.sh rollback"* ]]'
rm "$T/fails" "$T/ruletaker.prev"

# -- a version an update has put in place and not started --
version() { printf '#!/bin/bash\n# %s\nexec %s "$@"\n' "$2" "$PROGRAM" > "$T/$1"; chmod +x "$T/$1"; }
waiting() { version ruletaker.prev old; version ruletaker "$1"; sha256sum < "$T/ruletaker" > "$T/ruletaker.untried"; : > "$T/log"; }
waiting new; run key restart
check "restart: a new version for the first time" '[ $code = 0 ] && grep -q "# new" "$T/ruletaker" && [ ! -e "$T/ruletaker.untried" ] && [[ "$out" == *"还没启动过"* && "$out" == *"服务已重启"* ]]'
waiting dies; run key restart
check "... does not come up: the one before back by itself" '[ $code = 2 ] && grep -q "# old" "$T/ruletaker" && grep -q "# dies" "$T/ruletaker.prev" && [ "$(cat "$T/state")" = active ] && [[ "$out" == *"已换回更新前的版本"* && "$out" != *rollback* ]]'
: > "$T/log"; run key restart
check "... and that one is none to be watched" '[ $code = 0 ] && [[ "$out" != *"还没启动过"* ]] && [ "$(grep -c ^restart "$T/log")" = 1 ]'
waiting dies; run put RULE_GOLD_SHARES 51
check "... started by a setting changed: the same" '[ $code = 1 ] && grep -q "# old" "$T/ruletaker" && grep -qx RULE_GOLD_SHARES=51 "$F" && [ "$(cat "$T/state")" = active ]'
waiting dies; echo activating > "$T/state"; export RT_BOOT_WAIT=0; run key booted
check "... by the machine: the same" '[ $code = 2 ] && grep -q "# old" "$T/ruletaker" && [ "$(cat "$T/state")" = active ]'
waiting new; echo active > "$T/state"; run key booted; unset RT_BOOT_WAIT
check "... by the machine, and up" '[ $code = 0 ] && [ ! -e "$T/ruletaker.untried" ] && ! restarted'
waiting dies; version ruletaker.prev dies2; run key restart
check "... neither comes up: said" '[ $code = 3 ] && [[ "$out" == *"服务没有在运行"* ]]'
echo active > "$T/state"; rm -f "$T"/ruletaker.prev "$T"/ruletaker.untried; version ruletaker new

# -- the version before --
run key rollback; check "rollback: none kept" '[ $code = 1 ] && [[ "$out" == *"没有上一个版本"* ]]'
cp "$T/ruletaker" "$T/ruletaker.prev"
run key rollback; check "rollback: the same" '[ $code = 1 ] && [[ "$out" == *"一样"* ]]'
printf '#!/bin/bash\n# refuses\necho no >&2; exit 2\n' > "$T/ruletaker.prev"; : > "$T/log"
run key rollback; check "rollback: refuses the settings" '[ $code = 1 ] && grep -q "# new" "$T/ruletaker" && ! restarted'
printf '#!/bin/bash\n# old\nexec %s "$@"\n' "$PROGRAM" > "$T/ruletaker.prev"
run key rollback; check "rollback: done" '[ $code = 0 ] && grep -q "# old" "$T/ruletaker" && grep -q "# new" "$T/ruletaker.prev" && [ ! -e "$T/ruletaker.swap" ] && restarted'
run key rollback; check "rollback: and back" '[ $code = 0 ] && grep -q "# new" "$T/ruletaker" && grep -q "# old" "$T/ruletaker.prev"'
echo failed > "$T/fails"
run key rollback; check "rollback: does not come up" '[ $code = 1 ] && [[ "$out" == *"服务没起来"* ]]'
rm "$T/fails"
# the Python version (no settings command): nothing refused, nothing said
printf '#!/bin/bash\n[ "$1" = plan ] && exit 0\necho "usage" >&2; exit 2\n' > "$T/py"; chmod +x "$T/py"
echo active > "$T/state"
export RT_RUN="$T/py"; run put RULE_WHATEVER 77
check "python version: not refused" '[ $code = 0 ] && grep -qx RULE_WHATEVER=77 "$F" && [[ "$out" == *"服务按新设置运行"* ]]'
finish
