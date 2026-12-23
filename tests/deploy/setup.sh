#!/bin/bash
# vm-setup.sh (a first deploy, updates, uploaded settings) in a folder of its own, with stand-ins for systemd, cargo, apt and
# the machine
. "$(dirname "$0")/lib.sh"
stub_curl
page '{"busy_in_s":null}'
mkdir -p "$T/app/deploy/gcp" "$T/app/target/release" "$T/app/src" "$T/app/web" "$T/app/tests" "$T/etc/ruletaker" "$T/systemd" "$T/var" \
  "$T/rust-1.85/bin" "$T/up"
touch "$T/app/Cargo.toml" "$T/app/Cargo.lock" "$T/app/ruletaker.env.example"
me="$(id -un)"
for f in "$GCP"/*; do
  sed -e "s#/opt/ruletaker#$T/app#g" -e "s#/etc/ruletaker#$T/etc/ruletaker#g" -e "s#/etc/systemd/system#$T/systemd#g" \
      -e "s#/var/lib/ruletaker#$T/var#g" -e "s#/tmp/ruletaker.env#$T/up/ruletaker.env#g" -e "s#/usr/lib/rust-#$T/rust-#g" \
      -e "s#/usr/bin/cargo-#$T/cargo-#g" -e "s#/etc/credstore.encrypted#$T/cred#g" -e "s#BUILDER=ruletaker-build#BUILDER=$me#" \
      "$f" > "$T/app/deploy/gcp/$(basename "$f")"
done
printf '#!/bin/bash\necho hardened\n' > "$T/app/deploy/gcp/vm-harden.sh"
stub id 'exit 0'; stub dpkg 'exit 0'; stub journalctl 'echo "(log)"'
stub sudo 'echo "sudo $*" >> "'"$T"'/log"; shift 2; exec "$@"'
stub chown 'echo "chown $*" >> "'"$T"'/log"'
stub install 'a=(); while [ $# -gt 0 ]; do case "$1" in -o|-g) shift 2 ;; *) a+=("$1"); shift ;; esac; done; exec /usr/bin/install "${a[@]}"'
stub systemd-run 'while [ $# -gt 0 ]; do case "$1" in -p) shift 2 ;; -*) shift ;; *) break ;; esac; done; STATE_DB="'"$T"'/var/s.sqlite3" exec "$@"'
# (files of another user's in the build's folders, while $T/foreign is there)
stub find 'case "$*" in *"! -user"*) [ ! -e "'"$T"'/foreign" ] || echo x ;; *) exec /usr/bin/find "$@" ;; esac'
# the service comes up when the program in place says so — and, with $T/strict, only without the sandbox's added lines (one of
# them this systemd does not take: its own exit code)
relaxed="$T/systemd/ruletaker.service.d/relaxed.conf"
stub systemctl 'echo "$*" >> "'"$T"'/log"
case "$1" in
  restart)
    if [ -e "'"$T"'/strict" ] && [ ! -e "'"$relaxed"'" ]; then code=218
    elif grep -q "# starts" "'"$T"'/app/bin/ruletaker"; then code=0
    else code=2; fi
    echo "$code" > "'"$T"'/code"
    if [ "$code" = 0 ]; then echo active > "'"$T"'/state"; touch "'"$T"'/healthy"; else echo failed > "'"$T"'/state"; rm -f "'"$T"'/healthy"; fi ;;
  is-active) [ "$(cat "'"$T"'/state" 2>/dev/null)" = active ] ;;
  show) case "$*" in *ExecMainCode*) echo 1 ;; *) cat "'"$T"'/code" ;; esac ;;
esac'
# cargo: "build" puts the program made ready in place, "test" passes (or fails what $T/failing names, alone too while $T/again)
cat > "$T/cargo-1.85" <<X
#!/bin/bash
case "\$1" in
  --version) echo cargo 1.85 ;;
  build) echo "build=\${RULETAKER_BUILD:-} nice=\$(nice) home=\$HOME" >> "$T/log"; cp "$T/next" "\$CARGO_TARGET_DIR/release/ruletaker" ;;
  test)
    if [ -e "$T/failing" ] && { [[ "\$*" != *--exact* ]] || [ -e "$T/again" ]; }; then
      printf '..i2026-12-23 20:01:36.987 INFO an order never sent\n2026-12-23 20:01:36.988 WARNING an alarm of nothing\n'
      printf 'failures:\n\n---- a::slow stdout ----\nleft right\n\nfailures:\n    a::slow\n\ntest result: FAILED. 9 passed; 1 failed\n'; exit 101
    fi
    echo "test result: ok. 1 passed" ;;
esac
X
chmod +x "$T/cargo-1.85"; cp "$T/cargo-1.85" "$T/rust-1.85/bin/cargo"
program() { printf '#!/bin/bash\n# %s\n# %s\n%s\nexec %s "$@"\n' "$1" "$2" "${3:-}" "$PROGRAM"; }
F="$T/etc/ruletaker/ruletaker.env"
good='RULE_TAKER=paper\nPREDICT_API_KEY=k\nRULE_GOLD_SHARES=%s\n'
echo "0d5848e98" > "$T/app/BUILD"
export RT_SETUP_LOCK="$T/setup.lock" RT_LOCK="$T/settings.lock" RT_WAIT=1 RT_TPM="" RT_SETUP_LOG="$T/setup.out"
setup() { : > "$T/log"; PATH="$T/bin:$PATH" bash "$T/app/deploy/gcp/vm-setup.sh"; }
later() { : > "$T/log"; PATH="$T/bin:$PATH" bash "$T/app/deploy/gcp/vm-key.sh" "$@"; }   # (rt.sh restart and the like, afterwards)
in_place() { sed -n 2p "$T/app/bin/ruletaker" 2>/dev/null; }
kept() { sed -n 2p "$T/app/bin/ruletaker.prev" 2>/dev/null; }
restarted() { grep -q '^restart' "$T/log"; }

# the first deploy, wrong settings: nothing put in place
printf "$good" many > "$T/up/ruletaker.env.17-1"; program v0 starts > "$T/next"
export RT_ENV_NEW="$T/up/ruletaker.env.17-1"; run setup
check "first deploy, a mistake in the settings: stops" '[ $code != 0 ] && [ ! -e "$F" ] && [ ! -e "$F.new" ] && [ ! -e "$RT_ENV_NEW" ] && [ -z "$(in_place)" ] && ! restarted && [[ "$out" == *"上传的设置文件有误"* ]]'
printf "$good" 100 > "$RT_ENV_NEW"; program v1 starts > "$T/next"; run setup
check "first deploy" '[ $code = 0 ] && [ "$(in_place)" = "# v1" ] && [ -z "$(kept)" ] && grep -qx RULE_GOLD_SHARES=100 "$F" && [ ! -e "$RT_ENV_NEW" ] && [[ "$out" == *"现在运行的是"* ]] && restarted'
check "built by a user of its own, last in line, its commit known" 'grep -q "^sudo -u $me env HOME=$T/app/.cargo .* cargo-1.85 build --release --locked" <(sed "s#$T/cargo#cargo#" "$T/log") && grep -q "^sudo -u $me .* cargo-1.85 test " <(sed "s#$T/cargo#cargo#" "$T/log") && grep -q "build=0d5848e98 nice=19 home=$T/app/.cargo" "$T/log"'
unset RT_ENV_NEW
# an update: the old one kept; the build's folders root filled before handed over
touch "$T/foreign"; program v2 starts > "$T/next"; run setup
check "update" '[ $code = 0 ] && [ "$(in_place)" = "# v2" ] && [ "$(kept)" = "# v1" ] && grep -q "^chown -R $me:$me $T/app/.cargo $T/app/target" "$T/log"'
rm "$T/foreign"; run setup
check "the same update again: the one before stays the one kept" '[ $code = 0 ] && [ "$(in_place)" = "# v2" ] && [ "$(kept)" = "# v1" ] && ! grep -q "^chown -R" "$T/log"'
# a new version that refuses the settings: nothing touched, no restart
program v3 starts '[ "$1" != plan ] || { echo "不认" >&2; exit 2; }' > "$T/next"; run setup
check "refuses the settings" '[ $code = 1 ] && [ "$(in_place)" = "# v2" ] && [ "$(kept)" = "# v1" ] && ! restarted && [ ! -e "$T/app/bin/ruletaker.new" ] && [[ "$out" == *"服务没有动"* ]]'
# one that takes them but does not come up: the one before back, running, and said
program v4 dies > "$T/next"; run setup
check "does not come up" '[ $code = 1 ] && [ "$(in_place)" = "# v2" ] && [ "$(kept)" = "# v4" ] && [ "$(cat "$T/state")" = active ] && [[ "$out" == *"更新没成功"* ]]'
program v5 starts > "$T/next"; run setup
check "a good one after it" '[ $code = 0 ] && [ "$(in_place)" = "# v5" ] && [ "$(kept)" = "# v2" ] && [ ! -e "$T/app/bin/ruletaker.untried" ]'
# the sandbox itself in the way: without its added lines, and whole again at the next update
touch "$T/strict"; run setup
check "a sandbox this systemd refuses: relaxed, and up" '[ $code = 0 ] && [ -e "$relaxed" ] && [ "$(cat "$T/state")" = active ] && [[ "$out" == *"systemd 退出码 218"*"服务已重启"* ]]'
run setup; check "... tried whole again each time" '[ $code = 0 ] && [ -e "$relaxed" ] && [ "$(grep -c "^restart" "$T/log")" = 2 ]'
rm "$T/strict"; run setup; check "... and whole once it is taken" '[ $code = 0 ] && [ ! -e "$relaxed" ] && [ "$(grep -c "^restart" "$T/log")" = 1 ]'
# tests that fail: once, and not alone; alone too
touch "$T/failing"; program v6 starts > "$T/next"; run setup
check "a test that fails once, and alone does not" '[ $code = 0 ] && [ "$(in_place)" = "# v6" ] && [[ "$out" == *"a::slow 单独重跑：通过"* ]]'
check "... told without the log of what the tests make believe" '[[ "$out" == *"left right"* ]] && [[ "$out" != *"never sent"* ]] && [[ "$out" != *"of nothing"* ]]'
touch "$T/again"; program v7 starts > "$T/next"; run setup; rm "$T/failing" "$T/again"
check "a test that fails: nothing installed" '[ $code = 1 ] && [ "$(in_place)" = "# v6" ] && ! restarted && [[ "$out" == *"测试没通过"* ]]'

# -- the settings uploaded --
export RT_ENV_NEW="$T/up/ruletaker.env.18-2"
printf "$good" 200 > "$RT_ENV_NEW"; run setup
check "uploaded settings put in place" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=200 "$F" && [ -z "$(ls "$T/up")" ] && restarted'
printf "$good" many > "$RT_ENV_NEW"; program v8 starts > "$T/next"; run setup
check "a mistake in them: the settings, the version and the service as they were" '[ $code = 1 ] && grep -qx RULE_GOLD_SHARES=200 "$F" && [ "$(in_place)" = "# v7" ] && [ ! -e "$F.new" ] && [ -z "$(ls "$T/up")" ] && ! restarted && [[ "$out" == *"上传的设置文件有误"* ]]'
run setup
check "the file gone on the way: nothing done" '[ $code = 1 ] && [[ "$out" == *"不见了"* ]] && ! restarted'
unset RT_ENV_NEW
# one left by a run cut short: never taken for this run's
printf "$good" 999 > "$T/up/ruletaker.env.11-9"; printf "$good" 998 > "$T/up/ruletaker.env"; touch -d '-1 hour' "$T/up/ruletaker.env"; run setup
check "left by a run cut short: deleted, not installed" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=200 "$F" && [ -z "$(ls "$T/up")" ] && [ "$(grep -c "没有装上" <<< "$out")" = 2 ]'
# an rt.sh from before, which knows the one name only: just uploaded, taken
printf "$good" 300 > "$T/up/ruletaker.env"; run setup
check "just uploaded by an older rt.sh: taken" '[ $code = 0 ] && grep -qx RULE_GOLD_SHARES=300 "$F" && [ -z "$(ls "$T/up")" ]'

# -- in a race's way, one at a time --
page '{"busy_in_s":0,"next_buy":null,"quiet_at":"12-24 02:00"}'; program v9 starts > "$T/next"; run setup
check "a race on by the end of the build: in place, not restarted" '[ $code = 0 ] && [ "$(in_place)" = "# v9" ] && [ "$(kept)" = "# v8" ] && ! restarted && [[ "$out" == *"还没有重启"* && "$out" == *"rt.sh restart"* ]]'
export RT_NOW=1; run setup; unset RT_NOW
check "... unless told to" '[ $code = 0 ] && restarted && [ ! -e "$T/app/bin/ruletaker.untried" ]'
# left in place, and started later: watched then — and what the service runs relaxed with stays until then (a crash in between)
mkdir -p "$(dirname "$relaxed")"; touch "$relaxed" "$T/strict"; program v10 dies > "$T/next"; run setup
check "a race again, a version that will not come up" '[ $code = 0 ] && [ "$(in_place)" = "# v10" ] && [ "$(kept)" = "# v9" ] && [ -e "$relaxed" ] && ! restarted'
program v11 dies > "$T/next"; run setup
check "... and one more on top: the way back stays the last one that ran" '[ $code = 0 ] && [ "$(in_place)" = "# v11" ] && [ "$(kept)" = "# v9" ] && ! restarted'
run later restart
check "... started afterwards: the one that ran before back, the sandbox relaxed as it needs" '[ $code = 2 ] && [ "$(in_place)" = "# v9" ] && [ "$(kept)" = "# v11" ] && [ "$(cat "$T/state")" = active ] && [ -e "$relaxed" ] && [[ "$out" == *"已换回更新前的版本"* ]]'
rm "$T/strict"; program v12 starts > "$T/next"; run setup; run later restart
check "... or up, in the whole sandbox" '[ $code = 0 ] && [ "$(in_place)" = "# v12" ] && [ "$(kept)" = "# v9" ] && [ ! -e "$relaxed" ] && [ ! -e "$T/app/bin/ruletaker.untried" ]'
page '{"busy_in_s":null}'
( flock 8; sleep 2 ) 8> "$RT_SETUP_LOCK" & sleep 0.3; program v13 starts > "$T/next"; echo "== 离线测试 ==" > "$RT_SETUP_LOG"; run setup
check "another update still at work: told, nothing done" '[ $code = 1 ] && [[ "$out" == *"上一次更新还在"*"它做到这里：== 离线测试 =="* ]] && [ "$(in_place)" = "# v12" ] && ! restarted && ! grep -q build= "$T/log" && [ "$(cat "$RT_SETUP_LOG")" = "== 离线测试 ==" ]'
wait

# -- the connection cut half way: done to its end all the same, and all it said kept --
setup 2>&1 | head -n 1 > "$T/heard"; code="${PIPESTATUS[0]}"; out="$(cat "$RT_SETUP_LOG")"
check "the connection cut: done to its end" '[ $code = 0 ] && [ "$(wc -l < "$T/heard")" = 1 ] && [ "$(in_place)" = "# v13" ] && restarted && [ "$(cat "$T/state")" = active ] && [[ "$out" == *"离线测试"*"现在运行的是"* ]]'
check "... what it said, and the run before it, for root alone" '[ "$(stat -c %a "$RT_SETUP_LOG")" = 600 ] && [ -s "$RT_SETUP_LOG.1" ]'
finish
