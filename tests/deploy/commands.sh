#!/bin/bash
# rt.sh's commands against a stand-in for gcloud: what goes to the VM runs here, its folders replaced by ones of this test's own
. "$(dirname "$0")/lib.sh"
mkdir -p "$T/home" "$T/opt" "$T/vm" "$T/up" "$T/run"
stub sudo 'exec env "$@"'   # (as sudo takes NAME=value before the command)
stub sleep 'exec /usr/bin/sleep 0.01'
stub shred 'exec rm -f "${@: -1}"'
stub curl 'echo "curl $*" >> "'"$T"'/log"; cat "'"$T"'/checks.json" 2>/dev/null'
stub systemctl 'echo "systemctl $*" >> "'"$T"'/log"'
# (the machine starting again: another id; or it does not)
stub systemd-run 'echo "systemd-run $*" >> "'"$T"'/log"; [ ! -e "'"$T"'/reboot_refused" ] || exit 1; [ -e "'"$T"'/reboot_lost" ] || echo b2 > "'"$T"'/boot_id"'
echo a1 > "$T/boot_id"
# shellcheck disable=SC2016
stub gcloud 'T="'"$T"'"; echo "gcloud $*" >> "$T/gcloud"
case "$*" in
  "auth list"*) echo someone; exit 0 ;;
  "config get-value"*) echo proj; exit 0 ;;
  "compute firewall-rules describe"*) exit 1 ;;
  "compute firewall-rules list"*) cat "$T/rules.json" 2>/dev/null; exit ;;
  "projects get-iam-policy"*) echo user:me@example.com; exit 0 ;;
  "compute instances describe"*json*) cat "$T/vm.json" 2>/dev/null; exit ;;
  "compute instances describe"*) exit 0 ;;
  "compute instances list"*) [ ! -e "$T/unlisted" ] || exit 1; [ ! -e "$T/machine" ] || echo there; exit 0 ;;
  "compute instances create"*) touch "$T/machine"; [ ! -e "$T/create_hangs" ] || exec /usr/bin/sleep 20; [ ! -e "$T/create_fails" ]; exit ;;
  "compute instances delete"*) [ -e "$T/undeletable" ] || rm -f "$T/machine"; exit 0 ;;
  "compute ssh"*) ;;
  *) exit 0 ;;
esac
while [ $# -gt 0 ]; do [ "$1" = --command ] && { cmd="$2"; break; }; shift; done
[ -n "${cmd:-}" ] || exit 0
case "$cmd" in
  "cat /proc/sys/kernel/random/boot_id") [ ! -e "$T/out_of_reach" ] || exit 255; cat "$T/boot_id"; exit ;;
  *"bash -s -- near"*) cat > /dev/null; echo asked >> "$T/log"; cat "$T/near"; exit 0 ;;
  *"bash -s"*) cat > /dev/null; exit 0 ;;
esac
cmd="${cmd//\/opt\/ruletaker\/deploy\/gcp\//$T/vm/}"; cmd="${cmd//\/opt\/ruletaker/$T/opt}"
cmd="${cmd//\/tmp\/ruletaker.env/$T/up/ruletaker.env}"; cmd="${cmd//\/run\/ruletaker/$T/run/ruletaker}"
# (run here: a question of vm_has, a settings file or the code brought, the VM own scripts, systemctl. All else — the probe
# machine, its packages, its measurement — is only written down)
case "$cmd" in
  "sudo bash $T/vm/vm-setup.sh"|"sudo "*=*" bash $T/vm/vm-setup.sh") bash -c "$cmd"; code=$?; [ ! -e "$T/cut" ] || exit 255; exit "$code" ;;
  "if grep -qs "*|"if grep -q "*|"if test -f "*|*"umask 077; cat > $T/up/"*|*"tar xzf - "*|"sudo bash $T/vm/"*|"sudo "*=*" bash $T/vm/"*) exec bash -c "$cmd" ;;
  "if sudo grep -q "*|*"systemctl "*) bash -c "$cmd"; code=$?; [ ! -e "$T/cut" ] || exit 255; exit "$code" ;;
  *) echo "not run: $cmd" >> "$T/log"; cat > /dev/null ;;
esac'
# the VM's own scripts: what they were called with (apart from the ones an upload brings, in $T/opt)
vm_scripts() {  # vm_scripts [old]: from this version, or from one before the newer commands
  printf '#!/bin/bash\n%secho "setup now=${RT_NOW:-} env=${RT_ENV_NEW:-} impl=${RT_IMPL:-}" >> %s/log\nfor f in %s/up/*; do [ ! -e "$f" ] || echo "up $(basename "$f") $(cat "$f")" >> %s/log; done\n' \
    "" "$T" "$T" "$T" > "$T/vm/vm-setup.sh"
  [ -z "${1:-}" ] || printf '#!/bin/bash\necho setup >> %s/log\nfor f in %s/up/*; do echo "up $(basename "$f")" >> %s/log; done\n' "$T" "$T" "$T" > "$T/vm/vm-setup.sh"
  { printf '#!/bin/bash\n# ruletaker_secrets\necho "key $* now=${RT_NOW:-}" >> %s/log\n[ "$1" != put ] || { echo "value $(cat)" >> %s/log; [ ! -e %s/put_fails ]; exit; }\nexit 0\n  put)\n  edit)\n  rollback)\n' "$T" "$T" "$T"
    [ -n "${1:-}" ] || printf '  restart)\n  start)\n  booted)\n'; } > "$T/vm/vm-key.sh"
}
export PATH="$T/bin:$PATH" HOME="$T/home"
near() { printf '%s\n' "$@" > "$T/near"; }
rt() { : > "$T/log"; : > "$T/gcloud"; bash "$GCP/rt.sh" "$@" < "${STDIN:-/dev/null}"; }
typed() {  # typed ANSWER COMMAND...: at a terminal, ANSWER typed
  local answer="$1"; shift
  : > "$T/log"; printf '%s\n' "$answer" | script -qec "bash $GCP/rt.sh $*" /dev/null | tr -d '\r'
  return "${PIPESTATUS[1]}"
}
did() { grep -q "$1" "$T/log"; }

# -- a race near: asked before anything that restarts the service --
vm_scripts; near 600 "下一次出手 01:00 黄金休市 4 档；从 02:05 起有 20 分钟以上的空闲"
run rt update
check "update with a race 10 minutes off: not without a yes" '[ $code = 1 ] && [[ "$out" == *"再过 10 分钟就是抢单时段"* && "$out" == *"从 02:05 起"* && "$out" == *"什么都没动"* ]] && ! did setup && [ ! -e "$T/opt/src" ]'
run typed no update
check "... no typed: not either" '[ $code != 0 ] && [[ "$out" == *"还是现在做"* && "$out" == *"什么都没动"* ]] && ! did setup'
run typed yes update
check "... yes typed: done, and not asked again on the VM" '[ $code = 0 ] && did "setup now=1"'
export RT_NOW=1; run rt update; unset RT_NOW
check "... RT_NOW=1: not asked" '[ $code = 0 ] && did "setup now=1" && ! did asked'
near 1200; run rt update
check "20 minutes off: done, the VM looks again at the end" '[ $code = 0 ] && did "setup now= "'
for word in none down ""; do near "$word"; run rt update; check "nothing in the way ('$word')" '[ $code = 0 ] && did "setup now= "'; done
near 0 "现在"
for command in "set RULE_GOLD_SHARES 5" rollback restart stop edit reboot "env $T/ruletaker.env" deploy; do
  # shellcheck disable=SC2086
  run rt $command
  check "in a race: $command asks first" '[ $code = 1 ] && [[ "$out" == *"现在是抢单时段"* && "$out" == *"什么都没动"* ]] && [ "$(grep -vcE "^asked$" "$T/log")" = 0 ]'
done
run rt start; check "... start does not" '[ $code = 0 ] && did "^key start" && ! did asked'
run rt pause; check "... nor does what restarts nothing" '[ $code = 0 ] && ! did asked'
near 170; run rt set RULE_GOLD_SHARES 5; check "a restart alone: 3 minutes" '[ $code = 1 ]'
near 180; run rt set RULE_GOLD_SHARES 5; check "... are enough" '[ $code = 0 ] && did "key put RULE_GOLD_SHARES" && did "value 5"'

# -- the code sent --
near none; run rt update
check "all the tests are compiled from is sent" '[ $code = 0 ] && [ -f "$T/opt/ruletaker.env.example" ] && [ -f "$T/opt/Cargo.lock" ] && [ -f "$T/opt/tests/deploy/run.sh" ] && [ -f "$T/opt/web/index.html" ] && [ ! -e "$T/opt/target" ]'
missing="$(cd "$REPO/src" && grep -rnoE 'include_(str|bytes)!\("[^"]+"' . | while IFS=: read -r f _ inc; do
  p="$(realpath -m --relative-to="$REPO" "$(dirname "$f")/$(sed -E 's/.*"([^"]+)"/\1/' <<< "$inc")")"; [ -f "$T/opt/$p" ] || echo "$p"; done)"
out="$missing"; check "every file the sources take in is among them" '[ -z "$missing" ]'
vm_scripts; touch "$T/opt/src/stays"
( flock 9; /usr/bin/sleep 3 ) 9> "$T/run/ruletaker-setup.lock" & holder=$!; /usr/bin/sleep 0.3; run rt update
check "an update still at work there: its sources left alone" '[ $code != 0 ] && [[ "$out" == *"上一次更新还在虚拟机上跑"* ]] && [ -e "$T/opt/src/stays" ] && ! did setup'
kill "$holder" 2>/dev/null; wait 2>/dev/null
vm_scripts

# -- what GitHub's run of the tests said of it (of a copy of the repository: no change of one's own) --
git init -q "$T/clone" && cp -r "$REPO/deploy" "$T/clone/" && (cd "$T/clone" && touch Cargo.toml Cargo.lock rustfmt.toml ruletaker.env.example \
  && mkdir -p src web tests python/ruletaker python/tests && touch python/requirements.txt python/requirements.lock src/main.rs \
  && git add -A && git -c user.name=t -c user.email=t@example.com commit -q -m t && git remote add origin https://someone:secret@github.com/Owner/Repo.git)
id="$(git -C "$T/clone" rev-parse HEAD)"
update_of_clone() { printf '%s' "$1" > "$T/checks.json"; : > "$T/log"; bash "$T/clone/deploy/gcp/rt.sh" update < /dev/null; }
run update_of_clone '{"check_runs":[{"status":"completed","conclusion":"success"},{"status":"completed","conclusion":"skipped"}]}'
check "its tests on GitHub passed: said" '[ $code = 0 ] && [[ "$out" == *"${id:0:9}"*"全部通过"* ]] && did "repos/Owner/Repo/commits/$id/check-runs" && ! did secret'
run update_of_clone '{"check_runs":[{"status":"in_progress","conclusion":null},{"status":"completed","conclusion":"success"}]}'
check "... are still running" '[ $code = 0 ] && [[ "$out" == *"还没跑完"* ]]'
run update_of_clone '{"check_runs":[{"status":"in_progress","conclusion":null},{"status":"completed","conclusion":"failure"}]}'
check "... failed: said; the VM decides" '[ $code = 0 ] && [[ "$out" == *"没通过"* ]] && did setup'
for none in '{"check_runs":[]}' '{"message":"Not Found"}' '' 'x'; do run update_of_clone "$none"; check "... nothing to be had ('$none')" '[ $code = 0 ] && [[ "$out" != *"GitHub"* ]] && did setup'; done
echo x > "$T/clone/src/main.rs"; run update_of_clone '{"check_runs":[{"status":"completed","conclusion":"success"}]}'
check "... changed here since: not asked" '[ $code = 0 ] && [[ "$out" != *"GitHub"* ]] && ! did "curl"'
rm -f "$T/checks.json"

# -- the settings file sent --
printf 'RULE_TAKER=paper\nRULE_API_KEY=abcd1234\n' > "$T/ruletaker.env"
printf '#!/bin/bash\necho "setup env=${RT_ENV_NEW:-}" >> %s/log\nf="%s/up/${RT_ENV_NEW##*/}"; echo "got $(head -1 "$f")" >> %s/log; ls %s/up > %s/there; rm -f %s/up/*\n' "$T" "$T" "$T" "$T" "$T" "$T" > "$T/vm/vm-setup.sh"
run rt env "$T/ruletaker.env"
check "a settings file goes by a name of its own, told to the VM" '[ $code = 0 ] && grep -qE "^setup env=.*/ruletaker.env.[0-9]+-[0-9]+$" "$T/log" && did "got RULE_TAKER=paper" && [ "$(wc -l < "$T/there")" = 1 ]'
check "... and the one left here is told of" '[[ "$out" == *"shred -u"* && "$out" == *"API Key"* ]]'
vm_scripts old; run rt env "$T/ruletaker.env"
check "a VM from before: by the name it knows" '[ $code = 0 ] && did "^up ruletaker.env$"'
rm -f "$T/up/"*; vm_scripts
# (an earlier run still at work there would not take the file in: it is not sent at all — none left lying in /tmp)
( flock 9; /usr/bin/sleep 3 ) 9> "$T/run/ruletaker-setup.lock" & holder=$!; /usr/bin/sleep 0.3; run rt env "$T/ruletaker.env"
check "a settings file is not sent under an update still at work there" \
  '[ $code != 0 ] && [[ "$out" == *"设置文件没有上传"* ]] && [ -z "$(ls "$T/up")" ] && ! did setup'
kill "$holder" 2>/dev/null; wait 2>/dev/null

# -- one setting --
run rt set RULE_API_KEY_2 abcdef1234567890
check "a key typed in the command: set, and told where it stays" '[ $code = 0 ] && did "value abcdef1234567890" && [[ "$out" == *"命令历史"* && "$out" == *"只写名字"* ]] && [[ "$out" != *abcdef1234567890* ]]'
STDIN="$T/typed"; printf 'abcdef1234567890\n' > "$STDIN"; run rt set RULE_API_KEY_2; unset STDIN
check "... pasted after: nothing to tell" '[ $code = 0 ] && did "value abcdef1234567890" && [[ "$out" != *"命令历史"* ]]'
run rt set RULE_GOLD_SHARES 5
check "... nor of what is no key" '[ $code = 0 ] && [[ "$out" != *"命令历史"* ]]'
touch "$T/put_fails"; run rt set RULE_API_KEY_2 abcdef1234567890; rm "$T/put_fails"
check "... refused there: said here by the exit, and the history all the same" '[ $code = 1 ] && [[ "$out" == *"命令历史"* ]]'

# -- restarts --
run rt restart; check "restart: by the VM's own command" '[ $code = 0 ] && did "^key restart"'
vm_scripts old; for word in restart start; do run rt $word; check "... or systemd's, on a VM from before ($word)" '[ $code = 0 ] && did "systemctl $word ruletaker"'; done
stopped_first() { [ "$(grep -oE "systemctl (stop ruletaker|reboot|start ruletaker)" "$T/log" | paste -sd, -)" = "systemctl stop ruletaker,systemctl reboot${1:-}" ]; }
run rt reboot
check "reboot: of a VM from before" '[ $code = 0 ] && stopped_first && did "systemctl is-active" && [[ "$out" == *"机器已重启"*"服务已经重新运行"* ]]'
vm_scripts; echo a1 > "$T/boot_id"; run rt reboot
check "reboot: the service stopped first, then the machine; back up by the VM's own word" '[ $code = 0 ] && stopped_first && did "^key booted" && ! did "is-active" && [[ "$out" == *"机器已重启"* ]]'
echo a1 > "$T/boot_id"; touch "$T/reboot_refused"; run rt reboot; rm "$T/reboot_refused"
check "reboot: refused: the service started again, and said" '[ $code = 1 ] && stopped_first ",systemctl start ruletaker" && ! did "^key booted" && [[ "$out" == *"机器没有重启"* && "$out" != *"机器已重启"* ]]'
touch "$T/reboot_lost"; run rt reboot; rm "$T/reboot_lost"
check "reboot: never happens: the service started again, and said" '[ $code = 1 ] && stopped_first ",systemctl start ruletaker" && ! did "^key booted" && [[ "$out" == *"还是原来那次开机"* && "$out" != *"机器已重启"* ]]'
touch "$T/cut"; run rt reboot; rm "$T/cut"
check "reboot: the connection cut on the way: found out all the same" '[ $code = 0 ] && did "^key booted" && [[ "$out" == *"机器已重启"* ]]'
touch "$T/out_of_reach"; run rt reboot; rm "$T/out_of_reach"
check "reboot: out of reach: nothing touched" '[ $code = 1 ] && ! did systemctl && [[ "$out" == *"什么都没动"* ]]'

# -- the connection cut during an update --
touch "$T/cut"; run rt update; rm "$T/cut"
check "update: the connection cut: it goes on there, said" '[ $code = 255 ] && did "^setup" && [[ "$out" == *"会自己做完"*"rt.sh status"* && "$out" != *"网页控制台"* ]]'
printf '#!/bin/bash\nexit 3\n' > "$T/vm/vm-setup.sh"; run rt update; vm_scripts
check "... any other end there is this command's" '[ $code = 3 ] && [[ "$out" != *"会自己做完"* ]]'

# -- the audit: is the door really shut --
net=https://www.googleapis.com/compute/v1/projects/p/global/networks
deny='{"name":"ruletaker-deny-inbound","network":"'$net'/default","direction":"INGRESS","priority":1000,"disabled":false,"denied":[{"IPProtocol":"all"}],"sourceRanges":["0.0.0.0/0"],"targetTags":["ruletaker"]}'
iap='{"name":"ruletaker-allow-iap-ssh","network":"'$net'/default","direction":"INGRESS","priority":900,"allowed":[{"IPProtocol":"tcp","ports":["22"]}],"sourceRanges":["35.235.240.0/20"],"targetTags":["ruletaker"]}'
usual='{"name":"default-allow-ssh","network":"'$net'/default","direction":"INGRESS","priority":65534,"allowed":[{"IPProtocol":"tcp","ports":["22"]}],"sourceRanges":["0.0.0.0/0"]}'
vm='{"networkInterfaces":[{"network":"'$net'/default","accessConfigs":[]}],"tags":{"items":["ruletaker"]}}'
audit() { printf '[%s]' "$1" > "$T/rules.json"; printf '%s' "${2:-$vm}" > "$T/vm.json"; run rt audit; }
audit "$deny,$iap,$usual"
check "audit: shut" '[[ "$out" == *"✅ 已加固"* && "$out" == *"没有对外的 IP"* && "$out" != *"封锁规则"* ]]'
audit "$iap,$usual"; check "audit: never locked down" '[[ "$out" == *"⚠️ 还没加固"* && "$out" != *"✅ 已加固"* ]]'
audit "${deny/\"disabled\":false/\"disabled\":true},$iap"; check "audit: the rule switched off" '[[ "$out" == *"被停用了"* && "$out" != *"✅ 已加固"* ]]'
audit "$deny,$iap" "${vm/\"ruletaker\"/\"other\"}"; check "audit: the rule is not for this machine" '[[ "$out" == *"网络标签对不上"* && "$out" != *"✅ 已加固"* ]]'
audit "${deny/networks\/default/networks\/other},$iap"; check "audit: another network's" '[[ "$out" == *"另一个网络"* && "$out" != *"✅ 已加固"* ]]'
audit "${deny/0.0.0.0\/0/10.0.0.0\/8},$iap"; check "audit: not from everywhere" '[[ "$out" == *"没有封掉所有来源"* && "$out" != *"✅ 已加固"* ]]'
audit "${deny/:\"all\"/:\"tcp\"},$iap"; check "audit: not every protocol" '[[ "$out" == *"没有封掉全部协议"* && "$out" != *"✅ 已加固"* ]]'
hole="${usual/65534/500}"; hole="${hole/default-allow-ssh/my-hole}"
audit "$deny,$iap,$hole"; check "audit: a rule before it lets people in" '[[ "$out" == *"my-hole（来源 0.0.0.0/0）"* && "$out" != *"✅ 已加固"* ]]'
audit "$deny,$iap,${hole/\"direction\"/\"targetTags\":[\"web\"],\"direction\"}"; check "audit: ... one for other machines is none of its business" '[[ "$out" == *"✅ 已加固"* ]]'
audit "$deny,${iap/35.235.240.0\/20/0.0.0.0\/0}"; check "audit: the tunnel's own rule opened wide" '[[ "$out" == *"ruletaker-allow-iap-ssh"* && "$out" != *"✅ 已加固"* ]]'
: > "$T/rules.json"; rm "$T/vm.json"; run rt audit; check "audit: nothing read: nothing claimed" '[[ "$out" == *"没法核对加固"* && "$out" != *"✅ 已加固"* ]]'
printf 'bash deploy/gcp/rt.sh set RULE_API_KEY_2 abcdef1234567890\nls\n' > "$T/home/.bash_history"; audit "$deny,$iap"
check "audit: a key in the command history, by its name alone" '[[ "$out" == *"（RULE_API_KEY_2）"* && "$out" != *abcdef1234567890* ]]'
printf 'export TELEGRAM_BOT_TOKEN=1234567:abcdefgh\n' > "$T/home/.bash_history"; audit "$deny,$iap"
check "audit: ... or in an assignment" '[[ "$out" == *"（TELEGRAM_BOT_TOKEN）"* && "$out" != *abcdefgh* ]]'
printf 'bash deploy/gcp/rt.sh set RULE_API_KEY_2\nbash deploy/gcp/rt.sh set RULE_GOLD_SHARES 100000000\n' > "$T/home/.bash_history"; audit "$deny,$iap"
check "audit: a name alone, another setting: nothing" '[[ "$out" == *"✅ 命令历史里没有 Key、令牌"* ]]'

# -- the machine of a measurement --
printf 'PREDICT_API_KEY=k\n' > "$T/probe.env"
run rt probe asia-northeast1-a "$T/probe.env"
check "probe: made to delete itself, and deleted" 'grep -q "instances create rt-probe-.*--max-run-duration=1h --instance-termination-action=DELETE" "$T/gcloud" && [ ! -e "$T/machine" ] && [[ "$out" == *"✅ 已删除"* ]]'
touch "$T/create_fails"; run rt probe asia-northeast1-a "$T/probe.env"; rm "$T/create_fails"
check "probe: half made: deleted" '[ $code != 0 ] && [ ! -e "$T/machine" ]'
touch "$T/create_hangs"; rm -f "$T/machine"
(: > "$T/gcloud"; exec bash "$GCP/rt.sh" probe asia-northeast1-a "$T/probe.env" > "$T/probe.out" 2>&1 < /dev/null) & pid=$!
for _ in $(seq 200); do [ ! -e "$T/machine" ] || break; /usr/bin/sleep 0.05; done
# (as Ctrl+C reaches both — and pressed again and again while it cleans up)
pkill -TERM -P "$pid"; for _ in 1 2 3 4 5; do kill -TERM "$pid" 2>/dev/null; /usr/bin/sleep 0.01; done
wait "$pid"; code=$?; out="$(cat "$T/probe.out")"; rm "$T/create_hangs"
check "probe: stopped while it was being made: deleted" '[ $code != 0 ] && [ ! -e "$T/machine" ] && grep -q "instances delete rt-probe-" "$T/gcloud"'
touch "$T/undeletable"; run rt probe asia-northeast1-a "$T/probe.env"; rm "$T/undeletable" "$T/machine"
check "probe: will not go: said, with the command" '[[ "$out" == *"没能确认临时虚拟机已删掉"* && "$out" == *"gcloud compute instances delete rt-probe-"*"--project proj --zone asia-northeast1-a"* ]] && [ "$(grep -c "instances delete" "$T/gcloud")" = 3 ]'
touch "$T/unlisted"; run rt probe asia-northeast1-a "$T/probe.env"; rm "$T/unlisted"
check "probe: cannot be told: said too" '[[ "$out" == *"没能确认临时虚拟机已删掉"* ]]'
finish
