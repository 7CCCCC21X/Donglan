#!/usr/bin/env bash
# Runs ON the VM as root: the private key — and every other secret of the settings file (the API keys, the Telegram tokens,
# STATUS_KEY, BSC_RPC_URL: SECRETS below) — kept encrypted instead of in plain text in the settings file. systemd-creds encrypts
# it with this machine's own key (/var/lib/systemd/credential.secret, root's alone) and — where the machine has one, as this
# project's Shielded VMs do — its virtual TPM, so a copy of the disk taken elsewhere cannot open it. systemd opens it for the
# service alone (LoadCredentialEncrypted= in ruletaker.service), into a directory of the service's own in memory that only
# the service's user reads and that is gone when the service stops. The settings file then holds no key: opening it (rt.sh
# edit) shows none.
#
#   bash vm-key.sh move       the settings file's PREDICT_PRIVATE_KEY, and its secrets (SECRETS), if it holds any, kept
#                             encrypted and taken out of the file (vm-setup.sh runs it on every deploy / update / env)
#   bash vm-key.sh apply      after the settings file was edited in place (rt.sh edit before 12-09): move, check the settings,
#                             restart the service
#   bash vm-key.sh edit       the settings file edited in a copy (rt.sh edit): the file in use, and what is kept encrypted,
#                             left as they are until the copy passes the service's own check (plan); then put in its place
#                             and applied as apply applies an edit; a copy that does not pass edited again or given up
#   bash vm-key.sh set        a new key from standard input (rt.sh key): its address, and on chain whether it controls
#                             PREDICT_ACCOUNT, checked before anything changes; kept encrypted; the service restarted on it
#   bash vm-key.sh put NAME   one setting (its value from standard input; rt.sh set) replaced — every line of it — or added,
#                             checked the way the service reads it, the service restarted; a check that fails puts it back. A
#                             secret (SECRETS) goes to the encrypted store, never into the file; an empty one is taken out.
#                             A name the service does not know is refused, and a value the bot or the page has saved another
#                             one over is said not to be in force
#   bash vm-key.sh up         whether the service just (re)started is really running: 0 it is, 1 it is not
#   bash vm-key.sh restart    the service restarted, and whether it came up (rt.sh restart)
#   bash vm-key.sh quiet      whether a restart now is out of a race's way: 0 it is; 1, and said, a race is on or a minute off
#                             (RT_NOW=1: never asked)
#   bash vm-key.sh rollback   the version before the last update put back (rt.sh rollback) — first proved to take today's
#                             settings —, the service restarted on it; run again: the newer one back
#   bash vm-key.sh run ARGS   the service's command line (plan, check, …) run the way the service runs: its user, its key
#   bash vm-key.sh measure [RATE]  the latency measurement (rt.sh latency) the same way, with the API keys kept encrypted
#                             opened for it — never the private key (RULE_TAKER=off: a measurement needs none); RATE: this
#                             measurement's own PREDICT_RATE_PER_MIN
#   bash vm-key.sh status     where the key and the secrets are kept (never a value)
#
# Every change is proved before it is made: the encrypted key is opened by systemd the way the service's will be, and the
# address it gives compared with the key's own; anything wrong leaves everything as it was. The key never touches the disk
# in plain text, a command line or the screen; the settings file's old copy is overwritten when it is replaced. One change at a
# time (LOCK): two windows changing a setting each wait for one another, and neither's change is lost.
#
# For a test elsewhere: RT_ENV (the settings file), RT_STORE (the encrypted key), RT_SSTORE (the encrypted secrets), RT_UNIT
# (the service's unit file), RT_CREDS
# (systemd-creds), RT_SYSTEMD_RUN (systemd-run), RT_SYSTEMCTL (systemctl), RT_RUN (the command line), RT_AS (how the
# service's user runs a command: "sudo -u ruletaker"; "" runs it as is), RT_TPM=1 (a TPM to try), RT_WAIT (seconds a
# restart is given), RT_BIN (the service's program), RT_CURL (curl), RT_LOCK (the lock's file), RT_LOCK_WAIT (the seconds
# another change is waited for) stand in for the VM's own.
set -uo pipefail
umask 077
F="${RT_ENV:-/etc/ruletaker/ruletaker.env}"
STORE="${RT_STORE:-/etc/credstore.encrypted/predict_private_key}"
UNIT="${RT_UNIT:-/etc/systemd/system/ruletaker.service}"
NAME=predict_private_key
SSTORE="${RT_SSTORE:-/etc/credstore.encrypted/ruletaker_secrets}"
SNAME=ruletaker_secrets
# (src/config.rs SECRET_SETTINGS: the service takes these from the encrypted store when the settings file sets none)
SECRETS=(PREDICT_API_KEY RULE_API_KEY RULE_API_KEY_2 RULE_API_KEY_3 RULE_API_KEY_4 RULE_API_KEY_5 RULE_API_KEY_6 RULE_API_KEY_7
  RULE_API_KEY_8 RULE_API_KEY_9 TELEGRAM_BOT_TOKEN TELEGRAM_COMMAND_TOKEN STATUS_KEY BSC_RPC_URL)
SECRETS_RE='PREDICT_API_KEY|RULE_API_KEY(_[2-9])?|TELEGRAM_BOT_TOKEN|TELEGRAM_COMMAND_TOKEN|STATUS_KEY|BSC_RPC_URL'
SMARK="# 下面这些设置已加密保存在这台机器上（$SSTORE，只有这台机器能解开），这里不再放明文——改用 bash deploy/gcp/rt.sh set 名字："
SKIND=""
CREDS="${RT_CREDS:-systemd-creds}"
SDRUN="${RT_SYSTEMD_RUN:-systemd-run}"
SYSTEMCTL="${RT_SYSTEMCTL:-systemctl}"
WAIT="${RT_WAIT:-25}"
BIN="${RT_BIN:-/opt/ruletaker/bin/ruletaker}"
CURL="${RT_CURL:-curl}"
LOCK="${RT_LOCK:-/run/ruletaker-settings.lock}"
LOCK_WAIT="${RT_LOCK_WAIT:-60}"
HERE="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
read -r -a AS <<< "${RT_AS-sudo -u ruletaker}"
if [ -n "${RT_RUN:-}" ]; then
  read -r -a RUN <<< "$RT_RUN"
elif [ "$(cat /opt/ruletaker/IMPL 2>/dev/null || echo rust)" = python ]; then
  RUN=(env PYTHONPATH=/opt/ruletaker/python /opt/ruletaker/python/venv/bin/python -m ruletaker)
else
  RUN=(/opt/ruletaker/bin/ruletaker)
fi
MARK="# PREDICT_PRIVATE_KEY：已加密保存在这台机器上（$STORE，只有这台机器能解开），这里不再放明文；更换私钥：bash deploy/gcp/rt.sh key"
KIND=""
ADDR=""
BEFORE=""
cd / || exit 1   # (the service's user runs commands from here: a folder it may not enter would stop Python)
SCRATCH="$(mktemp -d -p /dev/shm 2>/dev/null || mktemp -d)"   # (in memory where there is a /dev/shm: what goes here is the key's)
trap 'find "$SCRATCH" -type f -exec shred -u {} + 2>/dev/null; rm -rf "$SCRATCH"' EXIT

locked() {  # this change alone from here on: another window's waited for, and told when it takes too long
  exec 9> "$LOCK" || { echo "❌ 建不了锁文件 $LOCK：什么都没改"; exit 1; }
  if ! flock -w "$LOCK_WAIT" 9; then
    echo "❌ 另一个窗口正在改设置（等了 $LOCK_WAIT 秒还没完）：什么都没改，过一会儿再运行一次"
    exit 1
  fi
}

unlocked() { exec 9>&-; }

names_apart() {  # the names of the settings whose lines differ between two settings files (never a value)
  diff "$1" "$2" 2>/dev/null | sed -nE 's/^[<>][[:space:]]*(export[[:space:]]+)?([A-Za-z_][A-Za-z0-9_]*)[[:space:]]*=.*/\2/p' | sort -u | paste -sd ' ' -
}

setting() {  # setting NAME: its value as the service reads it ("" when not set) — the same reading as vm-call.sh's
  [ -r "$F" ] || return 0
  awk -v want="$1" -v sq="'" '
    {
      line = $0
      gsub(/^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/, "", line)
      if (line == "" || substr(line, 1, 1) == "#" || index(line, "=") == 0) next
      if (substr(line, 1, 7) == "export ") line = substr(line, 8)
      i = index(line, "=")
      name = substr(line, 1, i - 1)
      value = substr(line, i + 1)
      gsub(/^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/, "", name)
      gsub(/^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/, "", value)
      if (name != want) next
      q = substr(value, 1, 1)
      if (index(value, "#") > 0 && q != sq && q != "\"") {
        j = index(value, " #")
        if (j > 0) value = substr(value, 1, j - 1)
        gsub(/[ \t\r\n\f\v]+$/, "", value)
      }
      n = length(value)
      if (n >= 2 && (q == sq || q == "\"") && substr(value, n, 1) == q) value = substr(value, 2, n - 2)
      print value
      exit
    }' "$F"
}

kind_of() {  # kind_of FILE: what an encrypted key was sealed with (the first 16 bytes of systemd's format name it)
  local id
  id="$(head -c 24 "$1" 2>/dev/null | base64 -d 2>/dev/null | head -c 16 | od -An -tx1 | tr -d ' \n')"
  case "$id" in
    93a894094874449090caf2fc93cab553|af4950a849134eb1a73846304ff30c05) echo "本机密钥 + 这台机器的虚拟 TPM：拷走磁盘也解不开" ;;
    0c7cc07b117645919c4b0bea08bc20fe|faf7eb9341e3412ca1a436f95a29362f) echo "这台机器的虚拟 TPM：拷走磁盘也解不开" ;;
    5a1c6a86df9d4096b1d5a65e0862f19a) echo "本机密钥：root 才读得到；这台机器的 TPM 没用上" ;;
    *) echo "systemd-creds" ;;
  esac
}

as_service() {  # as_service [PROPERTY...] -- COMMAND...: run as the service is — its user, its devices, systemd opening its key
  as_service_in "$@" < /dev/null
}

as_service_in() {  # as_service with this standard input (a key for the command to check)
  local props=()
  while [ $# -gt 0 ] && [ "$1" != -- ]; do props+=(-p "$1"); shift; done
  shift
  "$SDRUN" --quiet --pipe --wait --collect --service-type=exec \
    -p User=ruletaker -p Group=ruletaker -p WorkingDirectory=/var/lib/ruletaker \
    -p Environment=STATE_DB=/var/lib/ruletaker/ruletaker.sqlite3 -p PrivateDevices=yes \
    ${props[@]+"${props[@]}"} "$@"
}

kept_props() {  # the LoadCredentialEncrypted= properties of what is kept (the key, the secrets), one a line
  [ -s "$STORE" ] && echo "LoadCredentialEncrypted=$NAME:$STORE"
  [ -s "$SSTORE" ] && echo "LoadCredentialEncrypted=$SNAME:$SSTORE"
  return 0
}

secrets_unit_ready() {  # the installed service opens kept secrets (its unit names them); else secrets taken out would be lost
  if grep -qE "^LoadCredentialEncrypted=$SNAME(:|$)" "$UNIT" 2>/dev/null; then return 0; fi
  echo "⚠️ 服务的 systemd 配置还不会打开加密保存的设置（$UNIT 是旧的）：先运行 bash deploy/gcp/rt.sh update。Key、令牌照旧留在设置文件"
  return 1
}

opened_secrets() {  # opened_secrets FILE: the kept secrets (NAME=VALUE lines) into FILE — root's, in memory; none kept: empty
  : > "$1"
  [ -s "$SSTORE" ] || return 0
  if ! "$CREDS" decrypt --name="$SNAME" "$SSTORE" - > "$1" 2>/dev/null; then
    : > "$1"
    echo "❌ 加密保存的设置这台机器解不开（$SSTORE）：什么都没改"
    return 1
  fi
}

kept_names() {  # the names of the kept secrets, in SECRETS' order (never a value)
  local have="$SCRATCH/names" n out=()
  opened_secrets "$have" > /dev/null || return 0
  for n in "${SECRETS[@]}"; do grep -q "^$n=" "$have" && out+=("$n"); done
  shred -u "$have" 2>/dev/null || rm -f "$have"
  echo "${out[*]}"
}

merge_secrets() {  # merge_secrets OUT NEW: the kept secrets with NEW's NAME=VALUE lines over them (an empty value takes its
  # name out), in SECRETS' order, into OUT
  local out="$1" add="$2" have="$SCRATCH/have" n v
  opened_secrets "$have" || return 1
  : > "$out"
  for n in "${SECRETS[@]}"; do
    if grep -q "^$n=" "$add"; then v="$(sed -n "s/^$n=//p" "$add" | head -1)"; else v="$(sed -n "s/^$n=//p" "$have" | head -1)"; fi
    if [ -n "$v" ]; then printf '%s=%s\n' "$n" "$v" >> "$out"; fi
  done
  v=""
  shred -u "$have" 2>/dev/null || rm -f "$have"
}

seal_secrets() {  # seal_secrets FILE: FILE's lines kept encrypted in SSTORE — first proved to open, the way the service's will,
  # to the very same bytes; an empty FILE: nothing kept (the store taken away)
  local src="$1" tmp="$SSTORE.new" how err
  install -d -m 700 "$(dirname "$SSTORE")"
  if [ ! -s "$src" ]; then rm -f "$SSTORE"; SKIND=""; return 0; fi
  if ! command -v "$CREDS" >/dev/null 2>&1; then
    echo "⚠️ 这台机器没有 systemd-creds（要 systemd 250 以上，Ubuntu 24.04 自带）：Key、令牌照旧留在设置文件"
    return 1
  fi
  for how in host+tpm2 host; do
    if [ "$how" = host+tpm2 ] && [ ! -e /dev/tpmrm0 ] && [ -z "${RT_TPM:-}" ]; then continue; fi
    rm -f "$tmp"
    # (no PCRs: bound to this machine's TPM, not to its boot — a kernel or firmware update never locks them out)
    if ! err="$("$CREDS" encrypt --name="$SNAME" --with-key="$how" --tpm2-pcrs= "$src" "$tmp" 2>&1)"; then
      echo "   （$how 没做成：$(printf '%s' "$err" | tail -1)）"
      continue
    fi
    chmod 600 "$tmp"
    # shellcheck disable=SC2016  # (expanded by the shell systemd starts for the service's user, not by this one)
    as_service "LoadCredentialEncrypted=$SNAME:$tmp" -- /bin/sh -c 'cat "$CREDENTIALS_DIRECTORY/'"$SNAME"'"' > "$SCRATCH/opened" 2>/dev/null
    if cmp -s "$SCRATCH/opened" "$src"; then
      shred -u "$SCRATCH/opened" 2>/dev/null || rm -f "$SCRATCH/opened"
      mv -f "$tmp" "$SSTORE"
      SKIND="$(kind_of "$SSTORE")"
      return 0
    fi
    shred -u "$SCRATCH/opened" 2>/dev/null || rm -f "$SCRATCH/opened"
    echo "   （$how：systemd 替服务打开后对不上）"
  done
  rm -f "$tmp"
  echo "❌ Key、令牌的加密保存没做成（原因见上）：什么都没改"
  return 1
}

drop_copy() {  # drop_copy FILE...: copies of the settings file no longer wanted, their bytes overwritten — but a name that is
  # the settings file itself (a hard link to it) only taken away: overwriting it would empty the file in use (12-01 00:49: a
  # key set again left the file as it was, its "copy" was a second name of it, and its overwrite left the service on nothing)
  local f
  for f in "$@"; do
    [ -e "$f" ] || continue
    if [ "$f" -ef "$F" ]; then rm -f "$f"; else shred -u "$f" 2>/dev/null || rm -f "$f"; fi
  done
}

put_back() {  # the settings file as it was before (F.prev), the rewritten one's bytes overwritten
  if [ "$F.prev" -ef "$F" ]; then rm -f "$F.prev"; return 0; fi   # (the file itself: never rewritten, nothing to put back)
  ln -f "$F" "$F.bad" && mv -f "$F.prev" "$F"
  drop_copy "$F.bad"
}

strip_secrets() {  # strip_secrets [NEW [keep]]: the settings file without the secrets — every line naming one of SECRETS
  # (commented-out ones too) and every line holding one of NEW's values — a note naming what is kept in the first one's
  # place; the old file overwritten, or with "keep" kept as F.prev (the old file under that name, or a copy of it when
  # nothing in it changed — never a second name of the file in use) to put back or overwrite after
  local add="${1:-/dev/null}" keep="${2:-}" names mark tmp
  names="$(kept_names)"
  mark=""
  [ -z "$names" ] || mark="$SMARK$names"
  tmp="$(mktemp "$(dirname "$F")/.ruletaker.env.XXXXXX")" || return 1
  awk -v mark="$mark" -v sprefix="${SMARK%%（*}" -v re="^($SECRETS_RE)\$" -v valfile="$add" '
    BEGIN { while ((getline line < valfile) > 0) { j = index(line, "="); v = substr(line, j + 1); if (length(v) >= 8) V[v] = 1 } }
    {
      t = $0
      sub(/^[ \t\r]+/, "", t)
      bare = t
      sub(/^#+[ \t]*/, "", bare)
      sub(/^export[ \t]+/, "", bare)
      i = index(bare, "=")
      name = (i > 0) ? substr(bare, 1, i - 1) : ""
      sub(/[ \t]+$/, "", name)
      hit = (index(t, sprefix) == 1) || name ~ re
      if (!hit) for (v in V) if (index($0, v) > 0) { hit = 1; break }
      if (hit) {
        if (!done && mark != "") print mark
        done = 1
        next
      }
      print
    }' "$F" > "$tmp" || { rm -f "$tmp"; return 1; }
  if cmp -s "$F" "$tmp"; then
    rm -f "$tmp"
    # (nothing to take out — a key set again, an empty one that was not kept: the file stays; what is put back or overwritten
    # after is a copy of it)
    [ -z "$keep" ] || cp -p "$F" "$F.prev" || { rm -f "$F.prev"; return 1; }
    return 0
  fi
  chmod --reference="$F" "$tmp" && chown --reference="$F" "$tmp" || { rm -f "$tmp"; return 1; }
  if [ -n "$keep" ]; then
    ln -f "$F" "$F.prev" && mv -f "$tmp" "$F" || { rm -f "$tmp" "$F.prev"; return 1; }
    return 0
  fi
  ln -f "$F" "$F.old" && mv -f "$tmp" "$F" || { rm -f "$tmp" "$F.old"; return 1; }
  drop_copy "$F.old"
}

has_secret_lines() {  # the settings file names one of SECRETS anywhere (a line of its own, commented out or not)
  grep -qE "^[[:space:]]*#*[[:space:]]*(export[[:space:]]+)?($SECRETS_RE)[[:space:]]*=" "$F" 2>/dev/null
}

move_secrets() {  # the settings file's secrets kept encrypted (beside those kept already), and taken out of it
  [ -f "$F" ] || return 0
  local n v found=() add="$SCRATCH/add" merged="$SCRATCH/merged"
  : > "$add"
  for n in "${SECRETS[@]}"; do
    v="$(setting "$n")"
    if [ -n "$v" ]; then printf '%s=%s\n' "$n" "$v" >> "$add"; found+=("$n"); fi
  done
  v=""
  if [ ${#found[@]} -eq 0 ]; then
    # none to move; secrets kept, and lines naming them still in the file (empty ones, commented-out copies): gone
    if [ -s "$SSTORE" ] && has_secret_lines && secrets_unit_ready; then
      strip_secrets && echo "✅ 设置文件里残留的 Key、令牌行已删掉（它们在加密保存里）"
    fi
    return 0
  fi
  secrets_unit_ready || return 1
  echo "把设置文件里的 Key、令牌（${found[*]}）改成加密保存…"
  merge_secrets "$merged" "$add" || return 1
  seal_secrets "$merged" || return 1
  if ! strip_secrets "$add"; then
    echo "⚠️ 已加密保存，但设置文件里的明文没删掉：再运行一次 bash deploy/gcp/rt.sh update"
    return 1
  fi
  echo "✅ ${found[*]} 已从设置文件收走，加密保存在这台机器上（$SKIND）。打开设置文件不会再看到它们；改用 bash deploy/gcp/rt.sh set 名字"
}

unit_ready() {  # the installed service opens a kept key (its unit names it); else a key taken out of the file would be lost
  if grep -qE "^LoadCredentialEncrypted=$NAME(:|$)" "$UNIT" 2>/dev/null; then return 0; fi
  echo "⚠️ 服务的 systemd 配置还不会打开加密保存的私钥（$UNIT 是旧的）：先运行 bash deploy/gcp/rt.sh update。私钥照旧留在设置文件"
  return 1
}

keep() {  # keep KEY: KEY kept encrypted in STORE — first proved to open, the way the service's will, to KEY's own address
  local key="$1" want got err how tmp
  case "$key" in 0x*) ;; *) key="0x$key" ;; esac
  if [[ ! "$key" =~ ^0x[0-9a-fA-F]{64}$ ]]; then echo "❌ 不是 64 位十六进制的私钥：什么都没改"; return 1; fi
  if ! command -v "$CREDS" >/dev/null 2>&1; then
    echo "⚠️ 这台机器没有 systemd-creds（要 systemd 250 以上，Ubuntu 24.04 自带）：私钥照旧留在设置文件"
    return 1
  fi
  want="$(printf '%s\n' "$key" | ${AS[@]+"${AS[@]}"} "${RUN[@]}" key --stdin 2>&1 | head -1)"
  if [[ ! "$want" =~ ^0x[0-9a-fA-F]{40}$ ]]; then echo "❌ 算不出这把私钥的地址（${want:-没有回答}）：什么都没改"; return 1; fi
  install -d -m 700 "$(dirname "$STORE")"
  ADDR="$want"
  BEFORE=""
  if [ -s "$STORE" ]; then   # (the one kept so far, by its address: said if this replaces it)
    BEFORE="$(as_service "LoadCredentialEncrypted=$NAME:$STORE" -- "${RUN[@]}" key 2>/dev/null | head -1)"
  fi
  tmp="$STORE.new"
  for how in host+tpm2 host; do
    if [ "$how" = host+tpm2 ] && [ ! -e /dev/tpmrm0 ] && [ -z "${RT_TPM:-}" ]; then continue; fi
    rm -f "$tmp"
    # (no PCRs: bound to this machine's TPM, not to its boot — a kernel or firmware update never locks the key out)
    if ! err="$(printf '%s' "$key" | "$CREDS" encrypt --name="$NAME" --with-key="$how" --tpm2-pcrs= - "$tmp" 2>&1)"; then
      echo "   （$how 没做成：$(printf '%s' "$err" | tail -1)）"
      continue
    fi
    chmod 600 "$tmp"
    got="$(as_service "LoadCredentialEncrypted=$NAME:$tmp" -- "${RUN[@]}" key 2>&1 | head -1)"
    if [ "$got" = "$want" ]; then
      mv -f "$tmp" "$STORE"
      KIND="$(kind_of "$STORE")"
      return 0
    fi
    echo "   （$how：systemd 替服务打开后对不上：${got:-没有回答}）"
  done
  rm -f "$tmp"
  echo "❌ 加密保存没做成（原因见上）：什么都没改"
  return 1
}

strip_plain() {  # strip_plain [KEY]: the settings file without its plain key — every PREDICT_PRIVATE_KEY line (commented-out
  # ones too) and every line holding KEY's digits, a note in the first one's place; the old file's bytes overwritten
  local key="${1:-}" pat tmp
  key="${key#0x}"
  pat="$SCRATCH/pattern"
  printf '%s\n' "$key" > "$pat"   # (read by awk from a root-only file: never on a command line)
  tmp="$(mktemp "$(dirname "$F")/.ruletaker.env.XXXXXX")" || return 1
  awk -v mark="$MARK" -v patfile="$pat" '
    BEGIN { getline key < patfile; key = tolower(key) }
    {
      t = $0
      sub(/^[ \t\r]+/, "", t)
      bare = t
      sub(/^#+[ \t]*/, "", bare)
      sub(/^export[ \t]+/, "", bare)
      i = index(bare, "=")
      name = (i > 0) ? substr(bare, 1, i - 1) : ""
      sub(/[ \t]+$/, "", name)
      if (index(t, "# PREDICT_PRIVATE_KEY：已加密保存") == 1 || name == "PREDICT_PRIVATE_KEY" || (key != "" && index(tolower($0), key) > 0)) {
        if (!done) { print mark; done = 1 }
        next
      }
      print
    }' "$F" > "$tmp" || { rm -f "$tmp"; return 1; }
  if cmp -s "$F" "$tmp"; then rm -f "$tmp"; return 0; fi   # (nothing to take out: the file left as it is)
  chmod --reference="$F" "$tmp" && chown --reference="$F" "$tmp" || { rm -f "$tmp"; return 1; }
  ln -f "$F" "$F.old" && mv -f "$tmp" "$F" || { rm -f "$tmp" "$F.old"; return 1; }
  drop_copy "$F.old"
}

put_setting() {  # put_setting NAME: every line setting NAME (as the service reads names) gone, NAME=<the value in SCRATCH/value>
  # in the first one's place, else at the end; the old file kept as F.prev (a hard link) to put back or overwrite after
  local name="$1" tmp
  tmp="$(mktemp "$(dirname "$F")/.ruletaker.env.XXXXXX")" || return 1
  awk -v want="$name" -v vfile="$SCRATCH/value" '
    BEGIN { v = ""; getline v < vfile }
    {
      line = $0
      gsub(/^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/, "", line)
      name = ""
      if (line != "" && substr(line, 1, 1) != "#" && index(line, "=") > 0) {
        if (substr(line, 1, 7) == "export ") line = substr(line, 8)
        name = substr(line, 1, index(line, "=") - 1)
        gsub(/^[ \t\r\n\f\v]+|[ \t\r\n\f\v]+$/, "", name)
      }
      if (name == want) {
        if (!done) { print want "=" v; done = 1 }
        next
      }
      print
    }
    END { if (!done) print want "=" v }' "$F" > "$tmp" || { rm -f "$tmp"; return 1; }
  chmod --reference="$F" "$tmp" && chown --reference="$F" "$tmp" || { rm -f "$tmp"; return 1; }
  ln -f "$F" "$F.prev" && mv -f "$tmp" "$F" || { rm -f "$tmp" "$F.prev"; return 1; }
}

has_plain_lines() {  # the settings file names PREDICT_PRIVATE_KEY anywhere (a line of its own, commented out or not)
  grep -qE '^[[:space:]]*#*[[:space:]]*(export[[:space:]]+)?PREDICT_PRIVATE_KEY[[:space:]]*=' "$F" 2>/dev/null
}

move() {  # the settings file's key kept encrypted, and taken out of it
  [ -f "$F" ] || return 0
  local key
  key="$(setting PREDICT_PRIVATE_KEY)"
  if [ -z "$key" ]; then
    # none to move; a kept key, and lines naming the old one still in the file (an empty one, a commented-out copy): gone
    if [ -s "$STORE" ] && has_plain_lines && unit_ready; then
      strip_plain "" && echo "✅ 设置文件里残留的 PREDICT_PRIVATE_KEY 行已删掉（私钥在加密保存里）"
    fi
    return 0
  fi
  unit_ready || return 1
  echo "把设置文件里的私钥改成加密保存…"
  keep "$key" || return 1
  if ! strip_plain "$key"; then
    echo "⚠️ 私钥已加密保存，但设置文件里的明文没删掉：再运行一次 bash deploy/gcp/rt.sh update"
    return 1
  fi
  echo "✅ 私钥（签名地址 $ADDR）已从设置文件收走，加密保存在这台机器上（$KIND）。打开设置文件不会再看到它；换私钥：bash deploy/gcp/rt.sh key"
  if [[ "$BEFORE" =~ ^0x[0-9a-fA-F]{40}$ ]] && [ "$BEFORE" != "$ADDR" ]; then
    echo "⚠️ 注意：设置文件里这把和原来加密保存的不是同一把（原来的签名地址 $BEFORE），现在用的是设置文件里这把"
  fi
}

stores_aside() {  # the kept key and secrets as they are, copied aside (STORE.prev, SSTORE.prev) to put back or drop after
  local s
  for s in "$STORE" "$SSTORE"; do
    rm -f "$s.prev"
    if [ -s "$s" ]; then cp -p "$s" "$s.prev" || return 1; fi
  done
}

stores_back() {  # the kept key and secrets as stores_aside found them (none then: none now)
  local s
  for s in "$STORE" "$SSTORE"; do
    if [ -f "$s.prev" ]; then mv -f "$s.prev" "$s"; else rm -f "$s"; fi
  done
}

is_up() {  # the service just (re)started is really running: its page answers — opened only once its settings, its database and
  # its key are in order; a start that fails may stay "active" a while, telling Telegram why. No page to be had by the end
  # of WAIT (its port taken): what systemd says
  local port left="$WAIT"
  port="$(setting STATUS_PORT)"
  case "$port" in ''|*[!0-9]*) port=8080 ;; esac
  while :; do
    "$SYSTEMCTL" is-active --quiet ruletaker || return 1
    if "$CURL" -s -o /dev/null --max-time 2 "http://127.0.0.1:$port/healthz" 2>/dev/null; then return 0; fi
    [ "$left" -gt 0 ] || break
    left=$((left - 1))
    sleep 1
  done
  "$SYSTEMCTL" is-active --quiet ruletaker
}

restart() {
  "$SYSTEMCTL" restart ruletaker
  if is_up; then
    echo "✅ 服务已重启"
  else
    echo "❌ 服务没起来：sudo journalctl -u ruletaker -n 50 看原因（bash deploy/gcp/rt.sh logs）"
    return 1
  fi
}

quiet_now() {  # a restart now would be in no race's way: 0; else 1, and said (vm-call.sh near: the running service's own word)
  [ -z "${RT_NOW:-}" ] || return 0
  local said left
  said="$(bash "$HERE/vm-call.sh" near 2>/dev/null)"
  left="${said%%$'\n'*}"
  case "$left" in ''|*[!0-9]*) return 0 ;; esac   # (nothing ahead, or not running)
  [ "$left" -lt 60 ] || return 0
  echo "⏸ 现在到了抢单时段，这时重启可能错过一场"
  [ "$said" = "$left" ] || echo "   ${said#*$'\n'}"
  return 1
}

run_cli() {  # the command line, as the service runs it (its kept key and secrets, if there are any)
  local props=()
  mapfile -t props < <(kept_props)
  as_service ${props[@]+"${props[@]}"} -- "${RUN[@]}" "$@"
}

known_setting() {  # known_setting NAME: 1, and said, when the service knows no setting of this name (a slip of the pen would
  # change nothing, and say it had)
  local said code
  said="$(run_cli settings "$1" --env "$F" 2>/dev/null)"
  code=$?
  [ "$code" = 4 ] || return 0   # (the Python version has no such command, and answers otherwise: not refused)
  printf '%s\n' "$said"
  return 1
}

in_force() {  # in_force [NAME]: what of the settings file is not what the service runs with, said: values the bot or the page
  # saved others over, names it does not know. NAME asked of alone: 1 when its value is not the one in force
  local said code
  said="$(run_cli settings "$@" --env "$F" 2>/dev/null)"
  code=$?
  case "$code" in 0|1|3) ;; *) return 0 ;; esac
  [ -z "$said" ] || printf '%s\n' "$said"
  [ "$code" != 3 ]
}

case "${1:-}" in
  up)
    is_up
    ;;
  quiet)
    quiet_now
    ;;
  restart)
    if restart; then
      echo "现在运行的是：$("$BIN" --version 2>/dev/null || echo 版本不明)"
    else
      if [ -x "$BIN.prev" ] && ! cmp -s "$BIN.prev" "$BIN"; then
        echo "   刚更新过的话，可以换回更新前的版本：bash deploy/gcp/rt.sh rollback"
      fi
      exit 1
    fi
    ;;
  rollback)
    locked
    [ -x "$BIN.prev" ] || { echo "❌ 没有上一个版本可退（更新成功一次之后才有）：什么都没改"; exit 1; }
    if cmp -s "$BIN.prev" "$BIN"; then echo "❌ 上一个版本和现在的一样：什么都没改"; exit 1; fi
    now_run=("${RUN[@]}")
    RUN=("$BIN.prev")
    if ! run_cli plan --env "$F" > /dev/null; then
      echo "!! 上一个版本不认现在的设置（原因见上面）：什么都没改，服务照旧运行"
      exit 1
    fi
    RUN=("${now_run[@]}")
    cp -p "$BIN" "$BIN.swap" && mv -f "$BIN.prev" "$BIN" && mv -f "$BIN.swap" "$BIN.prev" || { echo "❌ 程序文件没换成"; exit 1; }
    echo "已换回上一个版本（$("$BIN" --version 2>/dev/null || echo 版本不明)）；再运行一次 rollback 换回来"
    restart || exit 1
    ;;
  move)
    locked
    move
    key_ok=$?
    move_secrets || exit 1
    exit "$key_ok"
    ;;
  apply)
    locked
    move || echo "   （设置照旧检查、照旧重启）"
    move_secrets || echo "   （设置照旧检查、照旧重启）"
    if run_cli plan --env "$F" > /dev/null; then
      restart && { echo "已保存，服务按新设置运行"; in_force || true; }
    else
      echo "!! 设置文件有误（见上面），服务没有重启、还在按原来的设置运行：再运行 bash deploy/gcp/rt.sh edit 改正"
      exit 1
    fi
    ;;
  edit)
    # (rt.sh edit) The settings file edited in a copy beside it (F.edit): the file in use — the one the service starts again
    # with, after a crash or a reboot — and what is kept encrypted left as they are until the copy passes the check the
    # service's own start makes (plan, run the way the service runs); then the copy takes the file's place and is applied as
    # apply applies an edit (a key or a token pasted into it kept encrypted and taken out again), the service restarted. A
    # copy that does not pass is opened again, or given up — its bytes overwritten: a key may have been pasted into it. A copy
    # saved and left behind (a connection cut) is opened again the next time, unless the file changed since (rt.sh set). The
    # file changed elsewhere while the editor was open: never overwritten without a word.
    [ -f "$F" ] || { echo "❌ 没有设置文件 $F：什么都没改"; exit 1; }
    locked
    work="$F.edit"
    # (nano, its connection cut, keeps what was typed in a file of its own beside it: the copy left behind is that one)
    for left in "$work.save" "$work".save.[0-9]*; do
      [ -e "$left" ] || continue
      if [ -s "$left" ] && [ "$left" -nt "$F" ] && [ "$left" -nt "$work" ]; then mv -f "$left" "$work"; else drop_copy "$left"; fi
    done
    if [ -s "$work" ] && ! [ "$work" -ef "$F" ] && [ "$work" -nt "$F" ]; then
      echo "（打开上次改了还没生效的那份：它没通过检查，或者连接断了）"
    else
      if [ "$work" -ef "$F" ]; then rm -f "$work"; else drop_copy "$work"; fi
      cp -p "$F" "$work" || { rm -f "$work"; echo "❌ 设置文件没复制成：什么都没改"; exit 1; }
    fi
    cp "$F" "$SCRATCH/base" || { echo "❌ 设置文件没读到：什么都没改"; exit 1; }
    unlocked   # (never held while the editor is open: a window left standing would keep every other out)
    while :; do
      "${RT_EDITOR:-nano}" "$work" || true
      if run_cli plan --env "$work" > /dev/null; then
        locked
        if cmp -s "$F" "$SCRATCH/base" || cmp -s "$F" "$work"; then break; fi
        echo "!! 你改的这段时间里，设置文件在别处被改过（$(names_apart "$SCRATCH/base" "$F")），没有盖掉它。"
        echo "   回车：打开现在的设置文件，把你的改动再改一遍（你改过：$(names_apart "$SCRATCH/base" "$work")）；输入 y 再回车：就用你这份，别处的改动作废"
        answer=""
        IFS= read -r answer || answer=q
        if [ "$answer" = y ]; then break; fi
        cp "$F" "$SCRATCH/base" && cp "$F" "$work" || { drop_copy "$work"; echo "❌ 设置文件没读到：什么都没改"; exit 1; }
        unlocked
        [ "$answer" != q ] || { drop_copy "$work"; echo "已放弃这次修改：设置文件和服务都没动"; exit 1; }
        continue
      fi
      echo "!! 设置有误（见上面）：正在用的设置和服务都没动。回车接着改；输入 q 再回车，放弃这次修改"
      answer=""
      IFS= read -r answer || answer=q
      if [ "$answer" = q ]; then
        drop_copy "$work"
        echo "已放弃这次修改：设置文件和服务都没动"
        exit 1
      fi
    done
    if cmp -s "$work" "$F"; then
      drop_copy "$work"
      echo "设置没有改动：服务没有重启"
      exit 0
    fi
    if ! { chmod --reference="$F" "$work" && chown --reference="$F" "$work" && stores_aside && ln -f "$F" "$F.prev" \
        && mv -f "$work" "$F"; }; then
      drop_copy "$work" "$STORE.prev" "$SSTORE.prev"
      rm -f "$F.prev"
      echo "❌ 设置文件没换成：什么都没改"
      exit 1
    fi
    move || echo "   （设置照旧检查、照旧重启）"
    move_secrets || echo "   （设置照旧检查、照旧重启）"
    if run_cli plan --env "$F" > /dev/null; then
      drop_copy "$F.prev" "$STORE.prev" "$SSTORE.prev"
      if quiet_now; then
        restart && { echo "已保存，服务按新设置运行"; in_force || true; }
      else
        echo "已保存，但没有重启：服务还按原来的设置运行。过了这段运行 bash deploy/gcp/rt.sh restart 就生效"
      fi
    else
      stores_back
      put_back
      echo "!! 设置文件有误（见上面）：设置文件和加密保存的都已恢复原样，服务没有重启、照旧运行"
      exit 1
    fi
    ;;
  set)
    IFS= read -r key || true
    key="${key//[[:space:]]/}"
    [ -n "$key" ] || { echo "❌ 没收到私钥：什么都没改"; exit 1; }
    case "$key" in 0x*) ;; *) key="0x$key" ;; esac
    [[ "$key" =~ ^0x[0-9a-fA-F]{64}$ ]] || { echo "❌ 不是 64 位十六进制的私钥：什么都没改"; exit 1; }
    unit_ready || exit 1
    locked
    echo "核对新私钥（它的签名地址，和它在链上是不是 PREDICT_ACCOUNT 的控制钥匙）…"
    if [ -s "$SSTORE" ]; then   # (BSC_RPC_URL may be kept encrypted: the check opens it the way the service would)
      out="$(printf '%s\n' "$key" | as_service_in "LoadCredentialEncrypted=$SNAME:$SSTORE" -- "${RUN[@]}" key --stdin --env "$F" 2>&1)"
    else
      out="$(printf '%s\n' "$key" | ${AS[@]+"${AS[@]}"} "${RUN[@]}" key --stdin --env "$F" 2>&1)"
    fi
    code=$?
    printf '%s\n' "$out" | sed 's/^/   /'
    case "$code" in
      0) ;;
      1) echo "❌ 这把私钥控制不了设置里的 PREDICT_ACCOUNT：什么都没改（服务照旧用原来的私钥）"; exit 1 ;;
      3) echo "❌ 链上核对没做成：什么都没改，稍后再运行一次 bash deploy/gcp/rt.sh key"; exit 1 ;;
      *) echo "❌ 什么都没改"; exit 1 ;;
    esac
    keep "$key" || exit 1
    if [ -f "$F" ] && ! strip_plain "$key"; then
      # (a different plain key left in the file would stop the service at its next start: not restarted on it)
      echo "❌ 新私钥已加密保存，但设置文件里的旧私钥没删掉：服务没有重启（还在用原来的）。再运行一次 bash deploy/gcp/rt.sh key"
      exit 1
    fi
    key=""
    echo "✅ 新私钥（签名地址 $ADDR）已加密保存在这台机器上（$KIND），设置文件里没有明文"
    [[ "$BEFORE" =~ ^0x[0-9a-fA-F]{40}$ ]] && [ "$BEFORE" != "$ADDR" ] && echo "   （换掉了原来加密保存的那把：签名地址 $BEFORE）"
    restart || exit 1
    ;;
  put)
    # (rt.sh set: from anywhere, a phone too — nano wants a Ctrl key a phone has not)
    name="${2:-}"
    [[ "$name" =~ ^[A-Z][A-Z0-9_]*$ ]] || { echo "❌ 设置名只能是大写字母、数字和下划线（例：RULE_WS_CONNECTIONS）：什么都没改"; exit 2; }
    [ "$name" != PREDICT_PRIVATE_KEY ] || { echo "❌ 私钥用 bash deploy/gcp/rt.sh key 换（会加密保存，不放进设置文件）：什么都没改"; exit 2; }
    [ -f "$F" ] || { echo "❌ 没有设置文件 $F：什么都没改"; exit 1; }
    known_setting "$name" || { echo "   什么都没改"; exit 2; }
    IFS= read -r value || true
    value="${value%$'\r'}"
    case "$value" in
      *[[:space:]]*|*[[:cntrl:]]*|*\"*|*\'*|*#*|*\\*)
        echo "❌ 值里不能有空格、引号、#、反斜杠：什么都没改"; exit 2 ;;
    esac
    printf '%s' "$value" > "$SCRATCH/value"   # (read by awk from a root-only file in memory: never on a command line)
    value=""
    locked
    if [[ "$name" =~ ^($SECRETS_RE)$ ]]; then
      # a secret: into the encrypted store (an empty value takes it out), its lines gone from the settings file
      secrets_unit_ready || exit 1
      # (every secret still in the settings file in plain text taken in with it: none of them lost when their lines go)
      add="$SCRATCH/add"
      : > "$add"
      for n in "${SECRETS[@]}"; do
        [ "$n" = "$name" ] && continue
        v="$(setting "$n")"
        if [ -n "$v" ]; then printf '%s=%s\n' "$n" "$v" >> "$add"; fi
      done
      v=""
      { printf '%s=' "$name"; cat "$SCRATCH/value"; printf '\n'; } >> "$add"
      [ -s "$SSTORE" ] && cp -p "$SSTORE" "$SSTORE.prev"
      merge_secrets "$SCRATCH/merged" "$add" && seal_secrets "$SCRATCH/merged" || { rm -f "$SSTORE.prev"; exit 1; }
      if ! strip_secrets "$add" keep; then
        if [ -f "$SSTORE.prev" ]; then mv -f "$SSTORE.prev" "$SSTORE"; else rm -f "$SSTORE"; fi
        echo "❌ 设置文件没写成：什么都没改"; exit 1
      fi
      if run_cli plan --env "$F" > /dev/null; then
        drop_copy "$F.prev" "$SSTORE.prev"
        if [ -s "$SCRATCH/value" ]; then echo "✅ $name 已加密保存在这台机器上（$SKIND），设置文件里没有明文"; else echo "✅ $name 已删掉"; fi
        restart && echo "服务按新设置运行"
      else
        if [ -f "$SSTORE.prev" ]; then mv -f "$SSTORE.prev" "$SSTORE"; else rm -f "$SSTORE"; fi
        put_back
        echo "!! 这个值服务不认（原因见上面）：加密保存的设置和设置文件都已恢复原样，服务没有重启、照旧运行"
        exit 1
      fi
      exit 0
    fi
    put_setting "$name" || { echo "❌ 设置文件没写成：什么都没改"; exit 1; }
    if run_cli plan --env "$F" > /dev/null; then
      drop_copy "$F.prev"
      echo "✅ $name 已写进设置文件"
      restart || exit 1
      if in_force "$name"; then echo "服务按新设置运行"; else echo "!! 服务重启了，但 $name 没有按设置文件的值生效（见上一行）"; fi
    else
      put_back
      echo "!! 这个值服务不认（原因见上面）：设置文件已恢复原样，服务没有重启、照旧运行"
      exit 1
    fi
    ;;
  run)
    shift
    run_cli "$@"
    ;;
  measure)
    rate="${2:-}"
    case "$rate" in
      '') ;;
      *[!0-9]*) echo "用法：bash vm-key.sh measure [每分钟请求数]"; exit 2 ;;
    esac
    props=(Environment=RULE_TAKER=off)
    [ -z "$rate" ] || props+=("Environment=PREDICT_RATE_PER_MIN=$rate")
    [ -s "$SSTORE" ] && props+=("LoadCredentialEncrypted=$SNAME:$SSTORE")
    as_service "${props[@]}" -- "${RUN[@]}" latency --env "$F"
    ;;
  status)
    if [ -s "$STORE" ]; then
      echo "私钥：加密保存在 $STORE（$(kind_of "$STORE")）"
    else
      echo "私钥：这台机器上没有加密保存的私钥"
    fi
    if [ -n "$(setting PREDICT_PRIVATE_KEY)" ]; then
      echo "⚠️ 设置文件 $F 里有明文的 PREDICT_PRIVATE_KEY：bash deploy/gcp/rt.sh update 改成加密保存"
    fi
    names="$(kept_names)"
    if [ -n "$names" ]; then
      echo "Key、令牌：加密保存在 $SSTORE（$(kind_of "$SSTORE")）：$names"
    else
      echo "Key、令牌：这台机器上没有加密保存的"
    fi
    plain=()
    for n in "${SECRETS[@]}"; do [ -n "$(setting "$n")" ] && plain+=("$n"); done
    if [ ${#plain[@]} -gt 0 ]; then
      echo "⚠️ 设置文件 $F 里还有明文：${plain[*]}——bash deploy/gcp/rt.sh update 改成加密保存"
    fi
    ;;
  *)
    echo "用法：bash vm-key.sh move | apply | edit | set（私钥从标准输入）| put 设置名（值从标准输入）| run 参数… | up | restart | quiet | rollback | status"
    exit 2
    ;;
esac
