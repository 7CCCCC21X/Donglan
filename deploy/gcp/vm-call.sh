#!/usr/bin/env bash
# Runs ON the VM as root (rt.sh pipes it in): one call on the service's own pages (127.0.0.1), with STATUS_KEY and STATUS_PORT
# read from the settings file the way the service reads it — the first line of a name wins; "export ", quotes around the value
# and a " #" comment after it taken off — or, for a secret the file no longer holds, from the encrypted store beside it
# (vm-key.sh), as the service gets it; and the key handed to curl through a pipe, never on a command line (ps shows those).
#
#   bash -s -- port                          the console's port
#   bash -s -- get /status | /status.json
#   bash -s -- post /pause | /resume | /mode?to=off|paper|on
#   bash -s -- control check | test          the self-check / the order test (the command line's check when the service is down)
#   bash -s -- control trial [buy | last]    the small live trial (with "buy": its real purchase too; "last": the last one's
#                                            result again) — waited for longer: it takes about half a minute
#   bash -s -- probe-keys                    what a probe machine needs (the API key, the chain) — never the private key
#   bash -s -- near                          whether a restart now would come in the way of a race: on the first line the seconds
#                                            to the next time the service needs its speed (0: now), "none" with nothing ahead,
#                                            "down" when it is not running; on the second, in words, what is ahead and from when
#                                            there is quiet again
#
# Nothing here reads its own stdin (the script itself comes that way). For a test elsewhere: RT_ENV stands in for the VM's
# settings file, RT_SSTORE for its encrypted secrets, RT_CREDS for systemd-creds, RT_RUN for the command line of the version in
# use, RT_WAIT for the seconds a control call's answer is waited for, RT_TIME for the time (seconds since 1970).
set -uo pipefail
F="${RT_ENV:-/etc/ruletaker/ruletaker.env}"
SSTORE="${RT_SSTORE:-/etc/credstore.encrypted/ruletaker_secrets}"
CREDS="${RT_CREDS:-systemd-creds}"

setting() {  # setting NAME: its value as the service reads it ("" when not set)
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

secret() {  # secret NAME: the settings file's value, else the one kept encrypted (vm-key.sh) — opened here (root), never shown
  local v
  v="$(setting "$1")"
  if [ -z "$v" ] && [ -s "$SSTORE" ]; then
    v="$("$CREDS" decrypt --name=ruletaker_secrets "$SSTORE" - 2>/dev/null | sed -n "s/^$1=//p" | head -1)"
  fi
  printf '%s\n' "$v"
}

port="$(setting STATUS_PORT)"
case "$port" in ''|*[!0-9]*) port=8080 ;; esac

run_cli() {  # the command line of the version in use
  if [ "$(cat /opt/ruletaker/IMPL 2>/dev/null || echo rust)" = python ]; then
    echo "env PYTHONPATH=/opt/ruletaker/python /opt/ruletaker/python/venv/bin/python -m ruletaker"
  else
    echo /opt/ruletaker/bin/ruletaker
  fi
}

BODY=""
CODE=""
LATE=""
call() {  # call METHOD PATH [JSON] [SECONDS]: the answer in BODY, the HTTP status in CODE ("000": no connection, or — LATE
  # holding the seconds waited — no answer in time)
  local key out
  key="$(secret STATUS_KEY)"
  key="${key//\\/\\\\}"
  key="${key//\"/\\\"}"
  out="$(mktemp)"
  local args=(-sS -m "${4:-15}" -o "$out" -w '%{http_code}' -X "$1" -H 'X-RT: 1' -K -)
  [ -z "${3:-}" ] || args+=(-H 'Content-Type: application/json' --data-binary "$3")
  CODE="$(printf 'header = "X-Status-Key: %s"\n' "$key" | curl "${args[@]}" "http://127.0.0.1:${port}$2" 2>/dev/null)"
  # (curl's own word, 28: connected, and the time ran out before the answer)
  if [ $? -eq 28 ]; then LATE="${4:-15}"; else LATE=""; fi
  BODY="$(cat "$out" 2>/dev/null)"
  rm -f "$out"
}

said() {  # what went wrong, in words (never silent)
  case "$CODE" in
    000|"")
      if [ -n "$LATE" ]; then
        echo "❌ 等了 ${LATE} 秒，服务还没有答复（服务在运行：这件事它还没做完，或者正忙）"
      # (243: systemd could not open the key kept encrypted — the service never got as far as starting)
      elif [ "$(systemctl show -p ExecMainStatus --value ruletaker 2>/dev/null)" = 243 ]; then
        echo "❌ 服务起不来：systemd 解不开加密保存的私钥或 Key、令牌（换了虚拟机、或这台机器的虚拟 TPM 重置过）。重新设定：私钥 bash deploy/gcp/rt.sh key，Key、令牌 bash deploy/gcp/rt.sh set 名字"
      else
        echo "❌ 连不上服务的控制台（127.0.0.1:${port}）：服务没在运行，或 STATUS_PORT 设成了 0。看原因：sudo systemctl status ruletaker"
      fi
      ;;
    403) echo "❌ 控制台拒绝了（403）：STATUS_KEY 和服务正在用的对不上——改过设置文件但服务没重启？（sudo systemctl restart ruletaker）" ;;
    *) echo "❌ 控制台答复 HTTP ${CODE}：${BODY}" ;;
  esac
}

message() {  # the "message" of a JSON answer (the answer itself when there is none)
  if command -v python3 >/dev/null 2>&1; then
    printf '%s' "$BODY" | python3 -c 'import json,sys
try:
    print(json.load(sys.stdin)["message"])
except Exception:
    sys.exit(1)' 2>/dev/null || printf '%s\n' "$BODY"
  else
    printf '%s\n' "$BODY"
  fi
}

usual() {  # near()'s two lines by the usual busy hours alone (Beijing time), for a service that does not say: a version before
  # these fields, or one that did not answer. The makers' evening moments, the break and the opens, New York's early morning.
  local h m s now best="" words="" span from till wait
  read -r h m s <<< "$(date -d "@${RT_TIME:-$(date +%s)}" '+%H %M %S' 2>/dev/null)"
  now=$(( (10#$h * 60 + 10#$m) * 60 + 10#$s ))
  for span in 00:40-02:05 05:40-07:20 12:50-13:20; do
    from="${span%-*}"; till="${span#*-}"
    from=$(( (10#${from%:*} * 60 + 10#${from#*:}) * 60 )); till=$(( (10#${till%:*} * 60 + 10#${till#*:}) * 60 ))
    if [ "$now" -ge "$from" ] && [ "$now" -lt "$till" ]; then wait=0; else wait=$(( (from - now + 86400) % 86400 )); fi
    if [ -z "$best" ] || [ "$wait" -lt "$best" ]; then best="$wait"; words="平时的抢单时段（北京时间）是 $span，过了 ${span#*-} 再做"; fi
  done
  printf '%s\n%s\n' "$best" "$words"
}

near() {
  local left next quiet
  call GET /status.json "" 5
  if [ "$CODE" != 200 ]; then
    # (no connection at all: not running, and a restart can only help; anything else — a key it does not take, no answer in
    # time —: it runs, and does not say)
    if [ "${CODE:-000}" = 000 ] && [ -z "$LATE" ]; then echo down; else usual; fi
    return 0
  fi
  left="$(printf '%s' "$BODY" | tr -d '\n' | sed -nE 's/.*"busy_in_s": ?([0-9]+|null).*/\1/p')"
  case "$left" in
    '') usual ;;
    null) echo none ;;
    *)
      next="$(printf '%s' "$BODY" | tr -d '\n' | sed -nE 's/.*"next_buy": ?"([^"]*)".*/\1/p')"
      quiet="$(printf '%s' "$BODY" | tr -d '\n' | sed -nE 's/.*"quiet_at": ?"([^"]*)".*/\1/p')"
      printf '%s\n%s\n' "$left" "${next:+下一次出手 $next；}${quiet:+从 $quiet 起有 20 分钟以上的空闲}"
      ;;
  esac
}

case "${1:-}" in
  port)
    echo "$port"
    ;;
  near)
    TZ=CST-8 near   # (Beijing's time, whatever the machine's: without the time zones' files too)
    ;;
  probe-keys)
    for name in RULE_API_KEY PREDICT_API_KEY PREDICT_CHAIN_ID PREDICT_RATE_PER_MIN; do
      value="$(secret "$name")"
      [ -z "$value" ] || printf '%s=%s\n' "$name" "$value"
    done
    ;;
  get|post)
    method="$(printf '%s' "$1" | tr '[:lower:]' '[:upper:]')"
    case "$1 ${2:-}" in
      "get /status"|"get /status.json"|"post /pause"|"post /resume"|"post /mode?to=off"|"post /mode?to=paper"|"post /mode?to=on") ;;
      *) echo "❌ 不认识的调用：$*"; exit 2 ;;
    esac
    # (the status in words waits out a race's seconds in the service — 30 at the most, RACE_WAIT_S —: asked for longer than
    # that, or every status asked for during a race ran out of time)
    wait=15
    [ "$2" != /status ] || wait=40
    call "$method" "$2" "" "$wait"
    if [ "$CODE" = 200 ]; then printf '%s\n' "$BODY"; else said; exit 1; fi
    ;;
  control)
    # (the words are these and no others: what goes into the request is never the caller's own text)
    payload="{\"action\":\"${2:-}\"}"
    seconds="${RT_WAIT:-90}"
    case "${2:-} ${3:-}" in
      "check "|"test ") ;;
      "trial "|"trial buy"|"trial last")
        [ -z "${3:-}" ] || payload="{\"action\":\"trial\",\"arg\":\"$3\"}"
        seconds="${RT_WAIT:-240}"
        ;;
      *) echo "❌ 不认识的操作：${2:-}${3:+ $3}"; exit 2 ;;
    esac
    [ $# -le 3 ] || { echo "❌ 不认识的操作：${*:2}"; exit 2; }
    call POST /api/control "$payload" "$seconds"
    if [ "$CODE" = 200 ]; then
      message
    elif [ "$2" = trial ] && [ "$CODE" = 400 ]; then
      # (a service from before the trial does not know the word)
      echo "❌ 虚拟机上的版本还没有小单实测：先运行 bash deploy/gcp/rt.sh update"
      exit 1
    elif [ "$2" = trial ] && [ -n "$LATE" ]; then
      echo "❌ 等了 ${LATE} 秒还没等到小单实测的结果：它可能还在做。过一两分钟运行 bash deploy/gcp/rt.sh trial last 再看结果（只是再看一遍，不会重新发单）"
      exit 1
    elif [ "$2" = check ] && [ "$CODE" = 000 ] && [ -z "$LATE" ]; then
      echo "（服务没在运行：改用命令行自检）"
      if [ -n "${RT_RUN:-}" ]; then
        $RT_RUN check --env "$F" < /dev/null
      elif [ -f /opt/ruletaker/deploy/gcp/vm-key.sh ]; then
        # the way the service runs: its user, and its key if it is kept encrypted
        bash /opt/ruletaker/deploy/gcp/vm-key.sh run check --env "$F"
      else
        # shellcheck disable=SC2046
        (cd / && sudo -u ruletaker $(run_cli) check --env "$F" < /dev/null)
      fi
    else
      said
      [ "$2" = test ] && echo "   挂单测试要服务在运行：先把上面的问题解决，再运行 bash deploy/gcp/rt.sh test"
      [ "$2" = trial ] && echo "   小单实测要服务在运行：先把上面的问题解决，再运行 bash deploy/gcp/rt.sh trial"
      exit 1
    fi
    ;;
  *)
    echo "用法：bash vm-call.sh port | near | get PATH | post PATH | control check|test|trial [buy|last] | probe-keys"
    exit 2
    ;;
esac
