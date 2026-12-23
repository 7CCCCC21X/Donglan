#!/bin/bash
# vm-call.sh near: how long until a restart would come in a race's way
. "$(dirname "$0")/lib.sh"
stub_curl
echo "STATUS_PORT=18231" > "$T/env"
near() { PATH="$T/bin:$PATH" RT_ENV="$T/env" RT_SSTORE="$T/none" RT_TIME="${at:-}" bash "$GCP/vm-call.sh" near; }
on() { at="$(TZ=CST-8 date -d "2026-12-23 $1" +%s)"; }

page ''; run near
check "not running" '[ "$out" = down ]'
page '{"error":"","busy_in_s":840,"next_buy":"12-24 01:00 黄金休市 4 档","quiet_at":"12-24 02:00"}'; run near
check "the service's own word" '[ "$out" = "840
下一次出手 12-24 01:00 黄金休市 4 档；从 12-24 02:00 起有 20 分钟以上的空闲" ]'
page '{"busy_in_s":0,"next_buy":null,"quiet_at":"12-24 02:00"}'; run near
check "in the middle of one" '[ "$out" = "0
从 12-24 02:00 起有 20 分钟以上的空闲" ]'
page '{"busy_in_s":null,"next_buy":null,"quiet_at":"12-24 02:00"}'; run near
check "nothing ahead" '[ "$out" = none ]'
# a version that does not say, or a service that will not: the usual hours
page '{"error":""}'
for case in "00:39:30 30 00:40-02:05" "01:00 0 00:40-02:05" "02:04:59 0 00:40-02:05" "02:05 12900 05:40-07:20" "05:30 600 05:40-07:20" \
  "08:30 15600 12:50-13:20" "13:20 40800 00:40-02:05" "23:59:59 2401 00:40-02:05"; do
  read -r time left span <<< "$case"
  on "$time"; run near
  check "usual hours at $time" '[ "$(head -1 <<< "$out")" = "$left" ] && [[ "$out" == *"$span"* ]]'
done
page 403; on 01:00; run near
check "a key it does not take: the usual hours" '[ "$(head -1 <<< "$out")" = 0 ]'
finish
