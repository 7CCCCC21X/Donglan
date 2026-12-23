#!/usr/bin/env bash
# Runs ON the VM as root (rt.sh deploy / update / env call it): builds the service, puts the uploaded settings file in place
# once the new version has taken it, keeps the private key encrypted instead of in the settings file (vm-key.sh) and
# (re)starts it — not in the middle of a race: then the new version waits in place for the next restart.
#
#   RT_IMPL=rust (the default): the Rust version — Ubuntu's own Rust toolchain (rustc-1.xx / cargo-1.xx from the Ubuntu
#     archive, signed like every Ubuntu package), the crates exactly as Cargo.lock pins them (each checked against its sha256
#     by cargo), built once on the machine by a user of its own that owns nothing else (the crates' build scripts run as it,
#     never as root), out of the running service's way (the lowest priority); its offline tests run before the service is
#     touched.
#   RT_IMPL=python: the Python version (python/): its packages checked against the hashes in python/requirements.lock. Frozen
#     at an older rule set, no longer kept up.
#   RT_ENV_NEW=/tmp/ruletaker.env.N: the settings file this run's rt.sh has just uploaded. Any other of that name was left by a
#     run cut short: deleted, never put in place.
#   RT_NOW=1: restarted whatever race is on (rt.sh has asked).
#
# Both keep their records in the same SQLite file (/var/lib/ruletaker/ruletaker.sqlite3) in the same format: switching between
# them keeps every record, the saved settings and the pause.
set -euo pipefail
APP=/opt/ruletaker
IMPL="${RT_IMPL:-$(cat "$APP/IMPL" 2>/dev/null || echo rust)}"   # (the one in use stays, unless RT_IMPL says otherwise)
[ "$IMPL" = rust ] || [ "$IMPL" = python ] || { echo "!! RT_IMPL 只能是 rust 或 python" >&2; exit 1; }
cd "$APP"

# One run at a time (rt.sh looks at the same lock before it replaces the sources): an earlier one, its connection cut, may
# still be working to its end here.
exec 8> "${RT_SETUP_LOCK:-/run/ruletaker-setup.lock}"
flock -n 8 || { echo "!! 上一次更新还在这台机器上跑（断线后它会自己做完）：过几分钟再运行一次" >&2; exit 1; }

if ! id ruletaker >/dev/null 2>&1; then
  useradd --system --home-dir /var/lib/ruletaker --shell /usr/sbin/nologin ruletaker
fi
install -d -m 700 -o ruletaker -g ruletaker /var/lib/ruletaker
install -d -m 750 -o root -g ruletaker /etc/ruletaker
install -d -m 755 "$APP/bin"

# The uploaded settings file first (it may hold the private key): out of /tmp whatever fails further down, and set aside until
# the new version has read it — the one in use, which a crash or a reboot starts the service with, as it was until then.
F=/etc/ruletaker/ruletaker.env
wipe() { shred -u "$1" 2>/dev/null || rm -f "$1"; }
trap 'if [ -e "$F.new" ]; then wipe "$F.new"; fi' EXIT
[ ! -e "$F.new" ] || wipe "$F.new"
ENV_NEW=""
UP="${RT_ENV_NEW:-}"
if [ -z "$UP" ] && [ -n "$(find /tmp/ruletaker.env -mmin -3 2>/dev/null)" ]; then UP=/tmp/ruletaker.env; fi   # (an rt.sh from before)
if [ -n "$UP" ]; then
  [ -f "$UP" ] || { echo "!! 刚上传的设置文件不见了（$UP）：什么都没改，再运行一次" >&2; exit 1; }
  install -m 640 -o root -g ruletaker "$UP" "$F.new"
  wipe "$UP"
  ENV_NEW=1
fi
for left in /tmp/ruletaker.env /tmp/ruletaker.env.[0-9]*; do
  [ -f "$left" ] || continue
  wipe "$left"
  echo "（以前上传到一半、没用上的设置文件 $left 已删掉，没有装上）"
done

put_env() {  # the uploaded settings file, read and accepted, in the place of the one in use (one change at a time: vm-key.sh's lock)
  [ -n "$ENV_NEW" ] || return 0
  flock -w 60 "${RT_LOCK:-/run/ruletaker-settings.lock}" mv -f "$F.new" "$F" \
    || { echo "!! 另一个窗口正在改设置：上传的设置文件没换上，服务没有动，稍后再运行一次" >&2; exit 1; }
  echo "== 设置文件已更新：$F（root 所有，只有服务自己的用户组能读） =="
}

export DEBIAN_FRONTEND=noninteractive
apt_ready=""
apt_install() {  # apt_install PACKAGE... (the package lists read once a run; a new VM's first boot may hold the lock)
  if [ -z "$apt_ready" ]; then
    apt-get -o DPkg::Lock::Timeout=300 update -qq
    apt_ready=1
  fi
  apt-get -o DPkg::Lock::Timeout=300 install -y -qq "$@" >/dev/null
}

# The TPM's libraries, for systemd to seal the private key to this machine's virtual TPM as well (vm-key.sh): Ubuntu ships
# them as suggestions only. None to be had (another release's names): the key is sealed with the machine's own key alone.
if [ -e /dev/tpmrm0 ] && [ -z "$(ldconfig -p 2>/dev/null | grep 'libtss2-tcti-device\.so\.0' || true)" ]; then
  apt_install libtss2-esys-3.0.2-0t64 libtss2-mu-4.0.1-0t64 libtss2-rc0t64 libtss2-tcti-device0t64 2>/dev/null \
    || echo "（TPM 的库没装上：私钥只用本机密钥加密）"
fi

if [ "$IMPL" = "rust" ]; then
  # The newest of Ubuntu's own versioned Rust toolchains this release offers (Cargo.toml asks for 1.85 or later).
  CARGO=""
  for v in 1.97 1.91 1.89 1.85; do
    if [ -x "/usr/lib/rust-$v/bin/cargo" ]; then CARGO="/usr/bin/cargo-$v"; break; fi
  done
  if [ -z "$CARGO" ]; then
    apt-get -o DPkg::Lock::Timeout=300 update -qq
    apt_ready=1
    for v in 1.97 1.91 1.89 1.85; do
      if apt-cache show "cargo-$v" >/dev/null 2>&1; then
        echo "== 安装 Ubuntu 官方源的 Rust 工具链 $v（第一次要几分钟） =="
        apt_install "rustc-$v" "cargo-$v" build-essential pkg-config ca-certificates
        CARGO="/usr/bin/cargo-$v"
        break
      fi
    done
  fi
  [ -n "$CARGO" ] || { echo "!! Ubuntu 源里没有 1.85 以上的 Rust 工具链（rustc-1.xx）：换 Ubuntu 24.04 镜像，或用 RT_IMPL=python" >&2; exit 1; }
  dpkg -s build-essential >/dev/null 2>&1 || apt_install build-essential pkg-config ca-certificates
  # Built and tested by a user of its own, with nothing but the build's folders to write to: what the crates run while they
  # are built (their build scripts, their macros) is never root's, nor the service's, and reads neither its settings nor its
  # records. (Folders root filled before: handed over, once.)
  BUILDER=ruletaker-build
  if ! id "$BUILDER" >/dev/null 2>&1; then
    useradd --system --home-dir "$APP/.cargo" --shell /usr/sbin/nologin "$BUILDER"
  fi
  install -d -m 755 "$APP/.cargo" "$APP/target"
  if [ -n "$(find "$APP/.cargo" "$APP/target" -maxdepth 1 ! -user "$BUILDER" -print -quit)" ]; then
    chown -R "$BUILDER:$BUILDER" "$APP/.cargo" "$APP/target"
  fi
  chmod -R a+rX Cargo.toml Cargo.lock ruletaker.env.example src web tests deploy
  # (which commit this is — rt.sh leaves it beside the sources —: shown in the status, the log and Telegram)
  RULETAKER_BUILD="$(tr -cd '0-9A-Za-z.+-' < "$APP/BUILD" 2>/dev/null | head -c 24 || true)"
  # (the lowest priority, of the processor and of the disk: the service running beside it comes first)
  cargo_as_builder() {
    sudo -u "$BUILDER" env HOME="$APP/.cargo" CARGO_HOME="$APP/.cargo" CARGO_TARGET_DIR="$APP/target" \
      RULETAKER_BUILD="$RULETAKER_BUILD" nice -n 19 ionice -c 3 "$CARGO" "$@"
  }
  echo "== 编译（$($CARGO --version)；依赖按 Cargo.lock 锁定的版本和哈希；用最低优先级，不和运行中的服务抢；第一次约 5～10 分钟，之后只编译改动） =="
  cargo_as_builder build --release --locked --quiet
  echo "== 离线测试 =="
  if ! out="$(cargo_as_builder test --release --locked -q 2>&1)"; then
    echo "$out" | tail -60
    # One to three failed: each run once more alone. Passing then, it was this busy two-core machine's timing, not the code
    # (12-16: one passed here every time, 200 runs, and failed once there); failing again, nothing is installed.
    # (the names under the last "failures:" before a "test result" line: the first "failures:" heads the failed tests' own
    # output, whose indented lines are no names)
    failed="$(printf '%s\n' "$out" | awk '/^failures:$/ { n = 0; on = 1; next } /^test result/ { for (i = 1; i <= n; i++) print names[i]; on = 0; n = 0 } on && /^    [A-Za-z0-9_:]+$/ { names[++n] = $1 }' | sort -u || true)"
    count="$(printf '%s\n' "$failed" | grep -c . || true)"
    again=""
    if [ "$count" -ge 1 ] && [ "$count" -le 3 ]; then
      again=ok
      for name in $failed; do
        if cargo_as_builder test --release --locked -q -- --exact "$name" 2>&1 | grep -q "test result: ok. 1 passed"; then
          echo "（$name 单独重跑：通过）"
        else
          echo "（$name 单独重跑：还是没通过）"
          again=""
        fi
      done
    fi
    if [ -z "$again" ]; then
      echo "!! 测试没通过：服务没有动（还是原来的版本在运行）" >&2
      exit 1
    fi
    echo "!! 有 $count 项第一次没通过、单独重跑都通过了：按偶发处理，照常更新（上面这段请截图发给开发者）"
  else
    echo "$out" | grep -E "test result" | tail -1
  fi
  install -m 755 "$APP/target/release/ruletaker" "$APP/bin/ruletaker.new"
  # The settings — those just uploaded, else the ones in use — read by the new version before it takes the old one's place:
  # refused, they leave the version running, and what a crash or a reboot would start, as they were.
  READ="$F"
  [ -z "$ENV_NEW" ] || READ="$F.new"
  if [ -f "$READ" ] && { [ -n "$ENV_NEW" ] || [ -x "$APP/bin/ruletaker" ]; }; then
    if ! RT_RUN="$APP/bin/ruletaker.new" bash "$APP/deploy/gcp/vm-key.sh" run plan --env "$READ" >/dev/null; then
      rm -f "$APP/bin/ruletaker.new"
      if [ -n "$ENV_NEW" ]; then
        echo "!! 上传的设置文件有误（原因见上面）：没有换上，设置、版本和服务都照旧。改好它再运行一次" >&2
      else
        echo "!! 新版本不认现在的设置（原因见上面）：服务没有动，还是原来的版本在运行。用 rt.sh edit 改好设置再更新" >&2
      fi
      exit 1
    fi
  fi
  put_env
  # (the one replaced kept beside it: put back below should the new one not start, or by rt.sh rollback)
  if [ -x "$APP/bin/ruletaker" ] && ! cmp -s "$APP/bin/ruletaker" "$APP/bin/ruletaker.new"; then
    cp -p "$APP/bin/ruletaker" "$APP/bin/ruletaker.keep" && mv -f "$APP/bin/ruletaker.keep" "$APP/bin/ruletaker.prev"
  fi
  mv -f "$APP/bin/ruletaker.new" "$APP/bin/ruletaker"
  rm -f /etc/systemd/system/ruletaker.service.d/python.conf
else
  dpkg -s python3-venv >/dev/null 2>&1 || apt_install python3 python3-venv python3-pip
  # Python 3.12 or later: a pushed book is looked at, and its order sent, in the very turn of the loop it arrives in.
  python3 -c 'import sys; assert sys.version_info >= (3, 12), "需要 Python 3.12 以上（Ubuntu 24.04 自带 3.12），现在是 " + sys.version'
  [ -x "$APP/python/venv/bin/python" ] || python3 -m venv "$APP/python/venv"
  # Exactly the versions the tests ran with, each file checked against its hash; ready-made wheels only.
  "$APP/python/venv/bin/pip" install -q --require-hashes --only-binary :all: -r "$APP/python/requirements.lock"
  echo "== 离线测试 =="
  (cd "$APP/python" && "$APP/python/venv/bin/python" -m unittest discover -s tests -q)
  put_env
  install -d -m 755 /etc/systemd/system/ruletaker.service.d
  install -m 644 "$APP/deploy/gcp/ruletaker-python.conf" /etc/systemd/system/ruletaker.service.d/python.conf
fi
echo "$IMPL" > "$APP/IMPL"

if [ ! -f "$F" ]; then
  echo "!! 还没有设置文件 $F：用 rt.sh env 上传后再启动" >&2
  exit 1
fi

echo "== 服务器加固 =="
bash "$APP/deploy/gcp/vm-harden.sh" || echo "（加固没做完，服务照常；原因见上面）"

# The unit first (it opens a key kept encrypted), then the key out of the settings file into encrypted keeping — proved to
# open before anything is changed; anything wrong leaves it where it was — then the settings checked the way the service
# will read them (its user, its key), and only then the restart. The unit's sandbox tried in full each time: a relaxing
# drop-in left by an earlier run (ruletaker-relaxed.conf, below) taken out first.
install -m 644 "$APP/deploy/gcp/ruletaker.service" /etc/systemd/system/ruletaker.service
rm -f /etc/systemd/system/ruletaker.service.d/relaxed.conf
systemctl daemon-reload
systemctl enable ruletaker >/dev/null 2>&1
bash "$APP/deploy/gcp/vm-key.sh" move || echo "（没收走的照旧在设置文件里，服务照常运行；原因见上面）"
bash "$APP/deploy/gcp/vm-key.sh" status
echo "== 设置自检 =="
bash "$APP/deploy/gcp/vm-key.sh" run plan --env "$F"   # (a setting that does not parse stops here)
# A race on by now (the build and its tests take minutes): not restarted in it. All is in place and has been checked — the next
# restart, whatever brings it, starts the new version.
if ! bash "$APP/deploy/gcp/vm-key.sh" quiet; then
  echo "== 新版本已装好、测试和设置都通过了，但还没有重启：原来的版本继续运行。过了这段运行 bash deploy/gcp/rt.sh restart 就换上 =="
  exit 0
fi
systemctl restart ruletaker
up=""
if bash "$APP/deploy/gcp/vm-key.sh" up; then
  up=1
else
  # Not started. Under the unit's sandbox, a line an older kernel or systemd refuses fails the start before the program runs,
  # with one of systemd's own exit codes (200 to 242), and a system call it filters kills the program with SIGSYS (31): those
  # lines undone by a drop-in, the rest as it is, the service started again — and that undone too when it still does not
  # start (it was not the sandbox). Any other end (the program's own: its settings passed plan above) has nothing to do with
  # the sandbox: it stays whole. Said, with the log, for the next version to fix.
  how="$(systemctl show -p ExecMainCode --value ruletaker 2>/dev/null || true)"   # (1: it exited; 2, 3: a signal ended it)
  code="$(systemctl show -p ExecMainStatus --value ruletaker 2>/dev/null || true)"
  journalctl -u ruletaker -n 12 --no-pager 2>/dev/null | tail -12 || true
  sandbox=""
  if [[ "$code" =~ ^[0-9]+$ ]]; then
    if [ "$how" = 1 ] && [ "$code" -ge 200 ] && [ "$code" -le 242 ]; then sandbox="systemd 退出码 $code"; fi
    if { [ "$how" = 2 ] || [ "$how" = 3 ]; } && [ "$code" = 31 ]; then sandbox="被沙箱拦下的系统调用结束（SIGSYS）"; fi
  fi
  if [ -n "$sandbox" ]; then
    echo "!! 服务在新的沙箱设置下没起来（$sandbox）：退回不加那几项限制再启动（其余加固和加密保存照旧）。把上面几行日志发给开发者"
    install -d -m 755 /etc/systemd/system/ruletaker.service.d
    install -m 644 "$APP/deploy/gcp/ruletaker-relaxed.conf" /etc/systemd/system/ruletaker.service.d/relaxed.conf
    systemctl daemon-reload
    systemctl restart ruletaker
    if bash "$APP/deploy/gcp/vm-key.sh" up; then
      up=1
    else
      rm -f /etc/systemd/system/ruletaker.service.d/relaxed.conf
      systemctl daemon-reload
      echo "!! 不加那几项限制也没起来：不是沙箱的问题，沙箱照旧。原因看日志：bash deploy/gcp/rt.sh logs"
    fi
  else
    ended="退出码 ${code:-不明}"
    if [ "$how" = 2 ] || [ "$how" = 3 ]; then ended="被信号 $code 结束"; fi
    echo "!! 服务没起来（$ended，不是沙箱设置的问题，沙箱照旧）：原因看上面的日志，或 bash deploy/gcp/rt.sh logs"
  fi
fi
BACK=""
if [ -z "$up" ] && [ "$IMPL" = rust ] && [ -x "$APP/bin/ruletaker.prev" ] && ! cmp -s "$APP/bin/ruletaker.prev" "$APP/bin/ruletaker"; then
  # The new version does not come up on this machine: the one before it put back at once, rather than no service at all.
  echo "!! 新版本起不来：换回更新前的版本…"
  if bash "$APP/deploy/gcp/vm-key.sh" rollback; then
    up=1
    BACK=1
  fi
fi
systemctl --no-pager --lines=15 status ruletaker || true
if [ -z "$up" ]; then
  echo "❌ 服务没有在运行：看日志 bash deploy/gcp/rt.sh logs" >&2
  exit 1
fi
if [ -n "$BACK" ]; then
  echo "⚠️ 更新没成功：现在运行的是更新前的版本（原因见上面的日志，发给开发者）" >&2
  exit 1
fi
echo "== 现在运行的是：$([ "$IMPL" = rust ] && echo "Rust 版（$APP/bin/ruletaker，$("$APP/bin/ruletaker" --version 2>/dev/null || true)）" || echo "Python 版（$APP/python）") =="
