"""The deploy tooling against the service: rt.sh's helper on the VM (deploy/gcp/vm-call.sh) reads STATUS_KEY and STATUS_PORT the
way the service reads the settings file, whatever the line looks like; and the two copies of the control page are one page."""
from __future__ import annotations

import base64
import http.server
import json
import os
import shutil
import signal
import socket
import stat
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import urllib.request

from ruletaker.config import Config, Stored, load_env_file, secrets_of

ROOT = os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__))))
CALL = os.path.join(ROOT, "deploy", "gcp", "vm-call.sh")
KEYSH = os.path.join(ROOT, "deploy", "gcp", "vm-key.sh")
TOOLS = all(shutil.which(t) for t in ("bash", "awk", "curl"))


class _Echo(http.server.BaseHTTPRequestHandler):
    """Answers every GET with the X-Status-Key it was sent; a POST — written down in the server's ``posts`` — with the server's
    ``answer``: (the HTTP status, the body, the seconds it takes)."""

    def log_message(self, *args) -> None:
        pass

    def do_GET(self) -> None:
        body = (self.headers.get("X-Status-Key") or "").encode()
        self.send_response(200)
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def do_POST(self) -> None:
        body = self.rfile.read(int(self.headers.get("Content-Length") or 0))
        self.server.posts.append((self.path, self.headers.get("X-RT"), self.headers.get("X-Status-Key"),
                                  self.headers.get("Content-Type"), body.decode()))
        status, text, seconds = self.server.answer
        time.sleep(seconds)
        data = text.encode()
        try:
            self.send_response(status)
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)
        except OSError:
            pass  # (the caller stopped waiting)


def console(answer: tuple = (200, '{"ok": true, "message": "好"}', 0)) -> http.server.HTTPServer:
    """The service's console stood in for, on a port of its own."""
    server = http.server.HTTPServer(("127.0.0.1", 0), _Echo)
    server.posts, server.answer = [], answer
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def free_port() -> int:
    """A port nothing listens on."""
    with socket.socket() as s:
        s.bind(("127.0.0.1", 0))
        return s.getsockname()[1]


@unittest.skipUnless(TOOLS and os.path.isfile(CALL), "no bash / awk / curl, or no deploy folder")
class VmCallTest(unittest.TestCase):
    KEYS = [
        "STATUS_KEY=plain",
        "export STATUS_KEY=abc123 # 控制台密码",
        'STATUS_KEY="quoted value"',
        "STATUS_KEY='single # inside'",
        "  STATUS_KEY = spaced   ",
        "STATUS_KEY=a#b",
        'STATUS_KEY="unterminated',
        'STATUS_KEY="quoted"  # then a comment',
        "STATUS_KEY=first\nSTATUS_KEY=second",
        "#STATUS_KEY=commented\nSTATUS_KEY=real",
        'STATUS_KEY=a\\b"c d # x',
        "STATUS_KEY=x=y=z",
        "STATUS_KEY=\r",
    ]
    PORTS = ["STATUS_PORT='{p}'", "STATUS_PORT={p} # 端口", 'export STATUS_PORT="{p}"', "STATUS_PORT={p}\nSTATUS_PORT=1"]

    def setUp(self) -> None:
        self.server = console()
        self.port = self.server.server_address[1]
        self.dir = tempfile.mkdtemp()

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def call(self, text: str, *words: str) -> tuple[str, dict]:
        path = os.path.join(self.dir, "ruletaker.env")
        with open(path, "w", encoding="utf-8") as f:
            f.write(text + "\n")
        env = dict(os.environ, RT_ENV=path)
        out = subprocess.run(["bash", CALL, *words], capture_output=True, text=True, env=env, stdin=subprocess.DEVNULL, timeout=30)
        return out.stdout.rstrip("\n"), load_env_file(path)

    def test_the_key_is_read_as_the_service_reads_it(self) -> None:
        for line in self.KEYS:
            with self.subTest(line=line):
                got, service = self.call(f"STATUS_PORT={self.port}\n{line}", "get", "/status")
                self.assertEqual(got, service.get("STATUS_KEY", "").strip())

    def test_the_port_is_read_as_the_service_reads_it(self) -> None:
        for line in self.PORTS:
            with self.subTest(line=line):
                got, service = self.call(line.format(p=self.port), "port")
                self.assertEqual(got, service["STATUS_PORT"])
        got, _ = self.call("STATUS_KEY=x", "port")
        self.assertEqual(got, "8080")

    def test_a_secret_the_file_no_longer_holds_is_read_from_the_encrypted_store(self) -> None:
        creds = os.path.join(self.dir, "systemd-creds")
        with open(creds, "w") as f:
            f.write(FAKE_CREDS.replace("PYTHON", sys.executable))
        os.chmod(creds, 0o755)
        kept = os.path.join(self.dir, "ruletaker_secrets")
        subprocess.run([creds, "encrypt", "--name=ruletaker_secrets", "--with-key=host", "--tpm2-pcrs=", "-", kept],
                       input=b"PREDICT_API_KEY=api-kept-1\nSTATUS_KEY=kept-status-key-1\n", check=True)
        path = os.path.join(self.dir, "ruletaker.env")
        with open(path, "w", encoding="utf-8") as f:
            f.write(f"STATUS_PORT={self.port}\nPREDICT_CHAIN_ID=56\n")
        env = dict(os.environ, RT_ENV=path, RT_SSTORE=kept, RT_CREDS=creds)
        run = lambda *words: subprocess.run(["bash", CALL, *words], capture_output=True, text=True, env=env,
                                            stdin=subprocess.DEVNULL, timeout=30, check=False).stdout
        self.assertEqual(run("get", "/status").strip(), "kept-status-key-1")  # (what the console was sent)
        self.assertEqual(run("probe-keys"), "PREDICT_API_KEY=api-kept-1\nPREDICT_CHAIN_ID=56\n")
        with open(path, "a", encoding="utf-8") as f:  # (a value in the file still wins, as with the service)
            f.write("STATUS_KEY=from-the-file\n")
        self.assertEqual(run("get", "/status").strip(), "from-the-file")

    def test_only_its_own_words(self) -> None:
        got, _ = self.call(f"STATUS_PORT={self.port}", "post", "/mode?to=on;id")
        self.assertIn("不认识的调用", got)
        got, _ = self.call(f"STATUS_PORT={self.port}", "control", "$(id)")
        self.assertIn("不认识的操作", got)

    def ask(self, *words: str, port: int | None = None, **more: str) -> tuple[int, str]:
        """A control call: (how the script ended, what it said)."""
        path = os.path.join(self.dir, "ruletaker.env")
        with open(path, "w", encoding="utf-8") as f:
            f.write(f"STATUS_PORT={self.port if port is None else port}\nSTATUS_KEY=k1\n")
        out = subprocess.run(["bash", CALL, "control", *words], capture_output=True, text=True, stdin=subprocess.DEVNULL, timeout=60,
                             env={**os.environ, "RT_ENV": path, "RT_RUN": "echo 命令行", **more}, check=False)
        return out.returncode, out.stdout.rstrip("\n")

    def test_a_control_call_carries_its_own_words_and_no_others(self) -> None:
        told = "🧪 小单实测 12-04 15:30:12（版本 3.0.0）\n【A】单张 “quoted” \\ $(id)"
        self.server.answer = (200, json.dumps({"ok": True, "message": told}, ensure_ascii=False), 0)
        for words, asked in ((["trial"], {"action": "trial"}), (["trial", ""], {"action": "trial"}),
                             (["trial", "buy"], {"action": "trial", "arg": "buy"}), (["trial", "last"], {"action": "trial", "arg": "last"}),
                             (["check"], {"action": "check"}), (["test"], {"action": "test"})):
            self.server.posts.clear()
            # the service's own words, whole: every line of them, nothing read as the shell's
            self.assertEqual(self.ask(*words), (0, told), words)
            (path, header, key, kind, body), = self.server.posts
            self.assertEqual((path, header, key, kind, json.loads(body)), ("/api/control", "1", "k1", "application/json", asked), words)
        # a word that is not one of them: refused, and nothing is asked of the service
        self.server.posts.clear()
        for words in (["trial", "sell"], ["trial", "BUY"], ["trial", "buy", "last"], ["trial", "buy", ""], ["trial", "$(id)"],
                      ["trial", 'buy","action":"test'], ["check", "buy"], ["test", "last"], ["check", "", ""], ["withdraw"], []):
            code, said = self.ask(*words)
            self.assertEqual(code, 2, words)
            self.assertTrue(said.startswith("❌ 不认识的操作"), (words, said))
        self.assertEqual(self.server.posts, [])

    def test_a_trial_that_cannot_be_had_is_said_with_what_to_do(self) -> None:
        # a service from before the trial does not know the word: update first (a check it turned down is told as it stands)
        self.server.answer = (400, '{"ok": false, "message": "不认识的操作：trial"}', 0)
        for words in (["trial"], ["trial", "buy"], ["trial", "last"]):
            self.assertEqual(self.ask(*words), (1, "❌ 虚拟机上的版本还没有小单实测：先运行 bash deploy/gcp/rt.sh update"), words)
        code, said = self.ask("check")
        self.assertEqual(code, 1)
        self.assertTrue(said.startswith("❌ 控制台答复 HTTP 400：") and "小单实测" not in said, said)
        # the key refused: said as it is for every call, and what the trial needs
        self.server.answer = (403, "forbidden", 0)
        code, said = self.ask("trial")
        self.assertEqual(code, 1)
        self.assertEqual(said.split("\n")[1:], ["   小单实测要服务在运行：先把上面的问题解决，再运行 bash deploy/gcp/rt.sh trial"], said)
        self.assertTrue(said.startswith("❌ 控制台拒绝了（403）"), said)
        code, said = self.ask("test")
        self.assertEqual(said.split("\n")[1:], ["   挂单测试要服务在运行：先把上面的问题解决，再运行 bash deploy/gcp/rt.sh test"], said)
        # no service there: the same — and the self-check alone goes on by the command line
        nowhere = free_port()
        code, said = self.ask("trial", "buy", port=nowhere)
        self.assertEqual(code, 1)
        self.assertEqual(said.split("\n"), [f"❌ 连不上服务的控制台（127.0.0.1:{nowhere}）：服务没在运行，或 STATUS_PORT 设成了 0。看原因：sudo systemctl status ruletaker",
                                           "   小单实测要服务在运行：先把上面的问题解决，再运行 bash deploy/gcp/rt.sh trial"])
        code, said = self.ask("check", port=nowhere)
        self.assertEqual(said.split("\n")[0], "（服务没在运行：改用命令行自检）")
        self.assertIn("命令行 check --env", said)

    def test_an_answer_that_does_not_come_in_time(self) -> None:
        # the trial still under way when the wait is over: its result can be had afterwards, and nothing is sent again
        self.server.answer = (200, '{"ok": true, "message": "迟到的结果"}', 2.5)
        code, said = self.ask("trial", "buy", RT_WAIT="1")
        late = "❌ 等了 1 秒还没等到小单实测的结果：它可能还在做。过一两分钟运行 bash deploy/gcp/rt.sh trial last 再看结果（只是再看一遍，不会重新发单）"
        self.assertEqual((code, said), (1, late))
        # a self-check not answered in time is a service that runs: said so, and no command-line check beside it
        code, said = self.ask("check", RT_WAIT="1")
        self.assertEqual((code, said), (1, "❌ 等了 1 秒，服务还没有答复（服务在运行：这件事它还没做完，或者正忙）"))
        code, said = self.ask("test", RT_WAIT="1")
        self.assertEqual(said.split("\n"), ["❌ 等了 1 秒，服务还没有答复（服务在运行：这件事它还没做完，或者正忙）",
                                           "   挂单测试要服务在运行：先把上面的问题解决，再运行 bash deploy/gcp/rt.sh test"])
        # (the waits when nothing stands in for them: a check's and a test's a minute and a half, a trial's four minutes)
        with open(CALL, encoding="utf-8") as f:
            script = f.read()
        self.assertIn('seconds="${RT_WAIT:-90}"', script)
        self.assertIn('seconds="${RT_WAIT:-240}"', script)


# Stand-ins for systemd's tools, in systemd's own file format as far as vm-key.sh looks at it (the first 16 bytes name the key it
# was sealed with): systemd-creds seals with a "host" or "host+tpm2" key (FAKE_NO_TPM: the TPM refuses), systemd-run opens a
# LoadCredentialEncrypted= the way the service manager does — into a directory of the command's own, $CREDENTIALS_DIRECTORY —
# (FAKE_OTHER: opens it to another key, a proof that fails), systemctl writes down what it was asked.
FAKE_CREDS = r"""#!PYTHON
import base64, sys, os
IDS = {"host": "5a1c6a86df9d4096b1d5a65e0862f19a", "host+tpm2": "93a894094874449090caf2fc93cab553"}
cmd, opts, args = sys.argv[1], {}, []
for a in sys.argv[2:]:
    if a.startswith("--") and "=" in a:
        k, _, v = a[2:].partition("=")
        opts[k] = v
    else:
        args.append(a)
if cmd == "encrypt":
    if opts["with-key"] == "host+tpm2" and os.environ.get("FAKE_NO_TPM"):
        sys.exit("Failed to create TPM2 context: Operation not supported")
    data = sys.stdin.buffer.read() if args[0] == "-" else open(args[0], "rb").read()
    blob = bytes.fromhex(IDS[opts["with-key"]]) + opts["name"].encode() + b"\0" + data
    with open(args[1], "w") as f:
        f.write(base64.b64encode(blob).decode())
elif cmd == "decrypt":
    blob = base64.b64decode(open(args[0]).read())
    name, _, data = blob[16:].partition(b"\0")
    if name.decode() != opts.get("name"):
        sys.exit("Embedded credential name does not match")
    sys.stdout.buffer.write(data)
"""
FAKE_RUN = r"""#!PYTHON
import os, subprocess, sys, tempfile
args, env, i = sys.argv[1:], dict(os.environ), 0
creds = tempfile.mkdtemp()
with open(os.environ["FAKE_LOG"], "a") as log:
    log.write("systemd-run " + " ".join(args) + "\n")
while i < len(args) and args[i].startswith("-"):
    if args[i] == "-p":
        prop = args[i + 1]
        i += 2
        if prop.startswith("LoadCredentialEncrypted="):
            ident, _, path = prop.split("=", 1)[1].partition(":")
            key = subprocess.run([os.environ["FAKE_CREDS"], "decrypt", "--name=" + ident, path, "-"], capture_output=True).stdout
            if os.environ.get("FAKE_OTHER"):
                key = b"0x" + b"7" * 64
            with open(os.path.join(creds, ident), "wb") as f:
                f.write(key)
            env["CREDENTIALS_DIRECTORY"] = creds
        elif prop.startswith("Environment="):
            k, _, v = prop.split("=", 1)[1].partition("=")
            env[k] = v
    else:
        i += 1
code = subprocess.run(args[i:], env=env).returncode  # (--pipe: its standard input passed on)
for f in os.listdir(creds):
    os.remove(os.path.join(creds, f))
os.rmdir(creds)
sys.exit(code)
"""
FAKE_SYSTEMCTL = """#!/usr/bin/env bash
echo "systemctl $*" >> "$FAKE_LOG"
[ "$1" = is-active ] && exit "${FAKE_DOWN:-0}"
exit 0
"""
A = "a4c123b1612dd272d1371c17149d439536b3216fdaeeb975729fae923d5a4fd1"
A_SIGNER = "0x511387682044334a3e855679c186455753356BF5"  # (tests/vectors/wallet.json)
B = "4c" * 32
OLD = "9d" * 32
MARK = "# PREDICT_PRIVATE_KEY：已加密保存"
SMARK = "# 下面这些设置已加密保存在这台机器上"
SECRET_VALUES = ("api-key-0123456789", "spare-key-123", "123456:telegram-token-abc", "status-key-abcdef", "rpc-secret-token-9")
try:
    import eth_account  # noqa: F401
    ETH = True
except ImportError:
    ETH = False


@unittest.skipUnless(TOOLS and ETH and os.path.isfile(KEYSH), "no bash / awk, no eth-account, or no deploy folder")
class VmKeyTest(unittest.TestCase):
    """deploy/gcp/vm-key.sh with systemd's tools stood in for: the settings file's key kept encrypted and taken out of the file
    — every copy, the rest of the file as it was — only once systemd is proved to open it to the same address; a failed proof
    changes nothing; a new key is checked first and the service restarted on it; the key itself never printed."""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        bin_dir = os.path.join(self.dir, "bin")
        os.mkdir(bin_dir)
        self.creds = self.tool(bin_dir, "systemd-creds", FAKE_CREDS.replace("PYTHON", sys.executable))
        self.sdrun = self.tool(bin_dir, "systemd-run", FAKE_RUN.replace("PYTHON", sys.executable))
        self.systemctl = self.tool(bin_dir, "systemctl", FAKE_SYSTEMCTL)
        os.mkdir(os.path.join(self.dir, "etc"))
        self.env_file = os.path.join(self.dir, "etc", "ruletaker.env")
        self.store = os.path.join(self.dir, "credstore.encrypted", "predict_private_key")
        self.sstore = os.path.join(self.dir, "credstore.encrypted", "ruletaker_secrets")
        self.unit = os.path.join(self.dir, "ruletaker.service")
        with open(self.unit, "w") as f:
            f.write("[Service]\nLoadCredentialEncrypted=predict_private_key\nLoadCredentialEncrypted=ruletaker_secrets\n")
        self.log = os.path.join(self.dir, "log")
        open(self.log, "w").close()

    def tearDown(self) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)

    @staticmethod
    def tool(folder: str, name: str, text: str) -> str:
        path = os.path.join(folder, name)
        with open(path, "w") as f:
            f.write(text)
        os.chmod(path, 0o755)
        return path

    def settings(self, text: str) -> None:
        with open(self.env_file, "w", encoding="utf-8") as f:
            f.write(text)
        os.chmod(self.env_file, 0o640)

    def read(self) -> str:
        with open(self.env_file, encoding="utf-8", newline="") as f:  # (as it is: line ends untranslated)
            return f.read()

    def kept(self) -> str:
        """The kept key, opened as the service's would be."""
        return subprocess.run([self.creds, "decrypt", "--name=predict_private_key", self.store, "-"], capture_output=True,
                              text=True, check=True).stdout

    def secrets(self) -> str:
        """The kept secrets, opened as the service's would be ("" none kept)."""
        if not os.path.exists(self.sstore):
            return ""
        return subprocess.run([self.creds, "decrypt", "--name=ruletaker_secrets", self.sstore, "-"], capture_output=True,
                              text=True, check=True).stdout

    def key_sh(self, *words: str, stdin: str = "", **extra: str) -> tuple[int, str]:
        python = os.path.join(ROOT, "python")
        env = dict(os.environ, RT_ENV=self.env_file, RT_STORE=self.store, RT_SSTORE=self.sstore, RT_UNIT=self.unit, RT_CREDS=self.creds,
                   RT_SYSTEMD_RUN=self.sdrun, RT_SYSTEMCTL=self.systemctl, RT_AS="", RT_WAIT="0",
                   RT_RUN=f"env PYTHONPATH={python} {sys.executable} -m ruletaker", FAKE_LOG=self.log, FAKE_CREDS=self.creds)
        env.update(extra)
        env.pop("CREDENTIALS_DIRECTORY", None)
        out = subprocess.run(["bash", KEYSH, *words], capture_output=True, text=True, env=env, input=stdin, timeout=120)
        text = out.stdout + out.stderr
        for secret in (A, B, OLD, *SECRET_VALUES):  # never printed, whatever happened
            self.assertNotIn(secret.lower(), text.lower())
        return out.returncode, text

    def test_move_takes_every_copy_out_and_keeps_the_key_encrypted(self) -> None:
        before = ("RULE_TAKER=on\n"
                  f"export PREDICT_PRIVATE_KEY=0x{A}  # 私钥\n"
                  "PREDICT_API_KEY=k\n"
                  f'#PREDICT_PRIVATE_KEY="0x{OLD}"\n'
                  f"PREDICT_PRIVATE_KEY={B}\n"
                  "TELEGRAM_CHAT_ID=1\r\n"
                  f"备忘 {A.upper()}\n"
                  "STATUS_KEY=x # 控制台\n")
        self.settings(before)
        code, out = self.key_sh("move")
        self.assertEqual(code, 0, out)
        self.assertIn("已从设置文件收走，加密保存在这台机器上", out)
        after = self.read()
        for secret in (A, B, OLD):
            self.assertNotIn(secret, after.lower())
        self.assertEqual(after.count(MARK), 1)
        self.assertEqual([line for line in after.split("\n") if not line.startswith((MARK, SMARK))],
                         ["RULE_TAKER=on", "TELEGRAM_CHAT_ID=1\r", ""])
        self.assertTrue(after.split("\n")[1].startswith(MARK), "the note where the key was")
        # the secrets went the same way: kept encrypted, a note naming them where the first one was
        self.assertTrue(after.split("\n")[2].startswith(SMARK) and after.split("\n")[2].endswith("PREDICT_API_KEY STATUS_KEY"),
                        after)
        self.assertEqual(self.secrets(), "PREDICT_API_KEY=k\nSTATUS_KEY=x\n")
        self.assertEqual(stat.S_IMODE(os.stat(self.sstore).st_mode), 0o600)
        self.assertEqual(stat.S_IMODE(os.stat(self.env_file).st_mode), 0o640)
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.env_file))), ["ruletaker.env"])  # (no copy, no leftover)
        # the key the service read (its first line's), kept; the service reads no plain key any more
        self.assertEqual(self.kept(), "0x" + A)
        self.assertEqual(stat.S_IMODE(os.stat(self.store).st_mode), 0o600)
        settings = load_env_file(self.env_file)
        self.assertNotIn("PREDICT_PRIVATE_KEY", settings)
        config = Config.load(settings, Stored(True, self.kept(), secrets_of(self.secrets())))
        self.assertEqual((config.private_key, config.key_kept, config.api_key, config.secrets_kept), ("0x" + A, "stored", "k", 2))
        # proved by systemd opening it for the service's user, with the service's devices
        with open(self.log) as f:
            proof = f.read()
        self.assertIn("-p User=ruletaker", proof)
        self.assertIn("-p PrivateDevices=yes", proof)
        self.assertIn(f"签名地址 {A_SIGNER}", out)
        # once more: nothing to do, nothing touched
        stamp = os.stat(self.env_file).st_ino, os.stat(self.store).st_mtime_ns, os.stat(self.sstore).st_mtime_ns
        code, out = self.key_sh("move")
        self.assertEqual((code, out), (0, ""))
        self.assertEqual((os.stat(self.env_file).st_ino, os.stat(self.store).st_mtime_ns, os.stat(self.sstore).st_mtime_ns), stamp)
        # the commands the service's way: its kept key handed over
        code, out = self.key_sh("run", "key")
        self.assertEqual((code, out.strip()), (0, A_SIGNER))
        code, out = self.key_sh("status")
        self.assertIn("私钥：加密保存在", out)
        self.assertIn("：PREDICT_API_KEY STATUS_KEY", out)
        self.assertNotIn("还有明文", out)

    def test_the_latency_measurement_is_handed_the_api_keys_and_never_the_private_key(self) -> None:
        self.settings(f"RULE_TAKER=on\nPREDICT_PRIVATE_KEY=0x{A}\nPREDICT_API_KEY=api-key-0123456789\nPREDICT_RATE_PER_MIN=220\n")
        code, out = self.key_sh("move")
        self.assertEqual(code, 0, out)
        probe = os.path.join(self.dir, "bin", "probe")
        self.tool(os.path.dirname(probe), "probe", '#!/usr/bin/env bash\n'
                  'echo "args=$* taker=$RULE_TAKER rate=${PREDICT_RATE_PER_MIN:-file}"\n'
                  'ls "${CREDENTIALS_DIRECTORY:-/nonexistent}" 2>/dev/null | sed "s/^/credential=/"\n')
        code, out = self.key_sh("measure", "4000", RT_RUN=probe)
        self.assertEqual(code, 0, out)
        self.assertIn(f"args=latency --env {self.env_file} taker=off rate=4000", out)
        self.assertEqual([line for line in out.splitlines() if line.startswith("credential=")], ["credential=ruletaker_secrets"])
        with open(self.log) as f:
            self.assertIn("-p User=ruletaker", f.read())
        code, out = self.key_sh("measure", RT_RUN=probe)  # no rate given: the settings file's own
        self.assertIn("taker=off rate=file", out)
        code, out = self.key_sh("measure", "4k", RT_RUN=probe)
        self.assertEqual(code, 2, out)
        # rt.sh latency goes this way (a VM on the version before: as before)
        with open(os.path.join(ROOT, "deploy", "gcp", "rt.sh"), encoding="utf-8") as f:
            rt = f.read()
        self.assertIn("vm-key.sh measure $rate", rt[rt.index("  latency)"):rt.index("  restart|stop|start)")])

    def test_every_secret_is_kept_encrypted_and_the_settings_file_holds_none(self) -> None:
        before = ("RULE_TAKER=paper\n"
                  "PREDICT_API_KEY=api-key-0123456789\n"
                  "RULE_GOLD_SHARES=300\n"
                  'RULE_API_KEY_2="spare-key-123"\n'
                  "export TELEGRAM_BOT_TOKEN=123456:telegram-token-abc  # 通知\n"
                  "#TELEGRAM_COMMAND_TOKEN=an-old-command-token\n"
                  "# 旧的 api-key-0123456789 记一下\n"
                  "STATUS_KEY=status-key-abcdef\n"
                  "BSC_RPC_URL=https://rpc.example/rpc-secret-token-9\n"
                  "TELEGRAM_CHAT_ID=1\n")
        self.settings(before)
        code, out = self.key_sh("move")
        self.assertEqual(code, 0, out)
        self.assertIn("已从设置文件收走，加密保存在这台机器上", out)
        after = self.read()
        for secret in (*SECRET_VALUES, "an-old-command-token"):
            self.assertNotIn(secret, after)
        lines = after.split("\n")
        self.assertEqual(lines[0], "RULE_TAKER=paper")
        self.assertTrue(lines[1].startswith(SMARK), "the note where the first one was")
        self.assertTrue(lines[1].endswith("PREDICT_API_KEY RULE_API_KEY_2 TELEGRAM_BOT_TOKEN STATUS_KEY BSC_RPC_URL"), lines[1])
        self.assertEqual(lines[2:], ["RULE_GOLD_SHARES=300", "TELEGRAM_CHAT_ID=1", ""])
        # kept as the service reads them (quotes and the comment taken off), in a fixed order
        self.assertEqual(self.secrets(), "PREDICT_API_KEY=api-key-0123456789\nRULE_API_KEY_2=spare-key-123\n"
                                         "TELEGRAM_BOT_TOKEN=123456:telegram-token-abc\nSTATUS_KEY=status-key-abcdef\n"
                                         "BSC_RPC_URL=https://rpc.example/rpc-secret-token-9\n")
        # proved by systemd opening them for the service's user, before the file was touched
        with open(self.log) as f:
            self.assertIn("LoadCredentialEncrypted=ruletaker_secrets:", f.read())
        # the service's way: they are handed over, and the settings check passes on them
        code, out = self.key_sh("run", "plan", "--env", self.env_file)
        self.assertEqual(code, 0, out)
        code, out = self.key_sh("status")
        self.assertIn("Key、令牌：加密保存在", out)
        self.assertNotIn("还有明文", out)
        # a new private key, checked on chain the way the service would: the kept secrets (BSC_RPC_URL) opened for it
        open(self.log, "w").close()
        code, out = self.key_sh("set", stdin=A + "\n")
        self.assertEqual(code, 0, out)
        with open(self.log) as f:
            self.assertIn("LoadCredentialEncrypted=ruletaker_secrets:", f.read().split("key --stdin")[0])

    def test_put_an_empty_secret_takes_it_out_and_a_value_refused_puts_everything_back(self) -> None:
        self.settings("RULE_TAKER=paper\nPREDICT_API_KEY=api-key-0123456789\nSTATUS_KEY=status-key-abcdef\n")
        self.assertEqual(self.key_sh("move")[0], 0)
        code, out = self.key_sh("put", "STATUS_KEY", stdin="\n")
        self.assertEqual(code, 0, out)
        self.assertIn("✅ STATUS_KEY 已删掉", out)
        self.assertEqual(self.secrets(), "PREDICT_API_KEY=api-key-0123456789\n")
        # a value the service refuses (a console open beyond this machine needs a STATUS_KEY of 12 or more): all put back
        self.settings(self.read() + "STATUS_HOST=0.0.0.0\n")
        before, kept = self.read(), self.secrets()
        open(self.log, "w").close()
        code, out = self.key_sh("put", "STATUS_KEY", stdin="short\n")
        self.assertNotEqual(code, 0)
        self.assertIn("都已恢复原样", out)
        self.assertEqual((self.read(), self.secrets()), (before, kept))
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.sstore))), ["ruletaker_secrets"])
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.env_file))), ["ruletaker.env"])
        with open(self.log) as f:
            self.assertNotIn("restart", f.read())

    def test_a_key_set_again_or_an_empty_one_leaves_the_rest_of_the_settings_file(self) -> None:
        # (12-01 00:49: a key set when nothing in the settings file was to change — the same one again, an empty one never kept
        # — had its "copy" made a second name of the file in use; overwriting that copy emptied the file, and the service came
        # back on nothing: RULE_TAKER=off, no Telegram commands, no PREDICT_ACCOUNT)
        rest = ["RULE_TAKER=paper", "PREDICT_ACCOUNT=0x" + "ab" * 20, "TELEGRAM_CHAT_ID=1", "RULE_WS_CONNECTIONS=3",
                "RULE_GOLD_SHARES=300"]
        self.settings("\n".join(rest) + "\nPREDICT_API_KEY=api-key-0123456789\n")
        self.assertEqual(self.key_sh("move")[0], 0)
        code, out = self.key_sh("put", "RULE_API_KEY", stdin="own-key-abcdef123\n")
        self.assertEqual(code, 0, out)
        settled = self.read()
        self.assertEqual([x for x in settled.split("\n") if x and not x.startswith("#")], rest)
        for name, value in (("RULE_API_KEY", "own-key-abcdef123"), ("RULE_API_KEY", "own-key-zzzzzz999"), ("RULE_API_KEY_3", "")):
            code, out = self.key_sh("put", name, stdin=value + "\n")
            self.assertEqual(code, 0, out)
            self.assertIn("服务按新设置运行", out)
            self.assertEqual(self.read(), settled, (name, value))
            self.assertEqual(sorted(os.listdir(os.path.dirname(self.env_file))), ["ruletaker.env"])
        self.assertEqual(self.secrets(), "PREDICT_API_KEY=api-key-0123456789\nRULE_API_KEY=own-key-zzzzzz999\n")
        # a value refused while nothing in the file changes: both put back as they were, the file whole
        self.settings(settled + "STATUS_HOST=0.0.0.0\n")
        self.assertEqual(self.key_sh("put", "STATUS_KEY", stdin="status-key-abcdef\n")[0], 0)
        before, kept = self.read(), self.secrets()
        code, out = self.key_sh("put", "STATUS_KEY", stdin="short\n")
        self.assertNotEqual(code, 0)
        self.assertIn("都已恢复原样", out)
        self.assertEqual((self.read(), self.secrets()), (before, kept))
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.env_file))), ["ruletaker.env"])

    def test_an_old_unit_or_a_failed_proof_leaves_the_secrets_where_they_are(self) -> None:
        before = "RULE_TAKER=paper\nPREDICT_API_KEY=api-key-0123456789\n"
        self.settings(before)
        code, out = self.key_sh("move", FAKE_OTHER="1")  # (systemd opens something else: the proof fails)
        self.assertNotEqual(code, 0)
        self.assertIn("什么都没改", out)
        self.assertEqual(self.read(), before)
        self.assertFalse(os.path.exists(self.sstore) or os.path.exists(self.sstore + ".new"))
        with open(self.unit, "w") as f:  # (a unit from before: it would not open kept secrets)
            f.write("[Service]\nLoadCredentialEncrypted=predict_private_key\n")
        code, out = self.key_sh("move")
        self.assertNotEqual(code, 0)
        self.assertIn("rt.sh update", out)
        self.assertEqual(self.read(), before)
        self.assertFalse(os.path.exists(self.sstore))
        code, out = self.key_sh("put", "RULE_API_KEY_2", stdin="spare-key-123\n")
        self.assertNotEqual(code, 0)
        self.assertEqual(self.read(), before)
        self.assertFalse(os.path.exists(self.sstore))

    def test_a_failed_proof_changes_nothing(self) -> None:
        before = f"RULE_TAKER=on\nPREDICT_PRIVATE_KEY=0x{A}\n"
        self.settings(before)
        code, out = self.key_sh("move", FAKE_OTHER="1")
        self.assertNotEqual(code, 0)
        self.assertIn("什么都没改", out)
        self.assertEqual(self.read(), before)
        self.assertFalse(os.path.exists(self.store))
        self.assertFalse(os.path.exists(self.store + ".new"))
        # an old unit (it would not open a kept key): the key stays where it is
        with open(self.unit, "w") as f:
            f.write("[Service]\n")
        code, out = self.key_sh("move")
        self.assertNotEqual(code, 0)
        self.assertIn("rt.sh update", out)
        self.assertEqual(self.read(), before)
        self.assertFalse(os.path.exists(self.store))

    def test_the_tpm_first_and_the_host_key_when_there_is_none(self) -> None:
        self.settings(f"PREDICT_PRIVATE_KEY=0x{A}\n")
        code, out = self.key_sh("move", RT_TPM="1")
        self.assertEqual(code, 0, out)
        self.assertIn("虚拟 TPM：拷走磁盘也解不开", out)
        self.settings(f"PREDICT_PRIVATE_KEY=0x{A}\n")
        code, out = self.key_sh("move", RT_TPM="1", FAKE_NO_TPM="1")
        self.assertEqual(code, 0, out)
        self.assertIn("host+tpm2 没做成", out)
        self.assertIn("本机密钥：root 才读得到", out)
        self.assertEqual(self.kept(), "0x" + A)

    def test_a_settings_file_bringing_another_key_is_said(self) -> None:
        self.settings(f"PREDICT_PRIVATE_KEY=0x{A}\n")
        self.assertEqual(self.key_sh("move")[0], 0)
        self.settings(f"PREDICT_PRIVATE_KEY=0x{B}\n")  # (an old local file uploaded again with rt.sh env)
        code, out = self.key_sh("move")
        self.assertEqual(code, 0, out)
        self.assertIn(f"原来的签名地址 {A_SIGNER}", out)
        self.assertEqual(self.kept(), "0x" + B)

    def test_set_checks_a_new_key_then_keeps_it_and_restarts(self) -> None:
        self.settings(f"RULE_TAKER=on\nPREDICT_PRIVATE_KEY=0x{OLD}\nPREDICT_API_KEY=k\n")
        code, out = self.key_sh("set", stdin=A + "\n")
        self.assertEqual(code, 0, out)
        self.assertIn(A_SIGNER, out)  # (its address shown, never the key)
        self.assertIn("✅ 服务已重启", out)
        self.assertEqual(self.kept(), "0x" + A)
        self.assertNotIn(OLD, self.read())
        with open(self.log) as f:
            self.assertIn("systemctl restart ruletaker", f.read())
        # what is not a key, or nothing: refused before anything else is asked, nothing changed, nothing restarted
        before, kept = self.read(), self.kept()
        open(self.log, "w").close()
        for given, said in (("xyz\n", "不是 64 位十六进制的私钥"), ("\n", "没收到私钥"),
                            ("0x" + "1" * 63 + "\n", "不是 64 位十六进制的私钥")):
            code, out = self.key_sh("set", stdin=given)
            self.assertNotEqual(code, 0, given)
            self.assertIn(said, out)
            self.assertIn("什么都没改", out)
        self.assertEqual((self.read(), self.kept()), (before, kept))
        with open(self.log) as f:
            self.assertNotIn("systemd", f.read())  # (not even the check was run)
        # a key that does not control PREDICT_ACCOUNT, or a chain that cannot be read: said so, nothing changed
        python = os.path.join(ROOT, "python")
        cli = self.tool(self.dir, "cli", f"""#!/usr/bin/env bash
case " $* " in
  *" --env "*) cat > /dev/null; echo {A_SIGNER}; echo "$FAKE_SAYS"; exit "$FAKE_CODE" ;;
esac
exec env PYTHONPATH={python} {sys.executable} -m ruletaker "$@"
""")
        for fake_code, said in (("1", "这把私钥控制不了设置里的 PREDICT_ACCOUNT"), ("3", "链上核对没做成")):
            code, out = self.key_sh("set", stdin=B + "\n", RT_RUN=cli, FAKE_CODE=fake_code, FAKE_SAYS="❌ 不是 Predict 账户 0x…")
            self.assertNotEqual(code, 0)
            self.assertIn(said, out)
            self.assertIn("什么都没改", out)
            self.assertIn("❌ 不是 Predict 账户", out)  # (the check's own words passed on)
        self.assertEqual((self.read(), self.kept()), (before, kept))
        with open(self.log) as f:
            self.assertNotIn("restart", f.read())

    def test_it_reads_the_settings_as_vm_call_does(self) -> None:
        # (one reading of the settings file, tested against the service's in VmCallTest: the two copies kept the same)
        def reading(path: str) -> str:
            with open(path, encoding="utf-8") as f:
                text = f.read()
            start = text.index("setting() {")
            return text[text.index("\n", start):text.index("\n}\n", start)]
        self.assertEqual(reading(KEYSH), reading(CALL))

    def test_put_replaces_a_setting_everywhere_or_adds_it(self) -> None:
        # (rt.sh set: one setting from a phone, no editor)
        self.settings("RULE_TAKER=paper\nPREDICT_API_KEY=k\nRULE_WS_CONNECTIONS=1   # 推送连接\nexport RULE_WS_CONNECTIONS=2\n"
                      "# RULE_WS_CONNECTIONS=9 (a comment)\nPREDICT_RATE_PER_MIN=220\n")
        code, out = self.key_sh("put", "RULE_WS_CONNECTIONS", stdin="3\n")
        self.assertEqual(code, 0, out)
        self.assertIn("✅ RULE_WS_CONNECTIONS 已写进设置文件", out)
        # every line of it gone (the service reads only the first), the new one in the first one's place; comments stay
        self.assertEqual(self.read(), "RULE_TAKER=paper\nPREDICT_API_KEY=k\nRULE_WS_CONNECTIONS=3\n"
                                      "# RULE_WS_CONNECTIONS=9 (a comment)\nPREDICT_RATE_PER_MIN=220\n")
        self.assertEqual(load_env_file(self.env_file)["RULE_WS_CONNECTIONS"], "3")
        self.assertEqual(stat.S_IMODE(os.stat(self.env_file).st_mode), 0o640)
        with open(self.log) as f:
            self.assertIn("systemctl restart ruletaker", f.read())
        # a secret: kept encrypted, never in the file — the plain ones still there taken in with it (none lost)
        code, out = self.key_sh("put", "RULE_API_KEY_2", stdin="spare-key-123\n")
        self.assertEqual(code, 0, out)
        self.assertIn("✅ RULE_API_KEY_2 已加密保存在这台机器上", out)
        self.assertEqual(self.secrets(), "PREDICT_API_KEY=k\nRULE_API_KEY_2=spare-key-123\n")
        after = self.read()
        self.assertNotIn("spare-key-123", after)
        self.assertNotIn("PREDICT_API_KEY=k", after)
        self.assertTrue(after.startswith("RULE_TAKER=paper\n" + SMARK) and "PREDICT_RATE_PER_MIN=220\n" in after, after)
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.env_file))), ["ruletaker.env"])  # (no copy left behind)
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.sstore))), ["ruletaker_secrets"])

    def test_put_refuses_what_the_service_would_not_take_and_leaves_the_file(self) -> None:
        before = "RULE_TAKER=paper\nPREDICT_API_KEY=k\n"
        self.settings(before)
        for name, value, said in (("RULE_TAKER", "maybe", "设置文件已恢复原样"), ("RULE_WS_CONNECTIONS", "3 4", "不能有空格"),
                                  ("RULE_GOLD", "on#x", "不能有"), ("bad-name", "1", "设置名只能是"),
                                  ("PREDICT_PRIVATE_KEY", A, "rt.sh key")):
            code, out = self.key_sh("put", name, stdin=value + "\n")
            self.assertNotEqual(code, 0, name)
            self.assertIn(said, out, name)
            self.assertEqual(self.read(), before, name)
        self.assertEqual(sorted(os.listdir(os.path.dirname(self.env_file))), ["ruletaker.env"])
        with open(self.log) as f:
            self.assertNotIn("restart", f.read())

    def test_apply_after_an_edit(self) -> None:
        # a key pasted into the settings file the old way: taken in, the settings checked, the service restarted
        self.settings(f"RULE_TAKER=paper\nPREDICT_API_KEY=k\nPREDICT_PRIVATE_KEY={B}\n")
        code, out = self.key_sh("apply")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.kept(), "0x" + B)
        self.assertNotIn(B, self.read())
        self.assertIn("已保存，服务按新设置运行", out)
        # a setting that does not parse: not restarted
        open(self.log, "w").close()
        self.settings("RULE_TAKER=maybe\n")
        code, out = self.key_sh("apply")
        self.assertNotEqual(code, 0)
        self.assertIn("服务没有重启", out)
        with open(self.log) as f:
            self.assertNotIn("restart", f.read())


AUDIT = os.path.join(ROOT, "deploy", "gcp", "vm-audit.sh")


@unittest.skipUnless(TOOLS and os.path.isfile(AUDIT), "no bash / awk, or no deploy folder")
class VmAuditTest(unittest.TestCase):
    """rt.sh audit on the VM (read-only): the key kept encrypted is opened only to look for plain copies of it — the settings
    file, any other file — and none of it is ever printed."""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        self.creds = VmKeyTest.tool(self.dir, "systemd-creds", FAKE_CREDS.replace("PYTHON", sys.executable))
        os.mkdir(os.path.join(self.dir, "etc"))
        self.env_file = os.path.join(self.dir, "etc", "ruletaker.env")
        self.store = os.path.join(self.dir, "credstore.encrypted", "predict_private_key")
        self.sstore = os.path.join(self.dir, "credstore.encrypted", "ruletaker_secrets")

    def tearDown(self) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)

    def keep_secrets(self, text: str) -> None:
        os.makedirs(os.path.dirname(self.sstore), exist_ok=True)
        subprocess.run([self.creds, "encrypt", "--name=ruletaker_secrets", "--with-key=host", "-", self.sstore],
                       input=text.encode(), check=True)
        os.chmod(self.sstore, 0o600)

    def keep(self, key: str) -> None:
        os.makedirs(os.path.dirname(self.store), exist_ok=True)
        subprocess.run([self.creds, "encrypt", "--name=predict_private_key", "--with-key=host", "-", self.store],
                       input=key.encode(), check=True)
        os.chmod(self.store, 0o600)

    def audit(self, settings: str) -> str:
        with open(self.env_file, "w") as f:
            f.write(settings)
        env = dict(os.environ, RT_ENV=self.env_file, RT_STORE=self.store, RT_SSTORE=self.sstore, RT_CREDS=self.creds,
                   RT_SEARCH=self.dir, RT_NO="systemctl journalctl sshd swapon ss nft systemd-analyze",
                   RT_SYSCTL_CONF=os.path.join(self.dir, "no-sysctl"), RT_SSHD_CONF=os.path.join(self.dir, "no-sshd"))
        out = subprocess.run(["bash", AUDIT], capture_output=True, text=True, env=env, stdin=subprocess.DEVNULL, timeout=60)
        text = out.stdout + out.stderr
        for secret in (A, B, *SECRET_VALUES):
            self.assertNotIn(secret.lower(), text.lower())
        return text

    def test_the_other_secrets_kept_encrypted_and_nowhere_in_plain_text(self) -> None:
        self.keep("0x" + A)
        self.keep_secrets("PREDICT_API_KEY=api-key-0123456789\nSTATUS_KEY=status-key-abcdef\n")
        out = self.audit(f"RULE_TAKER=on\n{SMARK}（…）：PREDICT_API_KEY STATUS_KEY\n")
        self.assertIn("✅ Key、令牌加密保存在", out)
        self.assertIn("：PREDICT_API_KEY STATUS_KEY", out)
        self.assertIn("✅ 设置文件里没有明文的 Key、令牌", out)
        self.assertIn("✅ 除了加密保存的那份，哪个文件里都没有 Key、令牌的明文", out)
        # a plain copy somewhere: found and named
        with open(os.path.join(self.dir, "notes.txt"), "w") as f:
            f.write("备忘 api-key-0123456789\n")
        out = self.audit("RULE_TAKER=on\n")
        self.assertIn("⚠️ Key、令牌的明文还出现在这些文件里", out)
        self.assertIn("notes.txt", out)
        os.remove(os.path.join(self.dir, "notes.txt"))
        # one left in the settings file in plain text: named (never its value)
        out = self.audit("RULE_TAKER=on\nTELEGRAM_BOT_TOKEN=123456:telegram-token-abc\nSTATUS_KEY= \n")
        self.assertIn("⚠️ 设置文件里还有明文的 Key、令牌：TELEGRAM_BOT_TOKEN——", out)
        # kept ones this machine cannot open: said
        with open(self.sstore, "w") as f:
            f.write("bm90IGEga2V5")
        out = self.audit("RULE_TAKER=on\n")
        self.assertIn("加密保存的 Key、令牌", out)
        self.assertIn("这台机器解不开它", out)

    def test_kept_encrypted_and_nowhere_in_plain_text(self) -> None:
        self.keep("0x" + A)
        out = self.audit(f"RULE_TAKER=on\n{MARK}（…）\n")
        self.assertIn("加密保存在", out)
        self.assertIn("✅ 除了加密保存的那份，哪个文件里都没有私钥的明文", out)
        self.assertNotIn("设置文件里有明文私钥", out)
        # a plain copy somewhere (any letter case): found and named
        with open(os.path.join(self.dir, "notes.txt"), "w") as f:
            f.write("备忘 " + A.upper() + "\n")
        out = self.audit("RULE_TAKER=on\n")
        self.assertIn("⚠️ 私钥的明文还出现在这些文件里", out)
        self.assertIn("notes.txt", out)
        # the kept one and a plain one left in the settings file (an old commented-out line counts)
        os.remove(os.path.join(self.dir, "notes.txt"))
        out = self.audit(f"#PREDICT_PRIVATE_KEY=0x{A}\n")
        self.assertIn("⚠️ 设置文件里有明文私钥", out)
        self.assertNotIn("✅ 除了加密保存的那份", out)

    def test_in_the_settings_file_only(self) -> None:
        out = self.audit(f"PREDICT_PRIVATE_KEY={B}\n")
        self.assertIn("⚠️ 设置文件里有明文私钥：运行 bash deploy/gcp/rt.sh update", out)
        self.assertIn("✅ 私钥只在", out)

    def test_a_kept_key_this_machine_cannot_open(self) -> None:
        os.makedirs(os.path.dirname(self.store))
        with open(self.store, "w") as f:
            f.write("bm90IGEga2V5")
        out = self.audit("RULE_TAKER=on\n")
        self.assertIn("这台机器解不开它", out)
        self.assertIn("rt.sh key", out)


HARDEN = os.path.join(ROOT, "deploy", "gcp", "vm-harden.sh")
FIREWALL = os.path.join(ROOT, "deploy", "gcp", "vm-firewall.sh")
FAKE_TOOL = """#!/usr/bin/env bash
echo "$(basename "$0") $*" >> "$FAKE_LOG"
case "$(basename "$0") $1" in
  "sshd -t") [ -n "${FAKE_SSHD_BAD:-}" ] && [ -f "$FAKE_DIR/sshd/01-ruletaker.conf" ] && { echo "Bad configuration option: X"; exit 1; } ;;
  "systemctl is-enabled") [ -f "$FAKE_DIR/enabled" ] || exit 1 ;;
  "systemctl enable") touch "$FAKE_DIR/enabled" ;;
  "systemctl disable") rm -f "$FAKE_DIR/enabled" ;;
  "systemd-run "*) [ -z "${FAKE_RUN_BAD:-}" ] || exit 1 ;;
  "nft -c") [ -z "${FAKE_NFT_BAD:-}" ] || { echo "Error: syntax error"; exit 1; } ;;
  "nft -f") touch "$FAKE_DIR/loaded" ;;
  "nft list") [ -f "$FAKE_DIR/loaded" ] || exit 1 ;;
  "nft delete") rm -f "$FAKE_DIR/loaded" ;;
esac
exit 0
"""


@unittest.skipUnless(TOOLS and os.path.isfile(HARDEN), "no bash, or no deploy folder")
class VmHardenTest(unittest.TestCase):
    """deploy/gcp/vm-harden.sh: its own kernel and SSH files, each checked before it is used; an SSH file sshd will not take
    is taken out again (nobody locked out); a second run changes nothing."""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        self.log = os.path.join(self.dir, "log")
        open(self.log, "w").close()
        self.bin = os.path.join(self.dir, "bin")
        os.mkdir(self.bin)
        for tool in ("sysctl", "sshd", "systemctl"):
            VmKeyTest.tool(self.bin, tool, FAKE_TOOL)

    def tearDown(self) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)

    def harden(self, *words: str, **extra: str) -> tuple[int, str]:
        env = dict(os.environ, RT_SYSCTL_D=os.path.join(self.dir, "sysctl"), RT_SSHD_D=os.path.join(self.dir, "sshd"),
                   RT_SYSCTL=os.path.join(self.bin, "sysctl"), RT_SSHD=os.path.join(self.bin, "sshd"),
                   RT_SYSTEMCTL=os.path.join(self.bin, "systemctl"), FAKE_LOG=self.log, FAKE_DIR=self.dir, **extra)
        out = subprocess.run(["bash", HARDEN, *words], capture_output=True, text=True, env=env, timeout=60, check=False)
        return out.returncode, out.stdout + out.stderr

    def logged(self) -> str:
        with open(self.log) as f:
            return f.read()

    def test_kernel_and_ssh_hardened_each_checked_and_a_second_run_changes_nothing(self) -> None:
        code, out = self.harden()
        self.assertEqual(code, 0, out)
        self.assertIn("✅ 内核加固", out)
        self.assertIn("✅ SSH 加固", out)
        with open(os.path.join(self.dir, "sysctl", "90-ruletaker.conf")) as f:
            kernel = f.read()
        for line in ("kernel.kptr_restrict = 2", "kernel.yama.ptrace_scope = 2", "net.ipv4.conf.all.accept_redirects = 0"):
            self.assertIn(line, kernel)
        with open(os.path.join(self.dir, "sshd", "01-ruletaker.conf")) as f:
            ssh = f.read()
        for line in ("PasswordAuthentication no", "PermitRootLogin no", "AllowTcpForwarding local", "X11Forwarding no"):
            self.assertIn(line, ssh)
        log = self.logged()
        self.assertIn("sysctl -q -e -p", log)
        self.assertLess(log.index("sshd -t"), log.index("systemctl reload ssh"))  # (checked before sshd takes it)
        open(self.log, "w").close()
        code, out = self.harden()
        self.assertEqual(code, 0, out)
        self.assertNotIn("reload", self.logged())  # (the same files: sshd not asked to read them again)

    def test_an_ssh_file_sshd_will_not_take_is_taken_out(self) -> None:
        code, out = self.harden(FAKE_SSHD_BAD="1")
        self.assertEqual(code, 0, out)
        self.assertIn("这台机器的 sshd 不认它", out)
        self.assertFalse(os.path.exists(os.path.join(self.dir, "sshd", "01-ruletaker.conf")))
        self.assertNotIn("reload", self.logged())
        self.assertIn("✅ 内核加固", out)  # (the rest done all the same)


@unittest.skipUnless(TOOLS and os.path.isfile(FIREWALL), "no bash, or no deploy folder")
class VmFirewallTest(unittest.TestCase):
    """deploy/gcp/vm-firewall.sh: the ruleset checked, its undo set before it is loaded (nobody locked out), kept across reboots
    only once confirmed, taken off whole."""

    def setUp(self) -> None:
        self.dir = tempfile.mkdtemp()
        self.log = os.path.join(self.dir, "log")
        open(self.log, "w").close()
        for tool in ("nft", "systemctl", "systemd-run"):
            VmKeyTest.tool(self.dir, tool, FAKE_TOOL)

    def tearDown(self) -> None:
        shutil.rmtree(self.dir, ignore_errors=True)

    def fw(self, *words: str, **extra: str) -> tuple[int, str]:
        env = dict(os.environ, RT_NFT=os.path.join(self.dir, "nft"), RT_SYSTEMCTL=os.path.join(self.dir, "systemctl"),
                   RT_SYSTEMD_RUN=os.path.join(self.dir, "systemd-run"), RT_FW_DIR=os.path.join(self.dir, "etc"),
                   RT_UNIT_DIR=os.path.join(self.dir, "units"), RT_SRC=os.path.join(ROOT, "deploy", "gcp"), FAKE_LOG=self.log,
                   FAKE_DIR=self.dir, **extra)
        os.makedirs(os.path.join(self.dir, "units"), exist_ok=True)
        out = subprocess.run(["bash", FIREWALL, *words], capture_output=True, text=True, env=env, timeout=60, check=False)
        return out.returncode, out.stdout + out.stderr

    def logged(self) -> str:
        with open(self.log) as f:
            return f.read()

    def test_armed_with_its_undo_first_then_confirmed_then_removed(self) -> None:
        self.assertEqual(self.fw("status")[1].strip(), "off")
        code, out = self.fw("arm")
        self.assertEqual(code, 0, out)
        log = self.logged()
        check, undo, load = log.index("nft -c -f"), log.index("--on-active=180"), log.index("nft -f")
        self.assertLess(check, undo)
        self.assertLess(undo, load)  # (the undo set before the door is shut)
        self.assertIn("delete table inet ruletaker_guard", log[undo:].splitlines()[0])
        self.assertEqual(self.fw("status")[1].strip(), "pending")
        code, out = self.fw("confirm")
        self.assertEqual(code, 0, out)
        self.assertIn("systemctl stop ruletaker-firewall-undo.timer", self.logged())
        self.assertTrue(os.path.isfile(os.path.join(self.dir, "units", "ruletaker-firewall.service")))
        self.assertEqual(self.fw("status")[1].strip(), "on")
        code, out = self.fw("remove")
        self.assertEqual(code, 0, out)
        self.assertEqual(self.fw("status")[1].strip(), "off")
        self.assertFalse(os.path.exists(os.path.join(self.dir, "units", "ruletaker-firewall.service")))
        self.assertFalse(os.path.exists(os.path.join(self.dir, "etc", "firewall.nft")))

    def test_a_ruleset_refused_or_no_undo_to_be_had_loads_nothing(self) -> None:
        for extra in ({"FAKE_NFT_BAD": "1"}, {"FAKE_RUN_BAD": "1"}):
            code, out = self.fw("arm", **extra)
            self.assertNotEqual(code, 0, extra)
            self.assertIn("没", out)
            self.assertNotIn("nft -f", self.logged(), extra)
            self.assertEqual(self.fw("status")[1].strip(), "off")
        code, out = self.fw("confirm")  # (nothing armed: nothing kept)
        self.assertNotEqual(code, 0)

    @unittest.skipUnless(shutil.which("nft"), "no nft")
    def test_the_real_ruleset_is_one_nft_takes(self) -> None:
        out = subprocess.run(["nft", "-c", "-f", os.path.join(ROOT, "deploy", "gcp", "ruletaker-firewall.nft")],
                             capture_output=True, text=True, timeout=30, check=False)
        if "Operation not permitted" in out.stderr:
            self.skipTest("nft may not check here")
        self.assertEqual(out.returncode, 0, out.stderr)
        with open(os.path.join(ROOT, "deploy", "gcp", "ruletaker-firewall.nft")) as f:
            rules = f.read()
        self.assertIn("policy drop", rules)
        self.assertIn("ip saddr 35.235.240.0/20 tcp dport 22 accept", rules)  # (rt.sh's IAP_RANGE)
        self.assertIn("udp sport 67 udp dport 68 accept", rules)  # (the address lease: never cut off)


@unittest.skipUnless(shutil.which("systemd-analyze"), "no systemd-analyze")
class UnitSandboxTest(unittest.TestCase):
    def test_the_unit_s_sandbox_scores_well_and_its_relaxing_drop_in_undoes_only_what_was_added(self) -> None:
        unit = os.path.join(ROOT, "deploy", "gcp", "ruletaker.service")
        out = subprocess.run(["systemd-analyze", "security", "--offline=yes", unit], capture_output=True, text=True, timeout=60,
                             check=False)
        last = (out.stdout.strip().splitlines() or [""])[-1]
        if "exposure level" not in last:
            self.skipTest("systemd-analyze cannot score offline here")
        score = float(last.split(":")[1].split()[0])
        self.assertLessEqual(score, 3.5, last)
        with open(os.path.join(ROOT, "deploy", "gcp", "ruletaker-relaxed.conf")) as f:
            relaxed = {line.split("=", 1)[0] for line in f if "=" in line and not line.startswith("#")}
        with open(unit) as f:
            added = f.read().split("CapabilityBoundingSet=", 1)[1].split("[Install]", 1)[0]
        names = {"CapabilityBoundingSet", *(line.split("=", 1)[0] for line in added.splitlines() if "=" in line and not line.startswith("#"))}
        # (each line the sandbox added undone by it, and no other; AmbientCapabilities= empty is the default: nothing to undo)
        self.assertEqual(relaxed, names - {"AmbientCapabilities"})


RT = os.path.join(ROOT, "deploy", "gcp", "rt.sh")

# gcloud stood in for: what `compute ssh … --command CMD` is asked to run is written down, then run here — the VM's paths
# pointed at this test's folder (the service's user, its program, its settings file, its state).
FAKE_GCLOUD = r"""#!/usr/bin/env bash
args=("$@"); cmd=""
for ((i=0; i<${#args[@]}; i++)); do [ "${args[$i]}" = "--command" ] && cmd="${args[$((i+1))]}"; done
case "$*" in
  "config get-value project") echo proj ;;
  "auth list"*) echo someone@example.com ;;
  *"firewall-rules describe"*) exit 1 ;;
  *"compute ssh"*)
    printf '%s\n' "$cmd" >> "$RT_TEST/log"
    cmd="${cmd//sudo -u ruletaker /}"
    cmd="${cmd//sudo bash -s /bash -s }"
    cmd="${cmd//\/opt\/ruletaker\/bin\/ruletaker/$RT_TEST/ruletaker}"
    cmd="${cmd//\/opt\/ruletaker\/IMPL/$RT_TEST/IMPL}"
    cmd="${cmd//\/etc\/ruletaker\/ruletaker.env/$RT_TEST/rt.env}"
    cmd="${cmd//STATE_DB=\/var\/lib\/ruletaker\/ruletaker.sqlite3/STATE_DB=$RT_TEST/s.sqlite3}"
    bash -c "$cmd" ;;
esac
"""

# the service's program on the VM: this version's (the Python one here), or — RT_TEST_OLD — one from before the recordings
FAKE_PROGRAM = """#!/usr/bin/env bash
if [ -n "${RT_TEST_OLD:-}" ]; then echo "usage: ruletaker [run | latency | check | plan | key]"; exit 0; fi
PYTHONPATH=@ROOT@ exec @PY@ -m ruletaker "$@"
"""


@unittest.skipUnless(TOOLS and os.path.isfile(RT), "no bash, or no deploy folder")
class RtReplayTest(unittest.TestCase):
    """bash deploy/gcp/rt.sh replay with gcloud stood in for: the recordings on the VM listed and a window printed just as the
    service's own command prints them — each word of the operator's reaching it whole, through both shells —; a word that is
    not plain refused before any connection is made; a VM on the version before told to update."""

    START = 1_796_337_900_000   # 2026-12-04 06:45 in Beijing; its makers' moment five hours before
    SLUG = "xau-updown-15m-1796337900"

    def setUp(self) -> None:
        from ruletaker import record
        self.dir = tempfile.mkdtemp()
        os.mkdir(os.path.join(self.dir, "bin"))
        for path, text in ((os.path.join(self.dir, "bin", "gcloud"), FAKE_GCLOUD),
                           (os.path.join(self.dir, "ruletaker"),
                            FAKE_PROGRAM.replace("@ROOT@", os.path.join(ROOT, "python")).replace("@PY@", sys.executable))):
            with open(path, "w", encoding="utf-8") as f:
                f.write(text)
            os.chmod(path, 0o755)
        with open(os.path.join(self.dir, "rt.env"), "w") as f:
            f.write("RULE_TAKER=off\n")
        self.books = os.path.join(self.dir, "books")
        moment = self.START - 300 * 60_000
        rec = record.Recorder(self.books)
        rec.window("900", self.SLUG, {"name": "黄金 15分涨跌 06:45–07:00", "rule": "gold_shut", "rule_name": "黄金休市 4 档", "side": "up",
                                      "start": self.START, "moment": moment, "limit": 65, "live": 0, "shares": 300})
        rec.book("900", "ws0", moment + 8_581, moment + 8_539, 11, None, [("0.49", "20")], [("0.6", "68.9"), ("0.99", "100")])
        rec.order("900", "order", moment + 8_582, "0xabc", {"shares": 111.0, "limit": 0.65, "seen_wall": moment + 8_581})
        rec.seen("900", "rest", moment + 8_596, moment + 8_539, None, moment + 8_584)
        self.assertTrue(rec.flush(5.0))

    def rt(self, *words: str, old: bool = False) -> tuple[int, str, str]:
        env = {**os.environ, "PATH": os.path.join(self.dir, "bin") + os.pathsep + os.environ.get("PATH", ""), "RT_TEST": self.dir,
               "RT_IAP": "0"}
        for name in ("PROJECT", "ZONE", "VM", "RT_IMPL", "RT_TEST_OLD"):
            env.pop(name, None)
        if old:
            env["RT_TEST_OLD"] = "1"
        out = subprocess.run(["bash", RT, "replay", *words], capture_output=True, text=True, env=env, timeout=120, check=False)
        return out.returncode, out.stdout, out.stderr

    def asked(self) -> list[str]:
        """What the VM was asked to run, a command a line."""
        path = os.path.join(self.dir, "log")
        if not os.path.exists(path):
            return []
        with open(path, encoding="utf-8") as f:
            return f.read().splitlines()

    def test_the_recordings_listed_and_a_window_printed_as_the_service_s_command_prints_them(self) -> None:
        from ruletaker import replay
        code, out, err = self.rt()
        self.assertEqual((code, out), (0, replay.run(self.books, [])[1]), err)
        self.assertIn(f"12-04 06:45  黄金 15分涨跌 06:45–07:00  黄金休市 4 档  1 KB  {self.SLUG}", out)
        for words in (["12-04", "06:45", "黄金"], ["06:45"], [self.SLUG, "--all"], ["06:45", "--at", "01:45:08", "--raw"]):
            code, out, err = self.rt(*words)
            self.assertEqual((code, out), (0, replay.run(self.books, words)[1]), (words, err))
        self.assertIn("≤65¢ 的卖单首次出现在 01:45:08.539", self.rt("06:45", "黄金")[1])
        self.assertIn('"e":"order"', out)  # (--raw: the lines as they were written)
        # read-only, as the service's user, the state the service's own; each word quoted for the VM's shell
        last = self.asked()[-1]
        self.assertEqual(last, "cd / && sudo -u ruletaker env STATE_DB=/var/lib/ruletaker/ruletaker.sqlite3 "
                               "$(if [ \"$(cat /opt/ruletaker/IMPL 2>/dev/null || echo rust)\" = python ]; then echo \"env "
                               "PYTHONPATH=/opt/ruletaker/python /opt/ruletaker/python/venv/bin/python -m ruletaker\"; else echo "
                               "/opt/ruletaker/bin/ruletaker; fi) replay --env /etc/ruletaker/ruletaker.env '06:45' '黄金'")
        # a window there is no recording of: said, and the command fails
        code, out, _err = self.rt("12-05", "06:45")
        self.assertEqual(code, 1)
        self.assertIn("没有这一场的录制", out)

    def test_a_word_that_is_not_plain_is_refused_before_any_connection(self) -> None:
        for bad in ("06:45; id", "$(id)", "`id`", "a b", "it's", "", "06:45|cat", "../x", "a\\b", "x>y", "*", "~", "06:45\nid", "黄金金"):
            code, out, err = self.rt("06:45", bad)
            self.assertEqual((code, out), (1, ""), bad)
            self.assertIn("用法：rt.sh replay", err, bad)
        self.assertEqual(self.asked(), [], "nothing was asked of the VM")

    def test_a_vm_on_the_version_before_is_told_to_update(self) -> None:
        code, out, err = self.rt("06:45", old=True)
        self.assertEqual((code, out), (1, ""))
        self.assertIn("先运行 bash deploy/gcp/rt.sh update", err)
        asked = self.asked()
        self.assertEqual(len(asked), 1, asked)  # (the look at its version, and no more)
        self.assertTrue(asked[0].startswith("if ") and "--help" in asked[0], asked)


@unittest.skipUnless(TOOLS and os.path.isfile(RT), "no bash / awk / curl, or no deploy folder")
class RtTrialTest(unittest.TestCase):
    """bash deploy/gcp/rt.sh trial with gcloud stood in for and the service's console on a port here: the trial asked of the
    running service in its own words, its result printed whole; a word that is not the trial's refused before any connection."""

    TOLD = "🧪 小单实测 12-04 15:30:12（版本 3.0.0）\n【A】单张\n结论\n把上面整段发给我"

    def setUp(self) -> None:
        self.server = console((200, json.dumps({"ok": True, "message": self.TOLD}, ensure_ascii=False), 0))
        self.dir = tempfile.mkdtemp()
        os.mkdir(os.path.join(self.dir, "bin"))
        with open(os.path.join(self.dir, "bin", "gcloud"), "w", encoding="utf-8") as f:
            f.write(FAKE_GCLOUD)
        os.chmod(os.path.join(self.dir, "bin", "gcloud"), 0o755)
        with open(os.path.join(self.dir, "rt.env"), "w") as f:
            f.write(f"STATUS_PORT={self.server.server_address[1]}\nSTATUS_KEY=k1\n")

    def tearDown(self) -> None:
        self.server.shutdown()
        self.server.server_close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def rt(self, *words: str) -> tuple[int, str, str]:
        env = {**os.environ, "PATH": os.path.join(self.dir, "bin") + os.pathsep + os.environ.get("PATH", ""), "RT_TEST": self.dir,
               "RT_IAP": "0", "RT_ENV": os.path.join(self.dir, "rt.env")}
        for name in ("PROJECT", "ZONE", "VM", "RT_IMPL", "RT_WAIT"):
            env.pop(name, None)
        out = subprocess.run(["bash", RT, "trial", *words], capture_output=True, text=True, env=env, timeout=120, check=False)
        return out.returncode, out.stdout, out.stderr

    def asked(self) -> list[str]:
        """What the VM was asked to run, a command a line."""
        path = os.path.join(self.dir, "log")
        if not os.path.exists(path):
            return []
        with open(path, encoding="utf-8") as f:
            return f.read().splitlines()

    def test_the_trial_asked_of_the_service_and_its_result_printed_whole(self) -> None:
        for words, arg, first in (([], None, "小单实测：约半分钟出结果，请等它做完"), (["buy"], "buy", "小单实测（含真实买入约 $1）：约一分钟出结果，请等它做完"),
                                  (["last"], "last", None)):
            self.server.posts.clear()
            code, out, err = self.rt(*words)
            self.assertEqual(code, 0, (words, err))
            lines = out.rstrip("\n").split("\n")
            if first is not None:
                # said first: how long it takes, and where its result is to be had when the connection is cut on the way
                self.assertTrue(lines[0].startswith(first) and "bash deploy/gcp/rt.sh trial last" in lines[0], lines[0])
                lines = lines[1:]
            self.assertEqual(lines, self.TOLD.split("\n"), words)
            (path, header, key, kind, body), = self.server.posts
            self.assertEqual((path, header, key, kind), ("/api/control", "1", "k1", "application/json"))
            self.assertEqual(json.loads(body), {"action": "trial"} if arg is None else {"action": "trial", "arg": arg})
        # each time the VM's own helper, as root, with the trial's words and no others
        self.assertEqual(self.asked(), ["sudo bash -s -- control trial ", "sudo bash -s -- control trial buy ", "sudo bash -s -- control trial last "])

    def test_a_word_that_is_not_the_trial_s_is_refused_before_any_connection(self) -> None:
        for words in (["sell"], ["BUY"], ["buy", "last"], ["buy", ""], ["$(id)"], ["buy; id"], ["last", "x"], ["--help"]):
            code, out, err = self.rt(*words)
            self.assertEqual((code, out), (1, ""), words)
            self.assertIn("用法：rt.sh trial（约 21 张 $1 的市价买单，每张最高 1¢，不会成交）｜rt.sh trial buy（另外真实买入约 $1 的涨）｜"
                          "rt.sh trial last（再看一遍上一次的结果）", err, words)
        self.assertEqual((self.asked(), self.server.posts), ([], []), "nothing was asked of the VM")

    def test_what_the_service_cannot_do_fails_the_command(self) -> None:
        self.server.answer = (400, '{"ok": false, "message": "不认识的操作：trial"}', 0)
        code, out, _ = self.rt()
        self.assertEqual(code, 1)
        self.assertEqual(out.rstrip("\n").split("\n")[1:], ["❌ 虚拟机上的版本还没有小单实测：先运行 bash deploy/gcp/rt.sh update"])
        # (the help names it, with what it sends and what "buy" and "last" add)
        with open(RT, encoding="utf-8") as f:
            head = f.read().split("set -euo pipefail")[0]
        self.assertIn("rt.sh trial [buy|last]", head)


# gcloud stood in for, for `rt.sh console`: what `compute ssh … --command` is asked to run is run here as FAKE_GCLOUD runs it, after
# RT_TEST_SLOW_CALL seconds; the tunnel (`compute ssh … -- -N … -L PORT:127.0.0.1:PORT`) forwards that port to the one given,
# after RT_TEST_SLOW seconds. Each wait is a Python process, as gcloud is while it starts: its pid written down in "pids", and
# Ctrl+C, if it ever gets it, written down in "heard" (gcloud, interrupted while it starts, prints a Python traceback).
FAKE_TUNNEL = r"""#!/usr/bin/env bash
args=("$@"); cmd=""; fwd=""
for ((i=0; i<${#args[@]}; i++)); do
  [ "${args[$i]}" = "--command" ] && cmd="${args[$((i+1))]}"
  [ "${args[$i]}" = "-L" ] && fwd="${args[$((i+1))]}"
done
case "$*" in
  "config get-value project") echo proj ;;
  "auth list"*) echo someone@example.com ;;
  *"firewall-rules describe"*) exit 1 ;;
  *"compute ssh"*)
    if [ -n "$fwd" ]; then
      exec @PY@ @FORWARD@ "$RT_TEST" "${RT_TEST_SLOW:-0}" "${fwd%%:*}" "${fwd##*:}"
    fi
    @PY@ @FORWARD@ "$RT_TEST" "${RT_TEST_SLOW_CALL:-0}" || exit 1
    cmd="${cmd//sudo bash -s /bash -s }"
    cmd="${cmd//\/etc\/ruletaker\/ruletaker.env/$RT_TEST/rt.env}"
    bash -c "$cmd" ;;
esac
"""

FORWARD = """import os, socket, sys, threading, time
here, wait = sys.argv[1], float(sys.argv[2])
with open(os.path.join(here, "pids"), "a") as f:
    f.write(f"{os.getpid()}\\n")
try:
    time.sleep(wait)
except KeyboardInterrupt:
    with open(os.path.join(here, "heard"), "a") as f:
        f.write(f"{os.getpid()}\\n")
    raise
if len(sys.argv) < 5:
    sys.exit(0)
local, remote = int(sys.argv[3]), int(sys.argv[4])
server = socket.socket()
server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server.bind(("127.0.0.1", local))
server.listen(16)


def pipe(a, b):
    try:
        while data := a.recv(65536):
            b.sendall(data)
    except OSError:
        pass
    for s in (a, b):
        try:
            s.shutdown(socket.SHUT_RDWR)
        except OSError:
            pass


while True:
    client, _ = server.accept()
    upstream = socket.create_connection(("127.0.0.1", remote))
    threading.Thread(target=pipe, args=(client, upstream), daemon=True).start()
    threading.Thread(target=pipe, args=(upstream, client), daemon=True).start()
"""


def alive(pid: int) -> bool:
    """A process still there (a zombie is not)."""
    try:
        with open(f"/proc/{pid}/stat") as f:
            return f.read().rsplit(")", 1)[1].split()[0] != "Z"
    except OSError:
        return False


def parent(pid: int) -> int:
    """The process that started a running one."""
    with open(f"/proc/{pid}/stat") as f:
        return int(f.read().rsplit(")", 1)[1].split()[1])


@unittest.skipUnless(TOOLS and os.path.isfile(RT) and os.path.isdir("/proc"), "no bash / awk / curl, no deploy folder, or no /proc")
class RtConsoleTest(unittest.TestCase):
    """bash deploy/gcp/rt.sh console with gcloud and its tunnel stood in for: how long it has waited said while the tunnel opens,
    ✅ once the page answers through it; Ctrl+C — at whatever moment, gcloud still starting included — stops everything it
    started without any gcloud getting it (no traceback), and says whether the tunnel had been opened."""

    def setUp(self) -> None:
        self.server = console()
        self.dir = tempfile.mkdtemp()
        os.mkdir(os.path.join(self.dir, "bin"))
        forward = os.path.join(self.dir, "forward.py")
        with open(forward, "w", encoding="utf-8") as f:
            f.write(FORWARD)
        with open(os.path.join(self.dir, "bin", "gcloud"), "w", encoding="utf-8") as f:
            f.write(FAKE_TUNNEL.replace("@PY@", sys.executable).replace("@FORWARD@", forward))
        os.chmod(os.path.join(self.dir, "bin", "gcloud"), 0o755)
        with open(os.path.join(self.dir, "rt.env"), "w") as f:
            f.write(f"STATUS_PORT={self.server.server_address[1]}\nSTATUS_KEY=k1\n")
        # pgrep written down, then the real one asked (how the processes it started are found to be stopped)
        with open(os.path.join(self.dir, "bin", "pgrep"), "w", encoding="utf-8") as f:
            f.write(f'#!/usr/bin/env bash\nprintf "%s|\\n" "$*" >> "$RT_TEST/pgrep"\nexec {shutil.which("pgrep")} "$@"\n')
        os.chmod(os.path.join(self.dir, "bin", "pgrep"), 0o755)
        os.mkdir(os.path.join(self.dir, "tmp"))
        self.port = free_port()
        self.procs: list[tuple[subprocess.Popen, threading.Thread]] = []

    def tearDown(self) -> None:
        for proc, reader in self.procs:
            if proc.poll() is None:
                os.killpg(proc.pid, signal.SIGKILL)
                proc.wait()
            reader.join(5.0)
            proc.stdout.close()
        for pid in self.pids():
            if alive(pid):
                os.kill(pid, signal.SIGKILL)
        self.server.shutdown()
        self.server.server_close()
        shutil.rmtree(self.dir, ignore_errors=True)

    def pids(self) -> list[int]:
        path = os.path.join(self.dir, "pids")
        if not os.path.exists(path):
            return []
        with open(path) as f:
            return [int(line) for line in f.read().split()]

    def start(self, **slow: str) -> tuple[subprocess.Popen, list[str]]:
        """rt.sh console as a terminal starts it (a process group of its own, Ctrl+C at its default), its lines gathered."""
        env = {**os.environ, "PATH": os.path.join(self.dir, "bin") + os.pathsep + os.environ.get("PATH", ""), "RT_TEST": self.dir,
               "RT_IAP": "0", "RT_ENV": os.path.join(self.dir, "rt.env"), "TMPDIR": os.path.join(self.dir, "tmp"), **slow}
        for name in ("PROJECT", "ZONE", "VM", "RT_IMPL"):
            env.pop(name, None)
        # (Ctrl+C put back to its default first, for this test may itself have been started with it ignored)
        at_default = "import os, signal, sys; signal.signal(signal.SIGINT, signal.SIG_DFL); os.execvp(sys.argv[1], sys.argv[1:])"
        proc = subprocess.Popen([sys.executable, "-c", at_default, "bash", RT, "console", str(self.port)], stdout=subprocess.PIPE,
                                stderr=subprocess.STDOUT, text=True, env=env, stdin=subprocess.DEVNULL, start_new_session=True)
        lines: list[str] = []
        reader = threading.Thread(target=lambda: lines.extend(iter(proc.stdout.readline, "")), daemon=True)
        reader.start()
        self.procs.append((proc, reader))
        return proc, lines

    def until(self, done, seconds: float = 30.0) -> bool:
        began = time.monotonic()
        while not done() and time.monotonic() - began < seconds:
            time.sleep(0.05)
        return done()

    def ctrl_c(self, proc: subprocess.Popen, lines: list[str]) -> str:
        """Ctrl+C pressed: the whole group gets SIGINT, as from a terminal; what it said, once it has ended."""
        os.killpg(proc.pid, signal.SIGINT)
        self.assertEqual(proc.wait(timeout=20), 0)
        next(reader for p, reader in self.procs if p is proc).join(5.0)
        return "".join(lines)

    def quiet_and_gone(self, out: str, n: int, stopped: set[int]) -> None:
        """No gcloud got Ctrl+C (none printed a traceback), none is left running, nor any file of its own; the processes to stop
        looked for under those that were running when Ctrl+C came (``stopped``) and no others — neither a step already done
        (its number may be another process's by then) nor "the children of no one"."""
        self.assertNotIn("Traceback", out)
        self.assertNotIn("KeyboardInterrupt", out)
        self.assertFalse(os.path.exists(os.path.join(self.dir, "heard")), "a gcloud got Ctrl+C")
        self.assertEqual(len(self.pids()), n, self.pids())
        self.assertTrue(self.until(lambda: not any(alive(p) for p in self.pids()), 5.0), "a gcloud is left running")
        self.assertEqual(os.listdir(os.path.join(self.dir, "tmp")), [])
        with open(os.path.join(self.dir, "pgrep")) as f:
            asked = f.read().splitlines()
        self.assertTrue(asked and all(a.startswith("-P ") and a[3:-1].isdigit() for a in asked), asked)
        self.assertEqual({int(a[3:-1]) for a in asked}, stopped)

    def test_the_wait_is_said_and_the_page_reached_and_ctrl_c_closes_it_quietly(self) -> None:
        proc, lines = self.start(RT_TEST_SLOW="12")
        self.assertTrue(self.until(lambda: any(line.startswith("✅ 通道已接通") for line in lines)), lines)
        # (nothing of its own left in the temporary folder while it runs)
        self.assertEqual(os.listdir(os.path.join(self.dir, "tmp")), [])
        said = [line.rstrip("\n") for line in lines]
        self.assertTrue(said[0].startswith("连接虚拟机") and "一般十几秒" in said[0], said[0])
        self.assertTrue(said[1].startswith(f"接通控制台通道：Cloud Shell 端口 {self.port} → 虚拟机 ruletaker 的 "
                                           f"127.0.0.1:{self.server.server_address[1]}（"), said[1])
        self.assertIn("等它显示 ✅ 再点网页预览", said[1])
        # (while the tunnel opens — twelve seconds here —: how long it has waited, every five seconds or so)
        waits = [int(line.split("已等 ")[1].split(" 秒")[0]) for line in said[2:] if line.startswith("   还在接通，已等 ")]
        self.assertEqual(len(waits), 2, said)
        self.assertTrue(5 <= waits[0] <= 6 and 5 <= waits[1] - waits[0] <= 6, waits)
        self.assertTrue(said[2 + len(waits)].startswith("✅ 通道已接通"), said)
        # the page reached through it
        with urllib.request.urlopen(f"http://127.0.0.1:{self.port}/healthz", timeout=5) as answer:
            self.assertEqual(answer.status, 200)
        tunnel = self.pids()[-1]
        running = {parent(tunnel), tunnel}
        out = self.ctrl_c(proc, lines)
        self.assertEqual(out.rstrip("\n").split("\n")[-1], "通道已关闭")
        self.quiet_and_gone(out, 2, running)
        with self.assertRaises(OSError):
            socket.create_connection(("127.0.0.1", self.port), timeout=2).close()

    def test_ctrl_c_while_the_tunnel_s_gcloud_starts(self) -> None:
        proc, lines = self.start(RT_TEST_SLOW="60")
        self.assertTrue(self.until(lambda: len(self.pids()) == 2 and any(line.startswith("接通控制台通道") for line in lines)), lines)
        time.sleep(0.3)
        tunnel = self.pids()[-1]
        running = {parent(tunnel), tunnel}
        out = self.ctrl_c(proc, lines)
        self.assertFalse(any(line.startswith("✅") for line in lines), out)
        self.assertEqual(out.rstrip("\n").split("\n")[-1],
                         "已取消：通道还没接通就停下了。要打开控制台，重新运行 bash deploy/gcp/rt.sh console，等它显示 ✅ 再点网页预览")
        self.quiet_and_gone(out, 2, running)

    def test_ctrl_c_while_the_vm_is_still_asked_for_the_page_s_port(self) -> None:
        proc, lines = self.start(RT_TEST_SLOW_CALL="60")
        self.assertTrue(self.until(lambda: len(self.pids()) == 1 and any(line.startswith("连接虚拟机") for line in lines)), lines)
        time.sleep(0.3)
        # (the step: a shell of its own, gcloud under it, gcloud's Python under that)
        python, = self.pids()
        running = {parent(parent(python)), parent(python), python}
        out = self.ctrl_c(proc, lines)
        self.assertNotIn("接通控制台通道", out)
        self.assertTrue(out.rstrip("\n").split("\n")[-1].startswith("已取消：通道还没接通就停下了"), out)
        self.quiet_and_gone(out, 1, running)


class ConsolePageTest(unittest.TestCase):
    def test_the_two_copies_of_the_page_are_one_page(self) -> None:
        here = os.path.join(ROOT, "python", "ruletaker", "web", "console.html")
        main = os.path.join(ROOT, "web", "console.html")
        if not os.path.isfile(main):
            self.skipTest("no Rust copy of the page here")
        with open(here, encoding="utf-8") as a, open(main, encoding="utf-8") as b:
            ours, theirs = a.read(), b.read()
        # one page for both versions (it tells them apart by the state's "runtime"): a change made to one copy alone fails here
        self.assertTrue(ours == theirs, "python/ruletaker/web/console.html 和 web/console.html 不一样：改一份后复制到另一份")


if __name__ == "__main__":
    unittest.main()
