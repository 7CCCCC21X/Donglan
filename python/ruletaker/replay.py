"""A recorded window looked at afterwards (record.py wrote it): python -m ruletaker replay [场次] [--at 时:分[:秒]] [--all] [--raw].

No word: the recordings, the newest first. A window — its slug, or its start in Beijing time as the status prints it
("12-04 06:45", "06:45"; 黄金 / 原油 beside it when both have that start): its timeline around the makers' moment (from
BEFORE_MS before it to AFTER_MS after; --at: around that Beijing time of the recording's day; --all: all of it) — each change
of the offers within the rule's price, who brought it and when (Predict's own time of the book, and its arrival here), each
other source's first sight of the same book, and this taker's orders, answers, fills and cancels between them. With nothing
within the price, the cheapest offer there is told instead, each time its price changes: a ladder whose cheap rungs went
before any book showed them is seen by the rungs left. The pre-sent orders (RULE_PRESEND_MS) that bought nothing are told a
run at a time — how many, how far apart, how long Predict took to answer and to say so —, the others (one that met an offer,
one refused, one whose fate is not told yet) line by line. --raw: the recorded lines of that stretch as they are (for a
closer look elsewhere).

The same for a chat (Telegram's /replay: run_chat): the listing names each recording by a command to tap
(/replay_1209_0630_gold), neither --all nor --raw is sent, a recording past CHAT_MAX_BYTES is left to the command line, and
the text is cut at CHAT_CHARS. (src/replay.rs prints the same, byte for byte: tests/vectors/replay.json.)
"""
from __future__ import annotations

import itertools
import json
import os
import statistics
from decimal import Decimal, InvalidOperation
from typing import Any

from .record import plain
from .rules import offered
from .util import bj, bj_clock

BEFORE_MS, AFTER_MS = 10_000, 120_000
MAX_LINES = 300  # a timeline longer than this is cut (--all prints it whole)
CHAT_CHARS = 30_000  # what a chat is sent of a replay at the most (about eight Telegram messages), cut at a line's end
# a recording larger than this is not read for a chat (the service's own memory holds it while it is): the command line's
CHAT_MAX_BYTES = 64 * 1024 * 1024
BEIJING_MS = 8 * 3_600_000
# the lines of one millisecond, in the order they are told
RANKS = ("window", "book", "seen", "order", "answer", "matched", "gone", "status", "price", "cancel")


def int_of(v: Any, key: str) -> int:
    x = v.get(key) if isinstance(v, dict) else None
    return int(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else 0


def num_of(v: Any, key: str) -> float:
    x = v.get(key) if isinstance(v, dict) else None
    return float(x) if isinstance(x, (int, float)) and not isinstance(x, bool) else 0.0


def text_of(v: Any, key: str) -> str:
    x = v.get(key) if isinstance(v, dict) else None
    return x if isinstance(x, str) else ""


def side_of(v: dict, key: str) -> tuple:
    out = []
    rows = v.get(key)
    for row in rows if isinstance(rows, list) else ():
        if isinstance(row, list) and len(row) >= 2 and isinstance(row[0], str) and isinstance(row[1], str):
            try:
                p, q = Decimal(row[0]), Decimal(row[1])
            except InvalidOperation:
                continue
            if p.is_finite() and q.is_finite():
                out.append((p, q))
    return tuple(out)


def cents(p: Decimal) -> str:
    return plain(p * 100)


def ms_of(delta: int) -> str:
    return f"{'-' if delta < 0 else '+'}{abs(delta)} ms"


def source(src: str) -> str:
    """Who brought a book, as a column (six wide on a screen: 推送 counts two a character)."""
    if src.startswith("ws") and src[2:].isascii() and src[2:].isdigit():
        return f"推送{int(src[2:]) + 1} "
    return "REST  " if src == "rest" else f"{src} "


def book_key(line: dict) -> tuple[int, int]:
    """A book as the sources name it: Predict's own time of it, else (none stated) its version."""
    return (int_of(line, "ts"), 0) if int_of(line, "ts") > 0 else (0, int_of(line, "ver"))


def head_at(lines: list, until: int) -> dict:
    """The window's line in force (the last one at or before ``until``; the first one when none is that early)."""
    heads = [line for line in lines if text_of(line, "e") == "window"]
    for head in reversed(heads):
        if int_of(head, "t") <= until:
            return head
    return heads[0] if heads else {}


def stretch(lines: list, everything: bool, at: int | None) -> tuple[int, int, int]:
    """The stretch looked at: (from, to, its middle) — the whole recording with ``everything`` or with no moment to go by."""
    times = [int_of(line, "t") for line in lines]
    first = min((t for t in times if t > 0), default=0)
    last = max(times, default=0)
    moment = int_of(head_at(lines, last), "moment")
    middle = at if at is not None else moment
    if everything or middle <= 0:
        return first, last, (middle if middle > 0 else first)
    return middle - BEFORE_MS, middle + AFTER_MS, middle


def raw(texts: list, everything: bool = False, at: int | None = None) -> str:
    """The recorded lines of the stretch, as they were written (``texts``: each line beside what it parses to)."""
    start, end, _ = stretch([line for _, line in texts], everything, at)
    return "".join(written + "\n" for written, line in texts
                   if text_of(line, "e") == "window" or start <= int_of(line, "t") <= end)


def presends(lines: list) -> dict:
    """What a recording says of its pre-sent orders (RULE_PRESEND_MS), by hash — all of the recording, not the stretch looked
    at alone: "n" its number among the window's, "sent" its bytes handed to the network (this side's clock), "trip" Predict's
    answer to it this long after, "told" "nothing on offer" told this long after it left (a recording of a version before
    this line was kept has none), "plain" known to have bought nothing, and nothing else said of it: a run of such is one
    line. One bought nothing when Predict said so ("gone": nothing on offer); in a recording that tells no order's fate (a
    version before those lines were kept) when Predict took it and no fill of it is told. One whose fate the recording does
    not tell — still on its way when it is read — is not said to have met nothing."""
    out: dict = {}
    for line in lines:
        if text_of(line, "e") == "order" and int_of(line, "presend") > 0 and text_of(line, "hash"):
            out[text_of(line, "hash")] = {"n": int_of(line, "presend"), "sent": int_of(line, "t"), "trip": None, "told": None,
                                          "plain": True}
    fated = any(text_of(line, "e") in ("matched", "gone") for line in lines)
    taken = set()
    for line in lines:
        digest = text_of(line, "hash")
        p = out.get(digest)
        if p is None:
            continue
        event = text_of(line, "e")
        if event == "order":
            continue
        if event == "answer" and text_of(line, "state") == "open":
            if int_of(line, "sent_wall") > 0:
                p["trip"] = int_of(line, "t") - int_of(line, "sent_wall")
            taken.add(digest)
        elif event == "gone" and text_of(line, "reason") in ("", "noMarketMatch"):
            p["told"] = int_of(line, "t") - p["sent"]
        else:
            p["plain"] = False
    for digest, p in out.items():
        p["plain"] = p["plain"] and (p["told"] is not None or (not fated and digest in taken))
    return out


def folded(run: list, pre: dict, zero: int) -> str:
    """A run of pre-sent orders that bought nothing (their "order" lines, in the order they left), as one line."""
    at_text = f"{ms_of(int_of(run[0], 't') - zero):>9}"

    def what(line: dict) -> str:
        return f"{num_of(line, 'shares'):g} 份 ≤{num_of(line, 'limit') * 100.0:g}¢"

    def of(name: str) -> list:
        return [pre[text_of(line, "hash")][name] for line in run
                if text_of(line, "hash") in pre and pre[text_of(line, "hash")][name] is not None]

    trips, tolds = of("trip"), of("told")
    if len(run) == 1:
        notes = []
        if trips:
            notes.append(f"往返 {trips[0]:g} ms")
        if tolds:
            notes.append(f"Predict 撤单的消息 {tolds[0]:g} ms 后到")
        return (f"{at_text}  我们  预发第 {int_of(run[0], 'presend')} 张（{what(run[0])}）：没碰到卖单"
                + (f"（{'，'.join(notes)}）" if notes else ""))
    last = run[-1]
    each = f"，每张 {what(run[0])}" if all(what(line) == what(run[0]) for line in run) else ""
    gaps = [int_of(b, "t") - int_of(a, "t") for a, b in itertools.pairwise(run)]
    out = (f"{at_text}  我们  预发第 {int_of(run[0], 'presend')}–{int_of(last, 'presend')} 张（{len(run)} 张{each}）：都没碰到卖单"
           f"｜最后一张 {ms_of(int_of(last, 't') - zero)} 发出，间隔中位 {statistics.median(gaps):g} ms、最长 {max(max(gaps), 0):g} ms")
    if trips:
        out += f"｜往返中位 {statistics.median(trips):g} ms"
    if tolds:
        out += f"｜Predict 撤单的消息中位 {statistics.median(tolds):g} ms 后到"
    return out


def timeline(lines: list, everything: bool = False, at: int | None = None, chat: bool = False) -> str:
    """A recorded window's timeline (see the module's head; ``chat``: what to do about a cut one is said in a chat's words)."""
    if not lines:
        return "这份录制是空的\n"
    start, end, middle = stretch(lines, everything, at)
    head = head_at(lines, max(start, middle))
    side = "down" if text_of(head, "side") == "down" else "up"
    limit_cents = int_of(head, "limit")
    limit = Decimal(limit_cents) / Decimal(100)
    # (told in the order of this side's clock; within a millisecond: the book, who else had it, then what we did on it)
    within = sorted((line for line in lines if start <= int_of(line, "t") <= end),
                    key=lambda line: (int_of(line, "t"), RANKS.index(text_of(line, "e")) if text_of(line, "e") in RANKS else len(RANKS)))

    def offers(line: dict) -> list:
        return offered(side_of(line, "bids"), side_of(line, "asks"), side, limit)

    # the first offers within the price: everything is told from Predict's own time of that book
    first_offer = next((line for line in within if text_of(line, "e") == "book" and offers(line)), None)
    if first_offer is None:
        zero = middle
    else:
        zero = int_of(first_offer, "ts") if int_of(first_offer, "ts") > 0 else int_of(first_offer, "t")
    word = "涨" if side == "up" else "跌"
    moment = int_of(head, "moment")
    out = [f"{text_of(head, 'name')}｜{text_of(head, 'rule_name')} 买{word} ≤{limit_cents}¢｜对手挂单时刻 "
           + (f"{bj(moment, True)}:{moment % 60_000 // 1000:02d}" if moment > 0 else "没有")
           + f"｜开场 {bj(int_of(head, 'start'), True)}\n"]
    body: list[str] = []
    books = pushes = reads = moved = ours = 0
    last_offers: list | None = None
    # (the cheapest offer's price at the last book — in a tuple: none yet is not "no offer" —, told while nothing is within
    # the rule's price)
    last_low: tuple | None = None
    shown: set = set()
    told: set = set()
    pre = presends(lines)
    # (the pre-sent orders that bought nothing since the last line told: theirs comes before the next one)
    run: list = []
    for line in within:
        t = int_of(line, "t")
        at_text = f"{ms_of(t - zero):>9}"
        src = text_of(line, "src")
        key = book_key(line)
        stamp = ms_of(key[0] - zero) if key[0] > 0 else "Predict 没给时间"
        event = text_of(line, "e")
        took = f"，读取用了 {t - int_of(line, 'asked')} ms" if src == "rest" and int_of(line, "asked") > 0 else ""
        known = pre.get(text_of(line, "hash"))
        is_plain = known is not None and known["plain"]
        # (a pre-sent order's own lines: whose they are — its number among the window's —, and how long after it left its fate
        # came)
        whose = f"预发第 {known['n']} 张" if known is not None else ""
        nth = whose or (f"预发第 {int_of(line, 'presend')} 张" if int_of(line, "presend") > 0 else "预发单")
        since = f"（发出后 {t - int_of(line, 'sent_wall')} ms 得知）" if int_of(line, "sent_wall") > 0 else ""
        said: str | None = None
        if event == "book":
            books += 1
            if src == "rest":
                reads += 1
            else:
                pushes += 1
            now = offers(line)
            every = offered(side_of(line, "bids"), side_of(line, "asks"), side, Decimal(1))
            low = every[0] if every else None
            same = last_offers is not None and last_offers == now
            # (nothing within the price before or now: told again when the cheapest offer's price moved — with offers within
            # the price it moves only when they do)
            low_same = last_low == (None if low is None else low[0],)
            last_low = (None if low is None else low[0],)
            if same and low_same:
                continue  # (the book changed elsewhere: the offers within the price as they were)
            if not same:
                moved += 1
            total = sum((q for _, q in now), Decimal(0))
            before = None if last_offers is None else sum((q for _, q in last_offers), Decimal(0))
            change = ""
            if before is not None and total > before:
                change = f"（多 {plain(total - before)}）"
            elif before is not None and total < before:
                change = f"（少 {plain(before - total)}）"
            if not now:
                cheapest = "（盘口上没有卖单）" if low is None else f"（最低的卖单 {cents(low[0])}¢×{plain(low[1])}）"
                told_now = f"没有 ≤{limit_cents}¢ 的卖单{change}{cheapest}"
            else:
                told_now = "卖 " + " ".join(f"{cents(p)}¢×{plain(q)}" for p, q in now) + f"｜共 {plain(total)} 份{change}"
            said = f"{at_text}  {source(src)}盘口 {stamp}{took}：{told_now}"
            last_offers = now
            shown.add(key)
            told.add((src, key))
        elif event == "seen":
            if line.get("old") is True:
                said = f"{at_text}  {source(src)}旧盘口（{stamp}），丢弃"
            elif key in shown and (src, key) not in told:
                told.add((src, key))
                said = f"{at_text}  {source(src)}同一份盘口（{stamp}{took}）"
        elif event == "order" and is_plain:
            ours += 1
            run.append(line)
        elif event in ("answer", "gone") and is_plain:
            ours += 1
        elif event == "order":
            ours += 1
            notes = []
            if int_of(line, "presend") > 0:
                notes.append(f"预发第 {int_of(line, 'presend')} 张")
            if int_of(line, "seen_wall") > 0:
                notes.append(f"看到盘口后 {t - int_of(line, 'seen_wall')} ms")
            if text_of(line, "via") == "rest":
                notes.append("REST 先看到")
            if line.get("presigned") is True:
                notes.append("预先签好")
            if line.get("live") is True:
                notes.append("盘中")
            said = (f"{at_text}  我们  发单：{num_of(line, 'shares'):g} 份 ≤{num_of(line, 'limit') * 100.0:g}¢"
                    + (f"（{'；'.join(notes)}）" if notes else ""))
        elif event == "answer":
            ours += 1
            state = {"open": "已接受", "rejected": "被拒", "not_sent": "没发出", "unknown": "结果未知"}.get(text_of(line, "state"),
                                                                                             text_of(line, "state"))
            trip = f"（往返 {t - int_of(line, 'sent_wall')} ms）" if int_of(line, "sent_wall") > 0 else ""
            oid = f"，订单号 {text_of(line, 'id')}" if text_of(line, "id") else ""
            error = f"：{text_of(line, 'error')}" if text_of(line, "error") else ""
            said = f"{at_text}  我们  {whose}应答：{state}{trip}{oid}{error}"
        elif event == "matched":
            ours += 1
            said = f"{at_text}  我们  {nth}碰到卖单：Predict 计划成交 {num_of(line, 'planned'):g} 份{since}"
        elif event == "gone":
            ours += 1
            reason = text_of(line, "reason")
            why = "没碰到卖单，Predict 撤了" if reason in ("", "noMarketMatch") else f"Predict 没接（{reason}）"
            said = f"{at_text}  我们  {nth}没买到：{why}{since}"
        elif event == "status":
            ours += 1
            avg = f"，均价 {num_of(line, 'avg') * 100.0:g}¢" if num_of(line, "avg") > 0 else ""
            said = f"{at_text}  我们  {whose}订单状态：{text_of(line, 'status')}，成交 {num_of(line, 'filled'):g} 份{avg}"
        elif event == "price":
            ours += 1
            fee = f"，手续费 {num_of(line, 'fee'):g} 份" if num_of(line, "fee") > 0 else ""
            said = (f"{at_text}  我们  {whose}成交价：均价 {num_of(line, 'avg') * 100.0:g}¢ × {num_of(line, 'filled'):g} 份{fee}"
                    "（Predict 的成交记录）")
        elif event == "cancel":
            ours += 1
            said = f"{at_text}  我们  {whose}撤单：第 {max(int_of(line, 'removes'), 1)} 次请求"
        if said is not None:
            if run:
                body.append(folded(run, pre, zero))
                run = []
            body.append(said)
    if run:
        body.append(folded(run, pre, zero))
    out.append(f"这一段 {bj_clock(start)}–{bj_clock(end)}（北京时间）：盘口变化 {books} 次（推送 {pushes}、REST {reads}），"
               f"其中 ≤{limit_cents}¢ 的卖单变了 {moved} 次；我们的订单事件 {ours} 条\n")
    if first_offer is not None:
        out.append(f"≤{limit_cents}¢ 的卖单首次出现在 {bj_clock(zero)}（Predict 的时间戳）；下面最左一列是这边的时钟离它多久\n")
    else:
        out.append(f"这一段没有 ≤{limit_cents}¢ 的卖单；下面最左一列从 {bj_clock(zero)} 算起\n")
    kept = body if everything else body[:MAX_LINES]
    out.extend(row + "\n" for row in kept)
    if len(body) > len(kept) and chat:
        out.append(f"……还有 {len(body) - len(kept)} 行（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看："
                   "bash deploy/gcp/rt.sh replay 场次 --all）\n")
    elif len(body) > len(kept):
        out.append(f"……还有 {len(body) - len(kept)} 行（加 --all 看全部，--raw 导出原始记录）\n")
    return "".join(out)


# --- the files ------------------------------------------------------------------------------------------------------------
def read_text(path: str) -> list:
    """A recording's lines, each as written beside what it parses to (a line cut short — a stop, a full disk — is left out,
    and the line written onto its end with it: never the others, even one cut in the middle of a character)."""
    out = []
    try:
        with open(path, encoding="utf-8", errors="replace") as f:
            text = f.read()
    except OSError:
        return out
    for written in text.split("\n"):
        written = written.rstrip("\r")
        try:
            line = json.loads(written)
        except ValueError:
            continue
        if isinstance(line, dict):
            out.append((written, line))
    return out


def read(path: str) -> list:
    return [line for _, line in read_text(path)]


def recordings(folder: str) -> list:
    """The recordings of a folder, the latest window first: {"path", "stem", "head", "bytes"}."""
    out = []
    try:
        entries = list(os.scandir(folder))
    except OSError:
        return out
    for entry in entries:
        if not entry.name.endswith(".jsonl"):
            continue
        head: Any = {}
        try:
            # (its first line — the window's —, whatever the rest of the file holds)
            with open(entry.path, encoding="utf-8", errors="replace") as f:
                head = json.loads(f.readline())
        except (OSError, ValueError):
            head = {}
        try:
            size = entry.stat().st_size
        except OSError:
            size = 0
        out.append({"path": entry.path, "stem": entry.name[:-len(".jsonl")], "head": head if isinstance(head, dict) else {}, "bytes": size})
    out.sort(key=lambda f: (int_of(f["head"], "start"), f["stem"]), reverse=True)
    return out


def tap_of(head: dict) -> str:
    """A recording as a command to tap in a chat (Telegram makes a link of /replay_1209_0630_gold): its start in Beijing
    time, its market when the rule names one; "" for a recording with no start to go by."""
    start = int_of(head, "start")
    if start <= 0:
        return ""
    month, day, hour, minute = beijing(start)
    rule = text_of(head, "rule")
    market = next((f"_{w}" for w in ("gold", "oil") if rule.startswith(w)), "")
    return f"/replay_{month:02d}{day:02d}_{hour:02d}{minute:02d}{market}"


def tapped(command: str) -> str:
    """/replay's words from a tapped command (tap_of): "/replay_1209_0630_gold" -> "12-09 06:30 gold"; a lone four digits are
    the start's time; anything else is passed on for pick() to say it does not know."""
    rest = command.removeprefix("/replay")
    parts = [p for p in rest.split("_") if p]

    def four(p: str) -> bool:
        return len(p) == 4 and p.isascii() and p.isdigit()

    digits = [p for p in parts if four(p)]
    if len(digits) == 2:
        words = [f"{digits[0][:2]}-{digits[0][2:]}", f"{digits[1][:2]}:{digits[1][2:]}"]
    elif len(digits) == 1:
        words = [f"{digits[0][:2]}:{digits[0][2:]}"]
    else:
        words = list(digits)
    return " ".join(words + [p for p in parts if not four(p)])


def for_chat(text: str, limit: int) -> str:
    """A text for a chat: whole lines up to ``limit`` characters, and what to do about the rest."""
    if len(text) <= limit:
        return text
    pieces = text.split("\n")
    lines = [piece + "\n" for piece in pieces[:-1]] + ([pieces[-1]] if pieces[-1] else [])
    out: list[str] = []
    used = 0
    for row in lines:
        if used + len(row) > limit:
            break
        out.append(row)
        used += len(row)
    return "".join(out) + (f"……太长，后面 {len(lines) - len(out)} 行没发（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看："
                           "bash deploy/gcp/rt.sh replay）\n")


def listing(found: list, chat: bool = False) -> str:
    """The listing: a line a recording (``chat``: each with its command to tap instead of its file's name)."""
    if not found:
        return "还没有录制（RULE_RECORD=on 时，服务找到市场后开始录）\n"
    out = ["录制的场次（最新的在前）：点一场右边的命令看它的回放，或发 /replay 12-04 06:45 黄金\n" if chat else
           "录制的场次（最新的在前；复盘：bash deploy/gcp/rt.sh replay 场次，例：rt.sh replay 12-04 06:45 黄金）\n"]
    for f in found[:60]:
        start = int_of(f["head"], "start")
        when = bj(start, True) if start > 0 else "?"
        if chat:
            # (one with no start to name it by: its file's name, which /replay takes too)
            out.append(f"  {when}  {text_of(f['head'], 'rule_name')}  {-(-int(f['bytes']) // 1024)} KB  {tap_of(f['head']) or f['stem']}\n")
            continue
        out.append(f"  {when}  {text_of(f['head'], 'name')}  {text_of(f['head'], 'rule_name')}  "
                   f"{-(-int(f['bytes']) // 1024)} KB  {f['stem']}\n")
    if len(found) > 60:
        out.append(f"  ……还有 {len(found) - 60} 场\n")
    return "".join(out)


def clock_of(word: str) -> tuple[int, int, int] | None:
    parts = word.split(":")
    if not 2 <= len(parts) <= 3 or not all(p and len(p) <= 2 and p.isascii() and p.isdigit() for p in parts):
        return None
    h, m = int(parts[0]), int(parts[1])
    s = int(parts[2]) if len(parts) == 3 else 0
    return (h, m, s) if h < 24 and m < 60 and s < 60 else None


def date_of(word: str) -> tuple[int, int] | None:
    m, sep, d = word.partition("-")
    if not sep or not all(p and len(p) <= 2 and p.isascii() and p.isdigit() for p in (m, d)):
        return None
    month, day = int(m), int(d)
    return (month, day) if 1 <= month <= 12 and 1 <= day <= 31 else None


def beijing(ms: int) -> tuple[int, int, int, int]:
    """(month, day, hour, minute) of an instant in Beijing."""
    import datetime as dt
    t = dt.datetime.fromtimestamp((ms + BEIJING_MS) / 1000, dt.timezone.utc)
    return t.month, t.day, t.hour, t.minute


def pick(found: list, words: list) -> list:
    """The recordings ``words`` name: a slug; or a start in Beijing time (月-日 时:分, or 时:分 alone: the latest such window),
    with 黄金 / 原油 (gold / oil) to tell two markets of one start apart. ValueError with what to say when none."""
    for w in words:
        for f in found:
            if f["stem"] == w:
                return [f]
    date = clock = None
    market = ""
    for w in words:
        lower = w.lower()
        if clock_of(w) is not None:
            clock = clock_of(w)
        elif date_of(w) is not None:
            date = date_of(w)
        elif lower in ("黄金", "gold", "xau"):
            market = "gold"
        elif lower in ("原油", "oil", "cl"):
            market = "oil"
        else:
            raise ValueError(f"不认识“{w}”：写场次的开场时间（例：12-04 06:45 黄金），或录制列表里最右边那一串")
    if clock is None:
        raise ValueError("要写开场时间（例：12-04 06:45），不写就列出所有录制")
    matching = []
    for f in found:
        start = int_of(f["head"], "start")
        if start <= 0:
            continue
        month, day, hour, minute = beijing(start)
        if (hour, minute) == (clock[0], clock[1]) and (date is None or date == (month, day)) \
                and (not market or text_of(f["head"], "rule").startswith(market)):
            matching.append(f)
    # (no date: the latest window of that time — every market of it)
    latest = max((int_of(f["head"], "start") for f in matching), default=0)
    out = [f for f in matching if date is not None or int_of(f["head"], "start") == latest]
    if not out:
        raise ValueError("没有这一场的录制（不写场次可以列出所有录制）")
    return out


def at_of(head: dict, clock: tuple[int, int, int], first: int = 0, last: int = 0) -> int:
    """``--at`` as an instant: that Beijing time on the day that puts its stretch within the recording (``first`` to ``last``:
    its lines' own times) — the Beijing day of the makers' moment (else of the start), the one before or the one after (a
    window past midnight: its makers' moment the evening before); the nearest to that moment when the recording has it on
    two of them, or on none."""
    base = int_of(head, "moment") if int_of(head, "moment") > 0 else int_of(head, "start")
    day_start = (base + BEIJING_MS) // 86_400_000 * 86_400_000 - BEIJING_MS
    of_day = (clock[0] * 3600 + clock[1] * 60 + clock[2]) * 1000
    days = [day_start + d * 86_400_000 + of_day for d in (-1, 0, 1)]
    within = [t for t in days if first - AFTER_MS <= t <= last + BEFORE_MS]
    return min(within or days, key=lambda t: (abs(t - base), t))


def run(folder: str | None, args: list) -> tuple[int, str]:
    """The command: (exit code, what it prints)."""
    return run_as(folder, args, False)


def run_chat(folder: str | None, args: list) -> str:
    """The command for a chat (Telegram's /replay): what it answers, see the module's head."""
    return for_chat(run_as(folder, args, True)[1], CHAT_CHARS)


def run_as(folder: str | None, args: list, chat: bool) -> tuple[int, str]:
    """run(), for the command line or (``chat``) for a chat."""
    if folder is None:
        return 1, "这份设置的记录库在内存里，没有录制\n"
    everything = as_raw = False
    words: list[str] = []
    at: tuple[int, int, int] | None = None
    i = 0
    while i < len(args):
        if args[i] == "--all":
            everything = True
        elif args[i] == "--raw":
            as_raw = True
        elif args[i] == "--at":
            i += 1
            at = clock_of(args[i]) if i < len(args) else None
            if at is None:
                return 2, "--at 后面写北京时间，例：--at 05:14:40\n"
        else:
            words.append(args[i])
        i += 1
    if chat and (everything or as_raw):
        return 2, "聊天里不发 --all / --raw（太长）：在 Cloud Shell 里用 bash deploy/gcp/rt.sh replay 场次 --all\n"
    found = recordings(folder)
    if not words:
        return 0, listing(found, chat)
    try:
        picked = pick(found, words)
    except ValueError as error:
        return 1, f"{error}\n"
    big = next((f for f in picked if chat and int(f["bytes"]) > CHAT_MAX_BYTES), None)
    if big is not None:
        return 1, (f"这一场的录制有 {int(big['bytes']) // (1024 * 1024)} MB，太大，不在聊天里读：在 Cloud Shell 里看"
                   f"（bash deploy/gcp/rt.sh replay {big['stem']}）\n")
    out = []
    for n, f in enumerate(picked):
        texts = read_text(f["path"])
        times = [int_of(line, "t") for _, line in texts]
        middle = at_of(f["head"], at, min((t for t in times if t > 0), default=0), max(times, default=0)) if at is not None else None
        if as_raw:
            out.append(raw(texts, everything, middle))
        else:
            if n > 0:
                out.append("\n")
            out.append(timeline([line for _, line in texts], everything, middle, chat))
    return 0, "".join(out)
