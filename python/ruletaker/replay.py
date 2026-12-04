"""A recorded window looked at afterwards (record.py wrote it): python -m ruletaker replay [场次] [--at 时:分[:秒]] [--all] [--raw].

No word: the recordings, the newest first. A window — its slug, or its start in Beijing time as the status prints it
("12-04 06:45", "06:45"; 黄金 / 原油 beside it when both have that start): its timeline around the makers' moment (from
BEFORE_MS before it to AFTER_MS after; --at: around that Beijing time of the recording's day; --all: all of it) — each change
of the offers within the rule's price, who brought it and when (Predict's own time of the book, and its arrival here), each
other source's first sight of the same book, and this taker's orders, answers, fills and cancels between them. --raw: the
recorded lines of that stretch as they are (for a closer look elsewhere). (src/replay.rs prints the same, byte for byte:
tests/vectors/replay.json.)
"""
from __future__ import annotations

import json
import os
from decimal import Decimal, InvalidOperation
from typing import Any

from .record import plain
from .rules import offered
from .util import bj, bj_clock

BEFORE_MS, AFTER_MS = 10_000, 120_000
MAX_LINES = 300  # a timeline longer than this is cut (--all prints it whole)
BEIJING_MS = 8 * 3_600_000
RANKS = ("window", "book", "seen", "order", "answer", "status", "price", "cancel")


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


def timeline(lines: list, everything: bool = False, at: int | None = None) -> str:
    """A recorded window's timeline (see the module's head)."""
    if not lines:
        return "这份录制是空的\n"
    start, end, middle = stretch(lines, everything, at)
    head = head_at(lines, max(start, middle))
    side = "down" if text_of(head, "side") == "down" else "up"
    limit_cents = int_of(head, "limit")
    limit = Decimal(limit_cents) / Decimal(100)
    # (told in the order of this side's clock; within a millisecond: the book, who else had it, then what we did on it)
    within = sorted((line for line in lines if start <= int_of(line, "t") <= end),
                    key=lambda line: (int_of(line, "t"), RANKS.index(text_of(line, "e")) if text_of(line, "e") in RANKS else 9))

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
    shown: set = set()
    told: set = set()
    for line in within:
        t = int_of(line, "t")
        at_text = f"{ms_of(t - zero):>9}"
        src = text_of(line, "src")
        key = book_key(line)
        stamp = ms_of(key[0] - zero) if key[0] > 0 else "Predict 没给时间"
        event = text_of(line, "e")
        took = f"，读取用了 {t - int_of(line, 'asked')} ms" if src == "rest" and int_of(line, "asked") > 0 else ""
        if event == "book":
            books += 1
            if src == "rest":
                reads += 1
            else:
                pushes += 1
            now = offers(line)
            if last_offers is not None and last_offers == now:
                continue  # (the book changed elsewhere: the offers within the price as they were)
            moved += 1
            total = sum((q for _, q in now), Decimal(0))
            before = None if last_offers is None else sum((q for _, q in last_offers), Decimal(0))
            change = ""
            if before is not None and total > before:
                change = f"（多 {plain(total - before)}）"
            elif before is not None and total < before:
                change = f"（少 {plain(before - total)}）"
            if not now:
                said = f"没有 ≤{limit_cents}¢ 的卖单{change}"
            else:
                said = "卖 " + " ".join(f"{cents(p)}¢×{plain(q)}" for p, q in now) + f"｜共 {plain(total)} 份{change}"
            body.append(f"{at_text}  {source(src)}盘口 {stamp}{took}：{said}")
            last_offers = now
            shown.add(key)
            told.add((src, key))
        elif event == "seen":
            if line.get("old") is True:
                body.append(f"{at_text}  {source(src)}旧盘口（{stamp}），丢弃")
            elif key in shown and (src, key) not in told:
                told.add((src, key))
                body.append(f"{at_text}  {source(src)}同一份盘口（{stamp}{took}）")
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
            body.append(f"{at_text}  我们  发单：{num_of(line, 'shares'):g} 份 ≤{num_of(line, 'limit') * 100.0:g}¢"
                        + (f"（{'；'.join(notes)}）" if notes else ""))
        elif event == "answer":
            ours += 1
            state = {"open": "已接受", "rejected": "被拒", "not_sent": "没发出", "unknown": "结果未知"}.get(text_of(line, "state"),
                                                                                             text_of(line, "state"))
            trip = f"（往返 {t - int_of(line, 'sent_wall')} ms）" if int_of(line, "sent_wall") > 0 else ""
            oid = f"，订单号 {text_of(line, 'id')}" if text_of(line, "id") else ""
            error = f"：{text_of(line, 'error')}" if text_of(line, "error") else ""
            body.append(f"{at_text}  我们  应答：{state}{trip}{oid}{error}")
        elif event == "status":
            ours += 1
            avg = f"，均价 {num_of(line, 'avg') * 100.0:g}¢" if num_of(line, "avg") > 0 else ""
            body.append(f"{at_text}  我们  订单状态：{text_of(line, 'status')}，成交 {num_of(line, 'filled'):g} 份{avg}")
        elif event == "price":
            ours += 1
            fee = f"，手续费 {num_of(line, 'fee'):g} 份" if num_of(line, "fee") > 0 else ""
            body.append(f"{at_text}  我们  成交价：均价 {num_of(line, 'avg') * 100.0:g}¢ × {num_of(line, 'filled'):g} 份{fee}（Predict 的成交记录）")
        elif event == "cancel":
            ours += 1
            body.append(f"{at_text}  我们  撤单：第 {max(int_of(line, 'removes'), 1)} 次请求")
    out.append(f"这一段 {bj_clock(start)}–{bj_clock(end)}（北京时间）：盘口变化 {books} 次（推送 {pushes}、REST {reads}），"
               f"其中 ≤{limit_cents}¢ 的卖单变了 {moved} 次；我们的订单事件 {ours} 条\n")
    if first_offer is not None:
        out.append(f"≤{limit_cents}¢ 的卖单首次出现在 {bj_clock(zero)}（Predict 的时间戳）；下面最左一列是这边的时钟离它多久\n")
    else:
        out.append(f"这一段没有 ≤{limit_cents}¢ 的卖单；下面最左一列从 {bj_clock(zero)} 算起\n")
    kept = body if everything else body[:MAX_LINES]
    out.extend(row + "\n" for row in kept)
    if len(body) > len(kept):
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


def listing(found: list) -> str:
    """The listing: a line a recording."""
    if not found:
        return "还没有录制（RULE_RECORD=on 时，服务找到市场后开始录）\n"
    out = ["录制的场次（最新的在前；复盘：bash deploy/gcp/rt.sh replay 场次，例：rt.sh replay 12-04 06:45 黄金）\n"]
    for f in found[:60]:
        start = int_of(f["head"], "start")
        out.append(f"  {bj(start, True) if start > 0 else '?'}  {text_of(f['head'], 'name')}  {text_of(f['head'], 'rule_name')}  "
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
    found = recordings(folder)
    if not words:
        return 0, listing(found)
    try:
        picked = pick(found, words)
    except ValueError as error:
        return 1, f"{error}\n"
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
            out.append(timeline([line for _, line in texts], everything, middle))
    return 0, "".join(out)
