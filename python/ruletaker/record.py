"""The books recorded as they arrive, for looking at a race afterwards (RULE_RECORD; bash deploy/gcp/rt.sh replay).

One file a window — <the state's folder>/books/<slug>.jsonl —, a JSON object a line, in the order things reached this
process ("t": its own clock, wall ms):

  {"e":"window","t",…,"slug","market","name","rule","side","start","moment","limit","live","shares"} — the window as it is
    followed (written again when one of these changes: a price saved on the console);
  {"e":"book","t","src","ts","ver","bids","asks"} — a book that differs from the one in hand: "src" who brought it ("ws0",
    "ws1" … a push connection; "rest" a REST read, with "asked": when it was asked for), "ts" Predict's own time of the book
    (updateTimestampMs; 0: none stated), "ver" its version (a push's), the levels as [price, size] strings;
  {"e":"seen","t","src","ts","ver"} — the same book again (another connection's copy, a read that found nothing new; "old":
    a version older than the one in hand, dropped): when each source had it;
  {"e":"order","t","hash","shares","limit",…} — an order's bytes handed to the network; {"e":"answer",…} — Predict's answer
    to it; {"e":"status",…} — its record as Predict states it, when that changed (the fills); {"e":"price","filled","avg",
    "fee"} — what those fills really cost, as Predict's match events state it; {"e":"cancel",…} — its rest asked to be
    withdrawn.

Nothing here is on an order's way: a line is put together after the taker was told of the book (its order is out by then)
and written by a thread of this module's own, which looks for lines every WAKE_S and is never woken by one. A writer that
cannot keep up (a disk that hangs) loses lines past MAX_PENDING and holds nothing else up; a line that cannot be written (a
full disk, a folder gone) is lost as well. Both are counted, for the self-check to say. Files older than RULE_RECORD_DAYS
go, and the oldest first once the folder passes CAP_BYTES. (src/record.rs writes the same lines.)
"""
from __future__ import annotations

import contextlib
import json
import os
import queue
import threading
import time
from decimal import Decimal
from typing import Any

CAP_BYTES = 500 * 1024 * 1024   # the folder's size past which the oldest recordings go
MAX_PENDING = 20_000            # lines waiting for the writer past which new ones are dropped (a disk that hangs: never the memory)
TIDY_EVERY_S = 3600             # how often the writer looks for recordings to drop
IDLE_CLOSE_S = 600              # a file not written for this long is closed
WAKE_S = 0.02                   # how often the writer looks for lines to write


def file_stem(slug: str) -> str:
    """A file's name from a slug: letters, digits, dots, dashes and underscores (anything else an underscore)."""
    stem = "".join(c if (c.isascii() and c.isalnum()) or c in "._-" else "_" for c in slug)
    return stem if stem.strip(".") else "_"


def folder_of(state_db: str) -> str | None:
    """The folder the books are recorded in, beside the state database (None for one in memory: nothing is recorded)."""
    if not state_db or state_db == ":memory:":
        return None
    return os.path.join(os.path.dirname(state_db) or ".", "books")


def plain(d: Decimal) -> str:
    """A Decimal's digits with no exponent and no trailing zeros ("0.4", "60")."""
    return format(d.normalize(), "f")


def levels(side: Any) -> list:
    return [[plain(Decimal(p)), plain(Decimal(q))] for p, q in side]


def write_all(fd: int, data: bytes) -> None:
    """All of ``data`` written to ``fd`` (OSError when it cannot be: a full disk)."""
    left = memoryview(data)
    while left:
        wrote = os.write(fd, left)
        if not wrote:
            raise OSError("nothing written")
        left = left[wrote:]


class Recorder:
    def __init__(self, folder: str, keep_days: int = 14, cap_bytes: int = CAP_BYTES, pending: int = MAX_PENDING):
        os.makedirs(folder, mode=0o700, exist_ok=True)
        self.dir = folder
        self.keep_days, self.cap_bytes = keep_days, cap_bytes
        self.names: dict[str, str] = {}      # market id -> its file's name (the window's slug): one not named is not recorded
        self.heads: dict[str, str] = {}      # file -> the window's line written last (without its time)
        self.statuses: dict[str, str] = {}   # order hash -> its status as recorded last
        self.lines = 0                       # lines handed to the writer
        self.lost = 0                        # ...and those dropped: the writer had ``pending`` of them waiting already
        self.failed = 0                      # lines the writer could not write (a full disk, a folder gone): its own count
        self.queue: queue.Queue = queue.Queue(maxsize=pending)
        self.writer = threading.Thread(target=self.write_loop, name="book-recorder", daemon=True)
        self.writer.start()

    def put(self, file: str, line: dict) -> None:
        try:
            self.queue.put_nowait((file, json.dumps(line, ensure_ascii=False, separators=(",", ":"), default=str)))
        except queue.Full:
            self.lost += 1
            return
        self.lines += 1

    def flush(self, seconds: float = 5.0) -> bool:
        """Everything handed over so far written to the disk (the service's stop, a test): False when the writer did not
        answer within ``seconds`` (or has too much waiting to be asked)."""
        done = threading.Event()
        try:
            self.queue.put_nowait(done)
        except queue.Full:
            return False
        return done.wait(seconds)

    def window(self, market: str, slug: str, head: dict) -> None:
        """A window followed: its market's books recorded from now on under its slug, its line written (again when ``head``
        changed). ``head``: the window's fields (name, rule, side, start, moment, limit …)."""
        file = file_stem(slug)
        self.names[market] = file
        head = {**head, "slug": slug, "market": market}
        said = json.dumps(head, ensure_ascii=False, sort_keys=True, default=str)
        if self.heads.get(file) == said:
            return
        self.heads[file] = said
        self.put(file, {"e": "window", "t": int(time.time() * 1000), **head})

    def forget(self, market: str) -> None:
        """A market no longer followed (its window over): its later books are not recorded."""
        file = self.names.pop(market, None)
        if file is not None:
            self.heads.pop(file, None)

    def book(self, market: str, src: str, seen: int, stamp: int, version: int | None, asked: int | None, bids: Any, asks: Any) -> None:
        """A book that differs from the one in hand, as ``src`` brought it at ``seen`` (wall ms)."""
        file = self.names.get(market)
        if file is None:
            return
        line: dict = {"e": "book", "t": seen, "src": src, "ts": stamp}
        if version is not None:
            line["ver"] = version
        if asked is not None:
            line["asked"] = asked
        line["bids"], line["asks"] = levels(bids), levels(asks)
        self.put(file, line)

    def seen(self, market: str, src: str, seen: int, stamp: int, version: int | None, asked: int | None, old: bool = False) -> None:
        """The book in hand brought again by ``src`` (``old``: an older one, dropped)."""
        file = self.names.get(market)
        if file is None:
            return
        line: dict = {"e": "seen", "t": seen, "src": src, "ts": stamp}
        if version is not None:
            line["ver"] = version
        if asked is not None:
            line["asked"] = asked
        if old:
            line["old"] = True
        self.put(file, line)

    def order(self, market: str, event: str, at: int, digest: str, fields: dict) -> None:
        """Something of an order of ours in this market: ``event`` "order" (its bytes out), "answer", "price", "cancel"."""
        file = self.names.get(market)
        if file is not None:
            self.put(file, {"e": event, "t": at, "hash": digest, **fields})

    def status(self, market: str, at: int, digest: str, status: str, filled: float, avg: float | None) -> None:
        """An order's record as Predict states it now: written when it differs from what was written last for it."""
        said = f"{status}|{filled}|{avg}"
        if self.statuses.get(digest) == said:
            return
        if len(self.statuses) > 2000:
            self.statuses.clear()
        self.statuses[digest] = said
        fields: dict = {"status": status, "filled": filled}
        if avg is not None:
            fields["avg"] = avg
        self.order(market, "status", at, digest, fields)

    # -- the writer's thread --
    def write_loop(self) -> None:
        opened: dict[str, list] = {}  # file -> [its descriptor, monotonic time of its last line]
        tidied = time.monotonic()
        tidy(self.dir, self.keep_days, self.cap_bytes, ())
        while True:
            # (it looks every WAKE_S and is never woken by a line: handing one over is no call into the kernel for the taker's
            # thread)
            time.sleep(WAKE_S)
            batch = []
            with contextlib.suppress(queue.Empty):
                while True:
                    batch.append(self.queue.get_nowait())
            waiting = []
            for item in batch:
                if isinstance(item, threading.Event):
                    waiting.append(item)
                    continue
                name, line = item
                held = opened.get(name)
                try:
                    if held is None:
                        path = os.path.join(self.dir, f"{name}.jsonl")
                        held = opened[name] = [os.open(path, os.O_WRONLY | os.O_APPEND | os.O_CREAT, 0o600), 0.0]
                    held[1] = time.monotonic()
                    write_all(held[0], line.encode("utf-8", "backslashreplace") + b"\n")
                except OSError:
                    self.failed += 1  # (a full disk, a folder gone: this line is lost — counted —, the service goes on)
            for done in waiting:
                done.set()
            now = time.monotonic()
            for name in [n for n, held in opened.items() if now - held[1] >= IDLE_CLOSE_S]:
                with contextlib.suppress(OSError):
                    os.close(opened.pop(name)[0])
            if now - tidied >= TIDY_EVERY_S:
                tidied = now
                tidy(self.dir, self.keep_days, self.cap_bytes, tuple(opened))


def tidy(folder: str, keep_days: int, cap_bytes: int, busy: Any = ()) -> None:
    """The recordings older than ``keep_days`` dropped, then the oldest while the folder is over ``cap_bytes`` — never one being
    written (``busy``)."""
    files = []
    try:
        entries = list(os.scandir(folder))
    except OSError:
        return
    for entry in entries:
        if not entry.name.endswith(".jsonl"):
            continue
        with contextlib.suppress(OSError):
            if entry.is_file():
                info = entry.stat()
                files.append((info.st_mtime, info.st_size, entry.path, entry.name[:-len(".jsonl")]))
    files.sort()
    total, now, limit = sum(f[1] for f in files), time.time(), max(1, int(keep_days)) * 86_400
    for modified, size, path, stem in files:
        if (now - modified > limit or total > cap_bytes) and stem not in busy:
            with contextlib.suppress(OSError):
                os.remove(path)
                total -= size
