"""The books recorded as they arrive (record.py) and looked at afterwards (replay.py)."""
from __future__ import annotations

import asyncio
import json
import os
import tempfile
import threading
import time
import unittest
from decimal import Decimal as D

from fakes import WEI, book, make_taker, run
from ruletaker import record, replay
from ruletaker.store import Store
from test_taker import MID, SLUG, START, found

VECTORS = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "tests", "vectors", "replay.json")


async def recording_taker(**env: str):
    """A taker with its state on disk (its books recorded beside it), two seconds past the window's makers' moment, the window
    found and its market open for matching."""
    folder = tempfile.mkdtemp(prefix="ruletaker-record-")
    taker, api, _chain, stream, _clock = make_taker(START - 300 * 60_000 + 2_000, store=Store(os.path.join(folder, "t.sqlite3")),
                                                    RULE_LEAD_MINUTES="300", **env)
    w = await found(taker, api)
    w["open_ms"] = taker.now()
    return taker, api, stream, folder


def lines_of(folder: str) -> list:
    return replay.read(os.path.join(folder, "books", f"{SLUG}.jsonl"))


class RecordTest(unittest.TestCase):
    def test_the_books_and_our_orders_are_recorded_as_they_happen_never_on_an_order_s_way(self) -> None:
        async def go() -> tuple:
            taker, api, stream, folder = await recording_taker()
            rec = taker.recorder
            self.assertIsNotNone(rec, "a state on disk: its books recorded beside it")
            self.assertEqual(rec.dir, os.path.join(folder, "books"))
            # the order goes out before the book that brought it is written down
            at_send = []

            async def pre_send() -> None:
                at_send.append(rec.lines)
            api.pre_send = pre_send
            before = rec.lines
            offer = {**book([("0.55", "30")], [("0.40", "5")]), "version": 7}
            stream.take(MID, offer)
            await asyncio.gather(*taker.sends)
            await asyncio.sleep(0.01)
            self.assertEqual(len(api.created), 1, taker.track[SLUG]["word"])
            # the same book from another connection, and a REST read that finds it too; an older frame; then a read with a change
            stream.take(MID, offer, 1)
            bids, asks = ((D("0.40"), D(5)),), ((D("0.55"), D(30)),)
            stream.merge(MID, bids, asks, time.monotonic(), 123)
            stream.take(MID, {**offer, "version": 6}, 2)
            stream.merge(MID, bids, (), time.monotonic(), 456)
            # a market this taker does not follow: not recorded
            stream.want({MID, "999"})
            stream.take("999", offer)
            self.assertTrue(rec.flush(5.0))
            first = lines_of(folder)
            # its fill as Predict states it, written once; a price saved on the console: the window's line again
            order = taker.record(SLUG, "on")["orders"][0]
            row = {"id": order["id"], "status": "OPEN", "amount": str(50 * 10 ** 18), "amountFilled": str(30 * 10 ** 18), "averagePrice": "0.55"}
            taker.take_fills(taker.record(SLUG, "on"), order, row)
            taker.take_fills(taker.record(SLUG, "on"), order, row)
            import dataclasses
            cents = tuple((k, 61 if k == "gold_shut" else v) for k, v in taker.settings.cents)
            taker.configure(dataclasses.replace(taker.settings, cents=cents))
            taker.configure(taker.settings)  # (saved again with nothing changed: no line more)
            self.assertTrue(rec.flush(5.0))
            later, files = lines_of(folder), sorted(os.listdir(rec.dir))
            # the self-check says it is on, and how much it took this run — and what did not get to the disk: a line that could
            # not be written (its file's name is a folder's), lines dropped with the writer behind
            self.assertIn(f"✅ 盘口录制：开，这次运行已录 {rec.lines} 行；留 14 天", await taker.self_check())
            os.mkdir(os.path.join(rec.dir, "blocked.jsonl"))
            rec.window("no-market", "blocked", {})
            self.assertTrue(rec.flush(5.0))
            rec.lost = 5
            self.assertIn(f"⚠️ 盘口录制：开，这次运行已录 {rec.lines - 1} 行，另有 6 行没录上", await taker.self_check())
            return before, at_send, first, later, order, offer, files
        before, at_send, lines, later, order, offer, files = run(go())
        self.assertEqual(at_send, [before], "nothing written down on the order's way")
        self.assertEqual(files, [f"{SLUG}.jsonl"], "the market not followed has no file")
        kinds = sorted({f"{line['e']}:{line.get('src', '')}" for line in lines})
        # (the look's own first read of the book is recorded as well: a REST book before any push)
        self.assertEqual(kinds, ["answer:", "book:rest", "book:ws0", "order:", "seen:rest", "seen:ws1", "seen:ws2", "window:"])
        self.assertEqual(lines[0]["e"], "window")

        def of(event: str, src: str = "") -> dict:
            got = [line for line in lines if line["e"] == event and line.get("src", "") == src]
            return got[0]
        for event, src in (("book", "ws0"), ("seen", "ws1"), ("seen", "ws2"), ("order", ""), ("answer", "")):
            self.assertEqual(len([line for line in lines if line["e"] == event and line.get("src", "") == src]), 1, (event, src))
        head = of("window")
        self.assertEqual((head["slug"], head["market"], head["side"], head["limit"]), (SLUG, MID, "up", 58))
        self.assertEqual((head["start"], head["moment"]), (START, START - 300 * 60_000))
        pushed = of("book", "ws0")
        self.assertEqual((pushed["asks"], pushed["bids"], pushed["ver"], pushed["ts"]), ([["0.55", "30"]], [["0.4", "5"]], 7, offer["updateTimestampMs"]))
        self.assertEqual(of("seen", "ws1")["ver"], 7)
        self.assertIs(of("seen", "ws2")["old"], True)
        read = next(line for line in lines if line["e"] == "seen" and line["src"] == "rest" and line["ts"] == 123)
        self.assertLessEqual(read["asked"], read["t"])
        changed = next(line for line in lines if line["e"] == "book" and line["src"] == "rest" and line["ts"] == 456)
        self.assertEqual((changed["asks"], changed["bids"]), ([], [["0.4", "5"]]))
        sent = of("order")
        # (at the makers' moment an offer of 20 and more is swept: the order asks for the whole 50 of the window)
        self.assertEqual((sent["hash"], sent["shares"], sent["limit"]), (order["hash"], 50.0, 0.58))
        self.assertIsInstance(sent["seen_wall"], int)
        answer = of("answer")
        self.assertEqual(answer["state"], "open")
        self.assertTrue(answer["id"] and isinstance(answer["sent_wall"], int), answer)
        statuses = [line for line in later if line["e"] == "status"]
        self.assertEqual(len(statuses), 1, statuses)
        # (the record's own word of a price is not taken: what the fills cost is in the match events — a line of its own)
        self.assertEqual((statuses[0]["status"], statuses[0]["filled"], "avg" in statuses[0]), ("OPEN", 30.0, False))
        self.assertEqual([line["limit"] for line in later if line["e"] == "window"], [58, 61])

    def test_a_fill_and_a_withdrawal_are_recorded_and_a_window_over_is_recorded_no_more(self) -> None:
        from ruletaker import taker as T

        async def go() -> tuple:
            taker, api, stream, folder = await recording_taker()
            # an order filled in part as it lands: read FILL_READ_MS on, its rest withdrawn
            api.fill_on_create = 30
            stream.take(MID, book([("0.55", "100")]))
            await asyncio.sleep(0)
            await asyncio.gather(*taker.sends)
            order = taker.record(SLUG, "on")["orders"][0]
            api.clock.ms += T.FILL_READ_MS
            await taker.follow()
            self.assertEqual((order["filled"], order["state"]), (30, "cancelling"))
            # what the fills cost — Predict's match events, read once the fill is seen (the sellers had asked 55¢): a line of its own
            api.exec_price = 55 * WEI // 100
            await taker.executions()
            rec = taker.recorder
            self.assertTrue(rec.flush(5.0))
            lines = lines_of(folder)
            # 15 seconds to its start the window is followed no more: what still comes of its market is not written down
            api.clock.ms = START - T.STOP_MS + 1
            taker.plan(taker.now())
            self.assertNotIn(SLUG, taker.track)
            before = rec.lines
            stream.take(MID, book([("0.50", "9")]))
            return lines, order, before, rec.lines
        lines, order, before, after = run(go())
        statuses = [line for line in lines if line["e"] == "status"]
        cancels = [line for line in lines if line["e"] == "cancel"]
        prices = [line for line in lines if line["e"] == "price"]
        self.assertEqual((len(statuses), len(cancels), len(prices)), (1, 1, 1), lines)
        self.assertEqual((statuses[0]["hash"], statuses[0]["filled"]), (order["hash"], 30.0))
        self.assertEqual((cancels[0]["hash"], cancels[0]["id"]), (order["hash"], "id1"))
        self.assertLessEqual(statuses[0]["t"], cancels[0]["t"], "the fill read, then the withdrawal")
        self.assertEqual((prices[0]["hash"], prices[0]["filled"], prices[0]["avg"]), (order["hash"], 30.0, 0.55))
        self.assertAlmostEqual(prices[0]["fee"], 30 * 0.02 * 0.45 / 0.55, places=9)
        self.assertLessEqual(cancels[0]["t"], prices[0]["t"], "the price read after the fill was seen")
        text = replay.timeline(lines, True)
        for part in ("我们  订单状态：", "成交 30 份", "我们  撤单：第 1 次请求",
                     "我们  成交价：均价 55¢ × 30 份，手续费 0.490909 份（Predict 的成交记录）"):
            self.assertIn(part, text)
        # (a price not stated yet writes no line: the line is Predict's word, never the limit's)
        self.assertEqual(text.count("成交价"), 1, text)
        self.assertEqual(after, before, "a window over: its market's books recorded no more")

        # the other two ways an order's rest is withdrawn: everything at a pause; an order answered as the service stops
        async def cancels(stop: bool) -> list:
            taker, api, stream, folder = await recording_taker()
            if stop:
                api.create_delay = 0.05
            stream.take(MID, book([("0.55", "100")]))
            await asyncio.sleep(0.01)
            if stop:
                taker.stop.set()   # (its bytes left, the answer still to come)
            await asyncio.gather(*taker.sends)
            if not stop:
                await taker.control("pause", "test")
            self.assertEqual(api.removed, ["id1"])
            self.assertTrue(taker.recorder.flush(5.0))
            return [line for line in lines_of(folder) if line["e"] == "cancel"]
        for stop in (False, True):
            found_ = run(cancels(stop))
            self.assertEqual(len(found_), 1, (stop, found_))
            self.assertEqual((found_[0]["id"], found_[0]["removes"]), ("id1", 1), stop)

    def test_a_writer_that_cannot_keep_up_loses_lines_and_holds_nothing_up(self) -> None:
        folder = tempfile.mkdtemp(prefix="ruletaker-record-stuck-")
        books = os.path.join(folder, "books")
        os.makedirs(books)
        pipe = os.path.join(books, "stuck.jsonl")
        os.mkfifo(pipe)  # (opened for writing it waits for a reader: a disk that hangs)
        rec = record.Recorder(books, pending=3)
        rec.window("900", "stuck", {"name": "x"})
        until = time.monotonic() + 5.0
        while not rec.queue.empty() and time.monotonic() < until:
            time.sleep(0.005)  # (the first line in the writer's hands: it waits on the disk from here on)
        began = time.monotonic()
        for i in range(10):
            rec.seen("900", "ws0", 1_000 + i, 0, i, None)
        # three wait for the writer: the rest are dropped, and counted
        self.assertEqual((rec.lines, rec.lost), (4, 7))
        self.assertFalse(rec.flush(0.2))
        self.assertLess(time.monotonic() - began, 2.0, "nothing waited for the writer")
        # the disk answers again: what waited is written, and the recording goes on
        reader = os.open(pipe, os.O_RDONLY | os.O_NONBLOCK)
        try:
            got, until = b"", time.monotonic() + 5.0
            while got.count(b"\n") < rec.lines and time.monotonic() < until:
                try:
                    got += os.read(reader, 65536)
                except BlockingIOError:
                    pass
                time.sleep(0.01)
            self.assertEqual(got.count(b"\n"), rec.lines)
            self.assertEqual(json.loads(got.split(b"\n")[0])["e"], "window")
            self.assertTrue(rec.flush(5.0))
        finally:
            os.close(reader)

    def test_lines_that_cannot_be_written_are_counted_and_the_recording_goes_on(self) -> None:
        folder = tempfile.mkdtemp(prefix="ruletaker-record-failed-")
        books = os.path.join(folder, "books")
        os.makedirs(books)
        os.mkdir(os.path.join(books, "folder.jsonl"))  # (a file that cannot be opened: its name is a folder's)
        full = os.path.exists("/dev/full")
        if full:
            os.symlink("/dev/full", os.path.join(books, "full.jsonl"))  # (opens, and takes nothing: a full disk)
        rec = record.Recorder(books)
        rec.window("1", "folder", {"name": "a"})
        if full:
            rec.window("2", "full", {"name": "b"})
            rec.seen("2", "ws0", 1_000, 0, 7, None)
        # what is no plain JSON (a Decimal; half a character pair, as a text cut short has it) is written all the same
        rec.window("3", "fine", {"name": "c\ud83d", "limit": D("0.58")})
        rec.seen("3", "ws0", 1_001, 0, 7, None)
        self.assertTrue(rec.flush(5.0))
        self.assertEqual((rec.lines, rec.failed, rec.lost), (5, 3, 0) if full else (3, 1, 0))
        lines = replay.read(os.path.join(books, "fine.jsonl"))
        self.assertEqual([line["e"] for line in lines], ["window", "seen"])
        self.assertEqual((lines[0]["name"], lines[0]["limit"]), ("c\ud83d", "0.58"))
        # a restart: a recording is written on, never over
        again = record.Recorder(books)
        again.window("3", "fine", {"name": "c"})
        self.assertTrue(again.flush(5.0))
        self.assertEqual([line["e"] for line in replay.read(os.path.join(books, "fine.jsonl"))], ["window", "seen", "window"])
        # a write the disk took only a part of is gone on with; one it takes nothing of is an error (never a loop)
        from unittest import mock
        out, real = os.path.join(folder, "short"), os.write
        fd = os.open(out, os.O_WRONLY | os.O_CREAT, 0o600)
        try:
            with mock.patch.object(record.os, "write", lambda to, data: real(to, bytes(data[:3]))):
                record.write_all(fd, b"0123456789")
            with mock.patch.object(record.os, "write", lambda to, data: 0), self.assertRaises(OSError):
                record.write_all(fd, b"x")
        finally:
            os.close(fd)
        with open(out, "rb") as f:
            self.assertEqual(f.read(), b"0123456789")

    def test_recording_is_off_when_asked_or_with_a_state_in_memory_and_old_recordings_go(self) -> None:
        from ruletaker.config import Config
        self.assertIsNone(make_taker(START)[0].recorder, "a state in memory: nothing to record beside")
        folder = tempfile.mkdtemp(prefix="ruletaker-record-off-")
        taker, _api, _chain, stream, _clock = make_taker(START, store=Store(os.path.join(folder, "t.sqlite3")), RULE_RECORD="off")
        self.assertIsNone(taker.recorder)
        self.assertIsNone(stream.recorder)
        self.assertFalse(os.path.exists(os.path.join(folder, "books")))
        # the self-check: off said, nothing of it for a state in memory, and "on" before the first book
        self.assertIn("⚠️ 盘口录制：关（RULE_RECORD=off）", run(taker.self_check()))
        self.assertNotIn("盘口录制", run(make_taker(START)[0].self_check()))
        idle = tempfile.mkdtemp(prefix="ruletaker-record-idle-")
        on = make_taker(START, store=Store(os.path.join(idle, "t.sqlite3")))[0]
        self.assertIn("✅ 盘口录制：开，还没有盘口进来", run(on.self_check()))
        # a folder that cannot be had (a file in its place): said, and the service runs without it
        blocked = tempfile.mkdtemp(prefix="ruletaker-record-blocked-")
        with open(os.path.join(blocked, "books"), "wb") as f:
            f.write(b"x")
        with self.assertLogs("ruletaker", level="WARNING"):
            without = make_taker(START, store=Store(os.path.join(blocked, "t.sqlite3")))[0]
        self.assertIsNone(without.recorder)
        self.assertIn("⚠️ 盘口录制：文件夹打不开", run(without.self_check()))
        base = {"RULE_TAKER": "off"}
        for bad in ({"RULE_RECORD": "maybe"}, {"RULE_RECORD_DAYS": "0"}):
            with self.assertRaises(ValueError):
                Config.from_env({**base, **bad})
        config = Config.from_env(base)
        self.assertEqual((config.record, config.record_days), (True, 14))
        # the days kept, then the size: the oldest first, never one being written
        folder = tempfile.mkdtemp(prefix="ruletaker-record-tidy-")

        def make(name: str, age_days: int, size: int) -> None:
            path = os.path.join(folder, name)
            with open(path, "wb") as f:
                f.write(b"x" * size)
            then = time.time() - age_days * 86_400 - 60
            os.utime(path, (then, then))
        for name, age, size in (("old.jsonl", 15, 10), ("old-busy.jsonl", 15, 10), ("a.jsonl", 3, 400), ("b.jsonl", 2, 400), ("c.jsonl", 1, 400),
                                ("notes.txt", 30, 10)):
            make(name, age, size)
        record.tidy(folder, 14, 10_000, ("old-busy",))
        self.assertEqual(sorted(os.listdir(folder)), ["a.jsonl", "b.jsonl", "c.jsonl", "notes.txt", "old-busy.jsonl"])
        record.tidy(folder, 14, 900, ("old-busy",))
        self.assertEqual(sorted(os.listdir(folder)), ["b.jsonl", "c.jsonl", "notes.txt", "old-busy.jsonl"], "over the size: the oldest goes")
        self.assertEqual((record.file_stem("xau-updown-15m-1"), record.file_stem("a/b c"), record.file_stem("..")), ("xau-updown-15m-1", "a_b_c", "_"))
        self.assertEqual((record.folder_of(":memory:"), record.folder_of(""), record.folder_of("/var/lib/x/s.sqlite3")),
                         (None, None, "/var/lib/x/books"))


class ReplayTest(unittest.TestCase):
    def test_the_timelines_are_the_vector_s(self) -> None:
        # (tests/vectors/replay.json: what src/replay.rs is held to, byte for byte — made by this version)
        with open(VECTORS, encoding="utf-8") as f:
            v = json.load(f)
        for case in v["cases"]:
            self.assertEqual(replay.timeline(v["sets"][case["lines"]], case["all"], case["at"], case["chat"]), case["text"], case["name"])
        texts = [(written, line) for written, line in v["raw"]["texts"]]
        for case in v["raw"]["cases"]:
            self.assertEqual(replay.raw(texts, case["all"], case["at"]), case["text"])
        found_ = [{**f, "path": ""} for f in v["found"]]
        self.assertEqual(replay.listing(found_), v["listing"])
        self.assertEqual(replay.listing([]), v["listing_none"])
        # for a chat: the listing with each recording's command to tap, that command read back to the words that pick it, a
        # long text cut at a line's end
        self.assertEqual(replay.listing(found_, True), v["listing_chat"])
        self.assertEqual(replay.listing([], True), v["listing_chat_none"])
        for case in v["taps"]:
            tap = replay.tap_of(case["head"])
            self.assertEqual(tap, case["tap"], case)
            if case["back"] is not None:
                self.assertEqual([f["stem"] for f in replay.pick(found_, replay.tapped(tap).split())], case["back"], case)
        for case in v["tapped"]:
            self.assertEqual(replay.tapped(case["command"]), case["words"], case)
        for case in v["for_chat"]:
            self.assertEqual(replay.for_chat(case["text"], case["limit"]), case["out"], case)
        for case in v["picks"]:
            try:
                got = [f["stem"] for f in replay.pick(found_, case["words"])]
            except ValueError as error:
                self.assertEqual(str(error), case.get("error"), case)
            else:
                self.assertEqual(got, case.get("stems"), case)
        for case in v["ats"]:
            self.assertEqual(replay.at_of(case["head"], tuple(case["clock"]), case["first"], case["last"]), case["at"], case["name"])

    def test_for_a_chat_the_recordings_are_named_by_a_command_to_tap_and_nothing_too_long_is_sent(self) -> None:
        with open(VECTORS, encoding="utf-8") as f:
            v = json.load(f)
        books = os.path.join(tempfile.mkdtemp(prefix="ruletaker-replay-chat-"), "books")
        os.makedirs(books)

        def write(stem: str, lines: list) -> str:
            with open(os.path.join(books, f"{stem}.jsonl"), "w", encoding="utf-8") as f:
                f.writelines(json.dumps(line, ensure_ascii=False) + "\n" for line in lines)
            return os.path.join(books, f"{stem}.jsonl")

        def later(lines: list, days: int) -> list:
            """The recording of a window that starts ``days`` days after (its lines as they are)."""
            return [{**lines[0], "start": lines[0]["start"] + days * 86_400_000}, *lines[1:]]
        up, pre, long = v["sets"]["up"], v["sets"]["pre"], v["sets"]["long"]
        write("xau-updown-15m-1796337900", up)
        write("xau-updown-15m-1796680800", pre)
        # the listing: each recording by the command that plays it — tapped, that window's timeline
        listed = replay.run_chat(books, [])
        self.assertEqual(listed, replay.listing(replay.recordings(books), True))
        self.assertTrue(listed.startswith("录制的场次（最新的在前）：点一场右边的命令看它的回放"), listed)
        self.assertIn("\n  12-08 06:00  黄金休市 1 档  ", listed)
        self.assertIn(" KB  /replay_1208_0600_gold\n  12-04 06:45  黄金休市 4 档  ", listed)
        self.assertNotIn("xau-updown", listed)
        self.assertEqual(replay.run_chat(books, replay.tapped("/replay_1208_0600_gold").split()), replay.timeline(pre, False, None, True))
        self.assertIn("预发第 1–5 张（5 张，每张 60 份 ≤65¢）：都没碰到卖单", replay.run_chat(books, ["12-08", "06:00"]))
        around = ["12-04", "06:45", "黄金", "--at", "02:35:00"]
        self.assertEqual(replay.run_chat(books, around), replay.run(books, around)[1])
        self.assertIn("卖 64¢×4.12", replay.run_chat(books, around))
        # neither all of a recording nor its raw lines: said, with where they are had — the command line prints them
        no = "聊天里不发 --all / --raw（太长）：在 Cloud Shell 里用 bash deploy/gcp/rt.sh replay 场次 --all\n"
        for words in (["06:45", "--all"], ["--raw", "06:45"], ["--all"], ["--raw"]):
            self.assertEqual(replay.run_as(books, words, True), (2, no), words)
            self.assertEqual(replay.run_chat(books, words), no, words)
        self.assertEqual((replay.run(books, ["06:45", "--all"])[0], replay.run(books, ["06:45", "--raw"])[0]), (0, 0))
        self.assertEqual(replay.run_as(books, ["06:45", "--at", "soon", "--all"], True)[0], 2)
        # what it does not know, and no folder (a state in memory): said as on the command line
        self.assertEqual(replay.run_chat(books, ["白银"]), replay.run(books, ["白银"])[1])
        self.assertIn("不认识“白银”", replay.run_chat(books, ["白银"]))
        self.assertEqual(replay.run_chat(None, []), "这份设置的记录库在内存里，没有录制\n")
        self.assertEqual(replay.run_chat(os.path.join(books, "none"), []), "还没有录制（RULE_RECORD=on 时，服务找到市场后开始录）\n")
        # a timeline cut at MAX_LINES: what to do about the rest, in a chat's words
        write("long", later(long, 1))
        self.assertTrue(replay.run(books, ["12-05", "06:45"])[1].endswith("……还有 20 行（加 --all 看全部，--raw 导出原始记录）\n"))
        self.assertTrue(replay.run_chat(books, ["12-05", "06:45"]).endswith(
            "……还有 20 行（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看：bash deploy/gcp/rt.sh replay 场次 --all）\n"))
        # one longer than a chat takes (CHAT_CHARS): whole lines up to that, and how many were left out
        wide = [long[0]] + [{**line, "asks": [[f"0.{50 + n}", str(1000 + i)] for n in range(12)]} for i, line in enumerate(long[1:])]
        write("wide", later(wide, 2))
        whole = replay.run_as(books, ["12-06", "06:45"], True)[1]
        self.assertGreater(len(whole), replay.CHAT_CHARS + 5_000)
        sent = replay.run_chat(books, ["12-06", "06:45"])
        kept, mark, note = sent.rpartition("……太长，后面 ")
        self.assertTrue(mark and whole.startswith(kept) and kept.endswith("\n"), sent[-300:])
        self.assertLessEqual(len(kept), replay.CHAT_CHARS)
        self.assertGreater(len(kept) + len(whole[len(kept):].split("\n")[0]) + 1, replay.CHAT_CHARS, "as much as fits: not a line more would")
        self.assertEqual(note, f"{whole.count(chr(10)) - kept.count(chr(10))} 行没发（加 --at 时:分:秒 看后面那一段；全部在 Cloud Shell 里看："
                               "bash deploy/gcp/rt.sh replay）\n")
        # a recording too large to read beside the orders (CHAT_MAX_BYTES): left to the command line — one byte less is read
        big = write("big", later(up, 3))
        os.truncate(big, replay.CHAT_MAX_BYTES + 1)
        self.assertEqual(replay.run_as(books, ["12-07", "06:45"], True),
                         (1, "这一场的录制有 64 MB，太大，不在聊天里读：在 Cloud Shell 里看（bash deploy/gcp/rt.sh replay big）\n"))
        self.assertEqual(replay.run_chat(books, ["big"]), replay.run_as(books, ["12-07", "06:45"], True)[1])
        self.assertIn(" KB  /replay_1207_0645_gold\n", replay.run_chat(books, []))
        head = replay.timeline(up, False, None, True).split("\n")[0].replace("12-04 06:45", "12-07 06:45")
        code, text = replay.run_as(books, ["12-07", "06:45"], False)
        self.assertEqual((code, text.split("\n")[0]), (0, head), "the command line reads it")
        os.truncate(big, replay.CHAT_MAX_BYTES)
        code, text = replay.run_as(books, ["12-07", "06:45"], True)
        self.assertEqual((code, text.split("\n")[0]), (0, head))
        os.remove(big)

    def test_the_bot_s_replay_lists_the_recordings_and_plays_the_one_tapped(self) -> None:
        async def go() -> None:
            taker, _api, stream, folder = await recording_taker()
            stream.take(MID, book([("0.55", "30")]))
            await asyncio.gather(*taker.sends)
            await asyncio.sleep(0.01)
            self.assertTrue(taker.recorder.flush(5.0))
            books = os.path.join(folder, "books")
            listed = await taker.command("/replay", "")
            self.assertEqual(listed, replay.run_chat(books, []))
            tap = replay.tap_of(lines_of(folder)[0])
            self.assertEqual(tap, "/replay_1119_0600_gold")
            self.assertIn(f" KB  {tap}\n", listed)
            played = await taker.command(tap, "")
            self.assertEqual(played, replay.run_chat(books, [SLUG]))
            self.assertIn("黄金休市 4 档 买涨 ≤58¢｜对手挂单时刻 11-19 01:00:00｜开场 11-19 06:00\n这一段 00:59:50.000–01:02:00.000（北京时间）", played)
            # with words of its own, as the command line takes them; --all is the command line's alone
            around = await taker.command("/replay", "11-19  06:00 --at 01:00:02")
            self.assertEqual(around, replay.run_chat(books, ["11-19", "06:00", "--at", "01:00:02"]))
            self.assertIn("\n这一段 00:59:52.000–01:02:02.000（北京时间）", around)
            self.assertIn("聊天里不发 --all / --raw", await taker.command("/replay", f"{SLUG} --all"))
            self.assertIn("没有这一场的录制", await taker.command("/replay_0102_0304_gold", ""))
            self.assertIn("｜/review 复盘｜/replay 回放｜/id", await taker.command("/nonsense", ""))
            # in the race's seconds it waits them out, as /status does: a recording is not read beside an order on its way
            taker.quiet_ms = lambda now: 5_000
            asked = asyncio.ensure_future(taker.command("/replay", ""))
            await asyncio.sleep(0.3)
            self.assertFalse(asked.done())
            taker.quiet_ms = lambda now: 0
            self.assertEqual(await asyncio.wait_for(asked, 2), listed)
            # read on a thread of its own: the loop the orders go out on turns meanwhile
            threads = []
            real = replay.run_chat

            def slow(*args):
                threads.append(threading.current_thread() is threading.main_thread())
                time.sleep(0.2)
                return real(*args)
            replay.run_chat = slow
            try:
                asked = asyncio.ensure_future(taker.command("/replay", ""))
                turns = 0
                while not asked.done():
                    await asyncio.sleep(0.01)
                    turns += 1
                self.assertEqual((await asked, threads), (listed, [False]))
                self.assertGreater(turns, 5)
                # one that fails: said, the service none the worse

                def broken(*args):
                    raise RuntimeError("no such luck")
                replay.run_chat = broken
                self.assertEqual(await taker.command("/replay", ""), "回放没做成（内部出错）：在 Cloud Shell 里试 bash deploy/gcp/rt.sh replay")
            finally:
                replay.run_chat = real
            # a state in memory: nothing recorded, said
            bare, *_ = make_taker(START - 3_600_000)
            self.assertEqual(await bare.command("/replay", ""), "这份设置的记录库在内存里，没有录制\n")
            # recording off (RULE_RECORD): what was recorded before is still played
            off, *_ = make_taker(START - 3_600_000, store=Store(os.path.join(folder, "t.sqlite3")), RULE_RECORD="off")
            self.assertIsNone(off.recorder)
            self.assertEqual(await off.command("/replay", ""), listed)
        run(go())

    def test_replay_lists_the_recordings_and_prints_a_window_from_its_file(self) -> None:
        async def go() -> str:
            taker, _api, stream, folder = await recording_taker()
            stream.take(MID, book([("0.55", "30")]))
            await asyncio.gather(*taker.sends)
            await asyncio.sleep(0.01)
            self.assertTrue(taker.recorder.flush(5.0))
            return folder
        books = os.path.join(run(go()), "books")
        code, listed = replay.run(books, [])
        self.assertEqual(code, 0)
        self.assertIn(SLUG, listed)
        self.assertIn("黄金休市 4 档", listed)
        # by its slug: the window's line, the offer as the push brought it, our order and its answer
        code, text = replay.run(books, [SLUG, "--all"])
        self.assertEqual(code, 0, text)
        for part in ("黄金休市 4 档 买涨 ≤58¢", "推送1 盘口 ", "卖 55¢×30｜共 30 份", "我们  发单：50 份 ≤58¢", "我们  应答：已接受"):
            self.assertIn(part, text)
        # its raw lines: as the file has them
        code, lines = replay.run(books, [SLUG, "--all", "--raw"])
        with open(os.path.join(books, f"{SLUG}.jsonl"), encoding="utf-8") as f:
            self.assertEqual((code, lines), (0, f.read()))
        self.assertGreaterEqual(lines.count("\n"), 4)
        # what it does not know, said; no folder (a state in memory), said
        self.assertEqual(replay.run(books, ["03:33"])[0], 1)
        self.assertEqual(replay.run(books, [SLUG, "--at", "soon"])[0], 2)
        self.assertEqual(replay.run(None, [])[0], 1)
        self.assertIn("还没有录制", replay.run(os.path.join(books, "none"), [])[1])
        # a line cut short in the middle of a character (a disk that was full), the next written onto its end: those two are
        # left out, the lines around them read all the same
        torn = os.path.join(books, "torn.jsonl")
        with open(torn, "wb") as f:
            f.write('{"e":"window","t":1,"name":"黄金"}\n'.encode() + '{"e":"book","t":2,"name":"黄'.encode()[:-1]
                    + b'{"e":"seen","t":3}\n{"e":"seen","t":4}\n')
        self.assertEqual([line["t"] for line in replay.read(torn)], [1, 4])
        # (the listing reads a recording's first line whatever follows it — and with a byte in it that is no character)
        with open(os.path.join(books, "bad.jsonl"), "wb") as f:
            f.write(b'{"e":"window","t":1,"name":"\xff' + "金".encode() + b'"}\n')
        heads = {f["stem"]: f["head"].get("name") for f in replay.recordings(books)}
        self.assertEqual((heads["torn"], heads["bad"]), ("黄金", "\ufffd金"))

    def test_the_command_line_reads_replay_s_own_words(self) -> None:
        import contextlib
        import io

        from ruletaker.__main__ import main
        folder = tempfile.mkdtemp(prefix="ruletaker-replay-cli-")
        os.makedirs(os.path.join(folder, "books"))
        with open(VECTORS, encoding="utf-8") as f:
            v = json.load(f)
        with open(os.path.join(folder, "books", "xau-updown-15m-1796337900.jsonl"), "w", encoding="utf-8") as f:
            f.write("".join(written + "\n" for written, _ in v["raw"]["texts"]))
        env = os.path.join(folder, "rt.env")
        with open(env, "w", encoding="utf-8") as f:
            f.write(f"STATE_DB={folder}/s.sqlite3\nRULE_TAKER=off\n")
        case = next(c for c in v["cases"] if c["name"] == "the makers' moment")
        for argv in (["replay", "--env", env, "12-04", "06:45", "黄金"], ["--env", env, "replay", "06:45"], [f"--env={env}", "replay", "06:45"]):
            out = io.StringIO()
            with contextlib.redirect_stdout(out):
                self.assertEqual(main(argv), 0, argv)
            self.assertEqual(out.getvalue(), case["text"], argv)
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["replay", "--env", env, "06:45", "--raw", "--all"]), 0)
        self.assertEqual(out.getvalue(), v["raw"]["cases"][1]["text"])
        # the listing: the newest window first
        with open(os.path.join(folder, "books", "a-day-before.jsonl"), "w", encoding="utf-8") as f:
            f.write(json.dumps({**v["raw"]["texts"][0][1], "start": v["raw"]["texts"][0][1]["start"] - 86_400_000}) + "\n")
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["replay", "--env", env]), 0)
        self.assertIn("xau-updown-15m-1796337900", out.getvalue())
        self.assertLess(out.getvalue().index("xau-updown-15m-1796337900"), out.getvalue().index("a-day-before"))
        # everything after ``replay`` is its own to read (another command's name too); before it, nothing is
        out = io.StringIO()
        with contextlib.redirect_stdout(out):
            self.assertEqual(main(["replay", "--env", env, "06:45", "run"]), 1)
        self.assertIn("不认识“run”", out.getvalue())
        with self.assertRaises(SystemExit), contextlib.redirect_stderr(io.StringIO()):
            main(["06:45", "replay", "--env", env])
        # its reader gone before it wrote (rt.sh replay … | head): no complaint, and the command still succeeded
        import subprocess
        import sys
        root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
        child = subprocess.Popen([sys.executable, "-m", "ruletaker", "replay", "--env", env, "06:45", "--all"], cwd=root,
                                 stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        child.stdout.close()
        complaint = child.stderr.read().decode()
        child.stderr.close()
        self.assertEqual((child.wait(timeout=60), complaint), (0, ""))


if __name__ == "__main__":
    unittest.main()
