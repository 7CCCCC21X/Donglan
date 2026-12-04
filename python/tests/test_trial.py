"""The small live trial (/trial): held to the vector the Rust version is held to (tests/vectors/trial.json: what a run keeps and
tells, the refusals, the reports, the small parts), its orders and requests, its ways in, one at a time, its clock and its wait
for the key's budget — and what it stands on: the wallet's events, a market order's body, a refusal's name, the orders' list."""
from __future__ import annotations

import asyncio
import json
import os
import time
import unittest
from decimal import Decimal as D

from fakes import FAKE_ADDRESS, KEY, TOKEN_UP, WEI, Clock, WalletFeed, make_taker, market_of, run
from ruletaker import VERSION
from ruletaker import http as nethttp
from ruletaker import taker as T
from ruletaker import trial as R
from ruletaker.notify import button_command, needs_yes, under_way
from ruletaker.predict import ORDERS_PAGE, PredictApi, PredictPacer
from ruletaker.status import StatusServer
from ruletaker.stream import WALLET_TOPIC, BookStream, wallet_frame
from ruletaker.util import DAY_MS, RemoteError, http_error_code, stamp_ms
from ruletaker.wallet import MAX_SALT, SKIP_RESERVED, ZERO_ADDRESS, Wallet, keccak, market_body

VECTORS = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "tests", "vectors", "trial.json")
START = 1_795_039_200_000   # 2026-11-19 06:00 Beijing: gold's first shut window (a window the taker follows)
BEGAN = START - 3_600_000   # the BTC quarter hour the trial runs in began then
MID = "77001"
BOOK = ([(D("0.48"), D("10"))], [(D("0.50"), D("10"))])
TRIAL_RUNS = ["plain", "reserved_buy", "refused", "lost", "lost_unread", "lost_silent", "rests", "rests_noop", "rests_silent",
              "rests_remove_down", "rests_unread", "rests_flaky", "burst_half_lost", "burst_refused", "cent_fill", "bare", "feed_late",
              "paused_at_once", "paused_midway", "paused_at_the_end", "buy_cancelled", "buy_unread", "buy_matches_down",
              "buy_matches_late", "buy_at_the_top", "buy_rests", "buy_no_book", "buy_no_asks"]
TRIAL_LASTS = ["none", "after_a_run", "newest_of_two", "same_moment", "cut_short", "trialing", "whatever_the_taker_does"]
TRIAL_GATES = ["usage", "busy_now", "busy_soon", "stopping", "cooling", "testing", "speeding", "trialing", "no_wallet", "switch_off",
               "paused", "late", "sign_in", "no_market", "market_error", "details_error", "not_open", "no_up", "book_error", "no_asks",
               "low_ask", "no_balance", "poor", "poor_buy", "test_while_trialing", "speed_while_trialing"]


def vectors() -> dict:
    with open(VECTORS, encoding="utf-8") as f:
        return json.load(f)


def strict(value) -> str:
    """A value as strictly as the Rust version compares one: 50 is not 50.0, a missing field is not a null."""
    return json.dumps(value, sort_keys=True, ensure_ascii=False)


def ours(found: dict) -> dict:
    """A record of the vector's (the Rust version's) as this version keeps it: its own version in it."""
    return {**found, "version": VERSION}


def our_lines(case: dict) -> list:
    """… and what it tells of it: its own version in the first line."""
    theirs = case["found"]["version"]
    assert f"（版本 {theirs}）" in case["lines"][0]
    return [case["lines"][0].replace(f"（版本 {theirs}）", f"（版本 {VERSION}）"), *case["lines"][1:]]


def trial_rig(**env: str):
    """A taker two minutes into a BTC quarter hour: that market listed with a speed bump, its book 48¢ / 50¢, every request 40 ms,
    the wallet's events on a test's feed."""
    taker, api, chain, stream, clock = make_taker(BEGAN + 120_000, **env)
    slug = f"btc-updown-15m-{BEGAN // 1000}"
    api.categories[slug] = MID
    api.markets[MID] = {**market_of(MID, slug, BEGAN), "question": "BTC Up or Down - 15 minute",
                        "speedBump": {"delayMs": 250, "isRemovalLocked": True}}
    api.books[MID] = BOOK
    api.trip_ms = 40
    api.key_limits = "ratelimit-limit: 500; ratelimit-remaining: 480"
    api.feed = stream.fake_feed = WalletFeed.detached("ok")
    return taker, api, chain, stream, clock


def trial_run(name: str):
    """The trial's runs, by name: (the taker made ready for it, what is asked: "" or "buy")."""
    rig = trial_rig()
    taker, api, _, stream, _ = rig
    args = ""

    def as_it_leaves(n: int, then) -> None:
        """``then`` done as the n-th order is about to leave."""
        leaving: list[int] = []

        async def pre_send() -> None:
            leaving.append(1)
            if len(leaving) == n:
                then()
        api.pre_send = pre_send

    def pause_at(n: int) -> None:
        """The operator pauses as the n-th order is about to leave."""
        as_it_leaves(n, lambda: setattr(taker, "paused", "手动暂停"))
    if name == "plain":
        pass
    elif name == "reserved_buy":
        # the balance held for an order on its way; the purchase matched at the ask, under its cap
        api.reserve, api.market_ask, api.exec_price, args = True, WEI // 2, WEI // 2, "buy"
    elif name == "refused":
        api.create_error = RemoteError(f"HTTP 400: Market orders are disabled (maker {FAKE_ADDRESS})", 0, "create_order_market_orders_disabled")
    elif name == "lost":
        api.lose_answer = True
    elif name in ("lost_unread", "lost_silent"):
        # … and no read of it answered: its events alone say what became of it — or, with none, nothing is known of it, not
        # even the id to withdraw it by
        api.lose_answer = True
        api.order_reads.extend(["timeout"] * 10)
        if name == "lost_silent":
            api.feed = None
    elif name == "rests":
        api.market_rests = True
    elif name in ("rests_noop", "rests_silent", "rests_remove_down"):
        # the order left open, and its cancel answered as nothing to do, without naming it, not at all
        api.market_rests = True
        if name == "rests_remove_down":
            api.fail.add("remove")
        else:
            api.remove_mode = name.removeprefix("rests_")
    elif name == "rests_unread":
        # the order left open and no read of it answered: withdrawn by the id its own answer gave
        api.market_rests = True
        api.order_reads.extend(["timeout"] * 10)
    elif name == "rests_flaky":
        # the order left open: read once, then Predict knows nothing of it, then a read fails — its fields are those of the
        # read that knew it, its last word the last one Predict gave
        api.market_rests = True
        api.order_reads.extend(["", "missing", "timeout"] + ["missing"] * 7)
    elif name == "burst_half_lost":
        # every order left open, a cancel answered as nothing to do: the steps go on. From the first burst's fifth order on the
        # answers are lost and no read of those orders is answered: they have no id to withdraw them by
        api.market_rests, api.remove_mode = True, "noop"
        api.order_reads.extend([""] * 14 + ["timeout"] * 6)
        as_it_leaves(6, lambda: setattr(api, "lose_answer", True))
    elif name == "burst_refused":
        # the market's matching closes after the first order: every order of the bursts is refused, and both are sent
        as_it_leaves(2, lambda: setattr(api, "market_closed", True))
    elif name == "cent_fill":
        api.market_ask = WEI // 100
    elif name == "bare":
        # no events, no bids, a market that names no speed bump, no rate-limit headers; Predict slow to show a new order, its
        # lists unreadable
        stream.fake_feed = api.feed = None
        api.books[MID] = ([], BOOK[1])
        del api.markets[MID]["speedBump"]
        api.markets[MID]["question"] = ""
        api.key_limits = ""
        api.order_reads.append("missing")
        api.fail.add("list")
    elif name == "feed_late":
        # the events' subscription not answered within the wait (a test's: 50 ms)
        stream.fake_feed, api.feed, taker.feed_wait_s = WalletFeed.detached(""), None, 0.05
    elif name == "paused_at_once":
        pause_at(1)
    elif name == "paused_midway":
        pause_at(4)
    elif name == "paused_at_the_end":
        pause_at(15)  # (in the last step: nothing is left undone)
    elif name == "buy_cancelled":
        args = "buy"  # (nothing to match within its cap)
    elif name == "buy_unread":
        # (an ask that is no whole number of cents as the machine counts: 0.57 × 100 = 56.99999999999999)
        api.books[MID] = ([(D("0.55"), D("10"))], [(D("0.57"), D("10"))])
        api.market_ask, api.match_mode, args = 57 * WEI // 100, "none", "buy"
    elif name == "buy_matches_down":
        api.market_ask, api.match_mode, args = WEI // 2, "error", "buy"
    elif name == "buy_matches_late":
        # the match records: a read that fails, one with nothing yet, then the fills — Predict matched it at its own cap, not
        # at the 50¢ ask
        api.market_ask, args = 52 * WEI // 100, "buy"
        api.match_script.extend(["error", "none"])
    elif name == "buy_at_the_top":
        # an ask near the top: the cap is 99¢ and no higher
        api.books[MID] = ([(D("0.97"), D("10"))], [(D("0.98"), D("10"))])
        api.market_ask = api.exec_price = 98 * WEI // 100
        args = "buy"
    elif name == "buy_rests":
        # the purchase left open (the cent orders before it were not): withdrawn
        as_it_leaves(22, lambda: setattr(api, "market_rests", True))
        args = "buy"
    elif name == "buy_no_book":
        api.book_script.extend([BOOK, "error"])
        args = "buy"
    elif name == "buy_no_asks":
        api.book_script.extend([BOOK, (BOOK[0], [])])
        args = "buy"
    else:
        raise KeyError(name)
    return rig, args


async def trial_done(name: str):
    """A run done: (what the operator is told, the record kept — without its copy of the lines, the rig)."""
    rig, args = trial_run(name)
    taker = rig[0]
    text = await R.trial(taker, args)
    kept = [v for _, v in taker.store.items("trial:")]
    assert len(kept) == 1, f"{name}: {text}"
    found = dict(kept[0])
    assert found.pop("lines") == text.split("\n"), f"{name}: the lines kept are the lines told"
    return text, found, rig


async def trial_gate(name: str) -> str:
    """The trial's refusals, by name: what the operator is told when it does not start."""
    taker, api, _, _, clock = trial_rig(**({"LIVE_TRADING_ALLOWED": "off"} if name == "switch_off" else {}))
    args = ""
    if name == "usage":
        args = "sell"
    elif name == "busy_now":
        taker.fast = True
    elif name == "busy_soon":
        # a window the taker follows comes up: its near stretch begins in 100 s
        clock.ms = BEGAN
        taker.plan(BEGAN)
        clock.ms = START - T.NEAR_MS - 100_000
    elif name == "stopping":
        taker.stop.set()
    elif name == "cooling":
        api.main_until = time.monotonic() + 20.0
    elif name == "testing":
        taker.testing = True
    elif name == "speeding":
        taker.speeding = True
    elif name in ("trialing", "test_while_trialing", "speed_while_trialing"):
        taker.trialing = True
    elif name == "no_wallet":
        taker.wallet = None
    elif name == "paused":
        taker.paused = "手动暂停"
    elif name == "late":
        clock.ms = BEGAN + 900_000 - 179_999
    elif name == "sign_in":
        api.auth_error = "HTTP 401: invalid signature"
    elif name == "no_market":
        api.categories.clear()
    elif name == "market_error":
        api.fail.add("category")
    elif name == "details_error":
        api.fail.add("market")
    elif name == "not_open":
        api.markets[MID]["tradingStatus"] = "MATCHING_NOT_ENABLED"
    elif name == "no_up":
        api.markets[MID]["outcomes"] = [{"name": "Up", "indexSet": 1, "onChainId": TOKEN_UP}]
    elif name == "book_error":
        api.fail.add("book")
    elif name == "no_asks":
        api.books[MID] = (BOOK[0], [])
    elif name == "low_ask":
        api.books[MID] = ([], [(D("0.09"), D("10"))])
    elif name == "no_balance":
        taker.usdt = None
    elif name == "poor":
        taker.usdt = 99 * WEI // 100
    elif name == "poor_buy":
        taker.usdt, args = 101 * WEI // 100, "buy"
    elif name != "switch_off":
        raise KeyError(name)
    if name == "test_while_trialing":
        text = await taker.order_test()
    elif name == "speed_while_trialing":
        text = await taker.speed_test("")
    else:
        text = await R.trial(taker, args)
    assert api.created == [], f"{name}: an order went out all the same"
    assert not list(taker.store.items("trial:")), name
    # (a trial that did not begin leaves no mark; one under way keeps its own)
    assert taker.trialing == (name in ("trialing", "test_while_trialing", "speed_while_trialing")), f"{name}: the mark"
    return text


async def trial_last(name: str) -> str:
    """The last trial asked for again (/trial last), by name: what the operator is told."""
    def told(at: int, word: str) -> dict:
        return {"at": at, "steps": [], "lines": [f"🧪 {word}", "第二行"]}
    ran = None
    if name == "after_a_run":
        ran, _, (taker, api, *_) = await trial_done("plain")
    else:
        taker, api, *_ = trial_rig(**({"LIVE_TRADING_ALLOWED": "off"} if name == "whatever_the_taker_does" else {}))
    if name == "newest_of_two":
        # (the newest by the moment it began: not by its key's spelling, not the one written last)
        taker.store.put("trial:1000", told(1000, "后一次"))
        taker.store.put("trial:999", told(999, "前一次"))
    elif name == "same_moment":
        # (records no trial writes — one moment under three keys: the greatest key's, the same in both versions)
        for key in ("trial:b", "trial:c", "trial:a"):
            taker.store.put(key, told(7, key))
    elif name == "cut_short":
        # the service stopped after the trial's first step: its record holds what was found by then, and no report
        _, found, _ = await trial_done("plain")
        taker.store.put("trial:1", {**found, "steps": found["steps"][:1]})
    elif name == "trialing":
        taker.store.put("trial:1000", told(1000, "上一次"))
        taker.trialing = True
    elif name == "whatever_the_taker_does":
        # in a race, paused, stopping, the key cooling, a test and a measurement under way, the hard switch off
        api.main_until = time.monotonic() + 20.0
        taker.store.put("trial:1000", told(1000, "上一次"))
        taker.fast = taker.testing = taker.speeding = True
        taker.paused = "手动暂停"
        taker.stop.set()
    elif name not in ("none", "after_a_run"):
        raise KeyError(name)
    sent, kept = len(api.created), len(list(taker.store.items("trial:")))
    text = await R.trial(taker, " Last ")
    assert ran is None or text == ran, f"{name}: the run's own words"
    assert len(api.created) == sent, f"{name}: it sends nothing"
    assert len(list(taker.store.items("trial:"))) == kept, f"{name}: it keeps nothing new"
    assert taker.trialing == (name == "trialing"), f"{name}: the mark is as it was"
    return text


class VectorTest(unittest.TestCase):
    """tests/vectors/trial.json, made by the Rust version (cargo test write_the_trial_s_vector -- --ignored): this version does
    the same, to the letter — but for the version it names."""

    def test_the_trial_does_what_its_vector_says(self) -> None:
        async def go() -> None:
            v = vectors()
            self.assertEqual([case["name"] for case in v["runs"]], TRIAL_RUNS)
            for case in v["runs"]:
                name = case["name"]
                text, found, (taker, api, _, stream, _) = await trial_done(name)
                self.assertEqual(strict(found), strict(ours(case["found"])), f"{name}: what is kept")
                self.assertEqual(text.split("\n"), our_lines(case), f"{name}: what is told")
                # (what is told is made of what is kept, and of nothing else)
                self.assertEqual(R.trial_report(ours(case["found"])), our_lines(case), name)
                # nothing of the account in what the operator is told: no hash, no address, no order id, no token
                self.assertEqual(R.scrub(text), text, name)
                self.assertTrue(api.jwt and api.jwt not in text, name)
                self.assertEqual(stream.feed_tokens, [api.jwt], f"{name}: the events asked for with the sign-in's token")
                # (an order of the run's is at Predict to look for — but in the runs where none got there)
                self.assertTrue(api.orders or name in ("refused", "paused_at_once"), name)
                for digest, row in api.orders.items():
                    self.assertTrue(digest not in text and row["id"] not in text, f"{name}: {row['id']}")
                # … and no address, no token in what is kept
                kept = strict(found).lower()
                for secret in (FAKE_ADDRESS, taker.wallet.signer, taker.wallet.maker, api.jwt):
                    self.assertNotIn(secret.lower(), kept, name)
                self.assertFalse(taker.trialing or taker.testing or taker.speeding, f"{name}: the mark is off")
        run(go())

    def test_the_trial_s_refusals_are_the_vector_s(self) -> None:
        async def go() -> None:
            gates = vectors()["gates"]
            self.assertEqual(list(gates), TRIAL_GATES)
            for name in TRIAL_GATES:
                self.assertEqual(await trial_gate(name), gates[name], name)
        run(go())

    def test_the_last_trial_is_told_again_as_the_vector_says(self) -> None:
        async def go() -> None:
            v = vectors()
            lasts, plain = v["lasts"], our_lines(v["runs"][0])
            theirs = v["runs"][0]["found"]["version"]
            self.assertEqual(list(lasts), TRIAL_LASTS)
            for name in TRIAL_LASTS:
                # (a report holds the version that made it: this one's)
                want = lasts[name].replace(f"（版本 {theirs}）", f"（版本 {VERSION}）")
                self.assertEqual(await trial_last(name), want, name)
            # (the vector is the Rust version's own work: what it must say is said here)
            self.assertEqual(lasts["none"], "还没有做过小单实测（结果保留 90 天）：发 /trial 做一次")
            self.assertEqual(await trial_last("after_a_run"), "\n".join(plain))
            self.assertEqual(lasts["newest_of_two"], "🧪 后一次\n第二行")
            self.assertEqual(lasts["same_moment"], "🧪 trial:c\n第二行")
            self.assertEqual(lasts["trialing"], "⏳ 小单实测正在进行，等它的结果")
            self.assertEqual(lasts["whatever_the_taker_does"], "🧪 上一次\n第二行")
            # cut short: the head and the first step as the whole run told them, no other step, then that it was cut short
            cut = (await trial_last("cut_short")).split("\n")
            b = next(i for i, line in enumerate(plain) if line.startswith("【B】"))
            self.assertEqual(cut[:b], plain[:b])
            self.assertFalse([line for line in cut if line.startswith(("【B】", "【C】"))])
            self.assertEqual(cut[-1], "⚠️ 这一次没做完就中断了（服务中途停了或重启了）：上面是当时已经查到的部分")
            self.assertEqual(len([line for line in cut if line.startswith("⚠️ 这一次没做完")]), 1)
        run(go())

    def test_the_trial_s_reports_and_small_parts_are_the_vector_s(self) -> None:
        v = vectors()
        self.assertEqual(len(v["reports"]), 19)
        for case in v["reports"]:
            self.assertEqual(R.trial_report(ours(case["found"])), our_lines(case), case["name"])
        def read_into(x: dict) -> dict:
            """An order after a read's word is written onto it, and whether Predict knew it."""
            order = dict(x["order"])
            return {"known": R._read_into(order, x["word"]), "order": order}
        parts = {
            "scrub": R.scrub, "plain": R.plain, "stamp_ms": stamp_ms, "field_names": R.field_names, "event_note": R.event_note,
            "events_of": lambda x: R.events_of([(e[0], e[1]) for e in x["events"]], x["hash"], x["id"], x["sent"]),
            "bump_of": R.bump_of, "middle": R.middle, "matched": R.matched, "over": R.over, "read_into": read_into,
        }
        self.assertEqual(len(v["units"]), 120)
        self.assertEqual({what for what, _, _ in v["units"]}, set(parts))
        for what, given, want in v["units"]:
            self.assertEqual(strict(parts[what](given)), strict(want), f"{what}: {given}")


class TrialTest(unittest.TestCase):
    def test_the_trial_s_orders_and_requests(self) -> None:
        async def go() -> None:
            _, found, (taker, api, *_) = await trial_done("reserved_buy")
            bodies = api.created
            orders = [o for step in found["steps"] for o in step["orders"]]
            self.assertEqual((len(bodies), len(orders)), (22, 22))
            salts = set()
            for n, (body, kept) in enumerate(zip(bodies, orders)):
                data, order = body["data"], body["data"]["order"]
                # a MARKET buy of Up that may pay its price and no more, the whole of it or nothing held back
                self.assertEqual((data["strategy"], data["slippageBps"], data["isMinAmountOut"]), ("MARKET", "0", False), n)
                self.assertEqual((order["side"], order["tokenId"]), (0, TOKEN_UP), n)
                # a dollar at a cent a share; the purchase (the last one) capped 2¢ above the 50¢ ask, the fewest shares that
                # cost a dollar
                price, pays, shares = (WEI // 100, WEI, 100 * WEI) if n < 21 else (52 * WEI // 100, 10_036 * WEI // 10_000, 193 * WEI // 100)
                self.assertEqual((int(data["pricePerShare"]), int(order["makerAmount"]), int(order["takerAmount"])), (price, pays, shares), n)
                # the balance held for the orders on their way is skipped in step C alone
                self.assertEqual(data.get("reservedBalancePolicy"), SKIP_RESERVED if 11 <= n < 21 else None, n)
                # signed to expire five minutes after it is handed over; a salt of its own, the same on every run of this moment
                self.assertEqual(order["expiration"], str((found["at"] + kept["sent"]) // 1000 + 300), n)
                salt = int.from_bytes(keccak(f"trial|{found['at']}|{n}".encode())[:8], "big") % MAX_SALT
                self.assertEqual(order["salt"], str(salt), n)
                self.assertNotIn(salt, salts, n)
                salts.add(salt)
                self.assertEqual(order["hash"].lower(), kept["hash"], n)
            # what is asked of Predict, in its order: the sign-in, the market, its book; A — the order, its word by its hash
            # until it is final, its lists; B and C — ten orders, then the word of each one taken; D — the book, the order, its
            # word, its fills
            names = {"auth": "a", "create": "P", "market": "m", "book": "b", "matches": "x", "order": "r"}
            calls = "".join(f"[{c[1]}]" if c[0] == "list" else "c" if c[:1] == ("GET",) and c[1].startswith("/categories/btc-updown-15m-")
                            else names.get(c[0], f"<{c}>") for c in api.calls)
            self.assertEqual(calls, "acmb" + "Pr[OPEN]rr[CANCELLED]" + "PPPPPPPPPPrr" + "PPPPPPPPPPrrrrrrrrrr" + "bPrrrx")
            # every order judged once more as its bytes left, by the trial's own check
            self.assertEqual(taker.before_send("trial:0xabc"), "")
            taker.paused = "手动暂停"
            self.assertIn("小单实测也不做", taker.before_send("TRIAL:0xabc"))
            self.assertIn("再 /trial", taker.before_send("trial:0xabc"))
            self.assertIn("挂单测试也不做", taker.before_send("test:0xabc"))
        run(go())

    def test_the_trial_is_asked_for_from_the_console_the_script_and_telegram(self) -> None:
        async def go() -> None:
            taker, api, *_ = trial_rig()
            # "sell" is no trial: how to ask, by every way in
            self.assertEqual(await taker.control("trial", "sell"), R.TRIAL_USAGE)
            self.assertEqual(await taker.command("/trial", "sell"), R.TRIAL_USAGE)
            server = StatusServer(taker, "127.0.0.1", 0, key="")
            status, _, body = await server.route("POST", "/api/control", {}, {"x-rt": "1"}, b'{"action":"trial","arg":"sell"}')
            self.assertEqual((status, json.loads(body)), (200, {"ok": True, "message": R.TRIAL_USAGE}))
            self.assertIn("/trial 小单实测", await taker.command("/help", ""))
            self.assertEqual(api.created, [])
            # asked for with nothing more: the 21 cent orders; with "buy" (in any case): the purchase too
            status, _, body = await server.route("POST", "/api/control", {}, {"x-rt": "1"}, b'{"action":"trial"}')
            said = json.loads(body)["message"]
            self.assertTrue("🧪 小单实测" in said and "【D】" not in said, said)
            self.assertEqual(len(api.created), 21)
            taker, api, *_ = trial_rig()
            said = await taker.command("/trial", " BUY ")
            self.assertTrue(said.startswith("🧪 小单实测") and "【D】真实买入" in said, said)
            self.assertEqual(len(api.created), 22)
            taker, api, *_ = trial_rig()
            told = await taker.control("trial", "buy")
            self.assertIn("【D】真实买入", told)
            # "last": that one's result again, by every way in — and nothing more is sent
            sent = len(api.created)
            self.assertEqual(await taker.control("trial", "last"), told)
            self.assertEqual(await taker.command("/trial", "LAST"), told)
            server = StatusServer(taker, "127.0.0.1", 0, key="")
            status, _, body = await server.route("POST", "/api/control", {}, {"x-rt": "1"}, b'{"action":"trial","arg":"last"}')
            self.assertEqual((status, json.loads(body)), (200, {"ok": True, "message": told}))
            self.assertEqual(len(api.created), sent)
            # Telegram: a trial that sends orders says at once that it is under way; one asked for the last result, or
            # mistyped, is answered and no more
            from ruletaker.notify import UNDER_WAY, Telegram

            async def handler(command: str, args: str) -> str:
                return f"答复 {command}[{args}]"
            texts: list[str] = []
            tg = Telegram("", (), admin=42, commands=True, handler=handler, command_token="CMD")
            tg.reply = lambda text, chat: texts.append(text)
            for args in ("last", "", "Buy", "sell"):
                await tg.answer("/trial", args, (42, 0))
            notice = "🧪 小单实测中（约 21 张 $1 的市价买单，每张最高 1¢，不会成交；/trial buy 另外真实买入约 $1），约半分钟后发来结果…"
            self.assertEqual(UNDER_WAY["/trial"], notice)
            self.assertEqual(texts, ["答复 /trial[last]", notice, "答复 /trial[]", notice, "答复 /trial[Buy]", "答复 /trial[sell]"])
            # Telegram: typed (no button for it, no "yes" to ask), and said at once to be under way
            for args in ("", "buy", " BUY "):
                self.assertTrue(under_way("/trial", args).startswith("🧪 小单实测中"), args)
            # (nothing is under way when it only shows the last one's result again, or does not know the word)
            for args in ("last", " Last ", "sell", "buy now"):
                self.assertEqual(under_way("/trial", args), "", args)
            self.assertFalse(button_command("/trial") or button_command("/trial buy") or needs_yes("/trial"))
            # (the others say so whatever comes after them)
            self.assertTrue(under_way("/check", "x").startswith("🔎") and under_way("/test", "last").startswith("🧪 挂单测试中"))
            self.assertTrue(under_way("/speed", "last").startswith("📶"))
            self.assertEqual(under_way("/pause", ""), "")
        run(go())

    def test_one_trial_at_a_time_and_a_burst_s_orders_are_out_together(self) -> None:
        async def go() -> None:
            taker, api, *_ = trial_rig()
            # every order's request really waits: a new connection's handshake, then Predict's answer
            api.connect_delay, api.create_delay = 0.01, 0.02
            first = asyncio.ensure_future(R.trial(taker, ""))
            while not api.created:
                await asyncio.sleep(0.001)
            self.assertTrue(taker.trialing)
            # asked again meanwhile: told to wait, and the one under way keeps its mark; no order test, no speed test beside it
            again = await R.trial(taker, "")
            self.assertIn("小单实测正在进行，等它的结果", again)
            self.assertTrue(taker.trialing)
            self.assertIn("小单实测正在进行", await taker.order_test())
            self.assertIn("小单实测正在进行", await taker.speed_test(""))
            self.assertFalse(taker.testing or taker.speeding)
            text = await first
            self.assertFalse(taker.trialing, text)
            found = [v for _, v in taker.store.items("trial:")]
            steps = found[0]["steps"]
            self.assertEqual((len(found), len(steps), len(api.created)), (1, 3, 21))
            for step in steps[1:]:
                orders = step["orders"]
                sent = [o["sent"] for o in orders]
                self.assertEqual(sent, [sent[0] + 50 * k for k in range(10)], "one every 50 ms")
                for k, o in enumerate(orders):
                    self.assertEqual((o["result"], o["final"], o["connect"]), ("ok", "CANCELLED", 10), f"{k}: {o}")
                    # (its answer came after the last of them was handed over: none waited for another's)
                    self.assertGreater(o["sent"] + o["ms"], sent[9], f"{k}: {o}")
            self.assertTrue("新建连接 10 次" in text and "新建连接 10 ms" in text, text)
        run(go())

    def test_a_trial_that_fails_takes_its_mark_off(self) -> None:
        async def go() -> None:
            taker, api, *_ = trial_rig()

            async def broken() -> None:
                raise RuntimeError("boom")
            api.ensure_auth = broken
            self.assertEqual(await R.trial(taker, ""), "❌ Predict 登录失败：boom")
            self.assertFalse(taker.trialing)
            # … and one cut short by anything at all
            taker.test_gate_for = None
            with self.assertRaises(TypeError):
                await R.trial(taker, "")
            self.assertFalse(taker.trialing)
        run(go())

    def test_what_a_trial_has_found_is_kept_before_its_next_step(self) -> None:
        async def go() -> None:
            (taker, api, *_), args = trial_run("buy_cancelled")
            # what is kept, as it is when it is kept (the record itself goes on changing) …
            puts: list = []
            real_put = taker.store.put

            def put(key: str, value) -> None:
                if key.startswith("trial:"):
                    puts.append(json.loads(json.dumps(value)))
                real_put(key, value)
            taker.store.put = put
            # … and, as each order is about to leave, the steps kept so far (-1: nothing kept yet), with the report or not
            seen: list = []

            async def pre_send() -> None:
                seen.append((len(puts[-1]["steps"]), "lines" in puts[-1]) if puts else (-1, False))
            api.pre_send = pre_send
            text = await R.trial(taker, args)
            # nothing before the first order; step A before the first burst, both before the second, all three before the purchase
            self.assertEqual(seen, [(-1, False)] + [(1, False)] * 10 + [(2, False)] * 10 + [(3, False)])
            # … and at the end the purchase too, with what was told
            self.assertEqual([(len(f["steps"]), f.get("lines")) for f in puts],
                             [(1, None), (2, None), (3, None), (4, None), (4, text.split("\n"))])
            found = [v for _, v in taker.store.items("trial:")]
            self.assertEqual((len(found), strict(found[0])), (1, strict(puts[-1])))
        run(go())

    def test_the_trial_waits_for_the_wallet_s_events_and_lets_go_of_them_however_it_ends(self) -> None:
        async def go() -> None:
            told = {case["name"]: our_lines(case) for case in vectors()["runs"]}

            async def until(done) -> bool:
                began = time.monotonic()
                while not done() and time.monotonic() - began < 5.0:
                    await asyncio.sleep(0.005)
                return done()
            # done to its end; stopped by a pause after its first step; let go of (the service stopping) in the middle of an
            # order's request, and while the subscription is still waited for
            for name in ("plain", "paused_midway", "cut", "cut_early"):
                (taker, api, _, stream, _), args = trial_run(name if name in told else "plain")
                # Predict's side: the subscription taken a moment after it is asked for (the last time: never), the connection kept
                ws = FakeWs()
                if name != "cut_early":
                    asyncio.get_running_loop().call_later(0.05, ws.inbox.put_nowait, json.dumps({"type": "R", "requestId": 1, "success": True}))

                async def connect(url: str, headers: dict, ws=ws):
                    return ws
                api.feed = stream.fake_feed = feed = WalletFeed.open(connect, "wss://x/ws", {}, "tok.en")
                if name in ("cut", "cut_early"):
                    api.create_delay, taker.feed_wait_s = 30.0, 30.0
                    task = asyncio.ensure_future(R.trial(taker, ""))
                    if name == "cut":
                        self.assertTrue(await until(lambda api=api: bool(api.created)))
                        self.assertTrue(taker.trialing and feed.ok() and not ws.closed)
                    else:
                        self.assertTrue(await until(lambda stream=stream, ws=ws: bool(stream.feed_tokens and ws.sent)))
                        await asyncio.sleep(0.1)
                        self.assertTrue(taker.trialing and not feed.state and not ws.closed and not task.done())
                    task.cancel()
                    with self.assertRaises(asyncio.CancelledError):
                        await task
                    self.assertFalse(taker.trialing)
                    self.assertEqual(len(api.created), 1 if name == "cut" else 0, name)
                else:
                    # (subscribed a moment after it was asked for: waited for — the run is the one made with the events at hand)
                    text = await R.trial(taker, args)
                    self.assertEqual(text.split("\n"), told[name], name)
                self.assertTrue(await until(lambda ws=ws: ws.closed), f"{name}: the connection is let go of")
                self.assertIsNone(feed.task, name)
        run(go())

    def test_an_order_s_word_as_predict_gives_it(self) -> None:
        async def go() -> None:
            _, api, *_ = trial_rig()
            # its status in capitals however Predict writes it, its fills in shares, its id as text
            row = {"id": 7, "status": "cancelled", "amountFilled": "1500000000000000000", "order": {"hash": "0xabc"}}
            api.orders["0xabc"] = row
            self.assertEqual(await R.word(api, "0xabc"),
                             {"status": "CANCELLED", "filled": 1.5, "error": "", "fields": R.field_names(row), "id": "7"})
            # an order Predict knows nothing of; a read that fails
            self.assertEqual(await R.word(api, "0xnone"), {"status": "查不到", "filled": 0.0, "error": "", "fields": "", "id": ""})
            api.order_reads.append("timeout")
            self.assertEqual(await R.word(api, "0xabc"),
                             {"status": "失败", "filled": 0.0, "error": "网络错误 (TimeoutError: timed out)", "fields": "", "id": ""})
        run(go())

    def test_an_order_that_cannot_be_made_stops_the_trial_and_says_why(self) -> None:
        async def go() -> None:
            taker, api, *_ = trial_rig()
            cent, R.TRIAL_CENT = R.TRIAL_CENT, 0.0
            try:
                text = await R.trial(taker, "")
            finally:
                R.TRIAL_CENT = cent
            self.assertIn("⛔ 后面的步骤没做：测试单做不出来（价格必须大于 0）", text.split("\n"))
            found = [v for _, v in taker.store.items("trial:")]
            self.assertEqual((len(found), found[0]["steps"], found[0]["stopped"], api.created), (1, [], "测试单做不出来（价格必须大于 0）", []))
            self.assertFalse(taker.trialing)
        run(go())

    def test_a_step_waits_for_the_key_s_budget_and_no_longer_than_it_may(self) -> None:
        async def go() -> None:
            class Paced:
                def __init__(self, per_min: float) -> None:
                    self.pacer = PredictPacer(per_min)
            # no pace kept (nothing in hand, and nothing to wait for); a full burst in hand: off at once
            unpaced, full = Paced(0), Paced(6000)
            full.pacer.tokens = PredictPacer.BURST
            began = time.monotonic()
            await R.budget_wait(unpaced, 5.0)
            await R.budget_wait(full, 5.0)
            self.assertLess(time.monotonic() - began, 1.0)
            # an empty one filled at 100 a second: the 80 ms a burst takes
            api = Paced(6000)
            self.assertEqual(api.pacer.tokens, 0.0)
            began = time.monotonic()
            await R.budget_wait(api, 5.0)
            took = time.monotonic() - began
            self.assertTrue(0.06 <= took < 2.0, took)
            self.assertGreaterEqual(api.pacer.tokens, PredictPacer.BURST - 0.02)
            # one that would take 80 s: the step goes on after what it may wait
            api = Paced(6)
            began = time.monotonic()
            await R.budget_wait(api, 0.05)
            took = time.monotonic() - began
            self.assertTrue(0.04 <= took < 2.0, took)
            self.assertLess(api.pacer.tokens, 1.0)
        run(go())

    def test_the_trial_s_clock(self) -> None:
        async def go() -> None:
            # a test's: the taker's own, moved on by a wait and never back
            clock = Clock(5_000)
            pace = R.Pace(clock)
            self.assertEqual((pace.ms(), pace.wall(7)), (0, 5_007))
            await pace.until(40)
            self.assertEqual((pace.ms(), clock.ms), (40, 5_040))
            await pace.until(10)
            self.assertEqual((pace.ms(), clock.ms), (40, 5_040))
            # the real one: ms since it began, a wait really waited
            pace = R.Pace()
            self.assertTrue(abs(pace.wall(0) - int(time.time() * 1000)) < 1000 and pace.wall(250) == pace.wall(0) + 250)
            self.assertTrue(0 <= pace.ms() < 1000)
            await pace.until(30)
            at = pace.ms()
            self.assertTrue(29 <= at < 1500, at)
            await pace.until(10)  # (a moment gone by: no wait)
            self.assertLess(pace.ms() - at, 1000)
        run(go())

    def test_old_trials_records_are_removed_with_the_old_tests(self) -> None:
        taker, *_ = make_taker(START)
        old, new = START - T.KEEP_DAYS * DAY_MS - 1, START - T.KEEP_DAYS * DAY_MS + 1
        for key, at in (("test:1", old), ("test:2", new), ("trial:1", old), ("trial:2", new), ("trial:3", 0)):
            taker.store.put(key, {"at": at})
        taker.plan(START)
        self.assertEqual(sorted(k for p in ("test:", "trial:") for k, _ in taker.store.items(p)), ["test:2", "trial:2", "trial:3"])


class FakeWs:
    """A socket whose frames a test puts in; "close" in them: closed by the other side in the ordinary way."""

    def __init__(self, frames: list = ()) -> None:
        self.inbox: asyncio.Queue = asyncio.Queue()
        for f in frames:
            self.inbox.put_nowait(f)
        self.sent: list = []
        self.closed = False

    async def send(self, text: str) -> None:
        self.sent.append(json.loads(text))

    async def recv(self):
        frame = await self.inbox.get()
        if frame == "close":
            raise type("ConnectionClosedOK", (Exception,), {})("closed")
        if isinstance(frame, BaseException):
            raise frame
        return frame

    async def close(self) -> None:
        self.closed = True


class WalletEventsTest(unittest.TestCase):
    def test_the_wallet_s_frames(self) -> None:
        topic = "predictWalletEvents/tok"

        def frame(raw):
            return wallet_frame(raw, topic)
        self.assertEqual(frame('{"type":"R","requestId":1,"success":true}'), ("subscribed", None))
        self.assertEqual(frame('{"type":"R","requestId":"1","success":true}'), ("subscribed", None))
        # (another request's answer is not the subscription's)
        self.assertEqual(frame('{"type":"R","requestId":2,"success":true}'), ("other", None))
        self.assertEqual(frame('{"type":"R","success":true}'), ("other", None))
        self.assertEqual(frame('{"type":"R","requestId":true,"success":true}'), ("other", None))
        self.assertEqual(frame('{"type":"R","requestId":1.5,"success":true}'), ("other", None))
        self.assertEqual(frame('{"type":"R","requestId":"one","success":true}'), ("other", None))
        self.assertEqual(frame('{"type":"R","requestId":1,"success":false,"error":{"code":"invalid_credentials","message":"jwt expired"}}'),
                         ("refused", "invalid_credentials：jwt expired"))
        self.assertEqual(frame('{"type":"R","requestId":1,"success":false,"error":{"message":"jwt expired"}}'), ("refused", "jwt expired"))
        self.assertEqual(frame('{"type":"R","requestId":1,"success":false,"error":"no"}'), ("refused", "no"))
        self.assertEqual(frame('{"type":"R","requestId":1,"success":false}'), ("refused", "拒绝"))
        # (an answer that does not say it was taken was not)
        self.assertEqual(frame('{"type":"R","requestId":1}'), ("refused", "拒绝"))
        self.assertEqual(frame('{"type":"R","requestId":1,"success":"true"}'), ("refused", "拒绝"))
        self.assertEqual(frame('{"type":"M","topic":"heartbeat","data":1700000000000}'),
                         ("heartbeat", '{"method":"heartbeat","data":1700000000000}'))
        self.assertEqual(frame('{"type":"M","topic":"heartbeat"}'), ("heartbeat", '{"method":"heartbeat","data":null}'))
        event = '{"type":"M","topic":"predictWalletEvents/tok","data":{"type":"orderNotAccepted","reason":"noMarketMatch"}}'
        self.assertEqual(frame(event), ("event", {"type": "orderNotAccepted", "reason": "noMarketMatch"}))
        self.assertEqual(frame(event.encode()), ("event", {"type": "orderNotAccepted", "reason": "noMarketMatch"}))
        # (another wallet's topic, a book, an event with no content, what is no JSON object: nothing)
        self.assertEqual(frame(event.replace("/tok", "/other")), ("other", None))
        self.assertEqual(frame('{"type":"M","topic":"predictOrderbook/7","data":{"asks":[]}}'), ("other", None))
        self.assertEqual(frame('{"type":"M","topic":"predictWalletEvents/tok","data":"x"}'), ("other", None))
        self.assertEqual(frame('{"type":"M","topic":"predictWalletEvents/tok"}'), ("other", None))
        self.assertEqual(frame('{"type":"X","topic":"heartbeat"}'), ("other", None))
        self.assertEqual(frame("[1]"), ("other", None))
        self.assertEqual(frame("not json"), ("other", None))
        self.assertEqual(frame(None), ("other", None))

    def test_the_wallet_s_events_come_over_a_connection_of_their_own(self) -> None:
        async def go() -> None:
            asked: list = []

            def connect_to(ws):
                async def connect(url: str, headers: dict):
                    asked.append((url, headers))
                    if isinstance(ws, BaseException):
                        raise ws
                    return ws
                return connect

            async def until(done) -> bool:
                began = time.monotonic()
                while not done() and time.monotonic() - began < 5.0:
                    await asyncio.sleep(0.005)
                return done()

            def event(topic: str, oid: str) -> str:
                return json.dumps({"type": "M", "topic": topic, "data": {"type": "orderAccepted", "orderId": oid}})
            # subscribed: its events kept as they come, each with the moment it came; the heartbeat sent back; closed by Predict:
            # said so, the events kept, the socket let go
            ws = FakeWs([json.dumps({"type": "R", "requestId": 1, "success": True}), json.dumps({"type": "M", "topic": "heartbeat", "data": 7}),
                         event("predictWalletEvents/tok.en", "5"), event("predictWalletEvents/another", "6"),
                         event("predictWalletEvents/tok.en", "7").encode()])
            stream = BookStream("k", 1, connect=connect_to(ws))
            feed = stream.wallet_feed("tok.en")
            self.assertTrue(feed.state == "" and not feed.ok())
            self.assertTrue(await feed.ready(5.0) and feed.ok())
            self.assertTrue(await until(lambda: len(feed.events) == 2))
            self.assertEqual(feed.state, "ok")
            ws.inbox.put_nowait("close")
            self.assertTrue(await until(lambda: feed.state != "ok"))
            self.assertEqual(feed.state, "连接断了")
            self.assertEqual([data for _, data in feed.events], [{"type": "orderAccepted", "orderId": "5"}, {"type": "orderAccepted", "orderId": "7"}])
            self.assertTrue(all(abs(int(time.time() * 1000) - at) < 10_000 for at, _ in feed.events))
            self.assertEqual(asked, [(stream.url, {"x-api-key": "k"})])
            self.assertEqual(ws.sent, [{"method": "subscribe", "requestId": 1, "params": [WALLET_TOPIC + "tok.en"]}, {"method": "heartbeat", "data": 7}])
            self.assertTrue(await until(lambda: ws.closed))
            feed.close()  # (over already: nothing to do)
            # a connection lost in any other way: with what it was — never with the token in it
            ws = FakeWs([json.dumps({"type": "R", "requestId": 1, "success": True}), OSError("reset while tok.en was read")])
            feed = WalletFeed.open(connect_to(ws), "wss://x/ws", {}, "tok.en")
            self.assertTrue(await until(lambda: feed.state not in ("", "ok")))
            self.assertEqual(feed.state, "连接断了：reset while … was read")
            # refused: why, never with the token in it
            no = {"code": "invalid_credentials", "message": "token tok.en is no good"}
            ws = FakeWs([json.dumps({"type": "R", "requestId": 1, "success": False, "error": no})])
            feed = WalletFeed.open(connect_to(ws), "wss://x/ws", {}, "tok.en")
            self.assertFalse(await feed.ready(5.0))
            self.assertEqual(feed.state, "订阅被拒绝：invalid_credentials：token … is no good")
            self.assertTrue(await until(lambda: ws.closed))
            # not answered within the wait: no word yet; let go, the connection is closed
            ws = FakeWs()
            feed = WalletFeed.open(connect_to(ws), "wss://x/ws", {}, "tok.en")
            began = time.monotonic()
            self.assertFalse(await feed.ready(0.2))
            self.assertTrue(0.15 <= time.monotonic() - began < 2.0 and feed.state == "" and not ws.closed)
            feed.close()
            self.assertTrue(await until(lambda: ws.closed))
            self.assertEqual(feed.state, "")
            feed.close()  # (again: nothing to do)
            # nothing listening: said at once (and no token in it)
            feed = WalletFeed.open(connect_to(OSError("no route for tok.en")), "wss://x/ws", {}, "tok.en")
            self.assertFalse(await feed.ready(5.0))
            self.assertEqual(feed.state, "没连上：no route for …")
            # the subscription could not be sent
            ws = FakeWs()

            async def broken(text: str) -> None:
                raise OSError("pipe")
            ws.send = broken
            feed = WalletFeed.open(connect_to(ws), "wss://x/ws", {}, "tok.en")
            self.assertFalse(await feed.ready(5.0))
            self.assertEqual(feed.state, "订阅没发出去：pipe")
            self.assertTrue(await until(lambda: ws.closed))
            # a feed with nothing behind it: as it was made
            given = WalletFeed.detached("ok")
            self.assertTrue(given.ok() and await given.ready(0.0) and given.task is None and given.events == [])
            given.close()
        run(go())


class PlumbingTest(unittest.TestCase):
    def test_a_market_order_s_body(self) -> None:
        order = {"salt": "7", "maker": "0xMaker", "signer": "0xMaker", "taker": ZERO_ADDRESS, "tokenId": "123",
                 "makerAmount": str(WEI), "takerAmount": str(100 * WEI), "expiration": "1800000000", "nonce": "0", "feeRateBps": "200",
                 "side": 0, "signatureType": 0}
        head = ('{"data":{"order":{"salt":"7","maker":"0xMaker","signer":"0xMaker","taker":"0x0000000000000000000000000000000000000000",'
                '"tokenId":"123","makerAmount":"1000000000000000000","takerAmount":"100000000000000000000","expiration":"1800000000",'
                '"nonce":"0","feeRateBps":"200","side":0,"signatureType":0,"signature":"0xsig","hash":"0xhash"},'
                '"strategy":"MARKET","pricePerShare":"10000000000000000","slippageBps":"0","isMinAmountOut":false')
        self.assertEqual(market_body(order, "0xsig", "0xhash", WEI // 100).decode(), head + "}}")
        self.assertEqual(market_body(order, "0xsig", "0xhash", WEI // 100, True).decode(),
                         head + ',"reservedBalancePolicy":"SKIP_RESERVED_BALANCE_CHECKS"}}')
        self.assertEqual(SKIP_RESERVED, "SKIP_RESERVED_BALANCE_CHECKS")
        # (the order it was given is left as it was: its signature and its hash are the body's alone)
        self.assertTrue("signature" not in order and "hash" not in order)

    def test_a_refusal_s_name_is_kept_beside_its_reason(self) -> None:
        def error(raw: bytes) -> RemoteError:
            return nethttp._remote_error("api.predict.fun", 400, "", raw, "")
        e = error(b'{"success":false,"message":"Order value too small"}')
        self.assertEqual((str(e), e.code), ("HTTP 400: Order value too small", ""))
        # the name Predict gives a refusal is kept beside its reason; a sentence there is a reason, not a name
        e = error(b'{"success":false,"code":400,"error":"create_order_min_order_value_not_met","message":"Order value too small"}')
        self.assertEqual((str(e), e.code, e.retry_after), ("HTTP 400: Order value too small", "create_order_min_order_value_not_met", 0))
        e = error(b'{"error":"Order value too small"}')
        self.assertEqual((str(e), e.code), ("HTTP 400: Order value too small", ""))

        def of(name: str) -> str:
            return error(json.dumps({"error": name}).encode()).code
        self.assertEqual((of("a" * 80), of("a" * 81), of("")), ("a" * 80, "", ""))
        self.assertEqual((of("not_found"), of("a.b-c_9"), of("a/b")), ("not_found", "a.b-c_9", ""))
        self.assertEqual(error(b'{"error":{"message":"x"}}').code, "")
        self.assertEqual((http_error_code([]), http_error_code({"error": 5}), http_error_code({"error": "订单"})), ("", "", ""))
        # (an error made here has no name, and one made with a name keeps its wait)
        self.assertEqual((RemoteError("x").code, RemoteError("x", 30, "y").code, RemoteError("x", 30, "y").retry_after), ("", "y", 30))

    def test_the_orders_list_and_what_a_new_order_s_answer_carries(self) -> None:
        async def go() -> None:
            api, asked = PredictApi("https://api.predict.fun/v1", "k", None, 0), []
            answers: list = []

            async def authed(method: str, path: str, payload=None, **named):
                asked.append(f"{method} {path}")
                if named.get("check"):  # (what the network layer keeps of an order's own answer)
                    api.traces[named["check"]] = {"limits": "ratelimit-remaining: 7"}
                return answers.pop(0)
            api.authed = authed
            # the account's orders of one status: the first page, the rows that are records
            answers.append({"success": True, "data": [{"id": "1"}, "x", {"id": "2"}, None]})
            self.assertEqual(await api.orders_list("OPEN"), [{"id": "1"}, {"id": "2"}])
            for odd in ({"success": True}, {"data": {"id": "1"}}, [], None):
                answers.append(odd)
                self.assertEqual(await api.orders_list("PARTIALLY FILLED"), [])
            self.assertEqual(ORDERS_PAGE, 150)
            self.assertEqual(asked[:2], ["GET /orders?first=150&status=OPEN", "GET /orders?first=150&status=PARTIALLY%20FILLED"])
            # a new order's answer: until when it cannot be withdrawn, as Predict wrote it, and the answer's rate-limit headers
            answers.append({"success": True, "data": {"orderId": 5, "orderHash": "0xH", "removalLockedUntil": "2026-12-04T13:07:15.312Z"}})
            made = await api.create_order(b"{}", "0xh", checked=False, check="trial:0xh")
            self.assertEqual(made, {"order_id": "5", "hash": "0xH", "removal_locked": "2026-12-04T13:07:15.312Z", "limits": "ratelimit-remaining: 7"})
            answers.append({"success": True, "data": {"orderId": 6, "orderHash": "0xH", "removalLockedUntil": None}})
            made = await api.create_order(b"{}", "0xh", checked=False)
            self.assertEqual(made, {"order_id": "6", "hash": "0xH", "removal_locked": "", "limits": ""})
        run(go())

    def test_a_moment_as_predict_writes_one(self) -> None:
        self.assertEqual(stamp_ms("2026-12-04T13:07:15.312Z"), 1_796_389_635_312)
        self.assertEqual(stamp_ms("2026-12-04T21:07:15.312+08:00"), 1_796_389_635_312)
        self.assertEqual((stamp_ms("1796389635"), stamp_ms("1796389635312"), stamp_ms("soon"), stamp_ms("")), (1_796_389_635_000, 1_796_389_635_312, None, None))

    def test_a_wallet_for_the_trial_s_orders(self) -> None:
        # (the throwaway key signs the same order to the same hash on every run: the vector's hashes are its)
        wallet = Wallet(KEY, 56, "")
        order = {"salt": "7", "maker": wallet.maker, "signer": wallet.maker, "taker": ZERO_ADDRESS, "tokenId": TOKEN_UP, "makerAmount": str(WEI),
                 "takerAmount": str(100 * WEI), "expiration": "1800000000", "nonce": "0", "feeRateBps": "200", "side": 0, "signatureType": 0}
        self.assertEqual(wallet.sign_order(order, False, False), wallet.sign_order(dict(order), False, False))


if __name__ == "__main__":
    unittest.main()
