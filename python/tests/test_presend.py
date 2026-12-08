"""RULE_PRESEND_MS: MARKET buys at the rule's price sent before an offer shows, in a window's seconds after its makers' moment —
held to what src/tests.rs holds the Rust version to (the same rig, the same steps, the same words)."""
from __future__ import annotations

import asyncio
import dataclasses
import json
import os
import time
import unittest
from decimal import Decimal as D

from fakes import TOKEN_UP, WEI, RemoteError, book, make_config, make_taker, run
from ruletaker import http as nethttp
from ruletaker import replay
from ruletaker import taker as T
from ruletaker.rules import held, race_text, races, rid
from ruletaker.stream import WalletFeed
from ruletaker.wallet import MAX_SALT, SKIP_RESERVED
from test_taker import MID, SLUG, START, at_the_moment, found

MOMENT = START - 300 * 60_000  # the window's makers' moment (RULE_LEAD_MINUTES 300)
VECTORS = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "tests", "vectors", "presend.json")


async def presend_bare_rig(after_ms: int, **env: str):
    """A taker ``after_ms`` past the window's makers' moment (and ``env``), signed in, RULE_PRESEND_MS at 50 ms from the test's
    first turn on: set up with the pre-sending off and the setup's own work in the background (the warm-up's sign-in, a REST
    read) awaited — whichever of them came first in the setup's turn, the first turn starts from the same place."""
    taker, api, stream, clock = await at_the_moment(after_ms, **env)
    await presend_quiet(taker, api)
    return taker, api, stream, clock


async def presend_quiet(taker, api) -> None:
    """A taker (its window found) quiet as presend_bare_rig has it: the setup's own work awaited, signed in, RULE_PRESEND_MS 50."""
    tasks = (taker.warming, taker.verifying, taker.prewarming, getattr(taker, "allowance_task", None), *taker.sniping)
    await asyncio.gather(*[t for t in tasks if t is not None], return_exceptions=True)
    await api.ensure_auth()
    taker.config = dataclasses.replace(taker.config, presend_ms=50.0)


async def presend_rig(after_ms: int, **env: str):
    """presend_bare_rig with the wallet's events subscribed — a feed the fake fills as Predict would — and nothing on offer."""
    taker, api, stream, clock = await presend_bare_rig(after_ms, **env)
    api.feed = stream.fake_feed = WalletFeed.detached("ok")
    return taker, api, stream, clock


async def turn(taker) -> None:
    """One turn of the pre-sent orders' clock, the requests it started answered."""
    taker.presend_tick()
    await asyncio.gather(*list(taker.sends))


def rec_i(taker, name: str) -> int:
    return int((taker.record(SLUG, "on") or {}).get(name) or 0)


def rec_orders(taker) -> list[tuple]:
    """The window's real record's orders: (pre-sent?, state, shares) each."""
    rec = taker.record(SLUG, "on")
    return [(bool(o.get("presend")), o.get("state"), float(o.get("shares") or 0)) for o in (rec or {}).get("orders") or []]


def order(taker, n: int) -> dict:
    return taker.record(SLUG, "on")["orders"][n]


def word(taker) -> str:
    return taker.track[SLUG]["word"]


def over(taker) -> bool:
    return bool(taker.track[SLUG].get("presend_over"))


def journal_lines(path: str) -> list[dict]:
    with open(path, encoding="utf-8") as f:
        return [json.loads(line) for line in f if line.strip()]


class PresendTest(unittest.TestCase):
    def test_pre_sending_is_off_unless_set_and_its_settings_are_checked(self) -> None:
        async def go() -> None:
            taker, api, stream, _ = await at_the_moment(2_000)
            stream.fake_feed = WalletFeed.detached("ok")
            await api.ensure_auth()
            await turn(taker)
            self.assertEqual(api.created, [])
            self.assertEqual((taker.presend_every(), taker.presend_feed, taker.presend_text()), (None, None, ""))
            self.assertIsNone(taker.state()["presend"])
            c = make_config()
            self.assertEqual((c.presend_ms, c.presend_from_s, c.presend_until_s, c.presend_part), (0.0, 1.5, 10.5, 5))
            c = make_config(RULE_PRESEND_MS="40", RULE_PRESEND_FROM_S="2", RULE_PRESEND_UNTIL_S="12.5", RULE_PRESEND_PART="4")
            self.assertEqual((c.presend_ms, c.presend_from_s, c.presend_until_s, c.presend_part), (40.0, 2.0, 12.5, 4))
            for name, value in (("RULE_PRESEND_MS", "19"), ("RULE_PRESEND_MS", "1001"), ("RULE_PRESEND_PART", "0"),
                                ("RULE_PRESEND_PART", "21"), ("RULE_PRESEND_PART", "2.5"), ("RULE_PRESEND_FROM_S", "61"),
                                ("RULE_PRESEND_UNTIL_S", "1.5")):
                with self.assertRaises(ValueError, msg=f"{name}={value}"):
                    make_config(**{name: value})
            make_config(RULE_PRESEND_MS="20")
            # only real orders are pre-sent: the paper mode sends none, and subscribes to nothing
            taker, api, _, _ = await presend_rig(2_000, RULE_TAKER="paper")
            await turn(taker)
            self.assertEqual(api.created, [])
            self.assertIsNone(taker.presend_feed)
        run(go())

    def test_the_settings_say_what_is_wrong(self) -> None:
        for env, want in (({"RULE_PRESEND_MS": "19"}, "RULE_PRESEND_MS 是 0（不开）或 20～1000 毫秒，现在是 19"),
                          ({"RULE_PRESEND_MS": "1001"}, "RULE_PRESEND_MS 应在 0～1000 之间，现在是 1001"),
                          ({"RULE_PRESEND_PART": "2.5"}, "RULE_PRESEND_PART 应为数字，现在是“2.5”"),
                          ({"RULE_PRESEND_UNTIL_S": "1.5"},
                           "RULE_PRESEND_UNTIL_S（1.5）要大于 RULE_PRESEND_FROM_S（1.5）：预发单在对手挂单时刻后这两个秒数之间发")):
            with self.assertRaises(ValueError) as caught:
                make_config(**env)
            self.assertEqual(str(caught.exception), want)

    def test_pre_sent_orders_go_out_in_their_seconds_every_gap_and_never_past_the_rule_s_shares(self) -> None:
        async def go() -> None:
            taker, api, _, clock = await presend_rig(1_000)
            await turn(taker)
            self.assertEqual(api.created, [], "before RULE_PRESEND_FROM_S: none")
            self.assertIsNotNone(taker.presend_feed, "the wallet's events subscribed ahead of them")
            clock.ms += 500
            await turn(taker)
            self.assertEqual(len(api.created), 1, word(taker))
            data = api.created[0]["data"]
            # a MARKET buy of a fifth of the rule's 50 shares at its 58¢ at the most — nothing held back for the other orders
            self.assertEqual((data["strategy"], data["slippageBps"], data["isMinAmountOut"]), ("MARKET", "0", False))
            self.assertEqual(data["reservedBalancePolicy"], SKIP_RESERVED)
            self.assertEqual(data["pricePerShare"], str(58 * 10 ** 16))
            self.assertEqual(data["order"]["tokenId"], TOKEN_UP)
            self.assertEqual(int(data["order"]["takerAmount"]), 10 * WEI)
            o = order(taker, 0)
            self.assertEqual((o["state"], o["shares"], o["limit"], o["presend"]), ("open", 10.0, 0.58, 1))
            self.assertEqual(o["hash"], data["order"]["hash"].lower())
            self.assertEqual(o["next_ms"], clock.ms + T.PRESEND_READ_MS)
            self.assertEqual(rec_i(taker, "presend_sent"), 1)
            self.assertIn("预发中：已发 1 张（每张 10 份，≤58¢）", word(taker))
            # within RULE_PRESEND_MS of it: none; at it: the next, a salt of its own
            clock.ms += 30
            await turn(taker)
            self.assertEqual(len(api.created), 1)
            clock.ms += 20
            await turn(taker)
            self.assertEqual(len(api.created), 2)
            self.assertNotEqual(api.created[0]["data"]["order"]["salt"], api.created[1]["data"]["order"]["salt"])
            # five on their way are the rule's 50 shares, held as bought: no sixth until one is known to have bought nothing
            for _ in range(6):
                clock.ms += 50
                await turn(taker)
            self.assertEqual(len(api.created), 5, word(taker))
            self.assertIn("这一场的 50 份都在预发单上，等它们的结果", word(taker))
            self.assertEqual(held(taker.record(SLUG, "on")), 50.0)
            # Predict's word on each: nothing on offer when its wait was over — not taken. Dropped from the record (counted),
            # their shares free again: the next goes out at once
            clock.ms += 300
            api.trip()
            await turn(taker)
            self.assertEqual(len(api.created), 6)
            self.assertEqual((rec_i(taker, "presend_sent"), rec_i(taker, "presend_gone")), (6, 5))
            self.assertEqual(rec_orders(taker), [(True, "open", 10.0)], "the dropped ones are off the record")
            self.assertEqual(taker.presends, 6)
            self.assertEqual(api.removed, [], "none asked to be withdrawn: a market order never rests")
            # past RULE_PRESEND_UNTIL_S: none
            clock.ms = MOMENT + 10_500
            await turn(taker)
            self.assertEqual(len(api.created), 6)
            clock.ms = MOMENT + 10_499
            await turn(taker)
            self.assertEqual(len(api.created), 7)
            # the status says what it does and did
            text = taker.fast_line(taker.now())
            self.assertIn("｜预发单（RULE_PRESEND_MS）：对手挂单时刻后 1.5～10.5 秒、卖单出现之前，每 50 ms 发一张市价买单"
                          "（不高于规则价，每张买规则份数的 1/5）；已发 7 张，买到 0 张", text)
            state = taker.state()
            self.assertEqual((state["presend"]["sent"], state["presend"]["feed"]), (7, "ok"))
        run(go())

    def test_a_pre_sent_order_that_matched_ends_the_pre_sending_and_is_followed_to_its_fills(self) -> None:
        async def go() -> None:
            taker, api, _, clock = await presend_rig(2_000)
            api.market_ask = 55 * 10 ** 16  # (the makers' ladder there by the time its wait is over)
            await turn(taker)
            self.assertEqual(len(api.created), 1)
            clock.ms += 300
            api.trip()
            await turn(taker)
            self.assertEqual(len(api.created), 1, "matched: no more of them")
            o = order(taker, 0)
            self.assertEqual((o["matched"], o["next_ms"]), (10.0, clock.ms + T.FILL_READ_MS))
            self.assertEqual(taker.presend_matched, 1)
            self.assertTrue(over(taker))
            clock.ms += 100
            await turn(taker)
            self.assertEqual(len(api.created), 1)
            # followed as any order: read, its fills taken — and never asked to be withdrawn (a market order never rests)
            clock.ms += T.FILL_READ_MS
            await taker.follow()
            o = order(taker, 0)
            self.assertEqual((o["state"], o["filled"]), ("final", 10.0))
            self.assertEqual(api.removed, [])
            self.assertEqual(rec_i(taker, "presend_gone"), 0)
            # the race tells it as sent before the offer showed
            text = race_text(races(taker.recs, "on", 0)[0])
            self.assertIn("买到 10/10 份；预发 1 张｜第 1 张（预发） 要 10 成交 10", text)
            self.assertNotIn("自成交", text)
        run(go())

    def test_an_offer_ends_pre_sending_and_the_window_s_own_order_counts_the_pre_sent_ones_as_bought(self) -> None:
        async def go() -> None:
            taker, api, stream, clock = await presend_rig(2_000)
            for _ in range(3):
                await turn(taker)
                clock.ms += 50
            self.assertEqual(len(api.created), 3)
            # the makers' ladder on the push: the window's own order goes out on it at once — for the 20 shares the three
            # pre-sent ones on their way (30) leave, though three orders of the window are open
            stream.take(MID, book(asks=[("0.55", "100")]))
            await asyncio.sleep(0)
            self.assertEqual(len(api.created), 4, word(taker))
            self.assertEqual(api.created[3]["data"]["strategy"], "LIMIT")
            self.assertEqual(int(api.created[3]["data"]["order"]["takerAmount"]), 20 * WEI)
            await asyncio.gather(*list(taker.sends))
            # its salt is the one it would have had with no pre-sent order before it (they never count toward it)
            w = taker.track[SLUG]
            made = taker.order_for(SLUG, w, T.RULE_OF[w["rule"]], None, D(20), D("0.58"), False)
            self.assertEqual(int(api.created[3]["data"]["order"]["salt"]), int(made[0]["salt"]))
            # and no more pre-sent ones: the window's own order took it from there
            clock.ms += 50
            await turn(taker)
            self.assertEqual(len(api.created), 4)
            self.assertTrue(over(taker))
        run(go())

    def test_a_pre_sent_order_predict_refuses_ends_the_window_s_pre_sending_and_is_told(self) -> None:
        async def go() -> None:
            taker, api, _, clock = await presend_rig(2_000)
            api.market_closed = True
            await turn(taker)
            self.assertEqual(len(api.created), 1)
            self.assertEqual(rec_orders(taker), [], "refused: off the record")
            self.assertEqual(rec_i(taker, "presend_gone"), 1)
            self.assertTrue(over(taker))
            self.assertTrue("Predict 拒收预发单" in taker.error and taker.error.endswith("：这一场不再预发"), taker.error)
            clock.ms += 50
            await turn(taker)
            self.assertEqual(len(api.created), 1, "none after it")
            # an event saying one was not taken for anything but an empty book: the same
            taker, api, _, clock = await presend_rig(2_000)
            await turn(taker)
            digest, now = order(taker, 0)["hash"], clock.ms
            taker.presend_event({"type": "orderNotAccepted", "orderHash": digest.upper(), "reason": "insufficientCollateral"}, now)
            self.assertEqual(rec_orders(taker), [])
            self.assertTrue(over(taker))
            self.assertIn("Predict 没接预发单（insufficientCollateral）", taker.error)
            # nothing on offer is no such reason: the window keeps pre-sending
            taker, api, _, clock = await presend_rig(2_000)
            await turn(taker)
            taker.presend_event({"type": "orderNotAccepted", "orderHash": order(taker, 0)["hash"], "reason": "noMarketMatch"}, now)
            self.assertTrue(rec_orders(taker) == [] and not over(taker))
            # a plan naming nothing filled, and the events of other orders: left to the reads
            clock.ms += 50
            await turn(taker)
            clock.ms += 50
            await turn(taker)
            a, b = order(taker, 0)["hash"], order(taker, 1)["hash"]
            taker.presend_event({"type": "orderMarketMatchPlan", "orderHash": a, "plannedFill": "0"}, now)
            taker.presend_event({"type": "orderNotAccepted", "orderHash": "0xother", "reason": "noMarketMatch"}, now)
            taker.presend_event({"type": "orderCancelled", "orderHash": b}, now)
            self.assertEqual(len(rec_orders(taker)), 2)
            # a match told after the order's word: the word stands no more — never dropped on a later "not taken"
            taker.presend_event({"type": "orderMarketMatchPlan", "orderHash": b, "plannedFill": "4000000000000000000"}, now)
            taker.presend_event({"type": "orderNotAccepted", "orderHash": b, "reason": "noMarketMatch"}, now)
            self.assertEqual(len(rec_orders(taker)), 2)
            self.assertEqual(order(taker, 1)["matched"], 4.0)
        run(go())

    def test_pre_sending_waits_for_the_wallet_s_events_and_keeps_the_key_s_budget(self) -> None:
        async def go() -> None:
            # no events to be had: none sent (an order's fate unknown would hold the window's shares), and said why
            taker, api, stream, clock = await at_the_moment(2_000, RULE_PRESEND_MS="50")
            await turn(taker)
            self.assertIsNone(taker.presend_feed, "not signed in yet: nothing to subscribe with")
            await api.ensure_auth()
            await turn(taker)
            self.assertEqual(api.created, [])
            self.assertIn("；暂停：钱包事件推送没有推送连接，5 秒后重连", taker.presend_text())
            self.assertTrue(word(taker).startswith("预发暂停：钱包事件推送"), word(taker))
            # tried again PRESEND_FEED_RETRY_MS on, not before
            feed = WalletFeed.detached("")
            stream.fake_feed = api.feed = feed
            clock.ms += T.PRESEND_FEED_RETRY_MS - 1
            await turn(taker)
            self.assertIsNot(taker.presend_feed, feed)
            clock.ms += 1
            await turn(taker)
            self.assertIs(taker.presend_feed, feed)
            self.assertEqual(api.created, [])
            self.assertIn("暂停：钱包事件推送连接中", taker.presend_text())
            feed.state = "ok"
            await turn(taker)
            self.assertEqual(len(api.created), 1)
            self.assertNotIn("暂停", taker.presend_text())
            # the key's tokens down to the floor: skipped (counted), none sent; above it: sent
            pacer = taker.api.pacer
            pacer.per_min, pacer.tokens, pacer.at = 1.0, T.PRESEND_FLOOR - 0.01, time.monotonic()
            clock.ms += 50
            await turn(taker)
            self.assertEqual((len(api.created), taker.presend_waits), (1, 1))
            self.assertIn("等额度跳过 1 次（PREDICT_RATE_PER_MIN）", taker.presend_text())
            pacer.tokens = T.PRESEND_FLOOR + 0.01
            await turn(taker)
            self.assertEqual(len(api.created), 2)
            pacer.per_min = 0.0
            # the key's budget left this minute under the reserve: held
            limits = nethttp.http_net("api.predict.fun")
            try:
                limits["limits"] = f"ratelimit-limit: 2000; ratelimit-remaining: {T.PRESEND_RESERVE - 1}"
                clock.ms += 50
                await turn(taker)
                self.assertEqual(len(api.created), 2)
                self.assertIn("暂停：这把 Key 这一分钟剩的额度太少", taker.presend_text())
                limits["limits"] = f"ratelimit-limit: 2000; ratelimit-remaining: {T.PRESEND_RESERVE}"
                await turn(taker)
                self.assertEqual(len(api.created), 3)
            finally:
                limits["limits"] = ""
            # paused: none, and said so
            taker.paused = "测试"
            clock.ms += 50
            await turn(taker)
            self.assertEqual(len(api.created), 3)
            self.assertIn("暂停：已暂停（测试）", taker.presend_text())
            taker.paused = ""
            # out of the windows' seconds (and the feed's): the feed let go of, once no order's fate is left to tell
            clock.ms = MOMENT + 10_500 + T.PRESEND_FEED_TAIL_MS
            await turn(taker)
            self.assertIsNotNone(taker.presend_feed, "three orders' fates still to tell")
            clock.ms += 300
            api.trip()
            await turn(taker)
            self.assertEqual(taker.presend_live, {})
            await turn(taker)
            self.assertIsNone(taker.presend_feed)
            self.assertEqual(taker.presend_held, "")
        run(go())

    def test_a_pre_sent_order_read_cancelled_with_nothing_filled_is_dropped_once_a_match_would_show(self) -> None:
        async def go() -> None:
            taker, api, _, clock = await presend_rig(2_000)
            api.feed = None  # (no event comes: its fate is the reads')
            await turn(taker)
            at = order(taker, 0)["at"]
            self.assertEqual(order(taker, 0)["next_ms"], at + T.PRESEND_READ_MS)
            # read early (as after a lost answer's 409): cancelled, nothing filled — kept until PRESEND_READ_MS (a match not
            # shown yet would be lost)
            clock.ms += 1_000
            order(taker, 0)["next_ms"] = 0
            await taker.follow()
            self.assertEqual(len(rec_orders(taker)), 1)
            self.assertEqual(order(taker, 0)["next_ms"], at + T.PRESEND_READ_MS)
            clock.ms = at + T.PRESEND_READ_MS
            await taker.follow()
            self.assertEqual(rec_orders(taker), [], "nothing bought: dropped")
            self.assertEqual(rec_i(taker, "presend_gone"), 1)
            self.assertEqual(taker.presend_live, {})
            # read while open (its match being settled): read again a second on — never asked to be withdrawn
            taker, api, _, clock = await presend_rig(2_000)
            api.feed = None
            api.market_rests = True
            await turn(taker)
            clock.ms = order(taker, 0)["next_ms"]
            await taker.follow()
            self.assertEqual(order(taker, 0)["next_ms"], clock.ms + T.FOLLOW_EVERY_MS)
            self.assertEqual(api.removed, [])
            # filled after all (its match shown late): as any order, its fills held
            row = api.orders[order(taker, 0)["hash"]]
            row["status"], row["amountFilled"] = "CANCELLED", str(4 * WEI)
            clock.ms += T.FOLLOW_EVERY_MS
            await taker.follow()
            o = order(taker, 0)
            self.assertEqual((o["state"], o["filled"]), ("closing", 4.0))
        run(go())

    def test_a_restart_looks_for_the_pre_sent_orders_in_the_journal_but_those_done_with(self) -> None:
        async def go() -> None:
            from ruletaker.store import Store
            from ruletaker.taker import RuleTaker
            taker, api, chain, stream, clock = make_taker(MOMENT + 2_000, journal=True, RULE_LEAD_MINUTES="300",
                                                          RULE_PRESEND_MS="50")
            w = await found(taker, api)
            w["open_ms"] = taker.now()
            api.feed = stream.fake_feed = WalletFeed.detached("ok")
            await api.ensure_auth()
            await turn(taker)
            clock.ms += 50
            await turn(taker)
            first, second = order(taker, 0)["hash"], order(taker, 1)["hash"]
            # the first known to have bought nothing (dropped: a line says so), the second's fate not known when the process ends
            taker.presend_event({"type": "orderNotAccepted", "orderHash": first, "reason": "noMarketMatch"}, 0)
            lines = journal_lines(taker.journal_path())
            self.assertEqual((sum(1 for x in lines if "order" in x), sum(1 for x in lines if "gone" in x)), (2, 1))
            self.assertEqual(lines[2]["gone"], first)
            taker.store.flush()
            store = Store(taker.store.path)
            # the record as written (read back from the disk): the first off it, counted
            stored = store.get("rule:" + rid(SLUG, "on"))
            self.assertEqual(([o["hash"] for o in stored["orders"]], stored.get("presend_gone")), ([second], 1))
            # the store lost the record: the journal brings back the second alone
            store.delete_keys([k for k, _ in list(store.items("rule:"))])
            store.flush()
            again = RuleTaker(taker.config, store, api=api, chain=chain, stream=stream, clock=clock)
            rec = again.record(SLUG, "on")
            self.assertEqual([(o["hash"], o["state"]) for o in rec["orders"]], [(second, "unknown")])
        run(go())

    def test_a_pre_sent_order_on_its_way_counts_against_the_balance(self) -> None:
        async def go() -> None:
            taker, api, _, _ = await presend_rig(2_000)
            api.create_delay = 0.05  # (Predict takes 50 ms to answer)
            before = taker.usd()
            taker.presend_tick()
            self.assertEqual(len(rec_orders(taker)), 1)
            self.assertIn(rid(SLUG, "on"), taker.recent_keys, "among the recent records at once")
            self.assertAlmostEqual(before - taker.usd(), 5.8, msg="its 10 shares at 58¢ held from the balance while it is on its way")
            await asyncio.gather(*list(taker.sends))
            self.assertEqual(order(taker, 0)["state"], "open")
        run(go())

    def test_a_pre_sent_order_s_slice_salt_and_seconds(self) -> None:
        taker = make_taker(START, RULE_PRESEND_MS="50", RULE_LEAD_MINUTES="300")[0]
        # a fifth of the shares, whole; at least what makes a dollar
        for shares, limit, want in ((50, "0.58", "10"), (52, "0.58", "10"), (3, "0.58", "2"), (5, "0.33", "4"), (5, "0.5", "2"),
                                    (100, "0.01", "100")):
            self.assertEqual(taker.presend_slice(shares, D(limit)), D(want), f"{shares} at {limit}")
        self.assertEqual(taker.presend_span(), (1_500, 10_500))
        w = {"rule": "gold_shut", "start": START, "market": None, "open_ms": 0}
        self.assertFalse(taker.in_presend(w, MOMENT + 1_500), "no market")
        w["market"] = {}
        self.assertFalse(taker.in_presend(w, MOMENT + 1_500), "not open for matching")
        w["open_ms"] = 1
        self.assertFalse(taker.in_presend(w, MOMENT + 1_499))
        self.assertTrue(taker.in_presend(w, MOMENT + 1_500))
        self.assertTrue(taker.in_presend(w, MOMENT + 10_499))
        self.assertFalse(taker.in_presend(w, MOMENT + 10_500))
        # a salt for each order and moment
        def salt(n: int, now: int) -> int:
            return taker.presend_salt(w, "77001", TOKEN_UP, n, now)
        self.assertNotEqual(salt(0, 1), salt(1, 1))
        self.assertNotEqual(salt(0, 1), salt(0, 2))
        self.assertEqual(salt(3, 7), salt(3, 7))
        self.assertLess(salt(0, 1), MAX_SALT)



class PresendEdgesTest(unittest.TestCase):
    def test_no_pre_sent_order_goes_out_in_the_last_seconds_the_window_takes_none(self) -> None:
        async def go() -> None:
            # RULE_LEAD_MINUTES 1, RULE_PRESEND_UNTIL_S 60: the pre-send seconds run up to the start — past the moment the window
            # stops sending orders (STOP_MS before it): none goes out from there
            taker, api, _chain, stream, clock = make_taker(START - 60_000 + 2_000, RULE_LEAD_MINUTES="1", RULE_PRESEND_UNTIL_S="60")
            w = await found(taker, api)
            w["open_ms"] = taker.now()
            await presend_quiet(taker, api)
            api.feed = stream.fake_feed = WalletFeed.detached("ok")
            clock.ms = START - T.STOP_MS
            await turn(taker)
            self.assertEqual(len(api.created), 0, word(taker))
            clock.ms = START - T.STOP_MS - 1
            await turn(taker)
            self.assertEqual(len(api.created), 1, "a millisecond before: one goes out")
        run(go())

    def test_the_rest_reads_clock_turns_the_pre_sending_too(self) -> None:
        async def go() -> None:
            taker, api, _stream, _clock = await presend_rig(2_000)
            taker.verify_tick()
            await asyncio.gather(*list(taker.sends))
            self.assertEqual(sum(1 for b in api.created if b["data"]["strategy"] == "MARKET"), 1)
        run(go())

    def test_a_pre_sent_order_is_recorded_as_one_and_its_fate_when_the_wallet_s_event_came(self) -> None:
        async def go() -> None:
            from test_record import lines_of, recording_taker
            taker, api, stream, folder = await recording_taker()
            await presend_quiet(taker, api)
            api.feed = stream.fake_feed = WalletFeed.detached("ok")

            async def written() -> list:
                await asyncio.sleep(0.01)  # (the line is written once the request is out: just after, never on its way)
                self.assertTrue(taker.recorder.flush(5.0))
                return lines_of(folder)

            def fates(lines: list) -> list:
                return [line for line in lines if line["e"] in ("matched", "gone")]
            await turn(taker)
            lines = await written()
            sent = [line for line in lines if line["e"] == "order"]
            self.assertEqual(len(sent), 1, lines)
            self.assertEqual(sent[0].get("presend"), 1, sent[0])
            # taken, in a recording that tells no order's fate (as one of the version before those lines): one that met no offer
            self.assertIn("  我们  预发第 1 张（10 份 ≤58¢）：没碰到卖单（往返 ", replay.timeline(lines, True))
            # nothing on offer, as the wallet's event says: kept with the order's number and when it left — an event handed
            # over with no time of its own (presend_event), at the clock's now
            first, left = order(taker, 0)["hash"], order(taker, 0)["sent_wall"]
            before = int(time.time() * 1000)
            taker.presend_event({"type": "orderNotAccepted", "orderHash": first, "reason": "noMarketMatch"}, taker.now())
            lines = await written()
            self.assertEqual(len(fates(lines)), 1, lines)
            gone = fates(lines)[0]
            self.assertEqual({k: v for k, v in gone.items() if k != "t"},
                             {"e": "gone", "hash": first, "reason": "noMarketMatch", "presend": 1, "sent_wall": left})
            self.assertTrue(before <= gone["t"] <= int(time.time() * 1000), gone)
            self.assertIn("没碰到卖单（往返 ", replay.timeline(lines, True))
            self.assertIn(" ms，Predict 撤单的消息 ", replay.timeline(lines, True))
            # one come through the feed: at the moment the feed took it, whenever the taker turned to it
            taker.clock.ms += 50
            await turn(taker)
            second, left2 = order(taker, 0)["hash"], order(taker, 0)["sent_wall"]
            # (till then — the recording telling the fates now —: sent and taken, not said to have met nothing)
            text = replay.timeline(await written(), True)
            self.assertIn("  我们  发单：10 份 ≤58¢（预发第 2 张）\n", text)
            self.assertIn("  我们  预发第 2 张应答：已接受（往返 ", text)
            self.assertEqual(text.count("没碰到卖单"), 1, text)
            taker.presend_feed.events.append((left2 + 424, {"type": "orderNotAccepted", "orderHash": second.upper(), "reason": "noMarketMatch"}))
            await turn(taker)
            # a match: the shares Predict plans to fill — a plan of none, and another order's event, are no fate of ours
            taker.clock.ms += 50
            await turn(taker)
            third, left3 = order(taker, 0)["hash"], order(taker, 0)["sent_wall"]
            taker.presend_feed.events.extend([
                (left3 + 100, {"type": "orderMarketMatchPlan", "orderHash": third, "plannedFill": "0"}),
                (left3 + 110, {"type": "orderNotAccepted", "orderHash": "0xother", "reason": "noMarketMatch"}),
                (left3 + 150, {"type": "orderMarketMatchPlan", "orderHash": third, "plannedFill": "4000000000000000000"})])
            await turn(taker)
            lines = await written()
            self.assertEqual([{k: v for k, v in line.items() if k != "hash"} for line in fates(lines)[1:]],
                             [{"e": "gone", "t": left2 + 424, "reason": "noMarketMatch", "presend": 2, "sent_wall": left2},
                              {"e": "matched", "t": left3 + 150, "planned": 4.0, "presend": 3, "sent_wall": left3}], fates(lines))
            self.assertEqual([line["hash"] for line in fates(lines)], [first, second, third])
            # the replay: the two that met nothing as one line, the one that matched line by line
            text = replay.timeline(lines, True)
            self.assertIn("  我们  预发第 1–2 张（2 张，每张 10 份 ≤58¢）：都没碰到卖单｜最后一张 ", text)
            self.assertIn("｜Predict 撤单的消息中位 ", text)
            self.assertIn("  我们  发单：10 份 ≤58¢（预发第 3 张）\n", text)
            self.assertIn("  我们  预发第 3 张应答：已接受（往返 ", text)
            self.assertIn("  我们  预发第 3 张碰到卖单：Predict 计划成交 4 份（发出后 150 ms 得知）\n", text)
            # with recording off nothing is kept, and nothing asks for it
            taker.recorder = None
            taker.record_fate(rid(SLUG, "on"), third, "matched", left3 + 150, {"planned": 4.0})
        run(go())

    def test_a_race_no_book_showed_an_offer_in_says_what_the_pre_sent_orders_met(self) -> None:
        row = {"start_ms": START, "name": "黄金休市 4 档", "offer_at": 0, "lead_min": None, "peak": 0.0, "cut_ms": None, "gone_ms": None,
               "open": False, "cents": 58, "asked": 0.0, "bought": 0.0, "presend_sent": 0, "presend_gone": 0, "orders": []}
        bought = {"shares": 60.0, "filled": 35.3, "paper": False, "presend": True, "seen": None, "fresh": None, "state": "final",
                  "error": "", "after": None, "quarter": 7_150, "first": False, "lag": None, "own": None, "trip": 41}
        # theirs bought it before any book showed it; none came that a book showed; and the taker not there to see
        told = race_text({**row, "asked": 60.0, "bought": 35.3, "presend_sent": 9, "presend_gone": 8, "orders": [bought]})
        self.assertIn("：≤58¢ 的卖单没在盘口上露面就被吃光了（预发单抢在盘口显示之前买到）；买到 35.3/60 份；预发 9 张，8 张没碰到卖单", told)
        self.assertIn("｜第 1 张（预发） 要 60 成交 35.3：整刻钟后 7.15 秒发出、往返 41 ms", told)
        self.assertIn("：盘口上没出现过≤58¢ 的卖单（没人挂，或没露面就被别人吃光了）；预发 9 张，9 张没碰到卖单",
                      race_text({**row, "presend_sent": 9, "presend_gone": 9}))
        self.assertIn("：卖单出现的时刻没有记到（重启前的，或没看到规则价以内的卖单）；没下单", race_text(row))
        # (a pre-sent order that bought nothing is no purchase; one of the window's own that bought is none of theirs)
        nothing = {**bought, "filled": 0.0}
        self.assertIn("：盘口上没出现过≤58¢ 的卖单", race_text({**row, "asked": 60.0, "presend_sent": 1, "orders": [nothing]}))
        own = {**bought, "presend": False, "quarter": None}
        self.assertIn("：卖单出现的时刻没有记到", race_text({**row, "asked": 60.0, "bought": 35.3, "orders": [own]}))
        # (a record with no price kept: said without one)
        self.assertIn("：规则价以内的卖单没在盘口上露面就被吃光了", race_text({**row, "cents": 0, "asked": 60.0, "bought": 35.3, "presend_sent": 1, "orders": [bought]}))
        self.assertIn("：盘口上没出现过规则价以内的卖单（", race_text({**row, "cents": 0, "presend_sent": 2, "presend_gone": 2}))
        # the offer's time known: a pre-sent order is set against it, never against the quarter-hour
        shown = {**row, "offer_at": START - 18_000_000 + 7_000, "asked": 60.0, "bought": 35.3, "presend_sent": 1,
                 "orders": [{**bought, "after": -120, "quarter": None}]}
        self.assertIn("：卖单出现前 120 ms 就发出了、往返 41 ms", race_text(shown))
        self.assertNotIn("整刻钟", race_text(shown))


async def presend_run_rig(run: dict):
    """A rig for a run of tests/vectors/presend.json: at ``after`` ms past the makers' moment, RULE_PRESEND_MS 50 (and the run's
    ``env``), signed in, the wallet's events subscribed — but for ``"feed": null`` (none to be had yet)."""
    env = run.get("env") or {}
    if "feed" in run and run["feed"] is None:
        return await presend_bare_rig(run["after"], **env)
    return await presend_rig(run["after"], **env)


async def presend_step(rig: tuple, step: list, seen: list[int]) -> dict:
    """One step of a run (as src/tests.rs's presend_step takes it), then what it left: the requests made since the last step
    (their bodies' fields), the window's record (each order: its number among the pre-sent ones, state, shares, filled,
    matched, next read from now), the window's word, the status' line, the operator's last word, the counts (the orders signed
    ahead among them)."""
    taker, api, stream, clock = rig
    name, args = step[0], step[1:]
    net = nethttp.http_net("api.predict.fun")
    if name == "turn":
        await turn(taker)
    elif name == "tick":
        taker.presend_tick()
    elif name == "sends":
        await asyncio.gather(*list(taker.sends))
    elif name == "advance":
        clock.ms += args[0]
    elif name == "at":
        clock.ms = MOMENT + args[0]
    elif name == "trip":
        api.trip()
    elif name == "follow":
        await taker.follow()
    elif name == "offer":
        stream.take(MID, book(asks=[("0.55", "100")]))
        await asyncio.sleep(0)
        await asyncio.gather(*list(taker.sends))
    elif name == "ask":
        api.market_ask = int(args[0])
    elif name == "slow":
        api.create_delay = args[0]
    elif name == "unreachable":
        api.refuse_connect = args[0]
    elif name == "conflict":
        api.create_error = RemoteError("HTTP 409: Conflict")
    elif name == "presign":
        taker.presign(taker.now())
    elif name == "closed":
        api.market_closed = True
    elif name == "rests":
        api.market_rests = True
    elif name == "no_events":
        api.feed = None
    elif name == "feed":
        api.feed = stream.fake_feed = WalletFeed.detached(args[0])
    elif name == "feed_state":
        stream.fake_feed.state = args[0]
    elif name == "due":
        order(taker, args[0])["next_ms"] = 0
    elif name == "fill":
        row = api.orders[order(taker, args[0])["hash"]]
        row["status"], row["amountFilled"] = "CANCELLED", str(args[1] * WEI)
    elif name == "event":
        data = dict(args[0])
        if "order" in data:
            digest = order(taker, data.pop("order"))["hash"]
            data["orderHash"] = digest.upper() if data.pop("upper", False) is True else digest
        taker.presend_event(data, clock.ms)
    elif name == "pause":
        taker.paused = args[0]
    elif name == "tokens":
        pacer = taker.api.pacer
        pacer.per_min, pacer.tokens, pacer.at = 1.0, float(args[0]), time.monotonic()
    elif name == "unpaced":
        taker.api.pacer.per_min = 0.0
    elif name == "refill":
        pacer = taker.api.pacer
        pacer.tokens, pacer.per_min, pacer.at = float(args[0]), float(args[1]), time.monotonic() - args[2]
    elif name == "cool":
        api.main_until = time.monotonic() + 60  # (the main key cooling, a spare free)
    elif name == "left":
        net["limits"] = "" if args[0] is None else f"ratelimit-limit: 2000; ratelimit-remaining: {args[0]}"
    else:
        raise AssertionError(f"no such step: {name}")
    bodies = []
    for body in api.created[seen[0]:]:
        d, o = body["data"], body["data"]["order"]
        bodies.append({"strategy": d["strategy"], "price": d["pricePerShare"], "reserved": d.get("reservedBalancePolicy"),
                       "salt": o["salt"], "maker": o["makerAmount"], "taker": o["takerAmount"], "expiration": o["expiration"],
                       "token": o["tokenId"], "hash": o["hash"]})
    seen[0] = len(api.created)
    now = taker.now()
    rec = taker.record(SLUG, "on")
    orders = [[int(o.get("presend") or 0), o.get("state"), float(o.get("shares") or 0), float(o.get("filled") or 0),
               float(o.get("matched") or 0), None if o.get("next_ms") is None else int(o["next_ms"]) - now]
              for o in (rec or {}).get("orders") or []]
    w = taker.track[SLUG]
    feed = taker.presend_feed
    return {"bodies": bodies, "orders": orders, "sent": rec_i(taker, "presend_sent"), "gone": rec_i(taker, "presend_gone"),
            "word": w["word"], "over": bool(w.get("presend_over")), "text": taker.presend_text(), "error": taker.error,
            "live": len(taker.presend_live), "counts": [taker.presends, taker.presend_matched, taker.presend_waits, taker.presigned],
            "feed": None if feed is None else feed.state}


async def presend_run(run: dict) -> list[dict]:
    """A run of tests/vectors/presend.json from its start: what each step left."""
    rig = await presend_run_rig(run)
    seen = [0]
    try:
        return [await presend_step(rig, step, seen) for step in run["steps"]]
    finally:
        nethttp.http_net("api.predict.fun")["limits"] = ""


def presend_unit(kind: str, args: list):
    """One of the vector's small parts (src/tests.rs's presend_units): a slice of a rule's shares, the pre-send seconds, a salt,
    the status' line."""
    if kind == "slice":
        shares, limit, part = args
        taker = make_taker(START, RULE_PRESEND_MS="50", RULE_PRESEND_PART=part)[0]
        return format(taker.presend_slice(shares, D(limit)).normalize(), "f")
    if kind == "span":
        since, until = args
        taker = make_taker(START, RULE_PRESEND_MS="50", RULE_PRESEND_FROM_S=since, RULE_PRESEND_UNTIL_S=until)[0]
        return list(taker.presend_span())
    if kind == "salt":
        n, now = args
        taker = make_taker(START, RULE_PRESEND_MS="50", RULE_LEAD_MINUTES="300")[0]
        return str(taker.presend_salt({"start": START, "rule": "gold_shut"}, "77001", TOKEN_UP, n, now))
    if kind == "in":
        market, open_ms, after = args
        taker = make_taker(START, RULE_PRESEND_MS="50", RULE_LEAD_MINUTES="300")[0]
        w = {"start": START, "rule": "gold_shut", "market": {} if market else None, "open_ms": open_ms}
        return taker.in_presend(w, MOMENT + after)
    if kind == "text":
        env, (presends, matched, waits, held_why) = args
        taker = make_taker(START, **env)[0]
        taker.presends, taker.presend_matched, taker.presend_waits, taker.presend_held = presends, matched, waits, held_why
        return taker.presend_text()
    raise AssertionError(f"no such unit: {kind}")


class PresendVectorTest(unittest.TestCase):
    def test_the_pre_sending_does_what_the_vector_the_rust_version_is_held_to_says(self) -> None:
        # (tests/vectors/presend.json: written by src/tests.rs's write_the_pre_send_vector — every run's steps taken here as
        # there, and what each left the same to the last field)
        with open(VECTORS, encoding="utf-8") as f:
            vector = json.load(f)
        self.assertGreater(len(vector["runs"]), 0)
        for case in vector["runs"]:
            snaps = run(presend_run(case))
            self.assertEqual(len(snaps), len(case["snaps"]), case["name"])
            for i, (got, want) in enumerate(zip(snaps, case["snaps"])):
                self.assertEqual(got, want, f"{case['name']} step {i}: {case['steps'][i]}")
        for kind, args, want in vector["units"]:
            self.assertEqual(presend_unit(kind, args), want, f"{kind} {args}")


if __name__ == "__main__":
    unittest.main()
