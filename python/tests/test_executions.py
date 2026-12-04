"""The fills' real prices: Predict's record of an order states the shares filled, not what they cost — that is in its match
events. A fill is booked and told at the price it was executed at; while that price is not read, at the order's limit (never
under what it cost), and corrected once it is; the records of a version that booked every fill at the limit are priced again."""
from __future__ import annotations

import asyncio
import datetime as dt
import json
import os
import shutil
import tempfile
import time
import unittest
import urllib.parse

from fakes import WEI, FakeApi, Notices, book, make_taker, market_of, match_event, run
from ruletaker import predict, rules
from ruletaker import taker as T
from ruletaker.predict import Execution, PredictApi, RemoteError
from ruletaker.store import Store
from ruletaker.util import day_of, money

UTC = dt.timezone.utc
START = int(dt.datetime(2026, 11, 18, 22, 0, tzinfo=UTC).timestamp() * 1000)  # 17:00 EST = 06:00 Beijing: gold's first shut window
SLUG = f"xau-updown-15m-{START // 1000}"
MID = "77001"
VECTORS = os.path.join(os.path.dirname(os.path.dirname(os.path.dirname(os.path.abspath(__file__)))), "tests", "vectors", "executions.json")


def slug_of(start: int) -> str:
    return f"xau-updown-15m-{start // 1000}"


async def filled_taker(shares: float, store: Store | None = None, **env: str):
    """An order filled ``shares`` as it lands (the offer at 55¢, the rule's limit 58¢), its fill read."""
    taker, api, _chain, stream, clock = make_taker(START - 3_600_000, store=store, **env)
    taker.telegram = told = Notices()
    taker.plan(taker.now())
    taker.planned_ms = taker.now()
    api.categories[SLUG] = MID
    api.markets[MID] = market_of(MID, SLUG, START)
    await taker.turn()
    api.fill_on_create = shares
    stream.take(MID, book(asks=[("0.55", "100")]))
    await asyncio.sleep(0)
    await asyncio.gather(*taker.sends)
    clock.ms += T.FILL_READ_MS
    await taker.follow()
    return taker, api, clock, told, taker.record(SLUG, "on")["orders"][0]


def match_reads(api: FakeApi) -> int:
    return sum(1 for c in api.calls if c[0] == "matches")


def old_record(at: int, digest: str, shares: float, settled: bool) -> dict:
    """A record as a version before this one left it: its fills booked at the order's limit, no word of what was told."""
    rec = {"slug": slug_of(at), "mode": "on", "rule": "gold_shut", "side": "up", "name": "黄金 15分涨跌", "market_id": MID,
           "start_ms": at, "end_ms": at + 900_000, "index_set": 1,
           "orders": [{"hash": digest, "id": "9", "state": "final", "shares": shares, "filled": shares, "limit": 0.58, "avg": None,
                       "fee_bps": 200, "at": at - 60_000, "filled_ms": at - 58_000, "expires": at // 1000 - 5}]}
    if settled:
        rec.update(result="up", pnl=round(shares * (1 - 0.02 * 0.42 / 0.58) - shares * 0.58, 6), settled_ms=at + 1_000_000,
                   settled_day=day_of(at + 1_000_000))
    return rec


class ExecutionTest(unittest.TestCase):
    def test_a_fill_is_booked_and_told_at_the_price_it_was_executed_at(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(30)
            api.exec_price = 55 * WEI // 100  # the sellers asked 55¢: the order's 58¢ is only its limit
            # the fill is seen, its price not yet: nothing told, and booked at the limit meanwhile
            self.assertEqual((o["filled"], o["avg_stated"], rules.order_avg(o), o["exec_ms"]), (30.0, False, 0.58, clock.ms))
            self.assertEqual((told.told("成交"), match_reads(api)), ([], 0))
            await taker.executions()
            self.assertEqual(api.calls[-1], ("matches", (o["hash"],)))
            self.assertEqual((o["avg"], o["avg_stated"], o["exec_ms"], o["exec_tries"]), (0.55, True, 0, 1))
            fee = 30 * 0.02 * 0.45 / 0.55  # (2% of min(p, 1 − p) a share, taken in shares)
            self.assertAlmostEqual(o["fee"], fee, places=9)
            self.assertTrue("exec_error" not in o and o["told"] == 30.0 and "told_cost" not in o, o)
            fills = told.told("成交")
            self.assertEqual(len(fills), 1, fills)
            self.assertIn("规则吃单成交：", fills[0])
            self.assertIn("买涨 55.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢）", fills[0])
            # told once, read once: nothing left to do for it
            await taker.executions()
            self.assertEqual((len(told.told("成交")), match_reads(api)), (1, 1))
            self.assertEqual((taker.pricing, told.told("记账更正")), (set(), []))
            rec = taker.record(SLUG, "on")
            self.assertAlmostEqual(rules.cost(rec), 16.5, places=9)
            self.assertAlmostEqual(rules.net(rec), 30 - fee, places=9)
            self.assertAlmostEqual(rules.avg_price(rec), 0.55, places=12)
            # the rest withdrawn, the order final: the money it took is what the fills cost — $16.50, not 30 × 58¢
            clock.ms += 1_000
            await taker.follow()
            clock.ms += T.LATE_FILL_MS
            await taker.follow()
            self.assertEqual(o["state"], "final")
            self.assertAlmostEqual(taker.usd(), 1000 - 16.5, places=9)
            self.assertAlmostEqual(rules.spent_on(taker.recs, day_of(taker.now()), "on"), 16.5, places=9)
            self.assertAlmostEqual(rules.open_cost(taker.recs), 16.5, places=9)
            # settled on Predict's result: the shares kept (the fee as Predict took it) less what they cost
            api.markets[MID]["outcomes"][0]["status"] = "WON"
            clock.ms = START + 15 * 60_000 + T.SETTLE_AFTER_MS
            await taker.settle()
            self.assertAlmostEqual(taker.record(SLUG, "on")["pnl"], 30 - fee - 16.5, places=6)
            # the self-check: every fill's price is Predict's own
            self.assertIn("✅ 记账：1 张有成交的单，成交价都按 Predict 的成交记录核对过", await taker.self_check())
        run(go())

    def test_a_fill_whose_price_is_not_read_yet_is_booked_at_the_limit_and_corrected_when_it_is(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(50)
            api.match_mode = "none"  # Predict's match events lag its record of the order
            seen = clock.ms
            await taker.executions()
            self.assertEqual((match_reads(api), o["avg_stated"], o["exec_tries"], o["exec_ms"]), (1, False, 1, seen + T.EXEC_RETRY_MS))
            self.assertEqual(o["exec_error"], "Predict 的成交记录里还没有这张单")
            self.assertEqual(rules.order_avg(o), 0.58)
            self.assertEqual(told.told("成交"), [], "its price is being read: not told at a price that may be wrong")
            # not asked again before its time; then again, each wait twice the last
            clock.ms += T.EXEC_RETRY_MS - 1
            await taker.executions()
            self.assertEqual(match_reads(api), 1)
            clock.ms += 1
            await taker.executions()
            self.assertEqual((match_reads(api), o["exec_ms"]), (2, seen + 3 * T.EXEC_RETRY_MS))
            self.assertEqual(told.told("成交"), [])
            # FILL_TELL_MS after the fill was seen and still no price: told at the limit, and said to be
            clock.ms = seen + T.FILL_TELL_MS - 1
            await taker.executions()
            self.assertEqual(told.told("成交"), [])
            clock.ms = seen + T.FILL_TELL_MS
            await taker.executions()
            fills = told.told("成交")
            self.assertEqual((len(fills), match_reads(api)), (1, 3), fills)
            self.assertIn("买涨 58.0¢ × 50 份（累计 50/50；黄金休市 4 档 ≤58¢；实际成交价还没从 Predict 读全，没读到的部分先按限价记，读到后更正）", fills[0])
            self.assertEqual((o["told"], o["told_cost"], o["exec_ms"]), (50.0, 29.0, seen + 7 * T.EXEC_RETRY_MS))
            self.assertIn("⚠️ 记账：1 张有成交的单，0 张的成交价按 Predict 的成交记录核对过；1 张还没读到（先按限价记：成本只会多算不会少算；"
                          "接着读——Predict 的成交记录里还没有这张单）", await taker.self_check())
            # the window settles meanwhile: at the limit, the most it can have cost
            clock.ms += 1_000
            await taker.follow()
            self.assertEqual(o["state"], "final")
            api.markets[MID]["outcomes"][0]["status"] = "WON"
            settle_at = START + 15 * 60_000 + T.SETTLE_AFTER_MS
            clock.ms = settle_at
            o["exec_ms"] = settle_at + 1
            await taker.settle()
            at_limit = 50 * (1 - 0.02 * 0.42 / 0.58) - 29.0
            self.assertAlmostEqual(taker.record(SLUG, "on")["pnl"], at_limit, places=6)
            self.assertAlmostEqual(taker.today_pnl(), at_limit, places=6)
            # the events come — the sellers had asked 53¢: booked at it, the P&L worked out again, one line for the correction
            api.match_mode, api.exec_price = "", 53 * WEI // 100
            clock.ms += 1
            await taker.executions()
            self.assertEqual((o["avg"], o["avg_stated"], "told_cost" in o, "exec_error" in o), (0.53, True, False, False))
            fee = 50 * 0.02 * 0.47 / 0.53
            pnl = taker.record(SLUG, "on")["pnl"]
            self.assertAlmostEqual(pnl, 50 - fee - 26.5, places=6)
            fixes = told.told("记账更正")
            self.assertEqual(len(fixes), 1, fixes)
            gain = money(pnl - round(at_limit, 6))
            self.assertIn("🧾 规则吃单记账更正：1 张单的成交价按 Predict 的成交记录改成了实际成交价（之前按限价记的），成本 $29.00 → $26.50；已结算的盈亏相应改了 ", fixes[0])
            self.assertTrue(fixes[0].endswith(gain) and gain.startswith("+$2."), (fixes[0], gain))
            self.assertEqual(len(told.told("成交：")), 1, "the fill itself is not told again")
            # (the day's P&L — the loss stop's — is the corrected one)
            self.assertAlmostEqual(taker.today_pnl(), pnl, places=9)
            await taker.executions()
            self.assertEqual((taker.pricing, len(told.told("记账更正"))), (set(), 1))
        run(go())

    def test_events_for_part_of_the_fills_book_the_rest_at_the_limit(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(30)
            api.match_mode, api.exec_price = "half", 55 * WEI // 100  # 15 of the 30 shares in the events so far
            await taker.executions()
            self.assertEqual((o["avg_stated"], o["exec_shares"], o["exec_error"]), (False, 15.0, "Predict 的成交记录还没有这张单的全部成交"))
            self.assertAlmostEqual(o["avg"], (15 * 0.55 + 15 * 0.58) / 30, places=12)
            # (no fee taken from events that are not the whole of it: the rate's, at the price booked)
            self.assertAlmostEqual(rules.net(taker.record(SLUG, "on")), 30 * (1 - 0.02 * 0.435 / 0.565), places=9)
            self.assertEqual(told.told("成交"), [])
            # the other half comes: the whole at its price
            api.match_mode = ""
            clock.ms += T.EXEC_RETRY_MS
            await taker.executions()
            self.assertEqual((o["avg"], o["avg_stated"], o["exec_shares"]), (0.55, True, 30.0))
            fills = told.told("成交")
            self.assertTrue(len(fills) == 1 and "买涨 55.0¢ × 30 份（累计 30/50；" in fills[0] and "限价记" not in fills[0], fills)
            self.assertEqual(told.told("记账更正"), [], "nothing was told at another price")
        run(go())

    def test_a_read_of_the_match_events_that_fails_is_tried_again_and_given_up_after_a_day(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(50)
            api.match_mode = "error"
            seen = clock.ms
            await taker.executions()
            self.assertTrue("503" in o["exec_error"] and o["avg_stated"] is False and not o.get("avg"), o)
            clock.ms += T.EXEC_RETRY_MS
            # each wait twice the last, EXEC_RETRY_MAX_MS at the most
            waits = []
            for _ in range(12):
                await taker.executions()
                waits.append(o["exec_ms"] - clock.ms)
                clock.ms = o["exec_ms"]
            self.assertEqual(waits[:4], [2_000, 4_000, 8_000, 16_000])
            self.assertEqual(waits[9:], [T.EXEC_RETRY_MAX_MS] * 3)
            self.assertEqual(match_reads(api), 13)
            self.assertEqual(len(told.told("成交")), 1, "told at the limit FILL_TELL_MS on")
            # a day and more after the fill, the reads failing still: no answer is no word of its fills — tried on, not given up
            clock.ms = seen + T.EXEC_GIVE_UP_MS + T.EXEC_RETRY_MAX_MS
            await taker.executions()
            self.assertEqual((match_reads(api), o.get("exec_gave_up"), o["exec_ms"]), (14, None, clock.ms + T.EXEC_RETRY_MAX_MS))
            text = await taker.self_check()
            self.assertTrue("1 张还没读到" in text and "读了一天" not in text, text)
            # Predict answers again — and its events still have nothing of it: given up, booked at the limit for good, never
            # asked again
            api.match_mode = "none"
            clock.ms = o["exec_ms"]
            await taker.executions()
            self.assertTrue(o["exec_gave_up"] is True and o["exec_ms"] == 0 and o["avg_stated"] is False and rules.order_avg(o) == 0.58, o)
            reads = match_reads(api)
            self.assertEqual(reads, 15)
            clock.ms += T.EXEC_RETRY_MAX_MS
            await taker.executions()
            self.assertEqual((match_reads(api), taker.pricing), (reads, set()))
            self.assertIn("⚠️ 记账：1 张有成交的单，0 张的成交价按 Predict 的成交记录核对过；1 张读了一天也没读全，按限价记", await taker.self_check())
            self.assertEqual(told.told("记账更正"), [])
        run(go())

    def test_the_fills_an_earlier_version_booked_at_the_limit_are_priced_from_the_match_events(self) -> None:
        async def go() -> None:
            # 30 orders of the last days, every one filled at 53¢ under its limit of 58¢; the newest window not settled yet
            folder = tempfile.mkdtemp(prefix="ruletaker-reprice-")
            path = os.path.join(folder, "t.sqlite3")
            store, now, events = Store(path), START + 3_600_000, []
            for k in range(30):
                at, digest = START - k * 900_000, f"0xold{k:02d}"
                store.put(rules.PREFIX + slug_of(at), old_record(at, digest, 10.0, k > 0))
                # (the oldest was executed at its limit: read like the rest, and nothing of it to correct)
                events.append(match_event(digest, 10 * WEI, (53 if k < 29 else 58) * WEI // 100, 200))
            self.assertTrue(store.flush(10.0))
            taker, api, _chain, _stream, _clock = make_taker(now, store=Store(path), RULE_RECORD="off")
            api.match_rows = events
            taker.telegram = told = Notices()
            self.assertEqual(len(taker.pricing), 30)
            before = sum(float(r.get("pnl") or 0) for r in taker.recs.values())
            # MATCH_HASHES orders a read, the newest fills first; one line for the lot, once all are read
            await taker.executions()
            named = api.calls[-1][1]
            self.assertEqual((len(named), named[0], named[24]), (predict.MATCH_HASHES, "0xold00", "0xold24"))
            self.assertEqual(told.told("记账更正"), [], "more to read: not told by halves")
            # (the key cools meanwhile — a 429: nothing read, and the correction still waits for the rest)
            api.blocked_until = time.monotonic() + 30
            await taker.executions()
            self.assertEqual((match_reads(api), told.told("记账更正"), taker.repriced["orders"]), (1, [], 25))
            api.blocked_until = 0.0
            await taker.executions()
            self.assertEqual(match_reads(api), 2)
            fixes = told.told("记账更正")
            self.assertEqual(len(fixes), 1, fixes)
            after = sum(float(r.get("pnl") or 0) for r in taker.recs.values())
            self.assertIn("29 张单的成交价", fixes[0])
            self.assertIn("成本 $168.20 → $153.70", fixes[0])
            self.assertTrue(fixes[0].endswith(f"已结算的盈亏相应改了 {money(after - before)}"), (fixes[0], after - before))
            fee = 10 * 0.02 * 0.47 / 0.53
            for rec in taker.recs.values():
                o = rec["orders"][0]
                at_limit = o["hash"] == "0xold29"
                self.assertEqual((o["avg"], o["avg_stated"], o["told"]), (0.58 if at_limit else 0.53, True, 10.0))
                if at_limit:
                    self.assertEqual(rec["pnl"], old_record(0, "", 10.0, True)["pnl"], "at its limit: as it was")
                elif rec.get("pnl") is not None:
                    self.assertAlmostEqual(rec["pnl"], 10 - fee - 5.3, places=6)
            self.assertEqual(taker.pricing, set())
            # the fills themselves were told when they came: not again
            self.assertEqual(told.told("成交："), [])
            await taker.executions()
            self.assertEqual((match_reads(api), len(told.told("记账更正"))), (2, 1))
            # (what was read is on the disk: a restart asks nothing again)
            self.assertTrue(taker.store.flush(10.0))
            again = make_taker(now, store=Store(path), RULE_RECORD="off")[0]
            self.assertEqual((again.pricing, len(again.recs)), (set(), 30))
            shutil.rmtree(folder, ignore_errors=True)
        run(go())

    def test_more_of_an_order_filled_later_is_told_as_more_and_priced_with_the_rest(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(30)
            api.exec_price = 55 * WEI // 100
            await taker.executions()
            digest = o["hash"]
            self.assertEqual(len(told.told("成交")), 1)
            # 12 more of it taken while its rest was on the book (as the maker: at its own 58¢, no fee) — Predict's record first
            api.orders[digest]["amountFilled"] = str(42 * WEI)
            taken = match_event(digest, 30 * WEI, 55 * WEI // 100, 200)
            resting = match_event("0xother", 12 * WEI, 58 * WEI // 100, 200)
            resting["makers"][0].update(hash=digest.upper(), quoteType="Bid")  # (a hash in capitals is the same order)
            # (the same event read twice — two pages — counts once; one of another order alone is not ours)
            api.match_rows = [json.loads(json.dumps(resting)), taken, resting, match_event("0xother", 5 * WEI, WEI // 2, 200)]
            clock.ms += 1_000
            await taker.follow()
            self.assertEqual((o["filled"], o["avg_stated"], o["told"]), (42.0, False, 30.0))
            # (the new shares at the limit until their price is read)
            self.assertAlmostEqual(o["avg"], (30 * 0.55 + 12 * 0.58) / 42, places=12)
            await taker.executions()
            fee = 30 * 0.02 * 0.45 / 0.55
            self.assertIs(o["avg_stated"], True)
            self.assertAlmostEqual(o["avg"], (16.5 + 6.96) / 42, places=12)
            self.assertAlmostEqual(o["fee"], fee, places=9)
            fills = told.told("成交")
            self.assertEqual(len(fills), 2, fills)
            self.assertIn("买涨 再成交 12 份（这张单累计 42/50，均价 55.9¢；黄金休市 4 档 ≤58¢）", fills[1])
            self.assertEqual(told.told("记账更正"), [])
        run(go())

    def test_a_price_above_the_limit_is_never_taken_for_a_buy(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(30)
            api.exec_price = 61 * WEI // 100  # (not this order's: a buy at 58¢ pays 58¢ at the most)
            await taker.executions()
            self.assertEqual((o["avg_stated"], o.get("avg"), o["exec_error"]), (False, None, "成交记录里的价格高过这张单的限价：没有采用"))
            self.assertEqual(told.told("成交"), [])
            text = await taker.self_check()
            self.assertIn("1 张还没读到", text)
            self.assertIn("——成交记录里的价格高过这张单的限价：没有采用", text)
            # its next read is due — and the key cools (a 429): not asked while it does
            clock.ms += T.EXEC_RETRY_MS
            reads = match_reads(api)
            api.blocked_until = time.monotonic() + 30
            await taker.executions()
            self.assertEqual((match_reads(api), o["exec_tries"]), (reads, 1))
        run(go())

    def test_more_of_an_order_an_earlier_version_left_open_is_told_as_more_and_what_that_version_told_is_corrected(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(20)
            digest = o["hash"]
            # the order as a version before this one left it: its 20 shares booked — and told — at its limit, no word of either
            for k in ("told", "avg_stated", "exec_ms", "exec_since", "exec_tries"):
                o.pop(k, None)
            taker.pricing.clear()
            # 10 more of it taken since; the sellers of all 30 had asked 55¢
            api.orders[digest]["amountFilled"] = str(30 * WEI)
            api.exec_price = 55 * WEI // 100
            clock.ms += 1_000
            await taker.follow()
            self.assertEqual((o["filled"], o["told"], o["told_cost"]), (30.0, 20.0, 11.6))
            await taker.executions()
            self.assertTrue(o["avg_stated"] is True and o["avg"] == 0.55 and o["told"] == 30.0 and "told_cost" not in o, o)
            # the 10 new shares told as more of it; the 20 told at 58¢ before: one line for what they really cost
            fills = told.told("成交：")
            self.assertEqual(len(fills), 1, fills)
            self.assertIn("买涨 再成交 10 份（这张单累计 30/50，均价 55.0¢；黄金休市 4 档 ≤58¢）", fills[0])
            fixes = told.told("记账更正")
            self.assertTrue(len(fixes) == 1 and "1 张单的成交价" in fixes[0] and fixes[0].endswith("成本 $11.60 → $11.00"), fixes)
        run(go())

    def test_a_fill_taken_while_the_order_rested_pays_no_fee_and_a_settled_p_l_follows_that(self) -> None:
        async def go() -> None:
            taker, api, clock, told, o = await filled_taker(30)
            api.match_mode = "none"  # (the match events late: told, and settled, at the limit with the rate's fee)
            digest = o["hash"]
            clock.ms += T.FILL_TELL_MS
            await taker.executions()
            self.assertEqual((len(told.told("成交：")), o["told_cost"]), (1, 17.4))
            await taker.follow()
            clock.ms += T.LATE_FILL_MS
            await taker.follow()
            self.assertEqual(o["state"], "final")
            api.markets[MID]["outcomes"][0]["status"] = "WON"
            clock.ms = START + 15 * 60_000 + T.SETTLE_AFTER_MS
            await taker.settle()
            with_fee = 30 * (1 - 0.02 * 0.42 / 0.58) - 17.4
            self.assertAlmostEqual(taker.record(SLUG, "on")["pnl"], with_fee, places=6)
            self.assertAlmostEqual(taker.today_pnl(), with_fee, places=6)
            # the events come: all 30 were taken while the order rested on the book — at its own 58¢, and a maker pays no fee
            rested = match_event("0xother", 30 * WEI, 58 * WEI // 100, 200)
            rested["makers"][0]["hash"] = digest
            api.match_rows = [rested]
            api.match_mode = ""
            clock.ms = o["exec_ms"]
            await taker.executions()
            self.assertEqual((o["avg_stated"], o["avg"], o["fee"], "told_cost" in o), (True, 0.58, 0.0, False))
            # the price is the one told — the fee is not: the P&L settled with it worked out again, and said
            self.assertAlmostEqual(taker.record(SLUG, "on")["pnl"], 12.6, places=6)
            fixes = told.told("记账更正")
            self.assertEqual(len(fixes), 1, fixes)
            gain = money(12.6 - round(with_fee, 6))
            self.assertTrue(fixes[0].endswith(f"🧾 规则吃单记账更正：手续费按 Predict 的成交记录改成了实际收的，已结算的盈亏相应改了 {gain}"), fixes[0])
            self.assertTrue(gain.startswith("+$0.43") and "张单" not in fixes[0], gain)
            self.assertAlmostEqual(taker.today_pnl(), 12.6, places=6)
            # (nothing left of it: no second word)
            await taker.executions()
            self.assertEqual((taker.pricing, len(told.told("记账更正"))), (set(), 1))
        run(go())

    def test_a_fill_in_the_match_events_that_does_not_read_keeps_the_order_at_its_limit(self) -> None:
        async def go() -> None:
            taker, api, _clock, told, o = await filled_taker(30)
            digest = o["hash"]
            # two events for the 30 shares — the second with a price that is none (two dollars a share): the sums are not the whole
            odd = match_event(digest, 10 * WEI, 55 * WEI // 100, 200)
            odd["taker"]["price"] = str(2 * WEI)
            odd["transactionHash"] = "0xodd"
            api.match_rows = [match_event(digest, 20 * WEI, 55 * WEI // 100, 200), odd]
            await taker.executions()
            self.assertEqual((o["avg_stated"], o["exec_error"], o["exec_shares"]), (False, "Predict 的成交记录里有一笔读不懂", 20.0))
            # (the 20 that read at their price, the 10 that did not at the limit)
            self.assertAlmostEqual(o["avg"], (20 * 0.55 + 10 * 0.58) / 30, places=12)
            self.assertEqual(told.told("成交"), [])
            text = await taker.self_check()
            self.assertIn("1 张还没读到", text)
            self.assertIn("——Predict 的成交记录里有一笔读不懂", text)
        run(go())

    def test_a_correction_under_half_a_cent_is_not_worth_a_line_and_one_left_over_is_told(self) -> None:
        async def go() -> None:
            # (before any fill: the self-check says how fills are priced)
            fresh = make_taker(START - 3_600_000)[0]
            self.assertIn("✅ 记账：成交价按 Predict 的成交记录记（还没有成交的单）", await fresh.self_check())
            # told at the limit for want of the price — which comes to a hundredth of a cent a share less
            taker, api, clock, told, o = await filled_taker(30)
            api.match_mode = "none"
            clock.ms += T.FILL_TELL_MS
            await taker.executions()
            self.assertEqual(len(told.told("成交：")), 1)
            api.match_mode, api.exec_price = "", 5_799 * WEI // 10_000
            clock.ms = o["exec_ms"]
            await taker.executions()
            self.assertTrue(o["avg_stated"] is True and o["avg"] == 0.5799 and "told_cost" not in o, o)
            self.assertEqual(told.told("记账更正"), [], "$17.40 → $17.397: nobody's time")
            self.assertEqual(taker.repriced, {"orders": 0, "before": 0.0, "after": 0.0, "pnl": 0.0})
            # a correction left untold with no order left waiting (its record gone meanwhile) is told all the same
            taker.repriced = {"orders": 2, "before": 30.0, "after": 28.5, "pnl": 0.0}
            self.assertEqual(taker.pricing, set())
            await taker.executions()
            fixes = told.told("记账更正")
            self.assertTrue(len(fixes) == 1 and fixes[0].endswith(
                "2 张单的成交价按 Predict 的成交记录改成了实际成交价（之前按限价记的），成本 $30.00 → $28.50"), fixes)
        run(go())

    def test_what_was_told_of_a_fill_is_on_the_disk_and_a_restart_tells_nothing_again(self) -> None:
        async def go() -> None:
            folder = tempfile.mkdtemp(prefix="ruletaker-told-")
            path = os.path.join(folder, "t.sqlite3")
            taker, api, clock, told, _o = await filled_taker(30, store=Store(path), RULE_RECORD="off")
            # its price not read: told at the limit FILL_TELL_MS on — and that it was told, and at what, is kept
            api.match_mode = "none"
            clock.ms += T.FILL_TELL_MS
            await taker.executions()
            self.assertEqual(len(told.told("成交：")), 1)
            self.assertTrue(taker.store.flush(10.0))
            # the service starts again: the order's price is still wanted — its fill is not told a second time
            again, api2, _chain, _stream, clock2 = make_taker(clock.ms, store=Store(path), RULE_RECORD="off")
            again.telegram = told2 = Notices()
            kept = again.record(SLUG, "on")["orders"][0]
            self.assertEqual((kept["told"], kept["told_cost"], len(again.pricing)), (30.0, 17.4, 1))
            api2.match_mode = "none"
            clock2.ms += T.EXEC_RETRY_MAX_MS
            await again.executions()
            self.assertEqual((match_reads(api2), told2.told("成交")), (1, []))
            shutil.rmtree(folder, ignore_errors=True)
        run(go())

    def test_an_order_predict_s_events_never_name_is_given_up_a_day_after_its_fill_and_not_a_moment_before(self) -> None:
        async def go() -> None:
            taker, api, clock, _told, o = await filled_taker(50)
            api.match_mode = "none"  # (Predict answers each time: nothing of this order in its events)
            seen = clock.ms
            clock.ms = seen + T.EXEC_GIVE_UP_MS - T.EXEC_RETRY_MS
            await taker.executions()
            self.assertEqual((o.get("exec_gave_up"), o["exec_since"], o["exec_ms"]), (None, seen, seen + T.EXEC_GIVE_UP_MS))
            clock.ms = o["exec_ms"]
            await taker.executions()
            self.assertEqual((o.get("exec_gave_up"), o["exec_ms"], match_reads(api), taker.pricing), (True, 0, 2, set()))
        run(go())

    def test_a_fill_given_up_on_before_it_was_told_is_told_at_the_limit_for_good(self) -> None:
        async def go() -> None:
            # the fill seen — and the service down for a day before its price was read or a word of it told
            taker, api, clock, told, o = await filled_taker(30)
            api.match_mode = "none"
            clock.ms += T.EXEC_GIVE_UP_MS
            await taker.executions()
            self.assertEqual((o.get("exec_gave_up"), o["told"], o["told_cost"], taker.pricing), (True, 30.0, 17.4, set()))
            fills = told.told("成交：")
            self.assertEqual(len(fills), 1, fills)
            # (no correction is to come: not said to)
            self.assertIn("买涨 58.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢；Predict 的成交记录里一直没有这张单的全部成交，按限价记）", fills[0])
        run(go())

    def test_more_of_an_order_filled_while_its_price_is_being_tried_begins_the_waits_again(self) -> None:
        async def go() -> None:
            taker, api, clock, _told, o = await filled_taker(20)
            api.match_mode = "none"
            seen = clock.ms
            for _ in range(4):  # (tried at once, then 1, 2 and 4 seconds on: the next wait would be 8)
                await taker.executions()
                clock.ms = o["exec_ms"]
            self.assertEqual((o["exec_tries"], o["exec_since"], clock.ms - seen), (4, seen, 15 * T.EXEC_RETRY_MS))
            # 10 more of it are taken: their price asked at once — and the waits, and the day it is tried for, begin again
            api.orders[o["hash"]]["amountFilled"] = str(30 * WEI)
            await taker.follow()
            self.assertEqual((o["filled"], o["exec_tries"], o["exec_since"], o["exec_ms"]), (30.0, 0, clock.ms, clock.ms))
            await taker.executions()
            self.assertEqual((match_reads(api), o["exec_tries"], o["exec_ms"]), (5, 1, clock.ms + T.EXEC_RETRY_MS))
        run(go())

    def test_a_fill_priced_and_not_told_yet_when_the_service_stopped_is_told_when_it_starts_again(self) -> None:
        async def go() -> None:
            folder = tempfile.mkdtemp(prefix="ruletaker-untold-")
            path = os.path.join(folder, "t.sqlite3")
            taker, api, clock, _told, o = await filled_taker(30, store=Store(path), RULE_RECORD="off")
            api.exec_price = 55 * WEI // 100
            # its price read and booked — and the service stops before the fill is told
            key = rules.rid(SLUG, "on")
            rows, _ = await api.matches([o["hash"]])
            taker.price_order(key, o["hash"], rows, "", taker.now())
            taker.save(taker.record(SLUG, "on"))
            self.assertTrue(taker.store.flush(10.0))
            again, api2 = make_taker(clock.ms, store=Store(path), RULE_RECORD="off")[:2]
            again.telegram = told2 = Notices()
            kept = again.record(SLUG, "on")["orders"][0]
            self.assertEqual((kept["avg_stated"], kept["avg"], kept["told"], again.pricing), (True, 0.55, 0.0, {(key, kept["hash"])}))
            # told as it starts again, at its price — and Predict asked nothing: the price is on the disk
            await again.executions()
            fills = told2.told("成交：")
            self.assertTrue(len(fills) == 1 and "买涨 55.0¢ × 30 份（累计 30/50；黄金休市 4 档 ≤58¢）" in fills[0], fills)
            self.assertEqual((match_reads(api2), again.pricing, kept["told"]), (0, set(), 30.0))
            shutil.rmtree(folder, ignore_errors=True)
        run(go())

    def test_the_self_check_counts_the_real_orders_with_fills_and_names_the_first_reason_there_is(self) -> None:
        async def go() -> None:
            # an order that took nothing has no fill to price
            taker, api, _clock, _told, o = await filled_taker(0)
            self.assertEqual((float(o.get("filled") or 0), taker.pricing), (0.0, set()))
            self.assertIn("✅ 记账：成交价按 Predict 的成交记录记（还没有成交的单）", await taker.self_check())
            # nor has a window only recorded (paper): none of its orders is on Predict — not when it is made, not after a restart
            folder = tempfile.mkdtemp(prefix="ruletaker-paper-")
            path = os.path.join(folder, "t.sqlite3")
            taker, api, _chain, stream, clock = make_taker(START - 3_600_000, store=Store(path), RULE_TAKER="paper", RULE_RECORD="off")
            taker.plan(taker.now())
            taker.planned_ms = taker.now()
            api.categories[SLUG] = MID
            api.markets[MID] = market_of(MID, SLUG, START)
            await taker.turn()
            stream.take(MID, book(asks=[("0.55", "100")]))
            await asyncio.sleep(0)
            paper = taker.record(SLUG, "paper")["orders"][0]
            self.assertTrue(paper["paper"] is True and paper["filled"] == 50.0, paper)
            self.assertTrue(taker.store.flush(10.0))
            for it in (taker, make_taker(clock.ms, store=Store(path), RULE_TAKER="paper", RULE_RECORD="off")[0]):
                self.assertEqual((len(it.recs), it.pricing), (1, set()))
                self.assertIn("✅ 记账：成交价按 Predict 的成交记录记（还没有成交的单）", await it.self_check())
            shutil.rmtree(folder, ignore_errors=True)
            # 26 orders an earlier version left, and Predict's events have nothing of them (but one above its limit for the
            # newest): the 25 newest were tried — the oldest, the first of the records, waits its turn with no reason yet. The
            # line names the first reason there is
            folder = tempfile.mkdtemp(prefix="ruletaker-reason-")
            path = os.path.join(folder, "t.sqlite3")
            store = Store(path)
            for k in reversed(range(26)):  # (the oldest written first, as the days wrote them)
                at = START - k * 900_000
                store.put(rules.PREFIX + slug_of(at), old_record(at, f"0xold{k:02d}", 10.0, True))
            self.assertTrue(store.flush(10.0))
            taker, api = make_taker(START + 3_600_000, store=Store(path), RULE_RECORD="off")[:2]
            api.match_rows = [match_event("0xold00", 10 * WEI, 61 * WEI // 100, 200)]
            await taker.executions()
            kept = [r["orders"][0] for r in taker.recs.values()]
            self.assertEqual([(o["hash"], o.get("exec_error")) for o in (kept[0], kept[1], kept[-1])],
                             [("0xold25", None), ("0xold24", "Predict 的成交记录里还没有这张单"), ("0xold00", "成交记录里的价格高过这张单的限价：没有采用")])
            self.assertEqual(match_reads(api), 1)
            self.assertIn("⚠️ 记账：26 张有成交的单，0 张的成交价按 Predict 的成交记录核对过；26 张还没读到（先按限价记：成本只会多算不会少算；"
                          "接着读——Predict 的成交记录里还没有这张单）", await taker.self_check())
            shutil.rmtree(folder, ignore_errors=True)
        run(go())


class MatchesTest(unittest.TestCase):
    """PredictApi.matches: the request as Predict takes it, the pages followed by their cursor, no further than MATCH_PAGES."""

    def api(self, pages: list) -> tuple[PredictApi, list]:
        api, asked = PredictApi("https://api.predict.fun/v1", "k", None, 0), []

        async def call(method: str, path: str, *more, **named):
            asked.append(f"{method} {path}")
            if not pages:
                return {"success": True, "data": []}
            after = path.partition("&after=")[2]
            # (the first page with no cursor named, then the one after the page whose cursor is named)
            at = 0 if not after else next((i + 1 for i, p in enumerate(pages) if urllib.parse.quote(str(p.get("cursor"))) == after), len(pages))
            return pages[at] if at < len(pages) else {"success": True, "data": []}
        api.call = call
        return api, asked

    def test_the_match_events_are_read_page_by_page_and_no_further_than_a_few(self) -> None:
        def event(k: int) -> dict:
            return match_event("0xaa", k * WEI, WEI // 2, 200)

        async def go() -> None:
            # no order named: nothing asked
            api, asked = self.api([])
            self.assertEqual((await api.matches([]), await api.matches(["", ""]), asked), (([], False), ([], False), []))
            # one page and no cursor: the whole of it — the hashes in small letters, the most events a page takes
            api, asked = self.api([{"success": True, "cursor": None, "data": [event(1), event(2)]}])
            rows, more = await api.matches(["0xAA", "", "0xbb"])
            self.assertEqual((len(rows), more), (2, False))
            self.assertEqual(asked, ["GET /orders/matches?first=150&orderHashes=0xaa,0xbb"])
            # the pages a cursor names are followed — the cursor as Predict gave it, written safe for an address
            api, asked = self.api([{"success": True, "cursor": "a+b/c=", "data": [event(1)]},
                                   {"success": True, "cursor": 7, "data": [event(2)]},
                                   {"success": True, "cursor": "", "data": [event(3)]},
                                   {"success": True, "cursor": "never", "data": [event(4)]}])
            rows, more = await api.matches(["0xaa"])
            self.assertEqual(([r["amountFilled"] for r in rows], more), ([str(WEI), str(2 * WEI), str(3 * WEI)], False))
            self.assertEqual(asked, ["GET /orders/matches?first=150&orderHashes=0xaa",
                                     "GET /orders/matches?first=150&orderHashes=0xaa&after=a%2Bb/c%3D",
                                     "GET /orders/matches?first=150&orderHashes=0xaa&after=7"])
            # a page with nothing in it ends the read, whatever cursor it names (never asked round and round)
            api, asked = self.api([{"success": True, "cursor": "x", "data": [event(1)]}, {"success": True, "cursor": "y", "data": []},
                                   {"success": True, "cursor": "z", "data": [event(2)]}])
            self.assertEqual((len((await api.matches(["0xaa"]))[0]), len(asked)), (1, 2))
            # MATCH_PAGES pages at the most: that more were left is said
            api, asked = self.api([{"success": True, "cursor": f"c{k}", "data": [event(k + 1)]} for k in range(predict.MATCH_PAGES + 3)])
            rows, more = await api.matches(["0xaa"])
            self.assertEqual((len(rows), more, len(asked)), (predict.MATCH_PAGES, True, predict.MATCH_PAGES))
            # (the last page allowed, and it was the last there is: nothing left)
            api, asked = self.api([{"success": True, "cursor": f"c{k}" if k < predict.MATCH_PAGES - 1 else None, "data": [event(k + 1)]}
                                   for k in range(predict.MATCH_PAGES)])
            self.assertEqual(((await api.matches(["0xaa"]))[1], len(asked)), (False, predict.MATCH_PAGES))
            # more orders than a read may name: the first MATCH_HASHES of them
            api, asked = self.api([])
            await api.matches([f"0x{k:02x}" for k in range(predict.MATCH_HASHES + 5)])
            named = asked[0].partition("orderHashes=")[2].split(",")
            self.assertEqual((len(named), named[0], named[-1]), (predict.MATCH_HASHES, "0x00", f"0x{predict.MATCH_HASHES - 1:02x}"))
            # an answer with no list in it is no answer
            for answer in ({"success": True}, {"success": True, "data": {"rows": []}}, {"success": True, "data": None}, []):
                api, asked = self.api([answer])
                with self.assertRaises(RemoteError) as failed:
                    await api.matches(["0xaa"])
                self.assertIn("成交记录的应答里没有列表", str(failed.exception))
        run(go())


class VectorTest(unittest.TestCase):
    def test_the_vectors_the_rust_version_is_held_to_are_what_this_version_gives(self) -> None:
        # (tests/vectors/executions.json: what src/parity.rs holds the Rust version to, to the last bit — made by this version)
        with open(VECTORS, encoding="utf-8") as f:
            v = json.load(f)
        self.assertTrue(len(v["wei"]) > 30 and len(v["executions"]) > 60 and len(v["books"]) > 70 and v["orders"] and v["records"])
        for value, want in v["wei"]:
            self.assertEqual(predict.wei_units(value), want, value)
        for case in v["executions"]:
            rows = v["real"] if case["rows"] == "real" else case["rows"]
            self.assertEqual(predict.order_execution(rows, case["hash"]), Execution(**case["out"]), case["name"])
        for case in v["books"]:
            o = json.loads(json.dumps(case["order"]))
            self.assertIs(rules.book_execution(o, Execution(**case["exec"])), case["stated"], case["name"])
            self.assertEqual((o, list(o)), (case["after"], list(case["after"])), case["name"])
        for case in v["orders"]:
            o = case["order"]
            self.assertEqual((rules.order_net(o), rules.price_wanted(o), rules.untold(o), rules.order_avg(o)),
                             (case["net"], case["wanted"], case["untold"], case["avg"]), case["name"])
        for case in v["records"]:
            r = case["rec"]
            self.assertEqual((rules.pay_of(r), rules.net(r), rules.cost(r), rules.filled(r), rules.avg_price(r), list(rules.course_part(r))),
                             (case["pay"], case["net"], case["cost"], case["filled"], case["avg"], case["course"]), case["name"])

    def test_what_is_not_an_amount_reads_as_none_and_an_execution_is_summed_fill_by_fill(self) -> None:
        self.assertEqual([predict.wei_units(v) for v in ("30000000000000000000", 550000000000000000, " 7 ", "", "1.5", "-1", 1.5, True, None, "9" * 39)],
                         [30.0, 0.55, 7e-18, None, None, None, None, None, None, None])
        bought = match_event("0xAB", 30 * WEI, 55 * WEI // 100, 200)
        rested = match_event("0xother", 12 * WEI, 58 * WEI // 100, 200)
        rested["makers"][0]["hash"] = "0xab"
        ex = predict.order_execution([bought, rested, bought, "x", match_event("0xother", WEI, WEI // 2, 200)], " 0xab ")
        self.assertEqual((ex.shares, ex.fills, ex.unread, ex.fee_usdt), (42.0, 2, 0, 0.0))
        self.assertAlmostEqual(ex.value, 16.5 + 6.96, places=12)
        self.assertAlmostEqual(ex.fee_shares, 30 * 0.02 * 0.45 / 0.55, places=12)
        o = {"filled": 42.0, "limit": 0.58, "avg": None}
        self.assertTrue(rules.book_execution(o, ex))
        self.assertEqual((o["avg"], o["avg_stated"], o["exec_shares"]), (round(23.46 / 42, 12), True, 42.0))
