"""Why a race was lost, when it is not speed: an order Predict cancelled itself on arrival (never withdrawn by us) — its other
side this account's own resting order (huice's pre-posting), cancelled as the taker by self-trade prevention — is named in
the race's line; and another program on the same API key (Predict's rate-limit headers against our own count of the minute)
and the last day's 429s are named in the self-check."""
from __future__ import annotations

import asyncio
import time
import unittest

from fakes import book, make_taker, run
from ruletaker import http as nethttp
from ruletaker import rules
from ruletaker import taker as T
from test_taker import MID, SLUG, START, found

SHARED = 'ratelimit-remaining: 1236; ratelimit-limit: 5000; ratelimit-reset: 15; ratelimit-policy: "rpm";q=5000;w=60'


class ClosedByPredictTest(unittest.TestCase):
    def test_an_order_predict_cancelled_itself_is_said_so_one_we_withdrew_is_not(self) -> None:
        async def go(stp: bool) -> tuple[dict, str, list]:
            taker, api, chain, stream, clock = make_taker(START - 3_600_000)
            await found(taker, api)
            api.stp_cancel = stp  # (the offer was this account's own: Predict cancels the taker)
            stream.take(MID, book(asks=[("0.55", "100")]))
            await asyncio.sleep(0)
            await asyncio.gather(*taker.sends)
            order = taker.record(SLUG, "on")["orders"][0]
            clock.ms += T.FILL_READ_MS
            await taker.follow()
            clock.ms += 1_000
            await taker.follow()
            rows = rules.races(taker.recs, "on", 0)
            return order, rules.race_text(rows[0]), list(api.removed)

        order, text, removed = run(go(True))
        self.assertEqual((order.get("closed_as"), float(order["filled"])), ("CANCELLED", 0.0))
        self.assertEqual(removed, [])  # nothing of ours to withdraw
        self.assertIn("Predict 当场就撤了这张单（它记的状态 CANCELLED），不是我们撤的——多半是对面正是这个账户自己的挂单（比如 huice 的预挂），自成交保护撤掉吃单的一方", text)  # (word for word as the Rust version says it)
        order, text, removed = run(go(False))  # a rest that waited on the book, withdrawn by us
        self.assertTrue(order.get("removed") and not order.get("closed_as"))
        self.assertNotIn("当场就撤了", text)

    def test_a_record_from_before_the_status_was_kept_is_read_the_same_way(self) -> None:
        def order(**extra) -> dict:
            return {"state": "final", "id": "id1", "shares": 30.0, "filled": 0.0, **extra}
        self.assertEqual(rules.closed_by_predict(order()), "?")
        self.assertEqual(rules.closed_by_predict(order(state="closing")), "?")
        self.assertEqual(rules.closed_by_predict(order(closed_as="CANCELLED")), "CANCELLED")
        for not_so in (order(removed=5), order(filled=30.0), order(state="open"), order(paper=True), order(id=""),
                       order(error="到期后仍显示挂着：按已知成交记")):
            self.assertIsNone(rules.closed_by_predict(not_so), not_so)


class FirstShowingTest(unittest.TestCase):
    def test_only_an_order_on_the_offer_s_first_showing_is_timed_against_the_fastest_hand(self) -> None:
        async def go() -> list[dict]:
            taker, api, _chain, stream, clock = make_taker(START - 3_600_000)
            await found(taker, api)
            v0 = int(time.time() * 1000)
            # the offer first shows on a book Predict stamped 5 s ago: the order goes out on that very book
            stream.take(MID, {**book(asks=[("0.55", "100")]), "version": v0, "updateTimestampMs": v0 - 5_000})
            await asyncio.sleep(0)
            await asyncio.gather(*taker.sends)
            clock.ms += T.FILL_READ_MS
            await taker.follow()
            clock.ms += 1_000
            await taker.follow()  # (it rested on the book: withdrawn)
            self.assertTrue(taker.record(SLUG, "on")["orders"][0].get("removed"))
            clock.ms += T.LATE_FILL_MS + 1_000
            await taker.follow()  # (no late fill: its shares free again)
            stream.take(MID, {**book(), "version": v0 + 1})
            stream.take(MID, {**book(asks=[("0.55", "100")]), "version": v0 + 2})  # back on a later book: a second order
            await asyncio.sleep(0)
            await asyncio.gather(*taker.sends)
            return rules.races(taker.recs, "on", 0)

        rows = run(go())
        orders = rows[0]["orders"]
        self.assertEqual(len(orders), 2)
        self.assertEqual((orders[0]["first"], orders[1]["first"]), (True, False))
        a0, a1 = orders[0]["after"], orders[1]["after"]
        self.assertTrue(a0 >= 5_000 and a1 >= a0, (a0, a1))
        text = rules.race_text(rows[0])
        self.assertIn(f"出现后 {a0} ms 发出", text)
        self.assertIn(f"首次出现 {rules.ago(a1)}后才发出（跟的是后来的盘口）", text)  # (word for word as the Rust version says it)
        second = text.split("｜第 2 张")[1]
        self.assertTrue("出现后" not in second and "首次出现" in second, text)
        # (the second order's hours-or-seconds wait kept out of the comparison: only the first is timed)
        self.assertIn(f"我们的单在出现后 中位 {a0} ms 发出（最快 {a0}）", rules.race_summary(rows))

    def test_a_stretch_of_time_reads_in_its_own_unit(self) -> None:
        for ms, said in ((370, "0.37 秒"), (59_994, "59.99 秒"), (60_000, "1 分钟"), (1_322_675, "22 分钟"), (3_600_000, "1 小时"),
                         (26_236_610, "7.3 小时"), (68_404_200, "19 小时")):
            self.assertEqual(rules.ago(ms), said)


class SignInTest(unittest.TestCase):
    def test_an_order_never_signs_in_on_its_way_while_the_token_is_good(self) -> None:
        from ruletaker.predict import PredictApi

        async def go() -> list:
            api = PredictApi("https://api.predict.fun/v1", "k", None, 0)
            signed: list = []

            async def sign_in() -> str:
                signed.append(1)
                api.jwt, api.jwt_exp = "t", int(time.time()) + 3600
                return api.jwt
            api._sign_in = sign_in
            api.jwt, api.jwt_exp = "t", int(time.time()) + 200  # 200 s left: due for renewal, still good for an order
            out = [api.fresh(), api.usable()]
            await api.ensure_auth()  # an order's: no sign-in on its way
            out.append(len(signed))
            await api.renew_auth()  # the readiness loop's: renewed ahead, off the order's way
            out += [len(signed), api.fresh()]
            api.jwt_exp = int(time.time()) + 20  # a token nearly out: a request signs in first, as before
            out.append(api.usable())
            await api.ensure_auth()
            out.append(len(signed))
            return out
        self.assertEqual(run(go()), [False, True, 0, 1, True, False, 2])


class KeyBudgetTest(unittest.TestCase):
    def test_another_program_on_the_same_key_is_seen_in_predict_s_figures(self) -> None:
        self.assertEqual(nethttp.budget_of(SHARED), (5000, 1236))
        self.assertEqual(nethttp.budget_of("x-ratelimit-limit: 240; x-ratelimit-remaining: 200"), (240, 200))
        self.assertIsNone(nethttp.budget_of("ratelimit-limit: 5000"))
        self.assertIsNone(nethttp.budget_of(""))
        warn, line = T.key_budget_line(SHARED, 120)
        self.assertTrue(warn, line)
        self.assertIn("用了 3764 次（上限 5000），我们这一分钟发了 120 次", line)
        # (word for word as the Rust version says it — both cases huice's: its main key the same one, or its RULE_API_KEY lent out)
        self.assertEqual(line, "API Key 额度：Predict 记这一分钟用了 3764 次（上限 5000），我们这一分钟发了 120 次：另外约 3644 次是别的程序在用同一把 Key（多半是 Railway 上的 huice：它的主 Key 就是这把的话，这边换一把别的程序不用的——先 rt.sh set PREDICT_RATE_PER_MIN 220，再 rt.sh set RULE_API_KEY；是它的 RULE_API_KEY 借用这把的话，删掉那边的 RULE_API_KEY，或那边设 RULE_KEY_LEND=off）——一撞上限流，这里所有请求停 20 秒以上，赶上抢单时刻就下不了单")
        warn, line = T.key_budget_line("ratelimit-limit: 5000; ratelimit-remaining: 4880", 110)
        self.assertFalse(warn or "别的程序" in line, line)
        self.assertIsNone(T.key_budget_line("", 3))

    def test_self_check_counts_the_rate_limits_of_the_last_day(self) -> None:
        async def go() -> tuple[str, str]:
            taker, api, chain, stream, clock = make_taker(START - 3_600_000)
            await found(taker, api)
            before = await taker.self_check()
            api.limited = [time.monotonic() - 3_600, time.monotonic() - 90_000]  # (the second more than a day ago)
            return before, await taker.self_check()
        before, after = run(go())
        self.assertNotIn("限流（429）", before)
        self.assertIn("⚠️ 最近一天被 Predict 限流（429）1 次", after)


class PushTimingTest(unittest.TestCase):
    def test_the_extra_push_connections_are_timed_against_the_first(self) -> None:
        from fakes import QuietStream
        from ruletaker.stream import BookStream

        async def go() -> tuple:
            s = BookStream("", 3, connect=QuietStream.never)
            s.wanted = {"m1"}
            book = lambda v: {"version": v, "updateTimestampMs": int(time.time() * 1000), "bids": [], "asks": [["0.55", "10"]]}
            s.take("m1", book(1), 0)
            time.sleep(0.005)
            s.take("m1", book(1), 1)  # the same book, 5 ms on, through connection 1
            s.take("m1", book(1), 1)  # (again through it: counted once)
            s.take("m1", book(2), 2)  # a newer one, first through connection 2
            s.take("m1", book(2), 0)
            return s.hedge(), list(s.conns[1].behind), BookStream("", 1, connect=QuietStream.never).hedge()
        (firsts, behind, copies), late, single = run(go())
        self.assertEqual((firsts, copies), ([1, 0, 1], 2))
        self.assertTrue(behind is not None and behind >= 0)
        self.assertGreaterEqual(late[0], 4.0, late)
        self.assertIsNone(single)  # (one: nothing to compare)

    def test_rest_is_judged_against_the_push_only_from_reads_dense_enough(self) -> None:
        from ruletaker.__main__ import rest_verdict
        sparse = rest_verdict(1.09, [41.0] * 5, [13.0], 7, 34)  # every 1.09 s: the push comes first nearly always
        self.assertTrue("太稀" in sparse and "rt.sh latency 4000" in sparse, sparse)
        self.assertIn("REST 的盘口比推送新", rest_verdict(0.06, [20.0] * 5, [60.0], 0, 0))
        self.assertIn("REST 不比推送新", rest_verdict(0.06, [80.0] * 5, [20.0], 1, 10))
        self.assertIn("样本太少", rest_verdict(0.06, [], [20.0], 1, 1))


class SpeedCommandTest(unittest.TestCase):
    def test_speed_test_keeps_out_of_the_races_and_runs_one_at_a_time(self) -> None:
        async def go() -> list:
            out = []
            # a per-second stretch all day: never measured in it
            taker, *_ = make_taker(START - 10 * 3_600_000, RULE_FAST_HOURS="00:00-23:59")
            out.append(await taker.speed_test(""))
            out.append(taker.speeding)
            # clear of the races: a rate that is not one is refused before anything is measured
            taker, *_ = make_taker(START - 10 * 3_600_000)
            for bad in ("abc", "0", "9000"):
                out.append(await taker.speed_test(bad))
            # one at a time: asked while one is under way, told so (nothing measured)
            taker.speeding = True
            out.append(await taker.speed_test("4000"))
            out.append(await taker.command("/help", ""))
            # never while the main key cools (refused, and its refusals add on), nor as the service stops
            taker.speeding = False
            taker.api.key_cooling = lambda k: 12.0
            out.append(await taker.speed_test(""))
            taker, *_ = make_taker(START - 10 * 3_600_000)
            taker.stop.set()
            out.append(await taker.speed_test(""))
            return out
        busy, speeding, *bad, again, help_text, cooling, stopping = run(go())
        self.assertTrue("正在抢单时段" in busy and "/speed" in busy, busy)
        self.assertFalse(speeding)
        for said in bad:
            self.assertIn("用法：/speed", said)
        self.assertIn("测速正在进行", again)
        self.assertIn("/speed 测速", help_text)
        self.assertIn("正在限流冷却（还要 13 秒）", cooling)
        self.assertIn("服务正在停止", stopping)

    def test_a_429_on_the_speed_test_s_requests_cools_the_key_for_the_service(self) -> None:
        from ruletaker.predict import PredictApi

        async def go() -> tuple:
            taker, *_ = make_taker(START - 10 * 3_600_000)
            api = PredictApi("https://api.predict.fun/v1", "k", None, 0).with_spares(["B"])
            taker.api = api
            import ruletaker.__main__ as main

            async def limited(config, say=print, **_):  # (the measurement, its reads refused with a 429)
                say("读盘口被拒绝（HTTP 429: Rate limit exceeded）")
                return {"limited": 3}
            saved, main.latency = main.latency, limited
            try:
                said = await taker.speed_test("6000")
            finally:
                main.latency = saved
            return said, api.key_cooling(0) > 0, api.pick_key()
        said, cooling, key = run(go())
        self.assertIn("测速的请求被 Predict 限流 3 次（429）：这把 Key 先冷却 20 秒", said)
        self.assertTrue(cooling)
        self.assertEqual(key, 1)  # (the service's requests through the spare meanwhile)

    def test_the_menu_has_the_speed_test(self) -> None:
        from ruletaker.notify import Telegram
        _, keyboard = Telegram("", (), admin=42, commands=True, command_token="CMD").menu_card()
        buttons = [b["callback_data"] for row in keyboard["inline_keyboard"] for b in row]
        self.assertIn("c:/speed", buttons)
        self.assertTrue("c:/test" in buttons and "m:" in buttons)

    def test_the_menu_and_the_command_list_have_the_replay(self) -> None:
        from ruletaker import notify
        _, keyboard = notify.Telegram("", (), admin=42, commands=True, command_token="CMD").menu_card()
        self.assertEqual([b["callback_data"] for b in keyboard["inline_keyboard"][-1]], ["c:/replay", "m:"])
        # a button's command as any other that only reads: run at once, no "yes" asked, nothing said meanwhile
        self.assertTrue(notify.button_command("/replay") and not notify.needs_yes("/replay"))
        self.assertEqual(notify.under_way("/replay", ""), "")
        self.assertFalse(notify.button_command("/replay --all") or notify.button_command("/replay_1208_0600_gold"))
        names = [name for name, _ in notify.COMMANDS]
        self.assertEqual(names[names.index("review") + 1], "replay")
        self.assertIn("/replay 12-04 06:45", dict(notify.COMMANDS)["replay"])
        # (Telegram's own limits)
        self.assertTrue(all(len(name) <= 32 and len(said) <= 256 for name, said in notify.COMMANDS))


class SpareKeyTest(unittest.TestCase):
    def test_a_snipe_read_goes_through_the_main_key_alone_outside_the_steady_pace(self) -> None:
        from ruletaker.predict import PredictApi
        from ruletaker.util import RemoteError
        limited: set = set()
        asked: list = []

        def fake_request(url, payload=None, timeout=15, headers=None, gate=None, trace=None):
            key = (headers or {}).get("x-api-key")
            asked.append(key)
            if key in limited:
                raise RemoteError("HTTP 429: Rate limit exceeded", 30)  # (refused before anything is done)
            return b'{"success": true, "data": {"bids": [[0.4, 5]], "asks": [[0.55, 10]], "updateTimestampMs": 1}}'

        async def go() -> list:
            # the steady pace down to one a minute, none in hand: a read waiting for it would wait a minute
            api = PredictApi("https://api.predict.fun/v1", "k", None, 1).with_spares(["B"])
            api.active = 1  # (the other requests on the spare since a 429: these still on the main key)
            saved = nethttp.request
            nethttp.request = fake_request
            try:
                _bids, asks, _ = await asyncio.wait_for(api.orderbook_burst("1"), 1.0)
                out = [str(asks[0][0]), asked[:], api.pacer.last_minute()]
                limited.add("k")  # the main key's budget spent: cooled, never tried again through the spare
                try:
                    await api.orderbook_burst("1")
                    out.append("answered")
                except RemoteError:
                    out.append("refused")
                out += [asked[:], api.key_cooling(0) > 0, api.key_cooling(1) <= 0, api.active]
                asked.clear()
                try:
                    await api.orderbook_burst("1")  # while it cools: not even asked
                except RemoteError as error:
                    out.append(str(error))
                out.append(asked[:])
            finally:
                nethttp.request = saved
            return out
        out = run(go())
        self.assertEqual(out[:3], ["0.55", ["k"], 1])
        self.assertEqual(out[3:8], ["refused", ["k", "k"], True, True, 1])
        self.assertIn("限流冷却中", out[8])
        self.assertEqual(out[9], [])

    def test_a_429_on_the_key_in_use_sends_the_request_again_through_a_spare(self) -> None:
        from ruletaker.predict import PredictApi
        from ruletaker.util import RemoteError
        limited: set = {"k"}
        created: list = []

        def fake_request(url, payload=None, timeout=15, headers=None, gate=None, trace=None):
            if (headers or {}).get("x-api-key") in limited:
                raise RemoteError("HTTP 429: Rate limit exceeded", 30)  # (refused before anything is done)
            if payload is not None:
                created.append(payload)
            return b'{"success": true, "data": {}}'

        async def go() -> tuple:
            api = PredictApi("https://api.predict.fun/v1", "k", None, 0).with_spares(["B", " ", "k", "C"])
            saved = nethttp.request
            nethttp.request = fake_request
            try:
                out = [list(api.keys)]
                await api.call("GET", "/markets/1/orderbook")  # a read: answered through the first spare, no pause
                out += [api.active, api.cooling() <= 0, api.key_cooling(0) > 0, len(api.switches), len(api.limited)]
                limited.add("B")
                await api.call("POST", "/orders", b'{"data": {"order": 1}}', priority=True)  # an order: placed once, through C
                out += [len(created), api.active]
                limited.add("C")  # every key spent: the pause as before
                try:
                    await api.call("GET", "/markets/1/orderbook")
                    out.append("answered")
                except RemoteError:
                    out.append("refused")
                out.append(api.cooling() > 0)
                return out
            finally:
                nethttp.request = saved
        keys, active, free, cooling0, switches, limits, placed, active2, last, all_cooling = run(go())
        self.assertEqual(keys, ["k", "B", "C"])
        self.assertEqual((active, free, cooling0, switches, limits), (1, True, True, 1, 1))
        self.assertEqual((placed, active2), (1, 2))
        self.assertEqual((last, all_cooling), ("refused", True))

    def test_an_order_sent_again_through_a_spare_is_judged_again_first(self) -> None:
        from ruletaker.predict import PredictApi
        from ruletaker.util import NotSent, RemoteError
        created: list = []
        line = {"passed": False}

        def fake_request(url, payload=None, timeout=15, headers=None, gate=None, trace=None):
            if (headers or {}).get("x-api-key") == "k":
                line["passed"] = True  # (the 429 took its round trip: the start's 15-second line passed meanwhile)
                raise RemoteError("HTTP 429: Rate limit exceeded", 30)
            created.append(payload)  # (the spare's try on the warm connection: no wait the network layer judges it after)
            return b'{"success": true, "data": {"orderId": "9"}}'

        async def go() -> tuple:
            api = PredictApi("https://api.predict.fun/v1", "k", None, 0).with_spares(["B"])
            api.before_send = lambda check: "离开场不足 15 秒，这张单不再发送（它在路上等了太久）" if line["passed"] else ""
            saved = nethttp.request
            nethttp.request = fake_request
            try:
                try:
                    await api.call("POST", "/orders", b'{"data": {"order": 1}}', priority=True, check="0xabc")
                    return "sent", api.key_cooling(0) > 0
                except NotSent as error:
                    return str(error), api.key_cooling(0) > 0
            finally:
                nethttp.request = saved
        answer, cooling = run(go())
        self.assertIn("离开场不足 15 秒", answer)
        self.assertEqual((created, cooling), ([], True))

    def test_the_self_check_tries_each_spare_key(self) -> None:
        import collections
        from ruletaker.util import RemoteError

        async def go() -> str:
            taker, api, chain, stream, clock = make_taker(START - 3_600_000)
            await found(taker, api)
            api.keys, api.active, api.switches = ["k", "B", "WRONGKEY"], 0, collections.deque()
            api.key_cooling = lambda k: 0.0

            async def try_with(key: str, path: str) -> tuple:
                if key == "WRONGKEY":
                    return RemoteError("HTTP 401: Invalid API key"), None
                return 12.0, None
            api.try_with = try_with
            return await taker.self_check()
        text = run(go())
        self.assertIn("API Key：主用 + 备用 2 把，现在用第 1 把｜第 2 把（…B）可用 12 ms", text)
        self.assertIn("❌ 备用 API Key 被 Predict 拒绝：第 3 把（…GKEY）", text)
        self.assertNotIn("WRONGKEY", text)  # never the whole key

    def test_the_self_check_shows_each_key_s_budget_and_the_one_to_put_first(self) -> None:
        import collections

        from ruletaker import http as nethttp
        from ruletaker.config import Config
        from ruletaker.util import RemoteError
        budgets = {"BIGKEY": (5000, 4998), "OLDKEY": (5000, 800)}

        async def go(main: str) -> str:
            taker, api, *_ = make_taker(START - 3_600_000, RULE_API_KEY="k", PREDICT_API_KEY="OLDKEY", RULE_API_KEY_2="BIGKEY")
            await found(taker, api)
            api.keys, api.active, api.switches = ["k", "BIGKEY"], 0, collections.deque()
            api.key_cooling = lambda k: 0.0
            nethttp.http_net("api.predict.fun")["limits"] = main  # (the main key's own answer to the read before)

            async def try_with(key: str, path: str) -> tuple:
                return RemoteError("HTTP 404: not found"), budgets.get(key)  # (that quarter not listed yet: the key passed)
            api.try_with = try_with
            try:
                return await taker.self_check()
            finally:
                nethttp.http_net("api.predict.fun")["limits"] = ""
        text = run(go("ratelimit-limit: 240; ratelimit-remaining: 230"))
        # the spare: usable, its own budget (nobody else on it)
        self.assertIn("第 2 把（…GKEY）可用，额度每分钟 5000，这一分钟已用 2", text)
        # the settings' PREDICT_API_KEY RULE_API_KEY stands in for: read once — huice on it (as src/taker/control.rs says it)
        self.assertIn("原来那把 Key（PREDICT_API_KEY，…DKEY）：这边没在用（RULE_API_KEY 优先）｜可用，额度每分钟 5000，这一分钟已用 4200"
                      "（别的程序在用）——别的程序在用（多半是 huice），留给它", text)
        # the spare's budget is bigger than the main one's: put it first (never the one huice is on)
        self.assertIn("第 2 把（…GKEY）（每分钟 5000）的额度比主用那把（每分钟 240）大", text)
        self.assertNotIn("原来那把 Key（PREDICT_API_KEY，…DKEY）（每分钟", text)
        self.assertTrue("OLDKEY" not in text and "BIGKEY" not in text, text)  # never a whole key
        self.assertNotIn("换成主用更好", run(go("ratelimit-limit: 5000; ratelimit-remaining: 4990")))
        for env in ({"RULE_API_KEY": "k"}, {"PREDICT_API_KEY": "k"}, {"RULE_API_KEY": "k", "PREDICT_API_KEY": "k"},
                    {"RULE_API_KEY": "k", "PREDICT_API_KEY": "OLDKEY", "RULE_API_KEY_2": "OLDKEY"}):
            self.assertEqual(Config.from_env(env).other_api_key, "", env)
        c = Config.from_env({"RULE_API_KEY": "k", "PREDICT_API_KEY": "OLDKEY"})
        self.assertEqual(c.other_api_key, "OLDKEY")
        self.assertNotIn("OLDKEY", repr(c))

    def test_the_spare_keys_are_read_from_the_settings(self) -> None:
        from ruletaker.config import Config
        c = Config.from_env({"PREDICT_API_KEY": "k", "RULE_API_KEY_2": " B ", "RULE_API_KEY_3": "", "RULE_API_KEY_4": "k",
                             "RULE_API_KEY_5": "B", "RULE_API_KEY_9": "C"})
        self.assertEqual(c.api_spares, ("B", "C"))
        self.assertIn("spare_api_keys=2", c.secrets_line())
        self.assertNotIn("'B'", repr(c))


if __name__ == "__main__":
    unittest.main()
