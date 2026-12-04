"""The small live trial (/trial, rt.sh trial; src/taker/trial.rs): what Predict does with the orders a taker would send ahead of
the makers — a MARKET buy that finds nothing within its price (is it taken, how long does it live, does it ever rest), ten of
them 50 ms apart (how many are taken, with what the others are refused, with and without the balance held for the ones on
their way), and, asked for, one real purchase of about a dollar (what a market order pays, and when). Every order is a dollar;
the ones that must not match are a cent a share on a book whose best ask is ten cents or more. What it finds is facts for the
operator to send back: no hash, no id, no address in it."""
from __future__ import annotations

import asyncio
import re
import time
from collections.abc import Iterable
from itertools import pairwise
from typing import Any

from . import VERSION
from .predict import (FINAL_STATUSES, category_market, delay_fields, order_execution, order_hash_of, outcome_for_side,
                      parse_market, wei_units)
from .util import bj, brief_error, clean_error, now_ms, stamp_ms
from .wallet import MAX_SALT, build_order, keccak, limit_amounts, market_body, to_wei

TRIAL_NAME = "小单实测"
TRIAL_USAGE = "用法：/trial（发约 21 张 $1 的市价买单，每张最高 1¢，不会成交，约半分钟）｜/trial buy（另外真实买入约 $1 的涨）｜/trial last（再看一遍上一次的结果）"
# the orders that must find nothing: a MARKET buy of Up at a cent a share, a dollar's worth (Predict's least)
TRIAL_CENT = 0.01
TRIAL_SHARES = 100.0
# … on a book whose best ask is this far up at least, with this much of the window left
TRIAL_MIN_ASK = 0.10
TRIAL_MIN_LEFT_MS = 3 * 60_000
# the USDT at hand it takes: one order's dollar; the purchase's dollar and a little
TRIAL_USD = 1.0
TRIAL_BUY_USD = 1.02
TRIAL_EXPIRY_S = 300  # signed to expire this long after (Predict's least: two minutes)
# one order's word read by its hash this long after it was handed over (ms) — the first as soon as its answer is here — until
# the word is final
TRIAL_READS_MS = (0, 200, 260, 320, 400, 500, 700, 1000, 1600, 2500)
TRIAL_SETTLE_MS = 1500  # a step's orders asked about for the last time this long after the last of them (ms)
TRIAL_BURST = 10
TRIAL_GAP_MS = 50
# the real purchase: capped this many cents above the best ask, at TRIAL_TOP_CENTS at the most
TRIAL_OVER_CENTS = 2
TRIAL_TOP_CENTS = 99
# its match records read this many times at the most, this far apart (ms)
TRIAL_MATCH_READS = 6
TRIAL_MATCH_GAP_MS = 1500
TRIAL_BUDGET_WAIT_S = 20.0  # the key's budget waited for before a step, at the most (s)
TRIAL_FEED_WAIT_S = 3.0     # the wallet's events waited for (subscribed) before the first order, at the most (s; feed_wait_s)
# the events that say what became of an order Predict took
TRIAL_OUTCOMES = ("orderNotAccepted", "orderMarketMatchPlan", "orderCancelled", "orderTransactionSubmitted", "orderExpired")


class Pace:
    """The trial's clock: ms since it began. A test's is the taker's own (called for the time, its ``ms`` set on by a wait:
    nothing sleeps); the real one is monotonic."""

    def __init__(self, clock: Any = None) -> None:
        self.clock = clock
        self.wall0 = int(clock()) if clock is not None else now_ms()
        self.mono0 = time.monotonic()

    def ms(self) -> int:
        if self.clock is not None:
            return int(self.clock()) - self.wall0
        return int((time.monotonic() - self.mono0) * 1000.0 + 0.5)

    def wall(self, ms: int) -> int:
        """The wall clock (ms) at ``ms`` of the trial."""
        return self.wall0 + ms

    async def until(self, ms: int) -> None:
        if self.clock is not None:
            if int(self.clock()) - self.wall0 < ms:
                self.clock.ms = self.wall0 + ms
            await asyncio.sleep(0)
            return
        left = ms - self.ms()
        if left > 0:
            await asyncio.sleep(left / 1000.0)


_HEX = re.compile(r"0[xX][0-9a-fA-F]{8,}")
_PLAIN = re.compile(r"[A-Za-z0-9_]{1,40}")


def scrub(text: str) -> str:
    """Predict's own words for the report: an address or a hash in them ("0x" and eight hex digits or more) shown as "0x…"."""
    return _HEX.sub("0x…", text)


def plain(word: str) -> str:
    """A word of Predict's that is shown as it stands only when it is a plain name (letters, digits, "_", 40 at the most): "?"
    for anything else."""
    return word if _PLAIN.fullmatch(word) else "?"


def field_names(row: dict) -> str:
    """A record's field names — "amount,id,order{hash,salt},status" — sorted, one level into its objects, the plain names
    alone, 300 characters at the most."""
    def names(o: dict) -> list[str]:
        return sorted(k for k in o if isinstance(k, str) and plain(k) != "?")
    out = []
    for key in names(row):
        inner = row[key]
        out.append(f"{key}{{{','.join(names(inner))}}}" if isinstance(inner, dict) else key)
    return brief_error(",".join(out), 300)


def _units(value: Any) -> str | None:
    got = wei_units(value)
    return None if got is None else f"{got:g}"


def event_note(data: Any) -> str:
    """What an event says beyond its type, in a few words: why an order was not taken or was cancelled, a market order's plan,
    a settlement's fill and fee."""
    if not isinstance(data, dict):
        return ""
    kind = data.get("type")
    if kind in ("orderNotAccepted", "orderCancelled"):
        return plain(str(data["reason"])) if data.get("reason") else ""
    if kind == "orderMarketMatchPlan":
        planned, cancelled = _units(data.get("plannedFill")), _units(data.get("remainderCancelled"))
        return f"计划成交 {planned} 份，取消 {cancelled} 份" if planned is not None and cancelled is not None else ""
    if kind in ("orderTransactionSubmitted", "orderTransactionSuccess", "orderTransactionFailed"):
        fill = data.get("fill") if isinstance(data.get("fill"), dict) else {}
        size, price = _units(fill.get("executedSizeWei")), wei_units(fill.get("executedPriceWei"))
        note = f"{size} 份 × {price * 100.0:g}¢" if size is not None and price is not None else ""
        fee = data.get("fee") if isinstance(data.get("fee"), dict) else {}
        amount = _units(fee.get("amountWei"))
        if amount is not None:
            note += ("，" if note else "") + f"手续费 {amount} {'份' if fee.get('type') == 'SHARES' else 'USDT'}"
        return note
    return ""


def _whole(value: Any) -> int:
    """``int(v)`` of a truthy value as the records are read (a float truncated; 0 for what does not read as a number)."""
    try:
        if isinstance(value, (int, float)):
            return int(value)
        if isinstance(value, str):
            text = value.strip()
            return int(text) if re.fullmatch(r"[+-]?[0-9]+", text) else int(float(text))
    except (ValueError, OverflowError):
        pass
    return 0


def events_of(events: Iterable, digest: str, order_id: str, sent_wall: int) -> list[dict]:
    """The events of one order (by its hash, or its id) out of the feed's, as the report shows them: each with its type, its
    note, when it arrived and when Predict stamped it — both in ms after the order was handed over (``sent_wall``)."""
    out = []
    for arrived, data in events:
        if not isinstance(data, dict):
            continue
        its = str(data.get("orderHash") or "").lower()
        if not ((digest and its == digest) or (order_id and str(data.get("orderId") or "") == order_id)):
            continue
        stamp = _whole(data["timestamp"]) if data.get("timestamp") else 0
        kind = data.get("type")
        out.append({"type": plain(kind if isinstance(kind, str) else ""), "note": event_note(data), "at": arrived - sent_wall,
                    "ts": stamp - sent_wall if stamp > 0 else None})
    return out


def _stamp_of(event: Any) -> int | None:
    ts = event.get("ts") if isinstance(event, dict) else None
    return ts if isinstance(ts, int) and not isinstance(ts, bool) else None


def bump_of(events: list) -> int | None:
    """From Predict taking an order to its saying what became of it, by its own stamps (ms): None without both."""
    taken = next((e for e in events if _s(e, "type") == "orderAccepted"), None)
    after = next((e for e in events if _s(e, "type") in TRIAL_OUTCOMES), None)
    a, b = _stamp_of(taken), _stamp_of(after)
    return None if a is None or b is None else b - a


def over(order: Any) -> bool:
    """Whether an order is over as far as Predict has said: its last word read is a final one, or an event of its says what
    became of it (not taken after all, matched, cancelled, expired) — it is not waiting on the book."""
    return _s(order, "final") in FINAL_STATUSES or any(_s(e, "type") in TRIAL_OUTCOMES for e in _arr(order, "events"))


def middle(xs: list[int]) -> int:
    """The middle one of some numbers (the lower of the two middle ones); 0 of none."""
    ordered = sorted(xs)
    return ordered[(len(ordered) - 1) // 2] if ordered else 0


def counted(names: Iterable[str]) -> list[tuple[str, int]]:
    """(a name, how many) in the order the names first came."""
    out: dict[str, int] = {}
    for name in names:
        out[name] = out.get(name, 0) + 1
    return list(out.items())


# -- a record read as src/util.rs Py reads one --
def _s(o: Any, k: str) -> str:
    """A string field as it stands ("" for anything else)."""
    v = o.get(k) if isinstance(o, dict) else None
    return v if isinstance(v, str) else ""


def _i(o: Any, k: str) -> int:
    return _whole(o.get(k)) if isinstance(o, dict) and o.get(k) else 0


def _f(o: Any, k: str) -> float:
    v = o.get(k) if isinstance(o, dict) else None
    if isinstance(v, (int, float)):
        return float(v)
    try:
        return float(v.strip()) if isinstance(v, str) and v else 0.0
    except ValueError:
        return 0.0


def _arr(o: Any, k: str) -> list:
    v = o.get(k) if isinstance(o, dict) else None
    return v if isinstance(v, list) else []


def _none(o: Any, k: str) -> bool:
    return not isinstance(o, dict) or o.get(k) is None


def _first_order(step: Any) -> Any:
    """A step's first order (the only one of a step that sends one)."""
    orders = _arr(step, "orders")
    return orders[0] if orders else None


def _event_name(e: Any) -> str:
    return f"{_s(e, 'type')}（{_s(e, 'note')}）" if _s(e, "note") else _s(e, "type")


def _order_line(o: Any) -> str:
    result = _s(o, "result")
    if result == "ok":
        connect = "复用连接" if _none(o, "connect") else f"新建连接 {_i(o, 'connect')} ms"
        limits = f"｜额度 {_s(o, 'limits')}" if _s(o, "limits") else ""
        return f"Predict 收下了（往返 {_i(o, 'ms')} ms，排队 {_i(o, 'queued')} ms，{connect}）{limits}"
    if result == "refused":
        return f"被拒绝（往返 {_i(o, 'ms')} ms）：{_s(o, 'code') or '没有代码'}｜{_s(o, 'error')}"
    if result == "not_sent":
        return f"没发出：{_s(o, 'error')}"
    return f"应答没收到（{_i(o, 'ms')} ms）：{_s(o, 'error')}——按哈希核对"


def _locked_line(o: Any) -> str | None:
    if not _none(o, "locked"):
        return f"Predict 写的锁定到：发单后 {_i(o, 'locked')} ms（含两边时钟的差）"
    return f"Predict 写的锁定到：{_s(o, 'locked_raw')}（这个时间读不懂）" if _s(o, "locked_raw") else None


def _reads_line(reads: list) -> str:
    if not reads:
        return "按哈希查：没查"
    each = []
    for r in reads:
        extra = f"（{_s(r, 'error')}）" if _s(r, "error") else f"（成交 {_f(r, 'filled'):g} 份）" if _f(r, "filled") > 0.0 else ""
        each.append(f"+{_i(r, 'at')} {_s(r, 'status')}{extra}")
    return "按哈希查：" + "｜".join(each)


def _list_line(row: Any) -> str:
    if _s(row, "error"):
        return f"订单列表：+{_i(row, 'at')} ms 读“{_s(row, 'status')}”失败：{_s(row, 'error')}"
    there = f"有这张单，第 {_i(row, 'index') + 1} 个" if isinstance(row, dict) and row.get("found") else "没有这张单"
    return f"订单列表：+{_i(row, 'at')} ms “{_s(row, 'status')}”里{there}（共 {_i(row, 'count')} 张，往返 {_i(row, 'ms')} ms）"


def _events_line(events: list) -> str:
    if not events:
        return "事件：没收到"
    each = [f"{_event_name(e)} +{_i(e, 'at')}" + ("" if _none(e, "ts") else f"（Predict 的钟 +{_i(e, 'ts')}）") for e in events]
    bump = bump_of(events)
    if bump is not None:
        each.append(f"从收下到出结果 {bump} ms（Predict 的钟）")
    return "事件：" + "｜".join(each)


def _one_lines(step: Any, out: list[str]) -> None:
    order = _first_order(step)
    out.append(f"发单：{_order_line(order)}")
    if _s(order, "result") not in ("ok", "lost"):
        return
    locked = _locked_line(order)
    if locked is not None:
        out.append(locked)
    out.append(_reads_line(_arr(step, "reads")))
    out.extend(_list_line(row) for row in _arr(step, "lists"))
    if _s(step, "fields"):
        out.append(f"订单记录的字段：{_s(step, 'fields')}")
    out.append(_events_line(_arr(order, "events")))


def _burst_lines(step: Any, out: list[str]) -> None:
    orders = _arr(step, "orders")

    def count(what: str) -> int:
        return sum(1 for o in orders if _s(o, "result") == what)
    marks = "".join({"ok": "✅", "refused": "❌", "not_sent": "⛔"}.get(_s(o, "result"), "❓") for o in orders)
    out.append(f"结果：收下 {count('ok')}、拒绝 {count('refused')}、没发出 {count('not_sent')}、应答没收到 {count('lost')}｜逐张：{marks}")
    refused = [o for o in orders if _s(o, "result") == "refused"]
    if refused:
        said = []
        for code, n in counted(_s(o, "code") for o in refused):
            first = next(_s(o, "error") for o in refused if _s(o, "code") == code)
            said.append(f"{code or '没有代码'} ×{n}（{first}）")
        out.append("拒绝的说法：" + "；".join(said))
    for what, word in (("not_sent", "没发出"), ("lost", "应答没收到")):
        said = [f"{error} ×{n}" for error, n in counted(_s(o, "error") for o in orders if _s(o, "result") == what)]
        if said:
            out.append(f"{word}：" + "；".join(said))
    sent = [_i(o, "sent") for o in orders]
    gaps = [b - a for a, b in pairwise(sent)]
    trips = [_i(o, "ms") for o in orders if _s(o, "result") in ("ok", "refused")]
    pace = []
    if gaps:
        pace.append(f"发单间隔：中位 {middle(gaps)} ms（最长 {max(gaps)}）")
    if trips:
        pace.append(f"往返：中位 {middle(trips)} ms（最长 {max(trips)}）")
    pace.append(f"排队：最长 {max((_i(o, 'queued') for o in orders), default=0)} ms")
    pace.append(f"新建连接 {sum(1 for o in orders if not _none(o, 'connect'))} 次")
    out.append("｜".join(pace))
    taken = [o for o in orders if _s(o, "result") in ("ok", "lost")]
    if taken:
        finals = [f"{status or '没读到'} ×{n}" for status, n in counted(_s(o, "final") for o in taken)]
        out.append(f"最终状态（最后一张发出 {TRIAL_SETTLE_MS} ms 后按哈希查）：" + "、".join(finals))
        events = [e for o in taken for e in _arr(o, "events")]
        if not events:
            out.append("事件：没收到")
        else:
            kinds = [f"{name} ×{n}" for name, n in counted(_event_name(e) for e in events)]
            bumps = [b for b in (bump_of(_arr(o, "events")) for o in taken) if b is not None]
            span = f"｜从收下到出结果：中位 {middle(bumps)} ms（最短 {min(bumps)}，最长 {max(bumps)}；Predict 的钟）" if bumps else ""
            out.append("事件：" + "、".join(kinds) + span)
    limits = [text for text in (_s(o, "limits") for o in orders) if text]
    if limits:
        out.append(f"额度：第一张的应答 {limits[0]}｜最后一张的应答 {limits[-1]}")


def _execution(step: Any) -> tuple[float, float] | None:
    """(shares, what they cost) of a purchase's match records; None while it has none."""
    done = step.get("exec") if isinstance(step, dict) else None
    return (_f(done, "shares"), _f(done, "value")) if isinstance(done, dict) and _f(done, "shares") > 0.0 else None


def _buy_lines(step: Any, out: list[str]) -> None:
    if _s(step, "error"):
        out.append(f"没做：{_s(step, 'error')}")
        return
    _one_lines(step, out)
    if _s(_first_order(step), "result") not in ("ok", "lost"):
        return
    done = _execution(step)
    if done is not None:
        shares, value = done
        fee = [f"{_f(step['exec'], k):g} {unit}" for k, unit in (("fee_shares", "份"), ("fee_usdt", "USDT")) if _f(step["exec"], k) > 0.0]
        out.append(f"成交记录（第 {_i(step, 'exec_reads')} 次读到，发单后 +{_i(step, 'exec_at')} ms）：{shares:g} 份，"
                   f"均价 {value / shares * 100.0:g}¢（上限 {_f(step, 'cap'):g}¢），"
                   f"花了 ${value:.4f}，手续费 {' + '.join(fee) if fee else '0'}")
    elif _s(step, "exec_error"):
        out.append(f"成交记录：读了 {_i(step, 'exec_reads')} 次没读到（最后一次失败：{_s(step, 'exec_error')}）")
    elif _i(step, "exec_reads") > 0:
        out.append(f"成交记录：读了 {_i(step, 'exec_reads')} 次还没有这张单的成交")
    else:
        out.append("成交记录：没读（这张单没有成交的迹象）")


def _conclusions(found: Any, out: list[str]) -> None:
    steps = _arr(found, "steps")

    def step(kind: str, skip: bool) -> Any:
        return next((s for s in steps if _s(s, "kind") == kind and bool(s.get("skip")) == skip), None)
    one = step("one", False)
    if one is not None:
        order = _first_order(one)
        status, result = _s(order, "final"), _s(order, "result")
        if result == "refused":
            out.append(f"❌ Predict 不收“找不到卖单的市价单”（{_s(order, 'code') or '没有代码'}）：预发单不能照这个做法")
        elif result == "not_sent":
            out.append("⚠️ 单张这一步没测成：单没发出")
        elif _f(order, "filled") > 0.0 or status == "FILLED":
            out.append("⚠️ 1¢ 的测试单成交了：到 Predict 网站看一下这张单")
        elif over(order):
            bump = bump_of(_arr(order, "events"))
            read = next((r for r in _arr(one, "reads") if _s(r, "status") in FINAL_STATUSES), None)
            said = next((e for e in _arr(order, "events") if _s(e, "type") in TRIAL_OUTCOMES), None)
            when = (f"收下后 {bump} ms（Predict 的钟）出结果" if bump is not None else
                    f"发单后 +{_i(read, 'at')} ms 查到已经是 {_s(read, 'status')}" if read is not None else
                    f"事件 {_s(said, 'type')} 说它结束了" if said is not None else f"最后是 {status}")
            out.append(f"✅ 找不到卖单的市价单：Predict 收下，{when}，不会挂在盘口上")
        else:
            out.append(f"❌ 市价单过了 {TRIAL_READS_MS[-1]} ms 还没有结果（{status or '没读到'}）：它本该在减速带之后自动取消，到 Predict 网站的订单里看一下")

    def taken(s: Any) -> str:
        orders = _arr(s, "orders")
        return f"{sum(1 for o in orders if _s(o, 'result') == 'ok')}/{len(orders)}"
    default, skipping = step("burst", False), step("burst", True)
    if default is not None and skipping is not None:
        out.append(f"连发：默认余额检查收下 {taken(default)} 张；跳过在途单的余额占用收下 {taken(skipping)} 张")
    elif default is not None:
        out.append(f"连发：默认余额检查收下 {taken(default)} 张")
    if steps:
        events = sum(len(_arr(o, "events")) for s in steps for o in _arr(s, "orders"))
        out.append(f"账户事件推送：没用上（{_s(found, 'feed')}）" if _s(found, "feed") != "ok" else
                   "账户事件推送：订阅上了，但这些单一条事件也没收到" if events == 0 else f"账户事件推送：能用，这些单共收到 {events} 条")
    buy = step("buy", False)
    if buy is not None:
        order, done = _first_order(buy), _execution(buy)
        if done is not None:
            shares, value = done
            avg = value / shares * 100.0
            how = "按卖单自己的价成交，不是按上限" if avg < _f(buy, "cap") - 1e-9 else "按上限成交"
            out.append(f"真实买入：成交 {shares:g} 份，均价 {avg:g}¢，上限 {_f(buy, 'cap'):g}¢——{how}")
        elif _s(buy, "error"):
            out.append("真实买入：没做")
        elif _s(order, "result") == "refused":
            out.append(f"真实买入：Predict 没收（{_s(order, 'code') or '没有代码'}）")
        else:
            settled = next((e for e in _arr(order, "events") if _s(e, "type").startswith("orderTransaction") and _s(e, "note")), None)
            out.append(f"真实买入：成交记录没读到；事件里是 {_s(settled, 'note')}（上限 {_f(buy, 'cap'):g}¢）" if settled is not None else
                       f"真实买入：没读到成交（最后状态 {_s(order, 'final') or '没读到'}）")


def trial_report(found: Any) -> list[str]:
    """The trial's report out of what it found (``found``: the record kept under trial:<at>)."""
    market = found.get("market") if isinstance(found, dict) else None
    left = _i(market, "left_s")
    bump = [str(x) for x in _arr(market, "bump")]
    out = [
        (f"🧪 {TRIAL_NAME} {bj(_i(found, 'at'))}（版本 {_s(found, 'version')}）：{_s(market, 'name')}（市场 {_s(market, 'id')}），"
         f"这一场还剩 {left // 60} 分 {left % 60} 秒"),
        ("盘口（涨）：" + ("没有买单" if _none(market, "bid") else f"最高买价 {_f(market, 'bid'):g}¢") + f"、最低卖价 {_f(market, 'ask'):g}¢"
         + "｜减速带：" + ("、".join(bump) if bump else "这个市场没写") + f"｜可用余额 ${_f(market, 'usd'):.2f}"),
        "账户事件推送：已订阅" if _s(found, "feed") == "ok" else f"账户事件推送：没用上（{_s(found, 'feed')}），下面的“事件”都是空的",
        f"测试单：市价买涨，最高 {TRIAL_CENT * 100.0:g}¢ × {TRIAL_SHARES:g} 份（${TRIAL_CENT * TRIAL_SHARES:g}），卖价远高于它，不会成交",
    ]
    for step in _arr(found, "steps"):
        kind = _s(step, "kind")
        if kind == "one":
            out.append("【A】单张")
            _one_lines(step, out)
        elif kind == "burst":
            skip = bool(step.get("skip"))
            out.append(f"【{'C' if skip else 'B'}】连发 {len(_arr(step, 'orders'))} 张，每 {TRIAL_GAP_MS} ms 一张"
                       f"（余额检查：{'跳过在途单的占用' if skip else '默认'}）")
            _burst_lines(step, out)
        else:
            out.append("【D】真实买入" if _s(step, "error") else
                       f"【D】真实买入：市价买涨，最高 {_f(step, 'cap'):g}¢ × {_f(step, 'shares'):g} 份"
                       f"（最多 ${_f(step, 'cap') * _f(step, 'shares') / 100.0:.2f}），当时最低卖价 {_f(step, 'ask'):g}¢")
            _buy_lines(step, out)
        if _s(step, "withdrawn"):
            out.append(f"⚠️ {_s(step, 'withdrawn')}")
    if _s(found, "stopped"):
        out.append(f"⛔ 后面的步骤没做：{_s(found, 'stopped')}")
    out.append("结论")
    _conclusions(found, out)
    out.append("把上面整段发给我")
    return out


# -- the trial itself --
class NoOrder(Exception):
    """A test order that could not be made (its amounts, its signature): nothing of the step is sent."""


def _words(error: BaseException, limit: int) -> str:
    return brief_error(scrub(clean_error(error) or type(error).__name__), limit)


class _Ctx:
    def __init__(self, taker: Any, pace: Pace, feed: Any, info: Any, token: str, at: int) -> None:
        self.taker, self.api, self.wallet = taker, taker.api, taker.wallet
        self.pace, self.feed, self.info, self.token, self.at = pace, feed, info, token, at
        self.signed = 0  # the orders signed so far (each its own salt)

    def order(self, price: float, shares: float, skip: bool) -> tuple[bytes, str]:
        """A MARKET buy of ``shares`` at ``price`` a share at the most, signed: (its request's bytes, its hash)."""
        try:
            amounts = limit_amounts(True, to_wei(price), to_wei(shares))
        except ValueError as error:
            raise NoOrder(str(error)) from None
        n, self.signed = self.signed, self.signed + 1
        salt = int.from_bytes(keccak(f"trial|{self.at}|{n}".encode())[:8], "big") % MAX_SALT
        expires = self.pace.wall(self.pace.ms()) // 1000 + TRIAL_EXPIRY_S
        fields = build_order(self.wallet, self.token, amounts["maker"], amounts["taker"], self.info.fee_bps, expires, salt)
        digest, signature = self.wallet.sign_order(fields, self.info.neg_risk, self.info.yield_bearing)
        # (its hash as the wallet gives it: "0x" and hex digits in small letters — what Predict's reads and events are matched by)
        return market_body(fields, signature, digest, amounts["price_per_share"], skip), digest

    def events(self, order: dict) -> list[dict]:
        """The events of one order so far."""
        return events_of(self.feed.events, order["hash"], order["id"], self.pace.wall(order["sent"]))


async def send(api: Any, pace: Pace, body: bytes, digest: str) -> dict:
    """One order out, and what came back: when it was handed over (ms of the trial), its round trip, its wait and its
    connection, Predict's answer — taken ("ok"), refused, never sent, or not known ("lost": Predict may hold it)."""
    from .taker import placed_or_not
    sent = pace.ms()
    order = {"sent": sent, "ms": 0, "hash": digest, "id": "", "queued": 0, "connect": None, "code": "", "error": "", "locked": None,
             "locked_raw": "", "limits": "", "final": "", "filled": 0.0, "events": [], "result": "ok"}
    try:
        # (judged again right before its bytes leave, as a rule order is: the switch, the pause, the stop — before_send's "trial:")
        created = await api.create_order(body, digest, checked=False, check="trial:" + digest)
    except Exception as error:
        order["ms"] = pace.ms() - sent
        order["result"] = {"not_sent": "not_sent", "rejected": "refused"}.get(placed_or_not(error), "lost")
        order["code"] = str(getattr(error, "code", "") or "")
        order["error"] = _words(error, 160)
        return order
    order["ms"] = pace.ms() - sent
    order["id"] = str(created.get("order_id") or "")
    order["queued"] = int(float(created.get("queued_ms") or 0.0) + 0.5)
    if created.get("connect_ms") is not None:
        order["connect"] = int(float(created["connect_ms"]) + 0.5)
    order["limits"] = brief_error(scrub(str(created.get("limits") or "")), 120)
    locked = str(created.get("removal_locked") or "")
    at = stamp_ms(locked)
    if at is not None:
        order["locked"] = at - pace.wall(sent)
    else:
        order["locked_raw"] = brief_error(scrub(locked), 40)
    return order


async def word(api: Any, digest: str) -> dict:
    """What a read of one order by its hash says: its status as Predict names it ("查不到" when Predict knows nothing of it,
    "失败" when the read failed), its fills, its record's fields, its id."""
    out = {"status": "查不到", "filled": 0.0, "error": "", "fields": "", "id": ""}
    try:
        row = await api.order("", digest)
    except Exception as error:
        out["status"], out["error"] = "失败", _words(error, 60)
        return out
    if row:
        out["status"] = plain(str(row.get("status") or "").upper())
        out["filled"] = wei_units(row.get("amountFilled")) or 0.0
        out["fields"] = field_names(row)
        out["id"] = str(row["id"]) if row.get("id") else ""
    return out


async def listed(ctx: _Ctx, status: str, order: dict) -> dict:
    """One read of the account's orders of a status: is this order among them, where, of how many."""
    began = ctx.pace.ms()
    out = {"at": 0, "status": status, "ms": 0, "found": False, "index": 0, "count": 0, "error": ""}
    try:
        rows = await ctx.api.orders_list(status)
    except Exception as error:
        rows, out["error"] = [], _words(error, 60)
    at = ctx.pace.ms()
    out["at"], out["ms"], out["count"] = at - order["sent"], at - began, len(rows)
    where = next((i for i, row in enumerate(rows) if order_hash_of(row) == order["hash"]), None)
    if where is not None:
        out["found"], out["index"] = True, where
    return out


async def budget_wait(api: Any, at_most_s: float) -> None:
    """The key's budget waited for (a full burst in hand) before a step, ``at_most_s`` at the most: the step's orders and reads
    then go out when it means them to, not when the pace lets them."""
    pacer, began = api.pacer, time.monotonic()
    while pacer.per_min > 0:
        pacer.refill()
        if pacer.tokens >= pacer.BURST - 0.01:
            return
        wait = (pacer.BURST - pacer.tokens) * 60.0 / pacer.per_min
        left = at_most_s - (time.monotonic() - began)
        if left <= 0:
            return
        await asyncio.sleep(min(wait, left))


def _read_into(order: dict, w: dict) -> bool:
    """A read's word written onto the order — its status as its last word ("查不到" is one: Predict knows nothing of it), and
    when Predict knows the order its fills and its id: whether it did."""
    if w["error"]:
        return False
    order["final"] = w["status"]
    if w["status"] == "查不到":
        return False
    order["filled"] = w["filled"]
    if not order["id"]:
        order["id"] = w["id"]
    return True


async def follow(ctx: _Ctx, order: dict, lists: bool) -> tuple[list, list, str]:
    """One order followed by its hash at TRIAL_READS_MS after it was handed over, until its word is final: the reads, and the
    order's last word written onto it. With ``lists``, the account's open orders read once while it waits, and those of its
    final word once it has one."""
    sent = order["sent"]
    reads: list[dict] = []
    found: list[dict] = []
    fields = ""
    for k, at in enumerate(TRIAL_READS_MS):
        await ctx.pace.until(sent + at)
        w = await word(ctx.api, order["hash"])
        reads.append({"at": ctx.pace.ms() - sent, "status": w["status"], "filled": w["filled"], "error": w["error"]})
        if _read_into(order, w):
            fields = w["fields"]
        if order["final"] in FINAL_STATUSES:
            break
        if lists and k == 0:
            found.append(await listed(ctx, "OPEN", order))
    await ctx.pace.until(sent + TRIAL_SETTLE_MS)
    if lists and order["final"] in FINAL_STATUSES:
        found.append(await listed(ctx, order["final"], order))
    return reads, found, fields


def _taken(order: dict) -> bool:
    return order["result"] in ("ok", "lost")


async def withdraw_open(ctx: _Ctx, orders: list[dict]) -> tuple[str, bool]:
    """The orders of a step not known to be over once the step is over (a market order never rests: there should be none),
    withdrawn: what was done ("" when there was nothing to do), and whether any may still be on the book — one that was
    withdrawn (it did rest), one the cancel's answer does not name, one with no id to withdraw it by. An order Predict says
    there is nothing to withdraw of is not on the book."""
    still = [o for o in orders if _taken(o) and not over(o)]
    if not still:
        return "", False
    ids = [o["id"] for o in still if o["id"]]
    head, tail = f"{len(still)} 张过了该取消的时间还没有结果", f"没撤掉的签的是 {TRIAL_EXPIRY_S} 秒后过期"
    if not ids:
        return f"{head}：没有订单号，撤不了（{tail}）", True
    nameless = len(still) - len(ids)
    more = f"，另有 {nameless} 张没有订单号" if nameless > 0 else ""
    try:
        answer = await ctx.api.remove_orders(ids)
    except Exception as error:
        return f"{head}：撤单失败，{_words(error, 60)}{more}（{tail}）", True
    gone, noop = answer.get("removed") or [], answer.get("noop") or []
    removed = sum(1 for i in ids if i in gone)
    nothing = sum(1 for i in ids if i not in gone and i in noop)
    unnamed = len(ids) - removed - nothing
    return (f"{head}：去撤 {len(ids)} 张，真撤掉 {removed} 张、Predict 说没有可撤的 {nothing} 张、没提到 {unnamed} 张{more}（{tail}）",
            removed > 0 or unnamed > 0 or nameless > 0)


def matched(order: Any) -> bool:
    """Whether a cent order took anything (it must not): its word, its fills, an event of a match."""
    return (_s(order, "final") == "FILLED" or _f(order, "filled") > 0.0
            or any(_s(e, "type").startswith("orderTransaction") or _s(e, "type") == "orderMarketMatchPlan" for e in _arr(order, "events")))


async def step_one(ctx: _Ctx) -> dict:
    """Step A: one cent order, followed."""
    await budget_wait(ctx.api, TRIAL_BUDGET_WAIT_S)
    body, digest = ctx.order(TRIAL_CENT, TRIAL_SHARES, False)
    order = await send(ctx.api, ctx.pace, body, digest)
    step = {"kind": "one", "skip": False, "reads": [], "lists": [], "fields": "", "withdrawn": "", "resting": False, "orders": [order]}
    if _taken(order):
        step["reads"], step["lists"], step["fields"] = await follow(ctx, order, True)
        order["events"] = ctx.events(order)
        step["withdrawn"], step["resting"] = await withdraw_open(ctx, [order])
    return step


async def step_burst(ctx: _Ctx, skip: bool) -> dict:
    """Steps B and C: TRIAL_BURST cent orders TRIAL_GAP_MS apart, each its own request as it falls due; their last word read
    TRIAL_SETTLE_MS after the last of them."""
    await budget_wait(ctx.api, TRIAL_BUDGET_WAIT_S)
    begin = ctx.pace.ms()
    tasks = []
    for k in range(TRIAL_BURST):
        await ctx.pace.until(begin + k * TRIAL_GAP_MS)
        body, digest = ctx.order(TRIAL_CENT, TRIAL_SHARES, skip)
        tasks.append(asyncio.ensure_future(send(ctx.api, ctx.pace, body, digest)))
        await asyncio.sleep(0)  # (its request on its way now, as it falls due: the next one's turn never holds it up)
    orders = [await task for task in tasks]
    await ctx.pace.until(max(o["sent"] for o in orders) + TRIAL_SETTLE_MS)
    for order in orders:
        if _taken(order):
            _read_into(order, await word(ctx.api, order["hash"]))
            order["events"] = ctx.events(order)
    withdrawn, resting = await withdraw_open(ctx, orders)
    return {"kind": "burst", "skip": skip, "orders": orders, "withdrawn": withdrawn, "resting": resting}


async def step_buy(ctx: _Ctx) -> dict:
    """Step D: one real purchase of about a dollar — a MARKET buy capped a little above the best ask — followed, and the price
    it was executed at read from Predict's match records."""
    await budget_wait(ctx.api, TRIAL_BUDGET_WAIT_S)
    step: dict = {"kind": "buy", "skip": False, "error": "", "reads": [], "lists": [], "fields": "", "withdrawn": "", "resting": False,
                  "orders": [], "exec": None, "exec_reads": 0, "exec_at": None, "exec_error": ""}
    try:
        _, asks = await ctx.api.orderbook(ctx.info.market_id)
    except Exception as error:
        step["error"] = f"读不到盘口（{_words(error, 60)}）"
        return step
    if not asks:
        step["error"] = "盘口上没有卖单"
        return step
    ask = int(float(asks[0][0]) * 100.0 + 0.5)
    cap = min(ask + TRIAL_OVER_CENTS, TRIAL_TOP_CENTS)
    # (the fewest hundredths of a share that cost a dollar at the cap: Predict's least order)
    shares = ((10_000 + cap - 1) // cap) / 100.0
    step.update(cap=cap, ask=ask, shares=shares)
    body, digest = ctx.order(cap / 100.0, shares, False)
    order = await send(ctx.api, ctx.pace, body, digest)
    step["orders"] = [order]
    if _taken(order):
        step["reads"], _, step["fields"] = await follow(ctx, order, False)
        order["events"] = ctx.events(order)
        if matched(order):
            at = ctx.pace.ms()
            for k in range(TRIAL_MATCH_READS):
                if k > 0:
                    at += TRIAL_MATCH_GAP_MS
                    await ctx.pace.until(at)
                step["exec_reads"] = k + 1
                # (a read that failed is one read made, said with why: the next one is waited for)
                try:
                    rows, _ = await ctx.api.matches([digest])
                    step["exec_error"] = ""
                except Exception as error:
                    rows, step["exec_error"] = [], _words(error, 60)
                done = order_execution(rows, digest)
                if done.shares > 0.0:
                    step["exec"] = {"shares": done.shares, "value": done.value, "fee_shares": done.fee_shares, "fee_usdt": done.fee_usdt}
                    step["exec_at"] = ctx.pace.ms() - order["sent"]
                    break
            order["events"] = ctx.events(order)  # (the later events — its settlement — are in by now)
        step["withdrawn"], step["resting"] = await withdraw_open(ctx, [order])
    return step


def last_trial(taker: Any) -> str:
    """The last trial's report once more (its record is kept KEEP_DAYS days) — for a result that never arrived: the connection
    it was asked over was cut on the way. It reads and sends nothing: told whatever the taker is doing. A trial cut short (the
    service stopped in the middle of it) kept no report: what it had found by then is told, and that it was cut short."""
    from .taker import KEEP_DAYS
    if taker.trialing:
        return f"⏳ {TRIAL_NAME}正在进行，等它的结果"
    kept = list(taker.store.items("trial:"))
    if not kept:
        return f"还没有做过{TRIAL_NAME}（结果保留 {KEEP_DAYS} 天）：发 /trial 做一次"
    _, found = max(kept, key=lambda item: (_i(item[1], "at"), item[0]))
    lines = [str(line) for line in _arr(found, "lines")]
    if not lines:
        lines = [*trial_report(found), "⚠️ 这一次没做完就中断了（服务中途停了或重启了）：上面是当时已经查到的部分"]
    return "\n".join(lines)


async def trial(taker: Any, args: str = "") -> str:
    """/trial, /trial buy, /trial last. Never in a race or within SPEED_CLEAR_MS of one (the key's budget and the balance are
    the race's); one at a time, and not beside the order test or the speed test."""
    from .taker import SPEED_CLEAR_MS
    asked = args.strip().lower()
    if asked == "last":
        return last_trial(taker)
    if asked not in ("", "buy"):
        return TRIAL_USAGE
    busy = taker.busy_in(taker.now())
    if busy is not None and busy < SPEED_CLEAR_MS:
        return (f"⏳ 正在抢单时段：不做{TRIAL_NAME}（它要用这把 Key 的额度和账户的余额），过了再发 /trial" if busy <= 0 else
                f"⏳ {busy // 60_000 + 1} 分钟后就是抢单时段：不做{TRIAL_NAME}（它要用这把 Key 的额度和账户的余额），过了再发 /trial")
    if taker.stop.is_set():
        return f"⏳ 服务正在停止：不做{TRIAL_NAME}"
    left = max(taker.api.key_cooling(0) if hasattr(taker.api, "key_cooling") else 0.0, taker.cooling())
    if left > 0:
        return f"⏳ 这把 Key 正在限流冷却（还要 {int(left) + 1} 秒）：不做{TRIAL_NAME}，过了再发 /trial"
    if taker.testing:
        return f"⏳ 挂单测试正在进行：等它做完再发 /trial（{TRIAL_NAME}这次没做）"
    if taker.speeding:
        return f"⏳ 测速正在进行：等它做完再发 /trial（{TRIAL_NAME}这次没做）"
    if taker.trialing:
        return f"⏳ {TRIAL_NAME}正在进行，等它的结果（同一时间只做一次）"
    taker.trialing = True
    try:
        return await _run(taker, asked == "buy")
    finally:
        taker.trialing = False  # (the trial's mark, taken off however it ends)


async def _run(taker: Any, buy: bool) -> str:
    now, api = taker.now(), taker.api
    if taker.wallet is None:
        return f"❌ 没有设置 PREDICT_PRIVATE_KEY，做不了{TRIAL_NAME}"
    # its orders are real ones: the deploy's hard switch and the pause hold them as they hold every order
    if why := taker.test_gate_for(TRIAL_NAME, "/trial"):
        return f"❌ {TRIAL_NAME}没做：{why}"
    left = 900_000 - now % 900_000
    if left < TRIAL_MIN_LEFT_MS:
        return f"⏳ 这一场 BTC 15 分钟只剩 {left // 1000} 秒：{TRIAL_NAME}要在一场里做完，下一场开始后再发 /trial"

    def said(error: BaseException) -> str:
        return clean_error(error) or type(error).__name__
    try:
        await api.ensure_auth()
    except Exception as error:
        return f"❌ Predict 登录失败：{said(error)}"
    slug = f"btc-updown-15m-{(now - now % 900_000) // 1000}"
    try:
        market = await category_market(api, slug)
    except Exception as error:
        return f"❌ 读不到 BTC 15 分钟市场：{said(error)}"
    if market is None:
        return "❌ 找不到正在进行的 BTC 15 分钟市场，稍后再发 /trial"
    try:
        market = {**market, **(await api.market(str(market["id"])))}
    except Exception as error:
        return f"❌ 读不到这个市场的详情：{said(error)}"
    status = str(market.get("tradingStatus") or "")
    if status.upper() != "OPEN":
        return f"❌ 这个市场的撮合没开启（{plain(status)}），稍后再发 /trial"
    info = parse_market(market, taker.config.fee_bps)
    outcome, assumed = outcome_for_side("up", info.outcomes)
    if outcome is None or assumed:
        return "❌ 认不出这个市场里“涨”的代币"
    try:
        bids, asks = await api.orderbook(info.market_id)
    except Exception as error:
        return f"❌ 读不到盘口：{said(error)}"
    if not asks:
        return "❌ 盘口上没有卖单：等有卖单时再发 /trial"
    ask = float(asks[0][0])
    if ask < TRIAL_MIN_ASK:
        return f"❌ 涨的最低卖价只有 {ask * 100.0:g}¢：{TRIAL_CENT * 100.0:g}¢ 的测试单离它太近，下一场再发 /trial"
    need = TRIAL_BUY_USD if buy else TRIAL_USD
    usd = taker.usd()
    if usd is None:
        return "❌ 还没读到账户余额，稍后再发 /trial"
    if usd < need:
        return f"❌ 可用余额 ${usd:.2f}：{TRIAL_NAME}至少要 ${need:.2f}（每张测试单 $1）"
    feed = taker.stream.wallet_feed(str(getattr(api, "jwt", "") or ""))
    try:
        await feed.ready(taker.feed_wait_s)
        pace = Pace(taker.clock)
        at = pace.wall(0)
        ctx = _Ctx(taker, pace, feed, info, outcome["token"], at)
        name = str(market.get("question") or market.get("title") or slug)
        found: dict = {
            "at": at, "version": VERSION, "buy": buy, "stopped": "",
            "feed": brief_error(scrub(feed.state), 80) if feed.state else f"{taker.feed_wait_s:g} 秒内没订阅上",
            "market": {"name": brief_error(scrub(name), 80), "id": plain(info.market_id), "left_s": (900_000 - at % 900_000) // 1000,
                       "bid": float(bids[0][0]) * 100.0 if bids else None, "ask": ask * 100.0,
                       "bump": [brief_error(scrub(f), 60) for f in delay_fields(market)], "usd": float(usd)},
        }
        steps: list[dict] = []
        key, stopped = f"trial:{at}", ""
        plan = ("one", "burst", "skip", "buy") if buy else ("one", "burst", "skip")
        for k, what in enumerate(plan):
            try:
                step = await (step_one(ctx) if what == "one" else step_buy(ctx) if what == "buy" else step_burst(ctx, what == "skip"))
            except NoOrder as error:
                stopped = f"测试单做不出来（{error}）"
                break
            steps.append(step)
            # (what is found so far is on the disk before the next step: a stop in between loses none of it)
            found["steps"] = steps
            taker.store.put(key, found)
            if k + 1 == len(plan):
                break  # (nothing is left to do: nothing to stop)
            orders = step["orders"]
            if any(matched(o) for o in orders):  # (a cent order's: the purchase is the last step)
                stopped = f"{TRIAL_CENT * 100.0:g}¢ 的测试单成交了"
            elif step["resting"]:
                stopped = "有测试单可能还挂在盘口上"
            elif step["kind"] == "one" and orders[0]["result"] != "ok":
                stopped = {"refused": "单张这一步 Predict 没有收下", "not_sent": "单张这一步的单没发出"}.get(orders[0]["result"], "单张这一步的应答没收到")
            else:
                stopped = taker.test_gate_for(TRIAL_NAME, "/trial")
            if stopped:
                break
    finally:
        feed.close()  # (however the trial ends: the connection of its events is never left open)
    found["steps"], found["stopped"] = steps, stopped
    lines = trial_report(found)
    found["lines"] = lines
    taker.store.put(key, found)
    return "\n".join(lines)
