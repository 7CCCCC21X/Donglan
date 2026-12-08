"""The rules, their windows, the book's arithmetic and the records' sums (a port of huice rules.py 1.154.27, the parts that
are not the taker itself).

A few fixed windows of the gold and oil 15-minute cards have an outcome that is not the coin flip the book prices — gold's
index drifts while CME is shut (an end equal to the start settles Up), the first window after the daily reopen and gold's
05:15 New York window lean Down — and are bought on the rule's side whenever, before the window starts, the book offers
that side at or under the rule's price. 盘中 (RULE_GOLD_SHUT_LIVE_CENTS / RULE_GOLD_OPEN_LIVE_CENTS): gold's shut quarter hours
and the reopen's first window are bought in the window's course too, while the index stands ahead of the start on the
rule's side by Rule.lead."""
from __future__ import annotations

import dataclasses
import statistics
from decimal import Decimal as D
from typing import Any, Callable

from .cards import CARDS, WindowCard
from .clock import et_parts, market_shuts
from .util import DAY_MS, DUST, bj, bj_clock, day_of

PREFIX = "rule:"              # the records' keys in the store: rule:<window slug> (real), rule:paper:<slug> (paper)
FINAL_STATES = {"final", "rejected", "not_sent", "not_found"}
NEVER_PLACED = {"rejected", "not_sent", "not_found"}
OPEN_STATES = {"placing", "open", "unknown"}  # an order on its way or on the book: it may still take what the book offers
MODES = {"off": "关", "paper": "只记录（不下单）", "on": "真实吃单"}
MARKET_NAMES = {"gold": "黄金", "oil": "原油"}
RACES_SHOWN = 8


# --- the windows ------------------------------------------------------------------------------------------------------------
def daily_break(start_ms: int) -> bool:
    """A quarter hour of CME's daily one-hour break: 17:00–17:45 New York, Monday to Thursday (北京冬令时周二至周五 06:00–06:45，
    夏令时 05:00–05:45). The weekend's same hour is not one: the index moves there more."""
    weekday, hour, minute = et_parts(start_ms)
    return weekday <= 3 and hour == 17 and minute % 15 == 0


def daily_reopen(start_ms: int) -> bool:
    """The first quarter hour after CME's daily break: 18:00 New York, Monday to Thursday, the stretch shut before it the
    one-hour break itself — not the weekend's (Sunday's 18:00, 北京周一早上) nor a holiday's."""
    weekday, hour, minute = et_parts(start_ms)
    if weekday > 3 or (hour, minute) != (18, 0):
        return False
    ending = [s for s in market_shuts("cme", start_ms - 60_000, start_ms) if s[1] == start_ms]
    return bool(ending) and ending[0][1] - ending[0][0] <= 65 * 60_000


def ny_slot(hour: int, minute: int) -> Callable[[int], bool]:
    """The quarter hour from hour:minute New York, Monday to Friday, CME open through it."""
    def matches(start_ms: int) -> bool:
        weekday, h, mi = et_parts(start_ms)
        return weekday <= 4 and (h, mi) == (hour, minute) and not market_shuts("cme", start_ms, start_ms + 15 * 60_000)
    matches.__name__ = f"ny_{hour:02d}{minute:02d}"
    return matches


@dataclasses.dataclass(frozen=True)
class Rule:
    key: str                       # its price setting (RULE_*_CENTS) and the records' "rule"
    market: str                    # "gold" / "oil": the switch and the size it goes by (RULE_GOLD / RULE_OIL, RULE_*_SHARES)
    card: str                      # the card whose windows it buys
    side: str                      # "up" / "down"
    name: str                      # 黄金休市 4 档
    when: str                      # its windows, in New York and Beijing time
    matches: Callable[[int], bool]
    lead: D = D(0)                 # 盘中: bought in the window's course while the index is ahead of the start on the rule's side by
    #                                this much (relative); 0 — only before the window

    @property
    def word(self) -> str:
        return "涨" if self.side == "up" else "跌"

    @property
    def spec(self) -> WindowCard:
        return CARDS[self.card]


RULES: tuple[Rule, ...] = (
    Rule("gold_shut", "gold", "XAU-15M", "up", "黄金休市 4 档", "纽约 17:00–17:45，周一至周四（北京冬令时 06:00–06:45、夏令时 05:00–05:45）", daily_break, D("0.00005")),
    Rule("gold_open", "gold", "XAU-15M", "down", "黄金开盘第一档", "纽约 18:00，周一至周四（北京冬令时 07:00、夏令时 06:00；周一早上那场不做）", daily_reopen, D("0.0002")),
    Rule("gold_0515", "gold", "XAU-15M", "down", "黄金纽约 05:15", "纽约 05:15，周一至周五（北京冬令时 18:15、夏令时 17:15）", ny_slot(5, 15)),
    Rule("gold_0500", "gold", "XAU-15M", "up", "黄金纽约 05:00", "纽约 05:00，周一至周五（北京冬令时 18:00、夏令时 17:00）", ny_slot(5, 0)),
    Rule("gold_1645", "gold", "XAU-15M", "up", "黄金休市前一档", "纽约 16:45，周一至周五（北京冬令时 05:45、夏令时 04:45）", ny_slot(16, 45)),
    Rule("oil_shut", "oil", "CL-15M", "down", "原油休市 4 档", "纽约 17:00–17:45，周一至周四（北京冬令时 06:00–06:45、夏令时 05:00–05:45）", daily_break),
    Rule("oil_0045", "oil", "CL-15M", "down", "原油纽约 00:45", "纽约 00:45，周一至周五（北京冬令时 13:45、夏令时 12:45）", ny_slot(0, 45)),
    Rule("oil_open", "oil", "CL-15M", "down", "原油开盘第一档", "纽约 18:00，周一至周四（北京冬令时 07:00、夏令时 06:00；周一早上那场不做）", daily_reopen),
)
RULE_OF = {r.key: r for r in RULES}


def windows(rule: Rule, from_ms: int, to_ms: int) -> list[int]:
    """The starts of the rule's windows in [from_ms, to_ms)."""
    card = rule.spec
    out, start = [], card.first_start(from_ms)
    while start < to_ms:
        if rule.matches(start):
            out.append(start)
        start = card.next_start(start)
    return out


def live_rule(settings: Any, rule: Rule) -> bool:
    """Whether a rule buys before its windows by the settings: its market switched on and a price set."""
    return settings.on(rule.market) and settings.price(rule.key) > 0


def live_price_of(settings: Any, rule: Rule) -> int:
    """The rule's price in its window's course (RULE_*_LIVE_CENTS), 0 = none."""
    if not rule.lead > 0 or not settings.on(rule.market):
        return 0
    return int(settings.live_price(rule.key))


def lead_note(rule: Rule) -> str:
    return f"指数比起点{'高' if rule.side == 'up' else '低'} {float(rule.lead) * 100:g}% 以上才买"


# --- the book -----------------------------------------------------------------------------------------------------------------
def offered(bids: tuple, asks: tuple, side: str, limit: D) -> list[tuple[D, D]]:
    """What a buy of ``side`` at ``limit`` or under takes, the cheapest first: (price, shares). Predict's book is quoted for 涨
    (Up): its asks are the Up shares for sale; a bid for Up at p is Down for sale at 1 − p (the two buys mint a pair)."""
    if side == "up":
        return [(p, q) for p, q in sorted(asks) if p <= limit]
    return [(1 - p, q) for p, q in sorted(bids, reverse=True) if 1 - p <= limit]


def without(levels: list[tuple[D, D]], shares: D) -> list[tuple[D, D]]:
    """``levels`` (the cheapest first) less ``shares`` taken from the cheapest."""
    out, left = [], shares
    for price, size in levels:
        took = min(size, left)
        left -= took
        if size > took:
            out.append((price, size - took))
    return out


def walk(levels: list[tuple[D, D]], shares: D) -> D:
    """The average price of ``shares`` bought from ``levels`` (cheapest first)."""
    left, total = shares, D(0)
    for price, size in levels:
        took = min(size, left)
        total += price * took
        left -= took
        if left <= 0:
            break
    return total / (shares - left) if shares > left else D(0)


# --- the records ----------------------------------------------------------------------------------------------------------------
def rid(slug: str, mode: str) -> str:
    """A record's id (its store key after PREFIX): the window's slug for a real one, ``paper:<slug>`` for a paper one."""
    return slug if mode == "on" else f"{mode}:{slug}"


def fee_share(avg: float, bps: int) -> float:
    """The part of a taker's shares Predict keeps as its fee: rate × min(p, 1 − p) a share, taken in shares, not USDT."""
    return bps / 10_000 * min(avg, 1 - avg) / avg if avg > 0 else 0.0


def order_avg(o: dict) -> float:
    return float(o.get("avg") or o.get("limit") or 0)


def order_bps(o: dict) -> int:
    return int(o.get("fee_bps") if o.get("fee_bps") is not None else 200)


def filled(rec: dict) -> float:
    return sum(float(o.get("filled") or 0) for o in rec.get("orders") or [])


def cost(rec: dict) -> float:
    """What the fills cost in USDT: each order's shares at its average price (its limit while Predict states none)."""
    return sum(float(o.get("filled") or 0) * order_avg(o) for o in rec.get("orders") or [])


def order_net(o: dict) -> float:
    """The shares the account holds of an order's fills: those bought less the fee Predict takes in shares — the fee its match
    events state, once they account for every fill (``avg_stated``); until then the rate's, at the order's price."""
    shares = float(o.get("filled") or 0)
    if o.get("avg_stated") is True and o.get("fee") is not None:
        return max(shares - float(o.get("fee") or 0), 0.0)
    return shares * (1 - fee_share(order_avg(o), order_bps(o)))


def net(rec: dict) -> float:
    """The shares the account holds of the fills: those bought less the fee Predict takes in shares."""
    return sum(order_net(o) for o in rec.get("orders") or [])


def pay_of(rec: dict) -> float | None:
    """What a share a settled record holds paid — by its result and the side it bought; None for a record not settled."""
    up = {"up": 1.0, "down": 0.0, "split": 0.5}.get(str(rec.get("result") or ""))
    if up is None or rec.get("pnl") is None:
        return None
    return up if rec.get("side") == "up" else 1 - up


def price_wanted(o: dict) -> bool:
    """A real order with fills whose price Predict's match events have yet to give: not stated, and not given up on."""
    return not o.get("paper") and float(o.get("filled") or 0) > DUST and o.get("avg_stated") is not True and not o.get("exec_gave_up")


def untold(o: dict) -> float:
    """The shares of an order's fills not told to the operator yet (a record of an earlier version told each as it came: it has
    no count, and nothing left to tell)."""
    return 0.0 if o.get("told") is None else max(float(o.get("filled") or 0) - float(o.get("told") or 0), 0.0)


def book_execution(o: dict, ex: Any) -> bool:
    """What an order's record takes from its execution as Predict's match events state it (predict.order_execution): the
    average its fills really cost and the fee kept of them, once the events account for every share filled — True then.
    Events short of the fills: those they name at their price, the rest at the limit (never booked under what it cost),
    and False. A price above the limit is not a buy's: nothing taken, False."""
    shares, limit = float(o.get("filled") or 0), float(o.get("limit") or 0)
    known = ex.shares
    if shares <= DUST or known <= DUST:
        return False
    if ex.value / known > limit + 1e-9:
        o["exec_error"] = "成交记录里的价格高过这张单的限价：没有采用"
        return False
    o["exec_shares"] = round(known, 6)
    paid = ex.value + ex.fee_usdt
    if ex.unread == 0 and known >= shares - (DUST + 1e-9 * shares):
        # (events for more than the order's record shows — it lags them, or names one twice: the part that is the record's)
        part = shares / known if known > shares + (DUST + 1e-9 * shares) else 1.0
        o["avg"] = round(paid / known, 12)
        o["fee"] = round(ex.fee_shares * part, 12)
        o["avg_stated"] = True
        o.pop("exec_error", None)
        return True
    covered = min(known, shares)
    o["avg"] = round((paid * (covered / known) + (shares - covered) * limit) / shares, 12)
    return False


def avg_price(rec: dict) -> float:
    shares = filled(rec)
    return sum(float(o.get("filled") or 0) * float(o.get("avg") or o.get("limit") or 0) for o in rec.get("orders") or []) / shares if shares > DUST else 0.0


def in_flight(rec: dict) -> bool:
    return any(o.get("state") not in FINAL_STATES for o in rec.get("orders") or [])


def held(rec: dict) -> float:
    """The window's shares bought or being bought: the fills, and the whole of an order whose word is not final."""
    return sum(float(o.get("shares") or 0) if o.get("state") not in FINAL_STATES else float(o.get("filled") or 0) for o in rec.get("orders") or [])


def open_orders(rec: dict) -> list[dict]:
    """The window's orders that may still take from the book: on their way, or on it and not withdrawn."""
    return [o for o in rec.get("orders") or [] if o.get("state") in OPEN_STATES and not o.get("removed")]


def claims(rec: dict) -> float:
    """The shares those orders may still take: asked for and not known filled."""
    return sum(max(float(o.get("shares") or 0) - float(o.get("filled") or 0), 0.0) for o in open_orders(rec))


def spent_on(recs: dict[str, dict], day: str, mode: str) -> float:
    """What the orders placed on a Beijing day cost in USDT, the mode's own records: the fills at their price, and the whole of
    an order whose word is not final at its limit (RULE_MAX_DAY_USD)."""
    total = 0.0
    for rec in recs.values():
        if rec.get("mode") != mode:
            continue
        for o in rec.get("orders") or []:
            if day_of(int(o.get("at") or 0)) != day:
                continue
            if o.get("state") in FINAL_STATES:
                total += float(o.get("filled") or 0) * order_avg(o)
            else:
                total += float(o.get("shares") or 0) * float(o.get("limit") or 0)
    return total


def day_pnl(recs: dict[str, dict], day: str) -> float:
    """The real records' P&L settled on a Beijing day (RULE_MAX_DAILY_LOSS_USD)."""
    return sum(float(r.get("pnl") or 0) for r in recs.values() if r.get("mode") == "on" and r.get("settled_day") == day)


def open_cost(recs: dict[str, dict]) -> float:
    """The real records' money not yet settled: fills unsettled at their cost, orders not final at their limit (status)."""
    total = 0.0
    for rec in recs.values():
        if rec.get("mode") != "on" or rec.get("pnl") is not None:
            continue
        for o in rec.get("orders") or []:
            total += (float(o.get("filled") or 0) * order_avg(o) if o.get("state") in FINAL_STATES
                      else float(o.get("shares") or 0) * float(o.get("limit") or 0))
    return total


# A window's watch (RuleTaker.watch): the lowest offer of the rule's side at any price, the most on offer at the rule's price at once,
# when that first showed, when the window was listed and matching first seen open; Predict's own stamps of the offer's coming and
# going, and of when the amount on offer first went down (someone began to take it)
WATCH = {"best": None, "offer_max": 0.0, "offer_ms": 0, "listed_ms": 0, "open_ms": 0, "offer_ts": 0, "gone_ms": 0, "gone_ts": 0,
         "cut_ms": 0, "cut_ts": 0}


def watch_stats(recs: dict[str, dict], rule: str, mode: str, since_ms: int, cents_now: int = 0) -> dict:
    """What the watches of a rule's windows saw since ``since_ms``: the windows watched, those that offered the rule's side at the
    price in force when each was watched (its range: cents_lo … cents_hi), the shares offered at once on average there, the
    median lowest offer, the median lead of matching's opening over the start (seconds), the makers' lead, the life of the offers
    lost and won, and ``best_in``: the windows whose lowest offer seen was at or under ``cents_now`` — the price set now (0: not
    counted) — so a price changed since is judged on what was there."""
    seen = [r["seen"] for r in recs.values() if r.get("rule") == rule and r.get("mode") == mode and isinstance(r.get("seen"), dict)
            and int(r["seen"].get("start_ms") or 0) >= since_ms and not r["seen"].get("open")]
    offers = [x for x in seen if float(x.get("offer_max") or 0) > 0]
    mid = lambda xs: statistics.median(xs) if xs else None
    lost = [x for x in offers if x.get("gone_ms") and float(x.get("bought") or 0) <= DUST]
    won = [x for x in offers if x.get("gone_ts") and x.get("offer_ts") and float(x.get("bought") or 0) > DUST]
    stood = lambda x: (int(x["gone_ts"]) - int(x["offer_ts"])) if x.get("gone_ts") and x.get("offer_ts") else int(x["gone_ms"]) - int(x["offer_ms"])
    prices = [int(x.get("cents") or 0) for x in seen if int(x.get("cents") or 0) > 0]
    return {"watched": len(seen), "offered": len(offers),
            "offer_avg": round(sum(float(x["offer_max"]) for x in offers) / len(offers), 2) if offers else None,
            "best_mid": mid([float(x["best"]) for x in seen if x.get("best") is not None]),
            "open_lead": mid([(int(x["start_ms"]) - int(x["open_ms"])) / 1000 for x in seen if x.get("open_ms")]),
            "offer_lead": mid([(int(x["start_ms"]) - int(x["offer_ms"])) / 60_000 for x in offers if x.get("offer_ms")]),
            "lost": len(lost), "life": mid([max(0, stood(x)) for x in lost]),
            "won": len(won), "won_life": mid([max(0, stood(x)) for x in won]),
            "cents_lo": min(prices) if prices else None, "cents_hi": max(prices) if prices else None,
            "best_in": sum(1 for x in seen if x.get("best") is not None and float(x["best"]) <= cents_now / 100 + 1e-9) if cents_now > 0 else None}


FIRST_BOOK_MS = 1_000  # an order sent on a book Predict stamped within this of the offer's first showing answered that showing


def races(recs: dict[str, dict], mode: str, since_ms: int) -> list[dict]:
    """The windows' races since ``since_ms``, the latest start first: when the offer showed (Predict's stamp, else the look's
    time) and how long before the start, the most on offer, how long until it was first taken from and until none was left,
    what this taker asked for and bought, and each order against the clock."""
    rows = []
    for r in recs.values():
        if r.get("mode") != mode or int(r.get("start_ms") or 0) < since_ms:
            continue
        seen = r["seen"] if isinstance(r.get("seen"), dict) else {}
        orders = [o for o in r.get("orders") or [] if not o.get("live")]
        if not seen.get("offer_ms") and not orders and not int(r.get("presend_sent") or 0):
            continue
        shown = int(seen.get("offer_ts") or 0)

        def gap(kind: str) -> int | None:
            if not seen.get(kind + "_ms"):
                return None
            if seen.get(kind + "_ts") and shown:
                return max(0, int(seen[kind + "_ts"]) - shown)
            return max(0, int(seen[kind + "_ms"]) - int(seen["offer_ms"]))
        rule = RULE_OF.get(r.get("rule"))
        rows.append({
            "slug": r.get("slug"), "rule": r.get("rule"), "name": rule.name if rule else str(r.get("rule")), "window": r.get("name"),
            "start_ms": int(r.get("start_ms") or 0), "cents": int(seen.get("cents") or r.get("cents") or 0),
            "offer_at": shown or int(seen.get("offer_ms") or 0), "stamped": bool(shown),
            "lead_min": round((int(r.get("start_ms") or 0) - int(seen["offer_ms"])) / 60_000, 1) if seen.get("offer_ms") else None,
            "peak": float(seen.get("offer_max") or 0), "cut_ms": gap("cut"), "gone_ms": gap("gone"), "open": bool(seen.get("open")),
            "asked": round(sum(float(o.get("shares") or 0) for o in orders if o.get("state") not in NEVER_PLACED), 4),
            "bought": round(sum(float(o.get("filled") or 0) for o in orders), 4),
            # (RULE_PRESEND_MS: the orders sent before the offer showed, and those of them that bought nothing — dropped)
            "presend_sent": int(r.get("presend_sent") or 0), "presend_gone": int(r.get("presend_gone") or 0),
            "orders": [{"shares": float(o.get("shares") or 0), "filled": float(o.get("filled") or 0), "paper": bool(o.get("paper")),
                        "presend": bool(o.get("presend")), "seen": o.get("seen"), "fresh": o.get("fresh"), "state": o.get("state"),
                        "error": str(o.get("error") or "") if o.get("state") in NEVER_PLACED else "",
                        "after": int(o["sent_wall"]) - shown if o.get("sent_wall") and shown else None,
                        # (a pre-sent order with no offer's time to set it against: how far past the quarter-hour — the makers'
                        # moment — it left)
                        "quarter": int(o["sent_wall"]) % 900_000 if o.get("presend") and o.get("sent_wall") and not shown else None,
                        "first": bool(shown) and 0 <= int(o.get("book_ts") or 0) - shown <= FIRST_BOOK_MS,
                        "lag": int(o["seen_wall"]) - int(o["book_ts"]) if o.get("book_ts") and o.get("seen_wall") else None,
                        **({"rest": True} if o.get("via") == "rest" else {}),  # (a REST read brought the book, no push had it yet)
                        "own": int(o["sent_wall"]) - int(o["seen_wall"]) if o.get("sent_wall") and o.get("seen_wall") else None,
                        "wake": int(o["look_wall"]) - int(o["seen_wall"]) if o.get("look_wall") and o.get("seen_wall") and int(o["look_wall"]) >= int(o["seen_wall"]) else None,
                        "prep": int(o["signed_wall"]) - max(int(o["look_wall"]), int(o.get("seen_wall") or 0)) if o.get("signed_wall") and o.get("look_wall") else None,
                        "out": int(o["sent_wall"]) - int(o["signed_wall"]) if o.get("sent_wall") and o.get("signed_wall") else None,
                        "presigned": bool(o.get("presigned")),
                        "open_wait": o.get("open_wait"), "open_reads": o.get("open_reads"),
                        "trip": int(o["answered_wall"]) - int(o["sent_wall"]) if o.get("answered_wall") and o.get("sent_wall") else None,
                        "closed": closed_by_predict(o),
                        "queued": o.get("queued_ms"), "connect": o.get("connect_ms"),
                        "reply": int(o["answered_wall"]) - int(o["wrote_wall"]) if o.get("answered_wall") and o.get("wrote_wall") else None}
                       for o in orders]})
    return sorted(rows, key=lambda x: -x["start_ms"])


def closed_by_predict(o: dict) -> str | None:
    """Predict closed this order itself, short of its shares, and never withdrawn by us (an unfilled rest is withdrawn only at a
    follow, from FILL_READ_MS after the answer): the status it gave then — "?" for a record from before it was kept; None
    otherwise. The usual cause: the other side was this account's own resting order, and self-trade prevention cancels the
    taker. (A pre-sent order is a MARKET one: its rest cancelled by Predict when its wait is over is its way, not a self-trade.)"""
    if (o.get("paper") or o.get("presend") or o.get("state") not in {"final", "closing"} or o.get("removed") or not o.get("id")
            or o.get("error") or float(o.get("filled") or 0) >= float(o.get("shares") or 0) - DUST):
        return None
    return str(o.get("closed_as") or "?")


def ago(ms: int) -> str:
    """A stretch of time in the unit that reads best: 秒, 分钟, 小时."""
    if ms < 60_000:
        return f"{ms / 1000:.2f} 秒"
    if ms < 3_600_000:
        return f"{round(ms / 60_000, 1):g} 分钟"
    return f"{round(ms / 3_600_000, 1):g} 小时"


def race_text(row: dict) -> str:
    sec = lambda ms: f"{ms / 1000:.2f} 秒"
    text = f"{bj(row['start_ms'])} {row['name']}："
    if row["offer_at"]:
        text += (f"≤{row['cents']}¢ 的卖单 {bj_clock(row['offer_at'])} 出现" + (f"（开场前 {row['lead_min']:g} 分钟）" if row["lead_min"] is not None else "")
                 + f"，最多 {row['peak']:g} 份；"
                 + ("、".join(([f"{sec(row['cut_ms'])}后开始被吃"] if row["cut_ms"] is not None else [])
                             + ([f"{sec(row['gone_ms'])}后被吃光"] if row["gone_ms"] is not None else ["还没吃光" if row["open"] else "到开场前没吃光"] if row["cut_ms"] is not None else []))
                    or ("还没有被吃" if row["open"] else "到开场前没人吃")))
    else:
        # (no book ever showed an offer at the price. With pre-sent orders out — the taker was there, looking — that is told as
        # it was: theirs bought it before any book showed it, or none came that a book showed)
        price = f"≤{row['cents']}¢ 的卖单" if int(row.get("cents") or 0) > 0 else "规则价以内的卖单"
        if any(o.get("presend") and float(o.get("filled") or 0) > DUST for o in row["orders"]):
            text += f"{price}没在盘口上露面就被吃光了（预发单抢在盘口显示之前买到）"
        elif int(row.get("presend_sent") or 0) > 0:
            text += f"盘口上没出现过{price}（没人挂，或没露面就被别人吃光了）"
        else:
            text += "卖单出现的时刻没有记到（重启前的，或没看到规则价以内的卖单）"
    orders = row["orders"]
    sent, gone = int(row.get("presend_sent") or 0), int(row.get("presend_gone") or 0)
    presend = f"；预发 {sent} 张" + (f"，{gone} 张没碰到卖单（Predict 撤了，没花钱）" if gone > 0 else "") if sent > 0 else ""
    if not orders:
        return text + (presend if sent > 0 else "；没下单") + ("（这一场还在看）" if row["open"] else "")
    text += "；" + ("只记录 " if all(o["paper"] for o in orders) else "") + (
        f"买到 {row['bought']:g}/{row['asked']:g} 份" if row["bought"] > DUST else f"下了 {row['asked']:g} 份，没买到" if row["asked"] > DUST else "单没下成")
    text += presend
    for i, o in enumerate(orders, 1):
        if o["paper"]:
            continue
        if o.get("state") in NEVER_PLACED:
            text += f"｜第 {i} 张 要 {o['shares']:g}：没下成" + (f"（{o['error']}）" if o.get("error") else "")
            continue
        if o["after"] is not None and o.get("presend"):
            parts = [f"卖单出现前 {-o['after']} ms 就发出了" if o["after"] < 0 else f"卖单出现后 {o['after']} ms 发出"]
        elif o.get("quarter") is not None:
            parts = [f"整刻钟后 {sec(o['quarter'])}发出"]
        elif o["after"] is not None:
            parts = [f"出现后 {o['after']} ms 发出" if o.get("first") else f"首次出现 {ago(o['after'])}后才发出（跟的是后来的盘口）"]
        else:
            parts = []
        parts += [f"REST 读到 {o['lag']} ms" if o.get("rest") else f"推送 {o['lag']} ms"] if o["lag"] is not None else []
        if o["own"] is not None:
            split = [f"{name} {o[key]} ms" for name, key in (("到达→开始处理", "wake"), ("处理→签好", "prep"), ("签好→发出", "out")) if o.get(key) is not None]
            if o.get("presigned"):
                split.append("预先签好")
            if o.get("open_wait") is not None:
                split.append(f"卖单先到、等撮合开启 {o['open_wait']} ms（读了 {o.get('open_reads') or 0} 次状态）")
            parts.append(f"到达→发出 {o['own']} ms" + (f"［{'、'.join(split)}］" if split else "") + ("（不是盘口一到就下的）" if o["fresh"] is False else ""))
        if o["trip"] is not None:
            piece = f"往返 {o['trip']} ms"
            if o.get("reply") is not None:  # (where it went: the key's budget and a slot, a connection, Predict's own answer)
                link = f"新建连接 {round(float(o['connect'])):g} ms" if o.get("connect") else "复用连接"
                piece += f"［排队 {round(float(o.get('queued') or 0)):g} ms、{link}、写出→应答 {o['reply']} ms］"
            parts.append(piece)
        if o.get("closed"):
            said = "" if o["closed"] == "?" else f"（它记的状态 {o['closed']}）"
            parts.append(f"Predict 当场就撤了这张单{said}，不是我们撤的——多半是对面正是这个账户自己的挂单（比如 huice 的预挂），"
                         "自成交保护撤掉吃单的一方")
        text += (f"｜第 {i} 张{'（预发）' if o.get('presend') else ''} 要 {o['shares']:g} 成交 {o['filled']:g}"
                 + (f"（当时盘口上 {o['seen']:g} 份）" if o["seen"] else "")
                 + ("：" + "、".join(parts) if parts else ""))
    return text


def race_summary(rows: list[dict]) -> str:
    mid = statistics.median
    marks = [(r["offer_at"] % 900_000) / 1000 for r in rows if r.get("stamped")]
    cuts = [r["cut_ms"] / 1000 for r in rows if r.get("cut_ms") is not None and r.get("stamped")]
    # (only an order sent on a book from the offer's first showing is set against the fastest hand: one that went out on a
    # later book — the offer back again, matching opened hours on — says nothing of how quick we were)
    ours = [o["after"] for r in rows for o in r["orders"] if o.get("after") is not None and o.get("first") and o.get("fresh") is not False]
    parts = []
    if marks:
        parts.append(f"卖单出现在整刻钟后 中位 {mid(marks):.2f} 秒（{min(marks):.2f}～{max(marks):.2f}，{len(marks)} 场）")
    if cuts:
        parts.append(f"最快的人在出现后 中位 {mid(cuts):.2f} 秒下手（最快 {min(cuts):.2f}）")
    if ours:
        parts.append(f"我们的单在出现后 中位 {mid(ours):.0f} ms 发出（最快 {min(ours):.0f}），再加半个往返才到")
    return "；".join(parts)


def course_part(rec: dict) -> tuple[float, float, float | None]:
    """A record's fills bought in the window's course (盘中): (shares, what they cost, their P&L — None until settled)."""
    orders = [o for o in rec.get("orders") or [] if o.get("live")]
    shares = sum(float(o.get("filled") or 0) for o in orders)
    spent = sum(float(o.get("filled") or 0) * order_avg(o) for o in orders)
    pay = pay_of(rec)
    if pay is None:
        return shares, spent, None
    kept = sum(order_net(o) for o in orders)
    return shares, spent, kept * pay - spent


def course_stats(recs: dict[str, dict], rule: str, mode: str, since_ms: int = 0) -> dict:
    rows = [course_part(r) for r in recs.values() if r.get("rule") == rule and r.get("mode") == mode and int(r.get("start_ms") or 0) >= since_ms]
    rows = [x for x in rows if x[0] > DUST]
    done = [x[2] for x in rows if x[2] is not None]
    return {"windows": len(rows), "shares": round(sum(x[0] for x in rows), 4), "cost": round(sum(x[1] for x in rows), 4), "settled": len(done),
            "wins": sum(1 for x in done if x > DUST), "losses": sum(1 for x in done if x < -DUST), "pnl": round(sum(done), 4)}


def speed_stats(recs: dict[str, dict], since_ms: int) -> dict | None:
    """The real orders against the clock since ``since_ms``, None for none: how many went out and how many filled anything; in
    ms the medians (and the fastest) of the push's lag (Predict's stamp on the book the order was sized on to its arrival), the
    taker's own time (that arrival to the request leaving) over the orders a book that had just come brought (``fresh``), and
    the request's round trip."""
    rows = [o for r in recs.values() if r.get("mode") == "on" and int(r.get("start_ms") or 0) >= since_ms
            for o in r.get("orders") or [] if o.get("sent_wall")]
    if not rows:
        return None
    marked = any("fresh" in o for o in rows)
    quick = [o for o in rows if o.get("fresh")] if marked else rows
    mid = lambda xs: statistics.median(xs) if xs else None
    seen = lambda rest: [int(o["seen_wall"]) - int(o["book_ts"]) for o in rows
                         if o.get("book_ts") and o.get("seen_wall") and (o.get("via") == "rest") == rest]
    lag, rest = seen(False), seen(True)
    own = [int(o["sent_wall"]) - int(o["seen_wall"]) for o in quick if o.get("seen_wall")]
    wake = [int(o["look_wall"]) - int(o["seen_wall"]) for o in quick if o.get("seen_wall") and o.get("look_wall")]
    trip = [int(o["answered_wall"]) - int(o["sent_wall"]) for o in rows if o.get("answered_wall")]
    out = {"orders": len(rows), "filled": sum(1 for o in rows if float(o.get("filled") or 0) > DUST),
           "lag": mid(lag), "own": mid(own), "trip": mid(trip), "wake": mid(wake), "timed": len(own),
           "best": {"lag": min(lag, default=None), "own": min(own, default=None), "trip": min(trip, default=None)}}
    if rest:  # (the orders whose offer a REST read brought first: their book's age when read, apart from the pushes')
        out.update(rest_orders=len(rest), rest=mid(rest))
        out["best"]["rest"] = min(rest)
    return out


def course_speed(recs: dict[str, dict], since_ms: int) -> dict | None:
    took = [int(o["sent_wall"]) - int(o["index_wall"]) for r in recs.values() if r.get("mode") == "on" and int(r.get("start_ms") or 0) >= since_ms
            for o in r.get("orders") or [] if o.get("live") and o.get("index_wall") and o.get("sent_wall")]
    return {"orders": len(took), "own": statistics.median(took), "best": min(took)} if took else None


def since_days(now_ms: int, days: int) -> int:
    return now_ms - days * DAY_MS
