"""Stand-ins for Predict's API, the chain and the push connection (offline tests: no network, no key)."""
from __future__ import annotations

import asyncio
import os
import sys
import tempfile
import time
from decimal import Decimal as D
from typing import Any

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

from ruletaker.config import Config, RuleSettings  # noqa: E402
from ruletaker.predict import NotSent, PredictPacer, RemoteError  # noqa: E402
from ruletaker.stream import BookStream  # noqa: E402

KEY = "0x" + "4c" * 32       # a throwaway key (never funded)
TOKEN_UP, TOKEN_DOWN = "1111111111111111111111", "2222222222222222222222"


def market_of(mid: str, slug: str, start_ms: int, status: str = "OPEN", question: str = "") -> dict:
    return {"id": mid, "conditionId": "0x" + "ab" * 32, "status": "REGISTERED", "tradingStatus": status, "question": question,
            "title": question or slug, "feeRateBps": 200, "isNegRisk": False, "isYieldBearing": False, "categorySlug": slug,
            "outcomes": [{"name": "Up", "indexSet": 1, "onChainId": TOKEN_UP}, {"name": "Down", "indexSet": 2, "onChainId": TOKEN_DOWN}]}


WEI = 10 ** 18


def match_event(digest: str, shares: int, price: int, bps: int) -> dict:
    """A match event as Predict states one: ``shares`` (wei) of the order ``digest`` bought as the taker at ``price`` (wei) from
    one maker, the taker's fee taken in shares at ``bps``."""
    # (rate × min(p, 1 − p) a share, taken in shares: ÷ p)
    fee = int(float(shares) * float(bps) / 10_000.0 * float(min(price, WEI - price)) / float(price)) if price > 0 else 0

    def party(hash_: str, quote: str, fee_: int) -> dict:
        return {"quoteType": quote, "amount": str(shares), "price": str(price), "signer": "0xsigner", "hash": hash_,
                "outcome": {"name": "Up", "indexSet": 1, "onChainId": TOKEN_UP}, "fee": {"amount": str(fee_), "type": "SHARES"}}
    return {"market": {"id": 77001}, "taker": party(digest, "Bid", fee), "makers": [party("0xmaker", "Ask", 0)],
            "amountFilled": str(shares), "priceExecuted": str(price), "transactionHash": f"0xtx{digest}{shares}",
            "settlementId": f"s{digest}{shares}", "executedAt": "2026-12-04T00:06:46.000Z"}


class FakeApi:
    """What RuleTaker asks of PredictApi, answered from dicts; every request recorded."""

    def __init__(self) -> None:
        self.markets: dict[str, dict] = {}       # market id -> details
        self.categories: dict[str, str] = {}     # slug -> market id
        self.books: dict[str, tuple] = {}        # market id -> (bids, asks)
        self.orders: dict[str, dict] = {}        # hash -> the order's row as Predict would show it
        self.created: list[dict] = []
        self.removed: list[str] = []
        self.calls: list[tuple] = []
        self.before_send: Any = None
        self.blocked_until = 0.0
        self.pacer = PredictPacer(0)
        self.host = "api.predict.fun"
        self.trips: list = []
        self.create_error: BaseException | None = None  # raised by the next create_order (then cleared)
        self.fill_on_create = 0.0                       # shares the order fills as it lands (a taker)
        self.create_delay = 0.0
        self.connect_delay = 0.0   # a new connection's handshake before the bytes go (the order judged again after it)
        self.lose_answer = False   # the order lands, its answer is lost on the way (a timeout)
        self.refuse_connect = False  # no connection to be had: an order's request never leaves (as http.request tells it)
        self.clock: Any = None       # the taker's clock, moved on by book_ms while a REST book read is out
        self.book_ms = 0
        self.order_reads: list[str] = []
        self.remove_mode = ""  # a cancel answered without naming the ids: "silent" carried out all the same, "ignored" not; "phantom" named as withdrawn, not carried out  # GET /orders/{hash}, one answer each in turn: "" as it stands, "timeout" lost
        self.jwt_ok = True
        self.stream: Any = None
        self.pre_send: Any = None
        self.jwt_exp = 0
        self.empty_order_answer = "HTTP 400: order is invalid"
        self.stp_cancel = False  # an order taken, then cancelled by Predict at once with nothing filled (self-trade prevention)
        # GET /orders/matches: "" an event for each order named that has fills — the whole of them at ``exec_price``, the taker's
        # fee in shares at ``match_fee_bps``; "none" no event yet; "half" half of each order's fills; "error" the read fails
        self.match_mode = ""
        self.exec_price = 0        # the price (wei) the fills were executed at; 0: each order's own limit
        self.match_fee_bps = 200
        self.match_rows: list | None = None  # the events to answer with instead, as they stand
        self.limits: dict[str, int] = {}     # each order's limit (its pricePerShare, wei) by its hash

    def fresh(self) -> bool:
        return self.jwt_ok

    def usable(self) -> bool:
        return self.jwt_ok

    async def ensure_auth(self) -> None:
        self.calls.append(("auth",))

    async def renew_auth(self) -> None:
        self.calls.append(("auth",))

    async def prewarm(self, within: float) -> bool:
        self.prewarms = getattr(self, "prewarms", 0) + 1  # (a connection asked to be kept ready: no request)
        return True

    async def authed(self, method: str, path: str, payload: Any = None, *args: Any, **kwargs: Any) -> Any:
        self.calls.append(("authed", method, path))
        if method == "POST" and path == "/orders":  # the self-check's empty order: refused as invalid (or the region's 403)
            raise RemoteError(self.empty_order_answer)
        return await self.call(method, path, payload)

    async def call(self, method: str, path: str, payload: Any = None, *args: Any, **kwargs: Any) -> Any:
        self.calls.append((method, path))
        if path.startswith("/categories/"):
            slug = path.split("/categories/", 1)[1]
            mid = self.categories.get(slug)
            if mid is None:
                raise RemoteError("HTTP 404: not found")
            return {"success": True, "data": {"slug": slug, "markets": [{**self.markets[mid], "title": self.markets[mid]["title"]}]}}
        raise RemoteError(f"HTTP 404: {path}")

    async def market(self, mid: str, priority: bool = False) -> dict:
        self.calls.append(("market", mid))
        if getattr(self, "market_delay", 0):
            await asyncio.sleep(self.market_delay)  # (Predict slow to answer: answered as it stands once the wait is over)
        return dict(self.markets[mid])

    async def orderbook_stamped(self, mid: str) -> tuple:
        """``orderbook`` with Predict's stamp on the book (``rest_stamps``; 0: none stated)."""
        return (*await self.orderbook(mid), getattr(self, "rest_stamps", {}).get(mid, 0))

    async def orderbook_burst(self, mid: str) -> tuple:
        """``orderbook_stamped`` through the main key alone (RULE_SNIPE_MS's reads): the same answer here."""
        self.bursts = getattr(self, "bursts", 0) + 1
        return await self.orderbook_stamped(mid)

    def key_cooling(self, k: int) -> float:
        """Seconds key ``k`` still cools: ``main_until`` the main key's own (a spare free meanwhile), else every key's."""
        until = max(self.blocked_until, getattr(self, "main_until", 0.0)) if k == 0 else self.blocked_until
        return until - time.monotonic()

    async def orderbook(self, mid: str) -> tuple:
        self.calls.append(("book", mid))
        if self.clock is not None:
            self.clock.ms += self.book_ms  # (the read took that long)
        if mid not in self.books and self.stream is not None and mid in self.stream.last:
            return self.stream.last[mid]  # (Predict's book is the one it last pushed)
        return self.books.get(mid, ((), ()))

    async def create_order(self, body: dict, digest: str, checked: bool = True, check: str = "") -> dict:
        self.calls.append(("create", digest))
        check = check or (digest if checked else "")
        if self.pre_send is not None:
            await self.pre_send()  # (whatever the request waited for before its bytes left: a token, a slot, a sign-in)
        if check and self.before_send is not None and (why := self.before_send(check)):
            raise NotSent(why)
        if self.refuse_connect:
            from ruletaker.http import NOT_CONNECTED
            raise NotSent(f"{NOT_CONNECTED}（网络错误 (ConnectionRefusedError: refused)），请求没有发出")
        if self.connect_delay:  # (no warm connection: the handshake, then the gate once more — as http.request does)
            await asyncio.sleep(self.connect_delay)
            if check and self.before_send is not None and (why := self.before_send(check)):
                raise NotSent(why)
        if isinstance(body, (bytes, bytearray)):
            import json
            body = json.loads(body)
        self.created.append(body)
        landed = int(time.time() * 1000)
        if self.create_delay:
            await asyncio.sleep(self.create_delay)
        if self.create_error is not None:
            error, self.create_error = self.create_error, None
            raise error
        order = body["data"]["order"]
        if self.clock is not None and int(order["expiration"]) * 1000 < self.clock.ms + 120_000:
            # (as Predict answers an order signed to expire within two minutes of its arrival)
            raise RemoteError("HTTP 400: expiry is too soon (minimum 2 minutes from now)")
        shares = int(order["takerAmount"])
        filled = 0 if self.stp_cancel else min(int(self.fill_on_create * 10 ** 18), shares)
        oid = f"id{len(self.created)}"
        status = "CANCELLED" if self.stp_cancel else "FILLED" if filled >= shares else "OPEN"
        self.orders[digest.lower()] = {"id": oid, "status": status, "amount": str(shares),
                                       "amountFilled": str(filled), "order": {"hash": digest}}
        self.limits[digest.lower()] = int(body["data"].get("pricePerShare") or 0)
        if self.lose_answer:
            raise RemoteError("网络错误 (TimeoutError: timed out)")
        # (as the real client tells it: a handshake when one was waited for, the bytes out as they landed)
        timing = {"queued_ms": 0.0, "wrote_wall": landed, **({"connect_ms": self.connect_delay * 1000} if self.connect_delay else {})}
        return {"order_id": oid, "hash": digest, **timing}

    async def remove_orders(self, ids: list[str]) -> dict:
        self.calls.append(("remove", tuple(ids)))
        self.removed.extend(ids)
        if self.remove_mode not in ("ignored", "phantom"):
            for row in self.orders.values():
                if row["id"] in ids and row["status"] == "OPEN":
                    row["status"] = "CANCELLED"
        if self.remove_mode == "noop":  # (Predict: nothing to withdraw — filled or gone already)
            return {"removed": [], "noop": list(ids)}
        if self.remove_mode == "phantom":  # (named as withdrawn, left on the book all the same)
            return {"removed": list(ids), "noop": []}
        if self.remove_mode:
            self.last_remove = '{"success":true,"data":{"removed":[],"noop":[]}}'
            return {"removed": [], "noop": []}
        return {"removed": list(ids), "noop": []}

    async def matches(self, hashes: list[str]) -> tuple[list, bool]:
        self.calls.append(("matches", tuple(hashes)))
        if self.match_mode == "error":
            raise RemoteError("HTTP 503: matches unavailable")
        if self.match_rows is not None:
            return list(self.match_rows), False
        rows = []
        for digest in (str(h).lower() for h in hashes):
            filled = int((self.orders.get(digest) or {}).get("amountFilled") or 0)
            if self.match_mode == "half":
                filled //= 2
            if filled == 0 or self.match_mode == "none":
                continue
            rows.append(match_event(digest, filled, self.exec_price or self.limits.get(digest, 0), self.match_fee_bps))
        return rows, False

    async def order(self, oid: str, hash_: str = "") -> dict | None:
        self.calls.append(("order", hash_))
        if self.order_reads and self.order_reads.pop(0) == "timeout":
            raise RemoteError("网络错误 (TimeoutError: timed out)")
        row = self.orders.get(hash_.lower())
        return dict(row) if row else None


class FakeChain:
    def __init__(self, usdt: float = 1000.0) -> None:
        self.usdt = int(usdt * 10 ** 18)
        self.allowed = 2 ** 256 - 1
        self.allowed_by: dict[str, int] = {}  # per exchange (an exchange_key); one not named has ``allowed``

    async def usdt_balance(self) -> int:
        return self.usdt

    async def bnb_balance(self) -> int:
        return 10 ** 17

    async def allowance(self, key: str) -> int:
        return self.allowed_by.get(key, self.allowed)

    async def account_owner(self, account: str) -> str:
        return "0x" + "0" * 40


class QuietStream(BookStream):
    """A BookStream whose connections never open: the tests push books into it with take()."""

    def __init__(self) -> None:
        super().__init__("", 1, connect=self.never)
        self.fake_alive = True
        self.last: dict[str, tuple] = {}

    def take(self, mid: str, data: Any, n: int = 0) -> None:
        from ruletaker.predict import predict_levels
        self.last[mid] = (predict_levels(data.get("bids"), True), predict_levels(data.get("asks"), False))
        super().take(mid, data, n)

    async def never(self, url: str, headers: dict) -> Any:
        await asyncio.sleep(3600)

    def alive(self) -> bool:
        return self.fake_alive

    @property
    def connected(self) -> bool:
        return self.fake_alive


class Clock:
    def __init__(self, ms: int) -> None:
        self.ms = ms

    def __call__(self) -> int:
        return self.ms


def make_config(**env: str) -> Config:
    base = {"RULE_TAKER": "on", "PREDICT_API_KEY": "k", "PREDICT_PRIVATE_KEY": KEY, "STATUS_PORT": "0",
            "RULE_FAST_HOURS": "off", "RULE_LEAD_MINUTES": "0"}
    base.update(env)
    return Config.from_env(base)


def make_taker(clock_ms: int, store: Any = None, journal: bool = False, **env: str):
    from ruletaker.store import Store
    from ruletaker.taker import RuleTaker
    config = make_config(**env)
    if store is None:
        if journal:
            folder = tempfile.mkdtemp(prefix="ruletaker-test-")
            store = Store(os.path.join(folder, "t.sqlite3"))
        else:
            store = Store(":memory:")
    api, chain, stream, clock = FakeApi(), FakeChain(), QuietStream(), Clock(clock_ms)
    api.stream, api.clock = stream, clock
    taker = RuleTaker(config, store, api=api, chain=chain, stream=stream, clock=clock)
    taker.ready_error = ""
    taker.usdt, taker.balance_asked_ms = chain.usdt, clock_ms - 60_000  # (the balance read a minute before the test begins)
    taker.running = True
    return taker, api, chain, stream, clock


def book(asks: list[tuple[str, str]] = (), bids: list[tuple[str, str]] = ()) -> dict:
    """A pushed frame's data: asks / bids as [[price, size], ...] (the book quoted for Up)."""
    return {"version": int(time.time() * 1000), "updateTimestampMs": int(time.time() * 1000) - 5,
            "asks": [[p, q] for p, q in asks], "bids": [[p, q] for p, q in bids]}


def run(coro: Any) -> Any:
    return asyncio.run(coro)


class Notices:
    """A Telegram that keeps what the taker tells it."""

    def __init__(self) -> None:
        self.sent: list[str] = []

    def send(self, text: str) -> None:
        self.sent.append(text)

    def told(self, word: str) -> list[str]:
        """The notices told so far that have ``word`` in them."""
        return [t for t in self.sent if word in t]


__all__ = ["FakeApi", "FakeChain", "QuietStream", "Clock", "make_config", "make_taker", "book", "run", "market_of", "D", "RuleSettings",
           "TOKEN_UP", "TOKEN_DOWN", "KEY", "WEI", "match_event", "Notices"]
