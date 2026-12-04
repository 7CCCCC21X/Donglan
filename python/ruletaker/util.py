"""Small shared helpers: the clock zones, errors, the text forms, JSON (orjson when installed)."""
from __future__ import annotations

import contextlib
import datetime as dt
import json
import logging
import re
import time
from decimal import Decimal as D
from typing import Any

LOG = logging.getLogger("ruletaker")
BEIJING = dt.timezone(dt.timedelta(hours=8))
DAY_MS = 86_400_000
DUST = 1e-6

try:  # orjson parses a pushed book in a fraction of the stdlib's time (optional: requirements.txt lists it)
    import orjson as _orjson

    def loads(raw: Any) -> Any:
        return _orjson.loads(raw)

    def dumps_bytes(obj: Any) -> bytes:
        return _orjson.dumps(obj, default=str)
    FAST_JSON = True
except ImportError:  # pragma: no cover - depends on the environment
    def loads(raw: Any) -> Any:
        return json.loads(raw)

    def dumps_bytes(obj: Any) -> bytes:
        return json.dumps(obj, ensure_ascii=False, separators=(",", ":"), default=str).encode("utf-8")
    FAST_JSON = False


def dumps(obj: Any) -> str:
    return json.dumps(obj, ensure_ascii=False, separators=(",", ":"))


class RemoteError(Exception):
    """A request that failed: the HTTP status in its text ("HTTP 429: …"), the server's own retry-after when it gave one, and
    the name the server gives the refusal when its answer has one (Predict's ``error``: "create_order_min_order_value_not_met";
    "" for none)."""

    def __init__(self, message: str, retry_after: int = 0, code: str = ""):
        super().__init__(message)
        self.retry_after = max(0, int(retry_after or 0))
        self.code = code


class NotSent(RemoteError):
    """A local gate refused the request before its bytes were dispatched: nothing went out."""


class NotOnDisk(Exception):
    """An operator's change in force, but not yet on disk (the database took no write within the wait): never told as saved —
    the page shows the values in force (``applied``) and says what a restart before the write would bring back."""


def clean_error(error: BaseException | str) -> str:
    """An error's text for logs and messages: Telegram tokens and URLs taken out (a URL may carry a key), cut to 280."""
    text = str(error)
    text = re.sub(r"\b\d{5,}:[A-Za-z0-9_-]{15,}\b", "[TOKEN REDACTED]", text)
    text = re.sub(r"https?://\S+", "[URL]", text)
    return text[:280]


_LOG_URL = re.compile(r"(https?://)([^/\s?#]*)(\S*)")
_LOOPBACK = ("127.0.0.1", "localhost", "[::1]", "0.0.0.0")


def redact_log(text: str) -> str:
    """A log line as it is written (src/util.rs clean_error_keep): a Telegram bot token taken out; a URL kept to its host — its
    path and query dropped (a node's key may sit in its path, /v2/<key>; a query's key= or token=) unless it is the machine's
    own (the console's link); one with a login in it (user:password@) or Telegram's taken out whole."""
    text = re.sub(r"\b\d{5,}:[A-Za-z0-9_-]{15,}\b", "[TOKEN REDACTED]", text)

    def one(m: re.Match) -> str:
        scheme, host, rest = m.group(1), m.group(2), m.group(3)
        if "@" in host or "telegram.org" in m.group(0) or "key=" in rest or "token=" in rest:
            return "[URL]"
        if rest in ("", "/") or host.lower().rsplit(":", 1)[0] in _LOOPBACK or host.lower().startswith("[::1]"):
            return m.group(0)
        return f"{scheme}{host}/[…]"
    return _LOG_URL.sub(one, text)


class _RedactLog(logging.Filter):
    def filter(self, record: logging.LogRecord) -> bool:
        # (a line that will not format is left to logging's own report: never an error in the caller's path)
        with contextlib.suppress(Exception):
            record.msg, record.args = redact_log(record.getMessage()), None
        return True


LOG.addFilter(_RedactLog())


def brief_error(text: str, limit: int = 60) -> str:
    return text if len(text) <= limit else text[:limit - 1] + "…"


_ERROR_NAME = re.compile(r"[A-Za-z0-9_.-]{1,80}")


def http_error_code(body: Any) -> str:
    """The name an API gives a refusal (the ``error`` of its body, when that is one word of letters, digits and "_.-", 80 at the
    most: Predict's "create_order_insufficient_collateral_balance"); "" when the body has none — a sentence there is a reason
    (http_error_text), not a name."""
    name = body.get("error") if isinstance(body, dict) else None
    return name if isinstance(name, str) and _ERROR_NAME.fullmatch(name) else ""


def http_error_text(body: Any) -> str:
    """The reason an API puts in an error body (description / msg / message / detail / error); "" when none is readable."""
    if not isinstance(body, dict):
        return ""
    for key in ("description", "msg", "message", "detail", "error"):
        value = body.get(key)
        if isinstance(value, dict):
            value = value.get("message") or value.get("msg") or value.get("detail") or ""
        if isinstance(value, list):
            value = "；".join(str(v) for v in value if v)
        if isinstance(value, str) and value.strip():
            return value.strip()[:200]
    return ""


def fmt(value: Any) -> str:
    value = D(str(value))
    return format(value, ",.8f").rstrip("0").rstrip(".")


def money(x: float) -> str:
    return ("+$" if x >= 0 else "−$") + f"{abs(x):,.2f}"


def bj(ms: int, day: bool = True) -> str:
    """Beijing time of an instant: 11-18 06:45 (or 06:45 with ``day`` False)."""
    return dt.datetime.fromtimestamp(ms / 1000, BEIJING).strftime("%m-%d %H:%M" if day else "%H:%M")


def bj_clock(ms: int) -> str:
    """Beijing time to the millisecond: 01:45:02.359 (the race's clock)."""
    return dt.datetime.fromtimestamp(ms / 1000, BEIJING).strftime("%H:%M:%S") + f".{int(ms) % 1000:03d}"


def day_of(ms: int) -> str:
    """The Beijing date of an instant, as the records keep it (2026-11-18)."""
    return dt.datetime.fromtimestamp(ms / 1000, BEIJING).date().isoformat()


def now_ms() -> int:
    return int(time.time() * 1000)


_STAMP = re.compile(r"(\d{4})-(\d{2})-(\d{2})T(\d{2}):(\d{2}):(\d{2})(?:\.(\d{1,9}))?(?:Z|([+-])(\d{2}):(\d{2}))", re.ASCII)


def stamp_ms(text: str) -> int | None:
    """The moment (ms since 1970) a text of Predict's names: an RFC 3339 time — "2026-12-04T13:07:15.312Z", the fraction any
    length up to nine digits or none, "Z" or an offset ("+08:00") after it — or a number of ms (of seconds when it is under
    10^11). None for anything else."""
    t = str(text).strip()
    if t.isascii() and t.isdigit() and len(t) <= 16:
        n = int(t)
        return n * 1000 if n < 100_000_000_000 else n
    m = _STAMP.fullmatch(t)
    if m is None:
        return None
    y, mo, d, h, mi, sec = (int(m.group(k)) for k in range(1, 7))
    if not (1 <= mo <= 12 and 1 <= d <= 31 and h <= 23 and mi <= 59 and sec <= 59):
        return None
    ms = int((m.group(7) or "0").ljust(3, "0")[:3])
    east = (int(m.group(9)) * 60 + int(m.group(10))) * (-1 if m.group(8) == "-" else 1) if m.group(8) else 0
    return ((days_from_civil(y, mo, d) * 86_400 + h * 3600 + mi * 60 + sec - east * 60) * 1000) + ms


def days_from_civil(y: int, m: int, d: int) -> int:
    """The day number since 1970-01-01 of a date written out (a day past its month's last runs on into the next, as the
    count does)."""
    y = y - 1 if m <= 2 else y
    era = (y if y >= 0 else y - 399) // 400
    yoe = y - era * 400
    doy = (153 * (m - 3 if m > 2 else m + 9) + 2) // 5 + d - 1
    doe = yoe * 365 + yoe // 4 - yoe // 100 + doy
    return era * 146_097 + doe - 719_468


def env_bool(value: Any, default: bool = False) -> bool:
    text = str(value if value is not None else "").strip().lower()
    if not text:
        return default
    return text in {"1", "on", "true", "yes", "y", "开"}
