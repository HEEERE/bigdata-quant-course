from __future__ import annotations

import re
from datetime import datetime
from zoneinfo import ZoneInfo

_CANONICAL_RE = re.compile(r"^\d{6}\.(SH|SZ)$")


def now_ts(tz: str = "Asia/Taipei") -> datetime:
    return datetime.now(ZoneInfo(tz)).replace(microsecond=0)


def new_batch_id(prefix: str, tz: str = "Asia/Taipei") -> str:
    return f"{prefix}_{now_ts(tz).strftime('%Y%m%dT%H%M%S%z')}"


def yyyymmdd_to_iso(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip()
    if not text or text.lower() in {"nan", "nat", "none"}:
        return None
    if len(text) >= 10 and text[4] == "-" and text[7] == "-":
        return text[:10]
    digits = re.sub(r"\D", "", text)
    if len(digits) >= 8:
        return f"{digits[:4]}-{digits[4:6]}-{digits[6:8]}"
    return None


def iso_to_yyyymmdd(value: str) -> str:
    return value.replace("-", "")


def normalize_instrument(value: object) -> str | None:
    if value is None:
        return None
    text = str(value).strip().upper()
    if not text or text in {"NAN", "NONE"}:
        return None
    text = text.replace("_", ".")
    if _CANONICAL_RE.match(text):
        return text
    if text.startswith("SH") or text.startswith("SZ"):
        suffix = text[:2]
        code = re.sub(r"\D", "", text[2:])[:6]
        return f"{code}.{suffix}" if len(code) == 6 and suffix in {"SH", "SZ"} else None
    code = re.sub(r"\D", "", text)[:6]
    if len(code) != 6:
        return None
    if code.startswith(("6", "9")):
        return f"{code}.SH"
    if code.startswith(("0", "2", "3")):
        return f"{code}.SZ"
    # BSE is intentionally excluded from v1 until the scope is explicitly expanded.
    return None


def ak_symbol_from_instrument(instrument: str) -> str:
    code, exchange = instrument.split(".")
    return f"{exchange.lower()}{code}"


def plain_symbol_from_instrument(instrument: str) -> str:
    return instrument.split(".")[0]
