"""Безопасный разбор client_info личного кабинета LanTa.

Источник схемы: JS ЛК lc.lanta-net.ru (logic.sync -> r.data).
Модуль не содержит сетевых вызовов и не логирует сырые ответы.
"""

from __future__ import annotations

import math
import re
from decimal import Decimal, InvalidOperation

REDACTED = "[REDACTED]"
MAX_ABS_MONEY = Decimal("1000000000")
MAX_LEVEL = 10

_BEARER_RE = re.compile(r"(?i)\bBearer\s+[A-Za-z0-9._~+/=-]+")
_AUTH_HEADER_RE = re.compile(
    r"(?i)\b(Authorization\s*[:=]\s*)(?:Bearer\s+)?[^\s,;\"'}]+"
)
_KV_RE = re.compile(
    r"""(?i)(
        (?<![A-Za-z0-9_])
        ["']?(?:token|access_token|refresh_token|jwt|
               passw|password|api_token|cookie|session|login|secret|key)
        ["']?\s*[:=]\s*
    )(?:"[^"]*"|'[^']*'|[^&\s,;}\]]+)""",
    re.VERBOSE,
)
_SENSITIVE_HEADERS = frozenset({
    "authorization",
    "proxy-authorization",
    "cookie",
    "set-cookie",
    "x-api-key",
    "x-auth-token",
})
_MONEY_RE = re.compile(r"^[+-]?\d+(?:\.\d+)?$")


def mask_token(value) -> str:
    """Любой секрет заменяется на фиксированную заглушку."""
    if value is None:
        return ""
    return REDACTED


def redact_text(value) -> str:
    """Маскирует Bearer-токены и key=value/JSON-секреты в строке для лога."""
    if value is None:
        return ""
    try:
        text = str(value)
    except Exception:
        return REDACTED
    text = _AUTH_HEADER_RE.sub(lambda m: f"{m.group(1)}{REDACTED}", text)
    text = _KV_RE.sub(lambda m: f"{m.group(1)}{REDACTED}", text)
    text = _BEARER_RE.sub(f"Bearer {REDACTED}", text)
    return text


def redact_headers(headers) -> dict:
    """Возвращает копию заголовков, безопасную для логирования."""
    out = {}
    try:
        items = headers.items()
    except Exception:
        return {}
    for key, val in items:
        name = str(key)
        if name.lower() in _SENSITIVE_HEADERS:
            if name.lower() == "authorization" and isinstance(val, str) and val.lower().startswith("bearer"):
                out[name] = f"Bearer {REDACTED}"
            else:
                out[name] = REDACTED
        else:
            out[name] = redact_text(val)
    return out


def _flag(value):
    """'t'/'f' (как отдаёт ЛК), bool, 1/0 -> bool | None."""
    if isinstance(value, bool):
        return value
    if isinstance(value, (int, float)) and not isinstance(value, bool):
        if value in (0, 1):
            return bool(value)
        return None
    if isinstance(value, str):
        v = value.strip().lower()
        if v in ("t", "true", "1", "yes", "on", "да"):
            return True
        if v in ("f", "false", "0", "no", "off", "нет"):
            return False
    return None


def _decimal(value):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and not math.isfinite(value):
            return None
        try:
            d = Decimal(str(value))
        except InvalidOperation:
            return None
    elif isinstance(value, str):
        s = (
            value.strip()
            .replace("\u00a0", "")
            .replace(" ", "")
            .replace(",", ".")
        )
        for suffix in ("руб.", "руб", "₽", "RUB", "rub"):
            if s.endswith(suffix):
                s = s[: -len(suffix)]
        if not s or len(s) > 32 or not _MONEY_RE.fullmatch(s):
            return None
        try:
            d = Decimal(s)
        except InvalidOperation:
            return None
    else:
        return None
    if not d.is_finite() or abs(d) > MAX_ABS_MONEY:
        return None
    return d


def _money(value):
    d = _decimal(value)
    if d is None:
        return None
    return float(d.quantize(Decimal("0.01")))


def _int(value, *, lo=None, hi=None):
    if value is None or isinstance(value, bool):
        return None
    if isinstance(value, (int, float)):
        if isinstance(value, float) and (not math.isfinite(value) or not value.is_integer()):
            return None
        num = int(value)
    elif isinstance(value, str) and re.fullmatch(r"[+-]?\d{1,9}", value.strip()):
        num = int(value.strip())
    else:
        return None
    if lo is not None and num < lo:
        return None
    if hi is not None and num > hi:
        return None
    return num


def _empty_result(ok: bool) -> dict:
    return {
        "ok": ok,
        "balance": None,
        "bonus": None,
        "credit": None,
        "credited": None,
        "blocked": None,
        "block_status": "unknown",
        "total_without_credit": None,
        "total_with_credit": None,
        "bonus_points": None,
        "bonus_level": None,
        "current_bills": None,
        "next_bills": None,
        "unpaid_invoices_count": 0,
        "unpaid_invoices_total": 0.0,
    }


def parse_client_info(payload) -> dict:
    """Разбирает ответ logic.sync (или его поле data) без ПДн и секретов.

    Ожидаемая форма (по JS ЛК):
      {"code": 200, "data": {
         "account": {"balance", "bonus", "credit", "credited", "blocked", ...},
         "bonus", "level", "cur_month_bills_amount", "next_month_bills_amount",
         "unpaid_invoices": false | [{"amount": ...}, ...]
      }}
    Идентификаторы, адрес, телефоны, email и имя в результат не попадают.
    """
    res = _empty_result(False)
    if not isinstance(payload, dict):
        return res

    node = payload
    data = payload.get("data")
    if isinstance(data, dict):
        node = data
    elif "account" not in payload:
        return res
    if not isinstance(node, dict):
        return res

    account = node.get("account")
    if not isinstance(account, dict):
        return res

    balance = _money(account.get("balance"))
    bonus_money = _money(account.get("bonus"))
    credit = _money(account.get("credit"))
    credited = _flag(account.get("credited"))
    blocked = _flag(account.get("blocked"))

    base = None
    if balance is not None or bonus_money is not None:
        base = (balance or 0.0) + (bonus_money or 0.0)
    total_without_credit = round(base, 2) if base is not None else None
    total_with_credit = None
    if total_without_credit is not None:
        if credited is True:
            total_with_credit = round(total_without_credit + (credit or 0.0), 2)
        elif credited is False:
            total_with_credit = total_without_credit

    unpaid = node.get("unpaid_invoices")
    unpaid_count = 0
    unpaid_total = Decimal("0")
    if isinstance(unpaid, list):
        for item in unpaid:
            if not isinstance(item, dict):
                continue
            unpaid_count += 1
            amt = _decimal(item.get("amount"))
            if amt is not None:
                unpaid_total += amt

    res.update({
        "ok": True,
        "balance": balance,
        "bonus": bonus_money,
        "credit": credit,
        "credited": credited,
        "blocked": blocked,
        "block_status": (
            "unknown" if blocked is None else ("blocked" if blocked else "active")
        ),
        "total_without_credit": total_without_credit,
        "total_with_credit": total_with_credit,
        "bonus_points": _money(node.get("bonus")),
        "bonus_level": _int(node.get("level"), lo=0, hi=MAX_LEVEL),
        "current_bills": _money(node.get("cur_month_bills_amount")),
        "next_bills": _money(node.get("next_month_bills_amount")),
        "unpaid_invoices_count": unpaid_count,
        "unpaid_invoices_total": float(unpaid_total.quantize(Decimal("0.01"))),
    })
    return res
