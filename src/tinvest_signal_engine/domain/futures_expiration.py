"""MOEX FORTS quarterly futures expiration countdown & rollover guide (0 LLM tokens)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date, datetime, timedelta, timezone
import html

_QUARTERLY_MONTHS: tuple[tuple[int, str, str], ...] = (
    (3, "H", "Март"),
    (6, "M", "Июнь"),
    (9, "U", "Сентябрь"),
    (12, "Z", "Декабрь"),
)
_EXAMPLE_ROOTS: tuple[str, ...] = ("Si", "RI", "MX", "SR", "GZ")
_MONTHLY_FORTS_ROOTS: frozenset[str] = frozenset({"BR", "BM", "NG", "W4"})
_QUARTER_CODE_TO_MONTH: dict[str, int] = {"H": 3, "M": 6, "U": 9, "Z": 12}
_KNOWN_QUARTERLY_ROOTS: frozenset[str] = frozenset(
    {
        "SI",
        "EU",
        "CR",
        "RI",
        "MX",
        "SR",
        "GZ",
        "GD",
        "SV",
        "PT",
        "PD",
        "NA",
        "GL",
        "LK",
        "RN",
        "VB",
        "GK",
        "MN",
        "YN",
        "OZ",
        "TN",
        "AF",
        "AL",
        "CH",
        "NV",
        "PL",
    }
)


def is_expired_quarterly_forts_contract(symbol: str, *, today: date) -> bool:
    """Return True if symbol is a MOEX quarterly FORTS contract expired strictly before ``today``.

    Monthly commodity roots (BR, BM, NG, W4) are always excluded (return False),
    and contracts expiring on ``today`` itself remain active (return False).
    When ``_SPBFUT`` is omitted, only known 2-letter quarterly roots are matched.
    """
    raw = str(symbol or "").strip().upper()
    if not raw:
        return False
    is_spbfut = "_SPBFUT" in raw
    sym = raw.split("_")[0]
    if len(sym) != 4 or sym[2] not in _QUARTER_CODE_TO_MONTH or not sym[3].isdigit():
        return False
    root = sym[:2]
    if root in _MONTHLY_FORTS_ROOTS:
        return False
    if not is_spbfut and root not in _KNOWN_QUARTERLY_ROOTS:
        return False
    decade = (today.year // 10) * 10
    digit = int(sym[3])
    year = min((decade - 10 + digit, decade + digit, decade + 10 + digit), key=lambda y: abs(y - today.year))
    month = _QUARTER_CODE_TO_MONTH[sym[2]]
    return third_thursday(year, month) < today


@dataclass(frozen=True, slots=True)
class FuturesExpirationItem:
    quarter_code: str
    month_code: str
    month_name_ru: str
    expiration_date: date
    days_left: int
    is_rollover_window: bool
    examples: tuple[str, ...]


def third_thursday(year: int, month: int) -> date:
    """Return the third Thursday of the given year and month."""
    first = date(year, month, 1)
    days_to_thu = (3 - first.weekday()) % 7
    return first + timedelta(days=days_to_thu + 14)


def upcoming_quarterly_expirations(
    today: date,
    *,
    count: int = 4,
) -> tuple[FuturesExpirationItem, ...]:
    """Return the next ``count`` MOEX quarterly FORTS expiration dates."""
    if count <= 0:
        return ()
    items: list[FuturesExpirationItem] = []
    for year in range(today.year, today.year + 3):
        for month, code, month_name_ru in _QUARTERLY_MONTHS:
            exp_date = third_thursday(year, month)
            if exp_date < today:
                continue
            year_digit = str(exp_date.year)[-1]
            quarter_code = f"{code}{year_digit}"
            days_left = (exp_date - today).days
            items.append(
                FuturesExpirationItem(
                    quarter_code=quarter_code,
                    month_code=code,
                    month_name_ru=month_name_ru,
                    expiration_date=exp_date,
                    days_left=days_left,
                    is_rollover_window=(0 <= days_left <= 7),
                    examples=tuple(f"{root}{quarter_code}" for root in _EXAMPLE_ROOTS),
                )
            )
            if len(items) >= count:
                return tuple(items)
    return tuple(items)


def _format_days_left(days_left: int) -> str:
    if days_left <= 0:
        return "сегодня!"
    return f"через {days_left} дн."


def format_futures_expiration_html(today: date | None = None) -> str:
    """Format MOEX FORTS quarterly expiration countdown in Telegram HTML."""
    ref_day = today or (datetime.now(tz=timezone.utc) + timedelta(hours=3)).date()
    items = upcoming_quarterly_expirations(ref_day, count=4)
    lines = ["📅 <b>Экспирация фьючерсов MOEX FORTS</b>"]

    if items and items[0].is_rollover_window:
        lines.append(
            "⚠️ <b>Идёт окно перекладки:</b> ликвидность перетекает в следующий контракт."
        )

    lines.append("")
    for idx, item in enumerate(items):
        date_str = item.expiration_date.strftime("%d.%m.%Y")
        prefix = "▶️" if idx == 0 else "•"
        examples_str = ", ".join(item.examples)
        lines.append(
            f"{prefix} <b>{html.escape(item.month_name_ru)} ({html.escape(item.quarter_code)})</b> — "
            f"<code>{date_str}</code> ({_format_days_left(item.days_left)})\n"
            f"   <i>Контракты: {html.escape(examples_str)}</i>"
        )

    lines.append("")
    lines.append(
        "<i>Буквы кварталов: H март · M июнь · U сентябрь · Z декабрь (3-й четверг месяца).</i>\n"
        "<i>Сырьевые контракты BR (Brent) и NG (природный газ) экспирируются ежемесячно в конце месяца.</i>"
    )
    return "\n".join(lines)
