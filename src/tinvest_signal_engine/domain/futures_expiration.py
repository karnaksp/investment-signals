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
