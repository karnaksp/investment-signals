"""Pure domain MOEX volatility, PDH/PDL breakout, and tight-coil scanner (/vol)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.chart_models import filter_moex_session_prices
from tinvest_signal_engine.domain.futures_expiration import (
    filter_front_month_forts_prices,
    is_expired_quarterly_forts_contract,
)

if TYPE_CHECKING:
    from collections.abc import Mapping


@dataclass(frozen=True, slots=True)
class BreakoutItem:
    ticker: str
    last: float
    direction: str  # "up" | "down"
    level_name: str  # "PDH" | "PDL"
    level_price: float
    breakout_pct: float


@dataclass(frozen=True, slots=True)
class RangeItem:
    ticker: str
    last: float
    range_pct: float
    change_pct: float


@dataclass(frozen=True, slots=True)
class VolatilityScanSnapshot:
    breakouts_up: tuple[BreakoutItem, ...]
    breakouts_down: tuple[BreakoutItem, ...]
    widest_range: tuple[RangeItem, ...]
    tightest_coil: tuple[RangeItem, ...]
    total_scanned: int
    total_breakouts_up: int = 0
    total_breakouts_down: int = 0


def _lookup_level(
    inst: str,
    ticker: str,
    moex_levels: Mapping[str, Mapping[str, float]],
) -> Mapping[str, float] | None:
    if inst in moex_levels:
        return moex_levels[inst]
    for suffix in ("_TQBR", "_SPBFUT", ""):
        rec = moex_levels.get(ticker + suffix)
        if rec:
            return rec
    return None


def scan_moex_volatility(
    moex_prices: Mapping[str, Mapping[str, float]],
    moex_levels: Mapping[str, Mapping[str, float]],
    *,
    top_n: int = 5,
    today: date | None = None,
) -> VolatilityScanSnapshot:
    """Scan live Redis prices & PDH/PDL levels for breakouts, wide ranges, and tight coils."""
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    moex_prices = filter_front_month_forts_prices(filter_moex_session_prices(moex_prices or {}), today=ref_day)
    moex_levels = filter_front_month_forts_prices(filter_moex_session_prices(moex_levels or {}), today=ref_day)
    seen: set[str] = set()
    up: list[BreakoutItem] = []
    down: list[BreakoutItem] = []
    active_ranges: list[RangeItem] = []

    for inst, p_rec in sorted(moex_prices.items()):
        last = float(p_rec.get("last") or 0.0)
        if last <= 0:
            continue
        ticker = inst.upper().split("_")[0]
        if not ticker or ticker in seen:
            continue
        lvl = _lookup_level(inst, ticker, moex_levels)
        if not lvl:
            continue
        pdh = float(lvl.get("pdh") or 0.0)
        pdl = float(lvl.get("pdl") or 0.0)
        prev_close = float(lvl.get("prev_close") or 0.0)
        if pdh <= 0 or pdl <= 0 or pdh <= pdl:
            continue
        seen.add(ticker)
        base_px = prev_close if prev_close > 0 else (pdh + pdl) / 2.0
        range_pct = ((pdh - pdl) / base_px) * 100.0
        chg = float(p_rec.get("change_pct") or 0.0)
        if not is_expired_quarterly_forts_contract(inst, today=ref_day):
            active_ranges.append(RangeItem(ticker=ticker, last=last, range_pct=range_pct, change_pct=chg))
        if last > pdh:
            up.append(
                BreakoutItem(
                    ticker=ticker,
                    last=last,
                    direction="up",
                    level_name="PDH",
                    level_price=pdh,
                    breakout_pct=((last - pdh) / pdh) * 100.0,
                )
            )
        elif last < pdl:
            down.append(
                BreakoutItem(
                    ticker=ticker,
                    last=last,
                    direction="down",
                    level_name="PDL",
                    level_price=pdl,
                    breakout_pct=((last - pdl) / pdl) * 100.0,
                )
            )

    up.sort(key=lambda b: b.breakout_pct, reverse=True)
    down.sort(key=lambda b: b.breakout_pct)
    widest = sorted([r for r in active_ranges if r.range_pct >= 0.5], key=lambda r: r.range_pct, reverse=True)[:top_n]
    widest_tickers = {r.ticker for r in widest}
    tight = sorted([r for r in active_ranges if 0.05 <= r.range_pct <= 1.2], key=lambda r: r.range_pct)[:top_n]
    if len(tight) < top_n:
        backfill = sorted(
            [r for r in active_ranges if 1.2 < r.range_pct <= 2.5 and r.ticker not in widest_tickers],
            key=lambda r: r.range_pct,
        )
        tight.extend(backfill[: top_n - len(tight)])
    return VolatilityScanSnapshot(
        breakouts_up=tuple(up[:top_n]),
        breakouts_down=tuple(down[:top_n]),
        widest_range=tuple(widest),
        tightest_coil=tuple(tight),
        total_scanned=len(seen),
        total_breakouts_up=len(up),
        total_breakouts_down=len(down),
    )


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_volatility_scan_html(snap: VolatilityScanSnapshot) -> str:
    if snap.total_scanned == 0:
        return (
            "<b>⚡ Радар волатильности (/vol)</b>\n"
            "• Уровни PDH/PDL обновляются; повторите через минуту."
        )
    lines = [f"<b>⚡ Радар волатильности MOEX</b> (проверено {snap.total_scanned} инстр.)"]

    lines.append("\n<b>Пробои PDH / PDL:</b>")
    if snap.breakouts_up or snap.breakouts_down:
        lines.extend(
            f"🟢 <b>{html.escape(b.ticker)}</b> выше PDH <code>{b.level_price:g}</code> → "
            f"<code>{b.last:g}</code> ({_fmt_pct_2(b.breakout_pct)})"
            for b in snap.breakouts_up
        )
        lines.extend(
            f"🔴 <b>{html.escape(b.ticker)}</b> ниже PDL <code>{b.level_price:g}</code> → "
            f"<code>{b.last:g}</code> ({_fmt_pct_2(b.breakout_pct)})"
            for b in snap.breakouts_down
        )
    else:
        lines.append("• Все инструменты сейчас внутри диапазона пред. сессии.")

    lines.append("\n<b>Самые волатильные по диапазону:</b>")
    if snap.widest_range:
        lines.extend(
            f"• <b>{html.escape(r.ticker)}</b>: размах <code>{r.range_pct:.2f}%</code> "
            f"({_fmt_pct_2(r.change_pct)}, цена <code>{r.last:g}</code>)"
            for r in snap.widest_range
        )
    else:
        lines.append("• Нет бумаг с диапазоном ≥ 0.5%.")

    lines.append("\n<b>Сжатие диапазона / пружины:</b>")
    if snap.tightest_coil:
        lines.extend(
            f"• <b>{html.escape(r.ticker)}</b>: узкий диапазон <code>{r.range_pct:.2f}%</code> "
            f"(цена <code>{r.last:g}</code>)"
            for r in snap.tightest_coil
        )
    else:
        lines.append("• Выраженного сжатия (≤ 1.2%) сейчас нет.")
    return "\n".join(lines)
