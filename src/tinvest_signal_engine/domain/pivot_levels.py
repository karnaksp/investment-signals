"""Classic floor Pivot Points (P, R1, R2, S1, S2) calculator for MOEX (0 LLM tokens)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass


@dataclass(frozen=True, slots=True)
class PivotLevelsResult:
    ticker: str
    last_price: float
    pdh: float
    pdl: float
    prev_close: float
    pivot: float
    r1: float
    r2: float
    s1: float
    s2: float
    zone_label_ru: str
    dist_to_pivot_pct: float


def compute_pivot_levels(
    ticker: str,
    *,
    pdh: float,
    pdl: float,
    prev_close: float,
    last_price: float,
) -> PivotLevelsResult:
    """Compute classic floor pivot levels from prior-day high, low, and close."""
    clean_ticker = (ticker or "").upper().split("_")[0].strip()
    if not clean_ticker:
        raise ValueError("Укажите корректный тикер MOEX.")
    if (
        not all(math.isfinite(v) for v in (pdh, pdl, prev_close, last_price))
        or pdh <= 0
        or pdl <= 0
        or prev_close <= 0
        or last_price <= 0
    ):
        raise ValueError("Цены PDH, PDL, закрытия и текущая цена должны быть больше нуля.")
    if pdh < pdl:
        raise ValueError("Уровень PDH не может быть ниже PDL.")

    pivot = (pdh + pdl + prev_close) / 3.0
    rng = pdh - pdl
    r1 = 2.0 * pivot - pdl
    r2 = pivot + rng
    s1 = 2.0 * pivot - pdh
    s2 = pivot - rng
    dist_to_pivot_pct = ((last_price - pivot) / pivot) * 100.0

    if last_price >= r2:
        zone_ru = "Выше R2 (сильный импульс вверх)"
    elif last_price >= r1:
        zone_ru = "Между R1 и R2 (бычья зона)"
    elif last_price >= pivot:
        zone_ru = "Между Pivot и R1 (выше баланса)"
    elif last_price >= s1:
        zone_ru = "Между S1 и Pivot (ниже баланса)"
    elif last_price >= s2:
        zone_ru = "Между S2 и S1 (медвежья зона)"
    else:
        zone_ru = "Ниже S2 (глубокая перепроданность)"

    return PivotLevelsResult(
        ticker=clean_ticker,
        last_price=last_price,
        pdh=pdh,
        pdl=pdl,
        prev_close=prev_close,
        pivot=pivot,
        r1=r1,
        r2=r2,
        s1=s1,
        s2=s2,
        zone_label_ru=zone_ru,
        dist_to_pivot_pct=dist_to_pivot_pct,
    )


def _fmt_price(value: float) -> str:
    if abs(value) >= 10:
        return f"{value:,.2f}".replace(",", " ")
    trimmed = f"{value:.4f}".rstrip("0").rstrip(".")
    return trimmed if "." in trimmed else f"{value:.2f}"


def _fmt_pct_2(pct: float) -> str:
    return "0.00%" if abs(pct) < 0.005 else f"{pct:+.2f}%"


def _dist_str(level: float, last_price: float) -> str:
    pct = ((level - last_price) / last_price) * 100.0
    return _fmt_pct_2(pct)


def format_pivot_usage_html() -> str:
    return (
        "<b>📐 Уровни Пивот (P, R1, R2, S1, S2)</b>\n"
        "• Пример: <code>/pivot SBER</code> или <code>/pivot SiH7</code>\n"
        "<i>Считаются по PDH / PDL / закрытию пред. сессии MOEX.</i>"
    )


def format_pivot_levels_html(res: PivotLevelsResult) -> str:
    tkr = html.escape(res.ticker)
    return (
        f"<b>Уровни Пивот · {tkr}</b>\n"
        f"• <b>Текущая цена:</b> <code>{_fmt_price(res.last_price)}</code> "
        f"(к Pivot: <code>{_fmt_pct_2(res.dist_to_pivot_pct)}</code>)\n"
        f"• <b>Зона:</b> {html.escape(res.zone_label_ru)}\n\n"
        f"🔴 <b>R2:</b> <code>{_fmt_price(res.r2)}</code> ({_dist_str(res.r2, res.last_price)})\n"
        f"🟠 <b>R1:</b> <code>{_fmt_price(res.r1)}</code> ({_dist_str(res.r1, res.last_price)})\n"
        f"⚪ <b>Pivot:</b> <code>{_fmt_price(res.pivot)}</code> ({_dist_str(res.pivot, res.last_price)})\n"
        f"🟢 <b>S1:</b> <code>{_fmt_price(res.s1)}</code> ({_dist_str(res.s1, res.last_price)})\n"
        f"🔵 <b>S2:</b> <code>{_fmt_price(res.s2)}</code> ({_dist_str(res.s2, res.last_price)})\n\n"
        f"<i>База пред. сессии: PDH {_fmt_price(res.pdh)} · PDL {_fmt_price(res.pdl)} · Закр. {_fmt_price(res.prev_close)}</i>"
    )
