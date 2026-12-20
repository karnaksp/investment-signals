"""Closed Russian-contour FX parity monitor: Si vs CR×CNY vs GL/COMEX Gold."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_curve_view import parse_forts_contract
from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

TROY_OUNCE_GRAMS: float = 31.1034768


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def cross_vs_si_spread_pct(spread_si_vs_cny_pct: float | None) -> float | None:
    """Convert (Si - cross)/cross (%) into exact (cross - Si)/Si (%)."""
    if spread_si_vs_cny_pct is None:
        return None
    denom = 1.0 + spread_si_vs_cny_pct / 100.0
    if denom <= 0:
        return -spread_si_vs_cny_pct
    return -spread_si_vs_cny_pct / denom


@dataclass(frozen=True, slots=True)
class FxContourSnapshot:
    si_contract: str | None
    si_usdrub: float | None
    cr_contract: str | None
    cr_cnyrub: float | None
    eu_contract: str | None
    eu_eurrub: float | None
    global_usdcny: float | None
    cross_usdrub_via_cny: float | None
    spread_si_vs_cny_pct: float | None
    gl_contract: str | None
    gl_rub_per_gram: float | None
    global_gold_usd_oz: float | None
    gold_implied_usdrub: float | None
    spread_gold_vs_si_pct: float | None
    verdict_ru: str


def _pick_front_contract(
    moex_prices: dict[str, object],
    target_root: str,
    *,
    today: date | None = None,
) -> tuple[str | None, float | None]:
    ref_day = today or (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    matches: list[tuple[date, str, float]] = []
    for key, payload in (moex_prices or {}).items():
        if not isinstance(payload, dict):
            continue
        parsed = parse_forts_contract(str(key), ref_date=ref_day)
        if parsed is None:
            continue
        root, contract, exp = parsed
        if root != target_root:
            continue
        if exp < ref_day or is_expired_quarterly_forts_contract(str(key), today=ref_day):
            continue
        try:
            px = float(payload.get("last"))  # type: ignore[arg-type]
        except (TypeError, ValueError):
            continue
        if px > 0:
            matches.append((exp, contract, px))
    if not matches:
        return None, None
    matches.sort(key=lambda x: x[0])
    return matches[0][1], matches[0][2]


def _find_global_price(global_quotes: Sequence[object], symbol: str) -> float | None:
    target = symbol.upper()
    for q in global_quotes or ():
        if isinstance(q, dict):
            sym = str(q.get("symbol") or "").upper()
            raw_px = q.get("price")
        else:
            sym = str(getattr(q, "symbol", "") or "").upper()
            raw_px = getattr(q, "price", None)
        if sym == target and raw_px is not None:
            try:
                val = float(raw_px)
                if val > 0:
                    return val
            except (TypeError, ValueError):
                pass
    return None


def compute_fx_contour_snapshot(
    moex_prices: dict[str, object],
    global_quotes: Sequence[object],
    *,
    today: date | None = None,
) -> FxContourSnapshot:
    """Compute cross-rates and premiums inside the closed Russian FX contour."""
    si_c, si_raw = _pick_front_contract(moex_prices, "SI", today=today)
    cr_c, cr_px = _pick_front_contract(moex_prices, "CR", today=today)
    eu_c, eu_raw = _pick_front_contract(moex_prices, "EU", today=today)
    gl_c, gl_px = _pick_front_contract(moex_prices, "GL", today=today)

    si_usdrub = (si_raw / 1000.0) if (si_raw is not None and si_raw > 1000.0) else si_raw
    eu_eurrub = (eu_raw / 1000.0) if (eu_raw is not None and eu_raw > 1000.0) else eu_raw
    usdcny = _find_global_price(global_quotes, "CNY=X")
    gold_usd_oz = _find_global_price(global_quotes, "GC=F")

    cross_usdrub = (cr_px * usdcny) if (cr_px is not None and usdcny is not None) else None
    spread_si_cny = (
        ((si_usdrub - cross_usdrub) / cross_usdrub) * 100.0
        if (si_usdrub is not None and cross_usdrub is not None and cross_usdrub > 0)
        else None
    )

    gold_implied = (
        gl_px / (gold_usd_oz / TROY_OUNCE_GRAMS)
        if (gl_px is not None and gold_usd_oz is not None and gold_usd_oz > 0)
        else None
    )
    spread_gold_si = (
        ((gold_implied - si_usdrub) / si_usdrub) * 100.0
        if (gold_implied is not None and si_usdrub is not None and si_usdrub > 0)
        else None
    )

    if spread_gold_si is not None and spread_gold_si > 1.0:
        verdict = f"Премия GL {_fmt_pct_2(spread_gold_si)} — спрос на защиту"
    elif spread_gold_si is not None and spread_gold_si < -1.0:
        verdict = f"Дисконт GL {_fmt_pct_2(spread_gold_si)} к курсу Si"
    elif spread_si_cny is not None and abs(spread_si_cny) <= 0.8:
        verdict = "Si и кросс юаня в плотном паритете"
    else:
        verdict = "Локальное расхождение кроссов РФ"

    return FxContourSnapshot(
        si_contract=si_c,
        si_usdrub=si_usdrub,
        cr_contract=cr_c,
        cr_cnyrub=cr_px,
        eu_contract=eu_c,
        eu_eurrub=eu_eurrub,
        global_usdcny=usdcny,
        cross_usdrub_via_cny=cross_usdrub,
        spread_si_vs_cny_pct=spread_si_cny,
        gl_contract=gl_c,
        gl_rub_per_gram=gl_px,
        global_gold_usd_oz=gold_usd_oz,
        gold_implied_usdrub=gold_implied,
        spread_gold_vs_si_pct=spread_gold_si,
        verdict_ru=verdict,
    )


def format_fx_contour_html(snap: FxContourSnapshot) -> str:
    lines = ["<b>💵 Валютный паритет РФ (/fx)</b>"]
    if snap.si_usdrub is not None:
        lines.append(f"• <b>USD/RUB ({html.escape(snap.si_contract or 'Si')}):</b> <code>{snap.si_usdrub:.2f} ₽</code>")
    if snap.cr_cnyrub is not None:
        lines.append(f"• <b>CNY/RUB ({html.escape(snap.cr_contract or 'CR')}):</b> <code>{snap.cr_cnyrub:.4f} ₽</code>")
    if snap.eu_eurrub is not None:
        lines.append(f"• <b>EUR/RUB ({html.escape(snap.eu_contract or 'Eu')}):</b> <code>{snap.eu_eurrub:.2f} ₽</code>")

    lines.append("")
    lines.append("<b>Кросс-проверки контура:</b>")
    if snap.cross_usdrub_via_cny is not None and snap.global_usdcny is not None:
        cross_vs_si = cross_vs_si_spread_pct(snap.spread_si_vs_cny_pct)
        sp_txt = f" (к Si: <b>{_fmt_pct_2(cross_vs_si)}</b>)" if cross_vs_si is not None else ""
        lines.append(
            f"• <b>CR × USD/CNY ({snap.global_usdcny:.4f}):</b> "
            f"<code>{snap.cross_usdrub_via_cny:.2f} ₽</code>{sp_txt}"
        )
    if snap.gold_implied_usdrub is not None and snap.global_gold_usd_oz is not None:
        sp_g = f" (к Si: <b>{_fmt_pct_2(snap.spread_gold_vs_si_pct)}</b>)" if snap.spread_gold_vs_si_pct is not None else ""
        lines.append(
            f"• <b>Золотой USD/RUB ({html.escape(snap.gl_contract or 'GL')} / COMEX ${snap.global_gold_usd_oz:,.1f}):</b> "
            f"<code>{snap.gold_implied_usdrub:.2f} ₽</code>{sp_g}"
        )

    lines.append("")
    lines.append(f"<i>{html.escape(snap.verdict_ru)}</i>")
    return "\n".join(lines)
