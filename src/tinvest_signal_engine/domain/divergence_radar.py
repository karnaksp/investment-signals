"""Pure domain cross-market divergence radar (/divergence)."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import (
    is_expired_quarterly_forts_contract,
    lookup_moex_record,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence


@dataclass(frozen=True, slots=True)
class DivergenceItem:
    category: str  # "global_moex" | "fx_exporter" | "ord_pref"
    pair_label: str
    left_pct: float
    right_pct: float
    gap_pct: float
    hint: str


@dataclass(frozen=True, slots=True)
class DivergenceRadarSnapshot:
    global_moex: tuple[DivergenceItem, ...]
    fx_exporters: tuple[DivergenceItem, ...]
    ord_pref: tuple[DivergenceItem, ...]


_GLOBAL_MOEX_PAIRS: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("GC=F", "Золото", ("GD", "PLZL")),
    ("SI=F", "Серебро", ("SV",)),
    ("BZ=F", "Brent", ("BR", "BM", "LKOH", "ROSN")),
    ("NG=F", "Газ NG", ("NG",)),
    ("PL=F", "Платина", ("PT",)),
    ("PA=F", "Палладий", ("PD", "GMKN")),
)

_EXPORTERS: tuple[str, ...] = ("LKOH", "ROSN", "GMKN", "PLZL", "NVTK", "SNGS")
_ORD_PREF_PAIRS: tuple[tuple[str, str], ...] = (
    ("SBER", "SBERP"),
    ("TATN", "TATNP"),
    ("SNGS", "SNGSP"),
    ("MTLR", "MTLRP"),
    ("RTKM", "RTKMP"),
)


def _find_moex_change(ticker_prefix: str, moex_prices: Mapping[str, Mapping[str, float]]) -> tuple[str, float] | None:
    today_msk = (datetime.now(tz=UTC) + timedelta(hours=3)).date()
    all_positive = {
        k: v
        for k, v in (moex_prices or {}).items()
        if v and float(v.get("last") or 0.0) > 0
    }
    if not all_positive:
        return None
    non_expired = {
        k: v
        for k, v in all_positive.items()
        if not is_expired_quarterly_forts_contract(k, today=today_msk)
    }
    # Prefer active non-expired contracts; keep expired-only fallback for legacy Batch 70/73 mocks.
    for active_prices in (non_expired, all_positive):
        if not active_prices:
            continue
        hit = lookup_moex_record(ticker_prefix, active_prices)
        if hit is not None:
            return hit[0].split("_")[0], float(hit[1].get("change_pct") or 0.0)
        tp = ticker_prefix.upper()
        if len(tp) == 2:
            for key in sorted(active_prices):
                ku = key.upper()
                sym = ku.split("_")[0]
                if "_SPBFUT" in ku and len(sym) == 4 and sym[:2] == tp and sym[2] in "FGHJKMNQUVXZ" and sym[3].isdigit():
                    rec = active_prices[key]
                    return key.split("_")[0], float(rec.get("change_pct") or 0.0)
    return None


def scan_market_divergences(
    global_quotes: Sequence[object],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    threshold_pct: float = 0.45,
) -> DivergenceRadarSnapshot:
    by_sym: dict[str, float] = {}
    for q in global_quotes:
        sym = str(getattr(q, "symbol", "") or "").upper()
        chg = getattr(q, "change_pct", None)
        if getattr(q, "market_closed", False):
            continue
        if sym and chg is not None:
            fv = float(chg)
            if math.isfinite(fv):
                by_sym[sym] = fv

    # 1. Global commodities vs MOEX futures/equities
    gm_items: list[DivergenceItem] = []
    for sym, label_ru, moex_candidates in _GLOBAL_MOEX_PAIRS:
        if sym not in by_sym:
            continue
        g_chg = by_sym[sym]
        for cand in moex_candidates:
            found = _find_moex_change(cand, moex_prices)
            if found is None:
                continue
            m_tkr, m_chg = found
            gap = g_chg - m_chg
            if abs(gap) >= threshold_pct:
                hint = "потенциал догона вверх" if gap > 0 else "MOEX впереди мира (риск отката)"
                gm_items.append(DivergenceItem("global_moex", f"{label_ru} vs {m_tkr}", g_chg, m_chg, gap, hint))
            break
    gm_items.sort(key=lambda x: abs(x.gap_pct), reverse=True)

    # 2. FX (Si / CR) vs RU exporters
    fx_items: list[DivergenceItem] = []
    fx_found = _find_moex_change("SI", moex_prices) or _find_moex_change("CR", moex_prices)
    if fx_found is not None:
        fx_tkr, fx_chg = fx_found
        if abs(fx_chg) >= 0.40:
            for exp in _EXPORTERS:
                e_found = _find_moex_change(exp, moex_prices)
                if e_found is None:
                    continue
                e_tkr, e_chg = e_found
                gap = fx_chg - e_chg
                if (fx_chg > 0 and gap >= 0.60) or (fx_chg < 0 and gap <= -0.60):
                    hint = "отстаёт от ослабления рубля" if fx_chg > 0 else "держится сильнее укрепления рубля"
                    fx_items.append(DivergenceItem("fx_exporter", f"{fx_tkr} vs {e_tkr}", fx_chg, e_chg, gap, hint))
    fx_items.sort(key=lambda x: abs(x.gap_pct), reverse=True)

    # 3. Ordinary vs Preferred shares
    op_items: list[DivergenceItem] = []
    for ord_t, pref_t in _ORD_PREF_PAIRS:
        o_found = _find_moex_change(ord_t, moex_prices)
        p_found = _find_moex_change(pref_t, moex_prices)
        if o_found is None or p_found is None:
            continue
        gap = o_found[1] - p_found[1]
        if abs(gap) >= 0.35:
            hint = f"{pref_t} отстаёт" if gap > 0 else f"{ord_t} отстаёт"
            op_items.append(DivergenceItem("ord_pref", f"{ord_t} vs {pref_t}", o_found[1], p_found[1], gap, hint))
    op_items.sort(key=lambda x: abs(x.gap_pct), reverse=True)

    return DivergenceRadarSnapshot(
        global_moex=tuple(gm_items[:5]),
        fx_exporters=tuple(fx_items[:4]),
        ord_pref=tuple(op_items[:4]),
    )


def _fmt_pct_2(val: float) -> str:
    """Format signed percentage without negative zero."""
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_divergence_radar_html(snap: DivergenceRadarSnapshot) -> str:
    if not (snap.global_moex or snap.fx_exporters or snap.ord_pref):
        return (
            "<b>🔀 Радар расхождений (/divergence)</b>\n"
            "• Значимых расхождений между рынками, валютой и парами обычка/преф сейчас нет."
        )
    lines = ["<b>🔀 Радар расхождений MOEX</b>"]
    if snap.global_moex:
        lines.append("\n<b>Global vs MOEX:</b>")
        lines.extend(
            f"• <b>{html.escape(it.pair_label)}</b>: {_fmt_pct_2(it.left_pct)} / {_fmt_pct_2(it.right_pct)} "
            f"(Δ <b>{_fmt_pct_2(it.gap_pct)}</b>) — <i>{html.escape(it.hint)}</i>"
            for it in snap.global_moex
        )
    if snap.fx_exporters:
        lines.append("\n<b>Валюта (Si/CR) vs экспортёры:</b>")
        lines.extend(
            f"• <b>{html.escape(it.pair_label)}</b>: {_fmt_pct_2(it.left_pct)} / {_fmt_pct_2(it.right_pct)} "
            f"(Δ <b>{_fmt_pct_2(it.gap_pct)}</b>) — <i>{html.escape(it.hint)}</i>"
            for it in snap.fx_exporters
        )
    if snap.ord_pref:
        lines.append("\n<b>Обычка vs преф:</b>")
        lines.extend(
            f"• <b>{html.escape(it.pair_label)}</b>: {_fmt_pct_2(it.left_pct)} / {_fmt_pct_2(it.right_pct)} "
            f"(Δ <b>{_fmt_pct_2(it.gap_pct)}</b>) — <i>{html.escape(it.hint)}</i>"
            for it in snap.ord_pref
        )
    return "\n".join(lines)
