"""Pure domain calculators for /levels (PDH/PDL) and /metals v2 (Global vs MOEX parity)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.futures_expiration import lookup_moex_record

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.market_regime import GlobalQuote


@dataclass(frozen=True, slots=True)
class ParityRow:
    label_ru: str
    global_symbol: str
    moex_ticker: str
    global_price: float
    global_change_pct: float | None
    moex_price: float | None
    moex_change_pct: float | None
    lag_bps: float | None


_PARITY_MAP: tuple[tuple[str, str, str], ...] = (
    ("Золото", "GC=F", "GD"),
    ("Серебро", "SI=F", "SV"),
    ("Платина", "PL=F", "PT"),
    ("Палладий", "PA=F", "PD"),
    ("Brent", "BZ=F", "BR"),
    ("Газ HH", "NG=F", "NG"),
)


def _match_moex_price(
    prefix_or_ticker: str, moex_prices: Mapping[str, Mapping[str, float]]
) -> tuple[str, float, float | None] | None:
    active_prices = {
        k: v
        for k, v in moex_prices.items()
        if v and float(v.get("last") or 0.0) > 0
    }
    if not active_prices:
        return None
    hit = lookup_moex_record(prefix_or_ticker, active_prices)
    if hit is not None:
        k, rec = hit
        return k.split("_")[0], float(rec["last"]), (
            float(rec["change_pct"]) if rec.get("change_pct") is not None else None
        )
    target = prefix_or_ticker.upper().strip()
    if len(target) == 2:
        matches = [
            (k, v)
            for k, v in active_prices.items()
            if k.upper().endswith("_SPBFUT")
            and len(k.split("_")[0]) == 4
            and k.upper().split("_")[0][:2] == target
            and k.upper().split("_")[0][2] in "FGHJKMNQUVXZ"
            and k.upper().split("_")[0][3].isdigit()
        ]
        if matches:
            k, rec = sorted(matches, key=lambda item: item[0])[0]
            return k.split("_")[0], float(rec["last"]), (
                float(rec["change_pct"]) if rec.get("change_pct") is not None else None
            )
    return None


def compute_global_moex_parity(
    global_quotes: Sequence[GlobalQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
) -> tuple[ParityRow, ...]:
    by_sym = {q.symbol: q for q in global_quotes}
    rows: list[ParityRow] = []
    for label, g_sym, m_prefix in _PARITY_MAP:
        gq = by_sym.get(g_sym)
        if gq is None:
            continue
        mm = _match_moex_price(m_prefix, moex_prices)
        m_ticker = mm[0] if mm else m_prefix
        m_price = mm[1] if mm else None
        m_chg = mm[2] if mm else None
        lag_bps = None
        g_chg = None if getattr(gq, "market_closed", False) else gq.change_pct
        if g_chg is not None and m_chg is not None:
            lag_bps = round((g_chg - m_chg) * 100.0, 0)
        rows.append(
            ParityRow(
                label_ru=label,
                global_symbol=g_sym,
                moex_ticker=m_ticker,
                global_price=gq.price,
                global_change_pct=g_chg,
                moex_price=m_price,
                moex_change_pct=m_chg,
                lag_bps=lag_bps,
            )
        )
    return tuple(rows)


def _fmt_pct(val: float, decimals: int = 2) -> str:
    """Format signed percentage without negative zero (e.g. -0.00% or -0.0%)."""
    eps = 0.5 * (10 ** -decimals)
    if abs(val) < eps:
        return f"{0.0:.{decimals}f}%"
    return f"{val:+.{decimals}f}%"


def _fmt_bps_0(val: float) -> str:
    return "0 б.п." if abs(val) < 0.5 else f"{val:+.0f} б.п."


def format_metals_parity_html(
    global_quotes: Sequence[GlobalQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
) -> str:
    rows = compute_global_moex_parity(global_quotes, moex_prices)
    by_sym = {q.symbol: q for q in global_quotes}
    lines = ["<b>🪙 Паритет сырья и металлов · Global vs MOEX</b>", ""]
    if not rows:
        lines.append("• Котировки обновляются; повторите запрос через минуту.")
        return "\n".join(lines)
    for r in rows:
        gq = by_sym.get(r.global_symbol)
        if r.global_change_pct is not None:
            g_chg = _fmt_pct(r.global_change_pct, decimals=2)
        elif gq is not None and getattr(gq, "market_closed", False):
            g_chg = "закрыт"
        else:
            g_chg = "—"
        if r.moex_price is not None:
            m_chg = _fmt_pct(r.moex_change_pct, decimals=2) if r.moex_change_pct is not None else "—"
            lag = f" | лаг <b>{_fmt_bps_0(r.lag_bps)}</b>" if r.lag_bps is not None else ""
            lines.append(
                f"• <b>{html.escape(r.label_ru)}:</b> Global <code>{r.global_price:.2f}</code> ({g_chg}) "
                f"vs <code>{html.escape(r.moex_ticker)}</code> {r.moex_price:g} ({m_chg}){lag}"
            )
        else:
            lines.append(
                f"• <b>{html.escape(r.label_ru)}:</b> Global <code>{r.global_price:.2f}</code> ({g_chg})"
            )

    # Russian macro cross-ratios: ruble Brent barrel & Gold/Silver ratio
    macro_lines: list[str] = []
    brent_q = by_sym.get("BZ=F")
    brent_usd = float(brent_q.price) if (brent_q is not None and brent_q.price > 0) else None
    if brent_usd is None:
        for k in sorted(moex_prices):
            if str(k).upper().startswith("BM"):
                try:
                    val = float(moex_prices[k].get("last") or 0.0)
                    if val > 0:
                        brent_usd = val
                        break
                except (TypeError, ValueError):
                    pass
    from tinvest_signal_engine.domain.fx_contour import compute_fx_contour_snapshot

    fx_snap = compute_fx_contour_snapshot(dict(moex_prices), global_quotes)
    if brent_usd is not None and fx_snap.si_usdrub is not None and fx_snap.si_usdrub > 0:
        rub_barrel = brent_usd * fx_snap.si_usdrub
        diff_pct = ((rub_barrel - 6700.0) / 6700.0) * 100.0
        macro_lines.append(
            f"• <b>Бочка Brent в рублях:</b> <code>{rub_barrel:,.0f} ₽</code>".replace(",", " ")
            + f" ({_fmt_pct(diff_pct, decimals=1)} к ориентиру 6 700 ₽ — фон для LKOH/ROSN/TATN)"
        )
    gc_q = by_sym.get("GC=F")
    si_q = by_sym.get("SI=F")
    if gc_q is not None and si_q is not None and gc_q.price > 0 and si_q.price > 0:
        ratio = gc_q.price / si_q.price
        if ratio >= 80.0:
            note = "серебро дёшево к золоту"
        elif ratio <= 65.0:
            note = "серебро дорого к золоту"
        else:
            note = "историческая норма"
        macro_lines.append(f"• <b>Коэффициент Au/Ag:</b> <code>{ratio:.1f}×</code> ({note})")
    if macro_lines:
        lines.append("")
        lines.append("<b>Российский макро-срез:</b>")
        lines.extend(macro_lines)
    return "\n".join(lines)


def format_key_levels_html(
    levels_map: Mapping[str, Mapping[str, float]],
    *,
    priority_tickers: Sequence[str] = (),
) -> str:
    defaults = ("MX", "Si", "CR", "GD", "SV", "BR", "NG", "SBER")
    ordered_keys: list[str] = []
    for t in tuple(priority_tickers) + defaults:
        tu = t.upper().strip()
        if not tu:
            continue
        hit = lookup_moex_record(tu, levels_map)
        matched = hit[0] if hit is not None else None
        if matched and matched not in ordered_keys:
            ordered_keys.append(matched)

    lines = ["<b>📐 Ключевые уровни дня · PDH / PDL</b>", ""]
    if not ordered_keys:
        lines.append("• Уровни обновляются из ClickHouse; повторите запрос через минуту.")
        return "\n".join(lines)

    for inst in ordered_keys[:10]:
        rec = levels_map[inst]
        ticker = inst.split("_")[0]
        pdh = rec.get("pdh", 0.0)
        pdl = rec.get("pdl", 0.0)
        last = rec.get("last", 0.0)
        pos_tag = ""
        if last > pdh > 0:
            pos_tag = " [выше PDH]"
        elif 0 < last < pdl:
            pos_tag = " [ниже PDL]"
        lines.append(
            f"• <b>{html.escape(ticker)}</b>: <code>{last:g}</code> | "
            f"PDL <code>{pdl:g}</code> — PDH <code>{pdh:g}</code>{pos_tag}"
        )
    return "\n".join(lines)
