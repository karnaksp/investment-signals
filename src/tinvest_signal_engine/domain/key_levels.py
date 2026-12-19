"""Pure domain calculators for /levels (PDH/PDL) and /metals v2 (Global vs MOEX parity)."""

from __future__ import annotations

from dataclasses import dataclass
import html
from typing import Mapping, Sequence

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
    target = prefix_or_ticker.upper().strip()
    exact_candidates = (target, f"{target}_TQBR", f"{target}_SPBFUT")
    for k in exact_candidates:
        rec = moex_prices.get(k)
        if rec and rec.get("last", 0) > 0:
            return k.split("_")[0], float(rec["last"]), (
                float(rec["change_pct"]) if rec.get("change_pct") is not None else None
            )
    if len(target) == 2:
        matches = [
            (k, v)
            for k, v in moex_prices.items()
            if k.startswith(target) and k.endswith("_SPBFUT") and v.get("last", 0) > 0
        ]
        if matches:
            # Prefer nearest front contract lexically / highest price liquidity heuristic (first sorted)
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
        if gq.change_pct is not None and m_chg is not None:
            lag_bps = round((gq.change_pct - m_chg) * 100.0, 0)
        rows.append(
            ParityRow(
                label_ru=label,
                global_symbol=g_sym,
                moex_ticker=m_ticker,
                global_price=gq.price,
                global_change_pct=gq.change_pct,
                moex_price=m_price,
                moex_change_pct=m_chg,
                lag_bps=lag_bps,
            )
        )
    return tuple(rows)


def format_metals_parity_html(
    global_quotes: Sequence[GlobalQuote],
    moex_prices: Mapping[str, Mapping[str, float]],
) -> str:
    rows = compute_global_moex_parity(global_quotes, moex_prices)
    lines = ["<b>Паритет сырья и металлов · Global vs MOEX</b>"]
    if not rows:
        lines.append("• Котировки обновляются; повторите запрос через минуту.")
        return "\n".join(lines)
    for r in rows:
        g_chg = f"{r.global_change_pct:+.2f}%" if r.global_change_pct is not None else "—"
        if r.moex_price is not None:
            m_chg = f"{r.moex_change_pct:+.2f}%" if r.moex_change_pct is not None else "—"
            lag = f" | лаг <b>{r.lag_bps:+.0f} б.п.</b>" if r.lag_bps is not None else ""
            lines.append(
                f"• <b>{html.escape(r.label_ru)}:</b> Global <code>{r.global_price:.2f}</code> ({g_chg}) "
                f"vs <code>{html.escape(r.moex_ticker)}</code> {r.moex_price:g} ({m_chg}){lag}"
            )
        else:
            lines.append(
                f"• <b>{html.escape(r.label_ru)}:</b> Global <code>{r.global_price:.2f}</code> ({g_chg})"
            )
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
        matched = next(
            (
                k
                for k in sorted(levels_map)
                if k.split("_")[0] == tu or (len(tu) == 2 and k.startswith(tu) and k.endswith("_SPBFUT"))
            ),
            None,
        )
        if matched and matched not in ordered_keys:
            ordered_keys.append(matched)

    lines = ["<b>Ключевые уровни дня · PDH / PDL</b>"]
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
