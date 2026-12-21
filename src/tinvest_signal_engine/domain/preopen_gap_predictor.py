"""Pure domain Pre-Open Gap Predictor mapping overnight global moves to MOEX tickers."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.market_regime import GlobalQuote


_GLOBAL_TO_MOEX_MAP: tuple[tuple[str, str, tuple[str, ...]], ...] = (
    ("GC=F", "Золото (COMEX)", ("GD", "PLZL", "UGLD")),
    ("SI=F", "Серебро (COMEX)", ("SV",)),
    ("BZ=F", "Brent (ICE)", ("BR", "LKOH", "ROSN")),
    ("NG=F", "Газ Henry Hub", ("NG", "NVTK")),
    ("BTC-USD", "Bitcoin (USD)", ("BTC",)),
    ("CNY=X", "USD/CNY", ("CR",)),
)


@dataclass(frozen=True, slots=True)
class PreopenGapForecast:
    ticker: str
    driver_label: str
    global_move_pct: float
    expected_direction: str  # "UP" | "DOWN"
    hist_samples: int
    hist_fill_rate_pct: float
    hist_trend_rate_pct: float
    verdict_ru: str


def build_preopen_gap_forecasts(
    global_quotes: Sequence[GlobalQuote],
    *,
    hist_gap_stats: Mapping[str, Mapping[str, float]] | None = None,
    min_move_pct: float = 0.6,
    always_show_top: bool = True,
) -> tuple[PreopenGapForecast, ...]:
    """Map overnight global commodity/FX/crypto shifts to expected MOEX 10:00 MSK open gaps."""
    by_sym = {q.symbol: q for q in global_quotes if q.change_pct is not None}
    stats = hist_gap_stats or {}
    candidates: list[PreopenGapForecast] = []

    for sym, label, tickers in _GLOBAL_TO_MOEX_MAP:
        q = by_sym.get(sym)
        if q is None or q.change_pct is None:
            continue
        mv = float(q.change_pct)
        if abs(mv) < min_move_pct and not always_show_top:
            continue
        # For USD/CNY rising means weaker CNY, inverse for CR only marginally; keep direct sign for commodities
        expected_dir = "UP" if mv > 0 else "DOWN"
        for t in tickers:
            st = stats.get(t) or stats.get(t[:2]) or {}
            n = int(st.get("n") or 0)
            fill_pct = float(st.get("fill_rate_pct") or 0.0)
            trend_pct = float(st.get("trend_rate_pct") or 0.0)
            if n >= 5:
                if fill_pct >= 58.0:
                    verdict = "Чаще закрывают (fade)"
                elif trend_pct >= 58.0:
                    verdict = "Чаще уходит в тренд"
                else:
                    verdict = "Смешанно (50/50)"
            else:
                verdict = "Мало истории (наблюдайте первые 15 мин)"
            candidates.append(
                PreopenGapForecast(
                    ticker=t,
                    driver_label=label,
                    global_move_pct=round(mv, 2),
                    expected_direction=expected_dir,
                    hist_samples=n,
                    hist_fill_rate_pct=round(fill_pct, 1),
                    hist_trend_rate_pct=round(trend_pct, 1),
                    verdict_ru=verdict,
                )
            )

    strong = [c for c in candidates if abs(c.global_move_pct) >= min_move_pct]
    chosen = strong or (candidates if always_show_top else [])
    chosen.sort(key=lambda c: abs(c.global_move_pct), reverse=True)
    return tuple(chosen[:10])


def format_preopen_gaps_html(
    forecasts: Sequence[PreopenGapForecast],
    *,
    trading_date_str: str,
) -> str:
    """Render concise Russian Telegram HTML report for /gaps and 09:45 MSK briefing."""
    if not forecasts:
        return (
            f"<b>🌅 Предиктор утренних гэпов · {html.escape(trading_date_str)} (/gaps)</b>\n"
            "• Глобальное сырьё и валюта за ночь без сильных сдвигов — спокойное открытие MOEX."
        )
    lines = [
        f"<b>🌅 Предиктор утренних гэпов · {html.escape(trading_date_str)} (/gaps)</b>",
        "<i>Сравнение ночного фона (COMEX/ICE/Крипто) с историей отработки гэпов MOEX:</i>",
        "",
    ]
    for f in forecasts:
        arrow = "🟢 ↑" if f.expected_direction == "UP" else "🔴 ↓"
        hist_txt = (
            f"закрытие {f.hist_fill_rate_pct:.0f}% / тренд {f.hist_trend_rate_pct:.0f}% (n={f.hist_samples})"
            if f.hist_samples >= 5
            else f"n={f.hist_samples}"
        )
        lines.append(
            f"{arrow} <b>{html.escape(f.ticker)}</b> · {html.escape(f.driver_label)} "
            f"<b>{signed_float(f.global_move_pct, 2)}%</b>\n"
            f"  <i>{html.escape(f.verdict_ru)} · {hist_txt}</i>"
        )
    return "\n".join(lines)
