"""Pure domain 1-screen instant ticker dossier (/snap <TICKER>)."""

from __future__ import annotations

import html
from dataclasses import dataclass

from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels
from tinvest_signal_engine.domain.recent_signals_view import (
    RecentDeliveredSignal,
    signal_type_label_ru,
)
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis


@dataclass(frozen=True, slots=True)
class TickerSnapshotData:
    ticker: str
    display_name: str
    sector: str
    last_price: float
    change_pct: float
    change_5m_pct: float = 0.0
    pdh: float | None = None
    pdl: float | None = None
    prev_close: float | None = None
    in_watchlist: bool = False
    position_side: str | None = None
    position_entry: float | None = None
    position_pnl_pct: float | None = None
    alert_summaries: tuple[str, ...] = ()
    recent_news: tuple[tuple[str, str], ...] = ()  # (sentiment, title)
    recent_signals: tuple[RecentDeliveredSignal, ...] = ()
    session_label: str = "MOEX"
    recent_news_sources_html: tuple[str, ...] = ()
    moex_positioning_ru: str = ""


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_snap_usage_html() -> str:
    return (
        "<b>🔎 Сводка по тикеру (/snap)</b>\n"
        "• <code>/snap SBER</code> — цена, уровни PDH/PDL, позиция, новости и последние сигналы\n"
        "• <code>/snap GDH7</code> — работает для акций TQBR и фьючерсов FORTS"
    )


def format_ticker_snapshot_html(data: TickerSnapshotData) -> str:
    title_name = f" ({html.escape(data.display_name)})" if data.display_name else ""
    sec = f" · {html.escape(data.sector)}" if data.sector else ""
    lines = [
        f"<b>📌 {html.escape(data.ticker)}</b>{title_name}{sec}",
        f"<i>{html.escape(data.session_label)}</i>",
        "",
        f"• <b>Цена:</b> <code>{data.last_price:g}</code> (<b>{_fmt_pct_2(data.change_pct)}</b>, 5м {_fmt_pct_2(data.change_5m_pct)})",
    ]

    if data.pdh is not None and data.pdl is not None and data.pdh > data.pdl > 0:
        base_px = data.prev_close if (data.prev_close and data.prev_close > 0) else (data.pdh + data.pdl) / 2.0
        rng_pct = ((data.pdh - data.pdl) / base_px) * 100.0
        if data.last_price > data.pdh:
            br = ((data.last_price - data.pdh) / data.pdh) * 100.0
            pos_txt = f"выше PDH ({_fmt_pct_2(br)})"
        elif data.last_price < data.pdl:
            br = ((data.last_price - data.pdl) / data.pdl) * 100.0
            pos_txt = f"ниже PDL ({_fmt_pct_2(br)})"
        else:
            pct_in = ((data.last_price - data.pdl) / (data.pdh - data.pdl)) * 100.0
            pos_txt = f"в диапазоне ({pct_in:.0f}% от PDL)"
        lines.append(
            f"• <b>PDL–PDH:</b> <code>{data.pdl:g}–{data.pdh:g}</code> (размах {rng_pct:.2f}%) · {pos_txt}"
        )
        try:
            pv = compute_pivot_levels(
                data.ticker,
                pdh=data.pdh,
                pdl=data.pdl,
                prev_close=base_px,
                last_price=data.last_price,
            )
            def _fp(v: float) -> str:
                return f"{v:,.2f}".replace(",", " ") if v >= 10 else f"{v:.4f}".rstrip("0").rstrip(".")

            atr_stop = (data.pdh - data.pdl) * 1.5
            atr_pct = (atr_stop / data.last_price) * 100.0 if data.last_price > 0 else 0.0
            tkr_esc = html.escape(data.ticker)
            lines.append(
                f"• <b>Пивот:</b> <code>P {_fp(pv.pivot)}</code> · "
                f"<code>S1 {_fp(pv.s1)}</code> / <code>R1 {_fp(pv.r1)}</code> ({html.escape(pv.zone_label_ru)})"
            )
            lines.append(
                f"• <b>ATR-стоп (1.5×):</b> <code>±{_fp(atr_stop)}</code> ({atr_pct:.2f}%) · "
                f"<code>/atr {tkr_esc}</code> · <code>/pivot {tkr_esc}</code>"
            )
        except ValueError:
            pass

    if data.moex_positioning_ru:
        lines.append(f"• <b>Позиции MOEX:</b> {html.escape(data.moex_positioning_ru)}")

    personal: list[str] = []
    if data.in_watchlist:
        personal.append("★ В избранном")
    if data.position_side and data.position_entry is not None:
        side_ru = "ЛОНГ" if data.position_side == "long" else "ШОРТ"
        pnl_txt = f" ({_fmt_pct_2(data.position_pnl_pct)})" if data.position_pnl_pct is not None else ""
        personal.append(f"Позиция: {side_ru} от <code>{data.position_entry:g}</code>{pnl_txt}")
    if data.alert_summaries:
        personal.append("Алерты: " + ", ".join(html.escape(a) for a in data.alert_summaries[:3]))
    if personal:
        lines.append("")
        lines.append("<b>Ваш контур:</b>")
        lines.extend(f"• {p}" for p in personal)

    if data.recent_news:
        lines.append("")
        lines.append("<b>Свежие новости:</b>")
        for idx, (sent, headline) in enumerate(data.recent_news[:2]):
            s_up = (sent or "").upper()
            dot = "🟢" if s_up == "POSITIVE" else ("🔴" if s_up == "NEGATIVE" else "⚪")
            src_html = (
                data.recent_news_sources_html[idx]
                if idx < len(data.recent_news_sources_html)
                else ""
            )
            src_suffix = f" <i>({src_html})</i>" if src_html else ""
            lines.append(f"{dot} {html.escape(truncate_text_ellipsis(headline, 105))}{src_suffix}")

    if data.recent_signals:
        lines.append("")
        lines.append("<b>Недавние сигналы:</b>")
        for sig in data.recent_signals[:2]:
            lbl = html.escape(signal_type_label_ru(sig.signal_type))
            ret = f" · <b>{_fmt_pct_2(sig.best_return_pct)}</b>" if sig.best_return_pct is not None else ""
            lines.append(f"• {lbl} (<code>{html.escape(sig.delivered_at_msk)}</code>){ret}")

    return "\n".join(lines)
