"""Pure domain unified /portfolio risk radar combining positions, sectors, alerts, journal, and anti-tilt."""

from __future__ import annotations

import html
from collections import Counter
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.pretrade_checklist import _classify_position_sector
from tinvest_signal_engine.domain.trade_journal import (
    ClosedTrade,
    compute_journal_stats,
    detect_anti_tilt_warning,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile, _lookup_price

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence
    from datetime import datetime

    from tinvest_signal_engine.domain.price_alerts import PriceAlert


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def format_portfolio_radar_html(
    *,
    profile: TraderProfile,
    alerts: Sequence[PriceAlert],
    journal: Sequence[ClosedTrade],
    moex_prices: Mapping[str, Mapping[str, float]],
    now: datetime | None = None,
) -> str:
    """Format a compact executive summary of trader exposure, concentration risk, and discipline."""
    lines = ["<b>🧭 Портфель и риск-радар (/portfolio)</b>"]

    if profile.risk_rub is not None:
        lines.append(f"• Лимит риска на сделку: <code>{round(profile.risk_rub):,} ₽</code>".replace(",", " "))
    else:
        lines.append("• Лимит риска: не задан (<code>/risk 10000</code>)")

    if profile.watchlist:
        lines.append("• Избранное: " + ", ".join(f"<code>{html.escape(t)}</code>" for t in profile.watchlist[:10]))

    if profile.positions:
        lines.append(f"\n<b>Открытые позиции ({len(profile.positions)}):</b>")
        sector_counts: Counter[str] = Counter()
        for p in profile.positions:
            sec = _classify_position_sector(p.ticker)
            sector_counts[sec] += 1
            last = _lookup_price(p.ticker, moex_prices)
            if last is not None and p.entry_price > 0:
                pnl = ((last - p.entry_price) / p.entry_price) * 100.0 * (1.0 if p.side == "long" else -1.0)
                lines.append(f"• <b>{html.escape(p.ticker)}</b> {p.side.upper()} от <code>{p.entry_price:g}</code> → <code>{last:g}</code> (<b>{_fmt_pct_2(pnl)}</b>)")
            else:
                lines.append(f"• <b>{html.escape(p.ticker)}</b> {p.side.upper()} от <code>{p.entry_price:g}</code>")

        top_sec, top_n = sector_counts.most_common(1)[0]
        share = top_n / len(profile.positions)
        if len(profile.positions) >= 2 and share > 0.5:
            lines.append(
                f"\n⚠️ <b>Концентрация риска:</b> {round(share * 100)}% позиций в секторе «{html.escape(top_sec)}» ({top_n}/{len(profile.positions)}) — проверьте <code>/stress</code>."
            )
    else:
        lines.append("\n• Открытых позиций нет (<code>/pos long SBER 300.5</code>).")

    lines.append(f"\n• Активных алертов: <code>{len(alerts)}</code>")
    stats = compute_journal_stats(journal, days=30, now=now)
    cnt = int(stats["count"])  # type: ignore[arg-type]
    if cnt > 0:
        lines.append(
            f"• Журнал (30 дн.): <code>{cnt}</code> сд. · в плюс <code>{float(stats['win_rate']):.0f}%</code> · "  # type: ignore[arg-type]
            f"итог <b>{_fmt_pct_2(float(stats['total_pct']))}</b>"  # type: ignore[arg-type]
        )
    warn = detect_anti_tilt_warning(journal, now=now)
    if warn:
        lines.append(f"\n{warn}")
    return "\n".join(lines)
