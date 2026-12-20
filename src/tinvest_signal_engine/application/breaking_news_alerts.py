"""High-precision Breaking News + Market Confluence alert gatekeeper (0 LLM tokens)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    news_category_label_ru,
)

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.trader_profile import TraderProfile


@dataclass(frozen=True, slots=True)
class BreakingAlertCandidate:
    cluster: NewsCluster
    reason_ru: str
    linked_move_note: str
    position_warning: str
    message_html: str


def select_breaking_news_alerts(
    clusters: Sequence[NewsCluster],
    *,
    moex_prices: Mapping[str, Mapping[str, float]],
    trader_profile: TraderProfile,
    already_sent_ids: set[str],
    hourly_sent_count: int,
    max_per_hour: int = 3,
) -> tuple[BreakingAlertCandidate, ...]:
    """Select only genuinely market-moving verified news (zero noise, max 3/hour)."""
    remaining_slots = max(0, max_per_hour - hourly_sent_count)
    if remaining_slots == 0:
        return ()

    selected: list[BreakingAlertCandidate] = []
    pos_tickers = {p.ticker.upper() for p in trader_profile.positions}

    for c in sorted(clusters, key=lambda x: x.impact_score, reverse=True):
        if len(selected) >= remaining_slots:
            break
        if c.cluster_id in already_sent_ids or c.category == NewsEventCategory.NOISE:
            continue

        is_official_or_corroborated = (
            any(s.lower() in {"cbr", "цб"} for s in c.sources) or len(c.sources) >= 2
        )

        # Check linked MOEX 5m move
        moved_note = ""
        for t in c.tickers:
            for k, rec in moex_prices.items():
                base = k.split("_")[0]
                if base == t or (len(t) == 2 and base.startswith(t)):
                    chg5 = float(rec.get("change_5m_pct") or 0.0)
                    if abs(chg5) >= 0.5:
                        moved_note = f"{base} {chg5:+.2f}% за 5 мин"
                        break
            if moved_note:
                break

        pos_hit = next((t for t in c.tickers if t in pos_tickers), None)
        pos_warning = f"⚠️ Касается открытой позиции: {pos_hit}" if pos_hit else ""

        reason = ""
        if c.impact_score >= 85 and is_official_or_corroborated:
            reason = "Высокая важность (подтверждено)"
        elif c.impact_score >= 65 and moved_note:
            reason = "Новость + ценовой импульс"
        elif c.impact_score >= 70 and pos_hit:
            reason = "Риск по открытой позиции"
        else:
            continue

        lines = [
            f"<b>Срочная новость · {html.escape(news_category_label_ru(c.category))}</b> ({html.escape(reason)})",
            html.escape(c.title),
        ]
        if c.tickers:
            lines.append("• <b>Инструменты:</b> " + ", ".join(f"<code>{html.escape(t)}</code>" for t in c.tickers[:5]))
        if moved_note:
            lines.append(f"• <b>Реакция рынка:</b> {html.escape(moved_note)}")
        if pos_warning:
            lines.append(f"• <b>{html.escape(pos_warning)}</b>")
        if c.sources:
            lines.append(f"• <i>Источники: {html.escape(', '.join(c.sources[:3]))}</i>")

        selected.append(
            BreakingAlertCandidate(
                cluster=c,
                reason_ru=reason,
                linked_move_note=moved_note,
                position_warning=pos_warning,
                message_html="\n".join(lines),
            )
        )
    return tuple(selected)
