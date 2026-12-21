"""High-precision Breaking News + Market Confluence alert gatekeeper (0 LLM tokens)."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    format_cluster_sources_html,
    has_tier1_source,
    is_digest_or_reprint,
    news_category_label_ru,
)
from tinvest_signal_engine.domain.number_format import signed_float

if TYPE_CHECKING:
    from collections.abc import Mapping, Sequence

    from tinvest_signal_engine.domain.trader_profile import TraderProfile

_MSK = ZoneInfo("Europe/Moscow")
_DIGEST_RECAP_MARKERS = (
    "итоги недели",
    "недельный обзор",
    "обзор недели",
    "обзор рынка",
    "главное за неделю",
    "главное за день",
    "дайджест",
    "прогноз на неделю",
    "что произошло за неделю",
    "итоги дня",
    "утренний обзор",
    "вечерний обзор",
)


def _is_digest_or_recap_headline(title: str) -> bool:
    """Return True when a headline looks like a periodic review or digest, not breaking news."""
    low = " ".join((title or "").lower().split())
    return any(marker in low for marker in _DIGEST_RECAP_MARKERS)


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
    now: datetime | None = None,
    max_age_minutes: int = 120,
    impulse_max_age_minutes: int = 45,
) -> tuple[BreakingAlertCandidate, ...]:
    """Select only genuinely fresh market-moving verified news (zero stale/digest noise, max 3/hour)."""
    remaining_slots = max(0, max_per_hour - hourly_sent_count)
    if remaining_slots == 0:
        return ()

    ref_now = (
        datetime.now(tz=UTC)
        if now is None
        else (now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC))
    )
    selected: list[BreakingAlertCandidate] = []
    pos_tickers = {p.ticker.upper() for p in trader_profile.positions}

    for c in sorted(clusters, key=lambda x: x.impact_score, reverse=True):
        if len(selected) >= remaining_slots:
            break
        if c.cluster_id in already_sent_ids or c.category == NewsEventCategory.NOISE:
            continue
        if _is_digest_or_recap_headline(c.title) or is_digest_or_reprint(c.title, c.summary):
            continue

        pub_utc = (
            c.published_at.replace(tzinfo=UTC)
            if c.published_at.tzinfo is None
            else c.published_at.astimezone(UTC)
        )
        age_minutes = (ref_now - pub_utc).total_seconds() / 60.0
        if age_minutes < -15.0 or age_minutes > max_age_minutes:
            continue

        has_t1 = has_tier1_source(c.sources)
        is_official_or_corroborated = (
            any(s.lower() in {"cbr", "цб", "tg_cbr", "moex", "fed"} for s in c.sources) or (has_t1 and len(c.sources) >= 2)
        )

        # Check linked MOEX 5m move only for genuinely fresh headlines (causality guard).
        moved_note = ""
        if age_minutes <= impulse_max_age_minutes:
            for t in c.tickers:
                for k, rec in moex_prices.items():
                    base = k.split("_", maxsplit=1)[0]
                    if base == t or (len(t) == 2 and base.startswith(t)):
                        chg5 = float(rec.get("change_5m_pct") or 0.0)
                        if abs(chg5) >= 0.5:
                            moved_note = f"{base} {signed_float(chg5, 2)}% за 5 мин"
                            break
                if moved_note:
                    break

        # Strict source-tier gate: Tier-2 sources solo can NEVER fire breaking news.
        if not has_t1 and not (len(c.sources) >= 2 and moved_note):
            continue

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

        pub_msk_str = pub_utc.astimezone(_MSK).strftime("%d.%m %H:%M МСК")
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
        meta_parts = [f"Опубликовано: {html.escape(pub_msk_str)}"]
        if c.sources:
            meta_parts.append(f"Источники: {format_cluster_sources_html(c, max_sources=3)}")
        lines.append(f"• <i>{' · '.join(meta_parts)}</i>")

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
