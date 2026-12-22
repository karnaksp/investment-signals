"""Pure domain DTOs and Telegram HTML renderer for LLM-synthesized breaking news digests."""

from __future__ import annotations

import html
from dataclasses import dataclass
from datetime import UTC
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    format_cluster_sources_html,
)

if TYPE_CHECKING:
    from collections.abc import Mapping

_MSK = ZoneInfo("Europe/Moscow")
_MAX_EXCERPTS = 5
_MAX_EXCERPT_CHARS = 1400
_VALID_DIRECTIONS = frozenset({"BULLISH", "BEARISH", "MIXED", "NEUTRAL"})


@dataclass(frozen=True, slots=True)
class BreakingNewsSourceExcerpt:
    """Single source headline and text excerpt passed to LLM synthesis."""

    source: str
    title: str
    text: str


@dataclass(frozen=True, slots=True)
class BreakingNewsLlmContext:
    """Structured prompt input aggregating all merged sources and live market context."""

    cluster: NewsCluster
    source_excerpts: tuple[BreakingNewsSourceExcerpt, ...]
    linked_move_note: str = ""
    position_warning: str = ""
    market_context_lines: tuple[str, ...] = ()


@dataclass(frozen=True, slots=True)
class BreakingNewsDigestResult:
    """LLM-synthesized Russian thesis bullets and market impact for a breaking-news alert."""

    headline_ru: str
    bullets_ru: tuple[str, ...]
    market_impact_ru: str
    direction_hint: str = "NEUTRAL"
    model_used: str = ""
    tokens_used: int = 0

    def to_cache_dict(self) -> dict[str, object]:
        return {
            "headline_ru": self.headline_ru,
            "bullets_ru": list(self.bullets_ru),
            "market_impact_ru": self.market_impact_ru,
            "direction_hint": self.direction_hint,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
        }

    @classmethod
    def from_cache_dict(cls, data: Mapping[str, object]) -> BreakingNewsDigestResult | None:
        raw_bullets = data.get("bullets_ru")
        bullets = (
            tuple(str(b).strip() for b in raw_bullets if str(b).strip())[:3]
            if isinstance(raw_bullets, (list, tuple))
            else ()
        )
        market_impact = str(data.get("market_impact_ru") or "").strip()
        if not bullets and not market_impact:
            return None
        direction = str(data.get("direction_hint") or "NEUTRAL").strip().upper()
        if direction not in _VALID_DIRECTIONS:
            direction = "NEUTRAL"
        return cls(
            headline_ru=str(data.get("headline_ru") or "").strip(),
            bullets_ru=bullets,
            market_impact_ru=market_impact,
            direction_hint=direction,
            model_used=str(data.get("model_used") or "").strip(),
            tokens_used=int(data.get("tokens_used") or 0),  # type: ignore[arg-type]
        )


def build_breaking_news_excerpts(
    cluster: NewsCluster,
    fetched_texts: Mapping[str, str] | None = None,
) -> tuple[BreakingNewsSourceExcerpt, ...]:
    """Assemble bounded per-source excerpts from a cluster and optional fetched article leads."""
    fetched_map = {
        str(k).strip().lower(): " ".join(str(v or "").split()).strip()
        for k, v in (fetched_texts or {}).items()
        if str(v or "").strip()
    }
    raw_items: list[tuple[str, str, str]] = list(cluster.source_items)
    if not raw_items:
        fallback_src = cluster.sources[0] if cluster.sources else ""
        raw_items.append((fallback_src, cluster.title, cluster.summary))

    seen_sources: set[str] = set()
    excerpts: list[BreakingNewsSourceExcerpt] = []
    for src, ttl, summary in raw_items:
        clean_src = str(src or "").strip()
        clean_ttl = " ".join(str(ttl or "").split()).strip()
        clean_body = " ".join(str(summary or "").split()).strip()
        fetched = fetched_map.get(clean_src.lower(), "")
        if len(fetched) > len(clean_body):
            clean_body = fetched
        if not clean_ttl and not clean_body:
            continue
        seen_sources.add(clean_src.lower())
        excerpts.append(
            BreakingNewsSourceExcerpt(
                source=clean_src or "Источник",
                title=clean_ttl[:300],
                text=clean_body[:_MAX_EXCERPT_CHARS],
            )
        )
        if len(excerpts) >= _MAX_EXCERPTS:
            break

    # Include any fetched text for sources missing from legacy source_items
    if len(excerpts) < _MAX_EXCERPTS and fetched_map:
        for src in cluster.sources:
            low = src.strip().lower()
            if low in seen_sources or low not in fetched_map:
                continue
            excerpts.append(
                BreakingNewsSourceExcerpt(
                    source=src.strip(),
                    title="",
                    text=fetched_map[low][:_MAX_EXCERPT_CHARS],
                )
            )
            seen_sources.add(low)
            if len(excerpts) >= _MAX_EXCERPTS:
                break

    return tuple(excerpts)


def _strip_bullet_prefix(text: str) -> str:
    return text.strip().lstrip("•-*–— ").strip()


def render_breaking_news_alert_html(
    *,
    cluster: NewsCluster,
    linked_move_note: str = "",
    position_warning: str = "",
    digest: BreakingNewsDigestResult | None = None,
) -> str:
    """Render headerless Telegram HTML breaking-news alert (with optional LLM digest)."""
    pub_utc = (
        cluster.published_at.replace(tzinfo=UTC)
        if cluster.published_at.tzinfo is None
        else cluster.published_at.astimezone(UTC)
    )
    pub_msk_str = pub_utc.astimezone(_MSK).strftime("%d.%m %H:%M МСК")

    headline = (
        digest.headline_ru.strip()
        if (digest is not None and digest.headline_ru.strip())
        else cluster.title
    )
    lines = [f"<b>{html.escape(headline)}</b>"]

    if digest is not None:
        bullets = [_strip_bullet_prefix(b) for b in digest.bullets_ru[:3]]
        bullets = [b for b in bullets if b]
        lines.extend(f"• {html.escape(bullet)}" for bullet in bullets)
        impact = digest.market_impact_ru.strip()
        if impact:
            if bullets:
                lines.append("")
            lines.append(f"<b>Что важно для рынка:</b> {html.escape(impact)}")

    if cluster.tickers:
        lines.append(
            "• <b>Инструменты:</b> "
            + ", ".join(f"<code>{html.escape(t)}</code>" for t in cluster.tickers[:5])
        )
    if linked_move_note:
        lines.append(f"• <b>Реакция рынка:</b> {html.escape(linked_move_note)}")
    if position_warning:
        lines.append(f"• <b>{html.escape(position_warning)}</b>")

    meta_parts = [f"Опубликовано: {html.escape(pub_msk_str)}"]
    if cluster.sources:
        meta_parts.append(f"Источники: {format_cluster_sources_html(cluster, max_sources=3)}")
    lines.append(f"• <i>{' · '.join(meta_parts)}</i>")
    return "\n".join(lines)
