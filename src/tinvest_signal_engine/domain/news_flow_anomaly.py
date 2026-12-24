"""Pure domain detector for Silent Move (possible insider/block flow) & Priced-In News."""

from __future__ import annotations

import html
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    _normalize_source_urls,
    format_news_sources_html,
    has_tier1_source,
)
from tinvest_signal_engine.domain.number_format import signed_float
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Sequence


@dataclass(frozen=True, slots=True)
class NewsFlowAnomaly:
    """Detected mismatch between MOEX price flow and the 40-feed NewsHub."""

    kind: str  # "SILENT_MOVE" | "PRICED_IN"
    ticker: str
    title_ru: str
    detail_ru: str
    detected_at: datetime
    move_pct: float = 0.0
    news_count: int = 0
    sources: tuple[str, ...] = ()
    url: str = ""
    source_urls: tuple[tuple[str, str], ...] = ()

    def to_dict(self) -> dict[str, object]:
        return {
            "kind": self.kind,
            "ticker": self.ticker,
            "title_ru": self.title_ru,
            "detail_ru": self.detail_ru,
            "detected_at": self.detected_at.isoformat(),
            "move_pct": round(self.move_pct, 3),
            "news_count": self.news_count,
            "sources": list(self.sources),
            "url": self.url,
            "source_urls": dict(self.source_urls),
        }

    @classmethod
    def from_dict(cls, data: Mapping[str, object]) -> NewsFlowAnomaly:
        raw_dt = str(data.get("detected_at") or "")
        try:
            dt = datetime.fromisoformat(raw_dt)
            dt_utc = dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
        except ValueError:
            dt_utc = datetime.now(tz=UTC)
        raw_sources = data.get("sources") or ()
        sources = (
            tuple(str(s) for s in raw_sources if str(s).strip())
            if isinstance(raw_sources, (list, tuple))
            else ()
        )
        return cls(
            kind=str(data.get("kind") or "SILENT_MOVE"),
            ticker=str(data.get("ticker") or "").upper(),
            title_ru=str(data.get("title_ru") or ""),
            detail_ru=str(data.get("detail_ru") or ""),
            detected_at=dt_utc,
            move_pct=float(data.get("move_pct") or 0.0),  # type: ignore[arg-type]
            news_count=int(data.get("news_count") or 0),  # type: ignore[arg-type]
            sources=sources,
            url=str(data.get("url") or ""),
            source_urls=_normalize_source_urls(data.get("source_urls")),
        )


def evaluate_silent_move_badge(
    *,
    ticker: str,
    price_change_pct: float | None,
    volume_ratio: float | None,
    recent_news_count: int,
    total_feeds: int = 40,
) -> str:
    """Return a concise Russian alert badge when price/volume jumps with zero news coverage."""
    del ticker
    if recent_news_count > 0:
        return ""
    move = abs(float(price_change_pct or 0.0))
    vol = float(volume_ratio or 0.0)
    if move >= 0.8 or vol >= 2.5:
        return f"🤫 Движение без новостей ({total_feeds} лент тихо — возможен инсайд / крупный ордер)"
    return ""


def _lookup_move(ticker: str, moex_prices: Mapping[str, Mapping[str, float]]) -> float | None:
    clean = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    if not clean:
        return None
    for key, rec in moex_prices.items():
        if not isinstance(rec, Mapping):
            continue
        base = key.upper().split("_", maxsplit=1)[0]
        if base == clean or (len(clean) == 2 and base.startswith(clean)):
            chg5 = rec.get("change_5m_pct")
            chg = rec.get("change_pct")
            if chg5 is not None and abs(float(chg5)) > 0.0:
                return float(chg5)
            if chg is not None:
                return float(chg)
    return None


def detect_priced_in_news(
    clusters: Sequence[NewsCluster],
    moex_prices: Mapping[str, Mapping[str, float]],
    *,
    now: datetime | None = None,
) -> tuple[NewsFlowAnomaly, ...]:
    """Identify fresh verified news (10–45m old) that failed to move the linked MOEX instrument."""
    ref_now = (
        datetime.now(tz=UTC)
        if now is None
        else (now.replace(tzinfo=UTC) if now.tzinfo is None else now.astimezone(UTC))
    )
    out: list[NewsFlowAnomaly] = []
    seen: set[tuple[str, str]] = set()
    for c in clusters:
        if c.category == NewsEventCategory.NOISE or not c.tickers:
            continue
        if c.sentiment not in {"POSITIVE", "NEGATIVE"}:
            continue
        if not has_tier1_source(c.sources) and len(c.sources) < 2:
            continue
        pub_utc = (
            c.published_at.replace(tzinfo=UTC)
            if c.published_at.tzinfo is None
            else c.published_at.astimezone(UTC)
        )
        age_min = (ref_now - pub_utc).total_seconds() / 60.0
        if age_min < 10.0 or age_min > 45.0:
            continue
        for t in c.tickers[:3]:
            dedup_key = (c.cluster_id, t)
            if dedup_key in seen:
                continue
            move = _lookup_move(t, moex_prices)
            if move is None:
                continue
            unconfirmed = (c.sentiment == "POSITIVE" and move <= 0.15) or (
                c.sentiment == "NEGATIVE" and move >= -0.15
            )
            if not unconfirmed:
                continue
            seen.add(dedup_key)
            sent_ru = "позитив" if c.sentiment == "POSITIVE" else "негатив"
            out.append(
                NewsFlowAnomaly(
                    kind="PRICED_IN",
                    ticker=t,
                    title_ru=truncate_text_ellipsis(c.title, 140),
                    detail_ru=(
                        f"Новость ({sent_ru}, {int(age_min)} мин назад), но реакция {t}: "
                        f"{signed_float(move, 2)}% — рынок не верит / уже в цене."
                    ),
                    detected_at=ref_now,
                    move_pct=move,
                    news_count=len(c.sources),
                    sources=c.sources,
                    url=c.url,
                    source_urls=c.source_urls,
                )
            )
            if len(out) >= 12:
                return tuple(out)
    return tuple(out)


def format_news_flow_anomalies_html(anomalies: Sequence[NewsFlowAnomaly]) -> str:
    """Format Russian Telegram HTML view for /anomalies."""
    from tinvest_signal_engine.domain.chart_models import is_neo_or_crypto_instrument

    silent = [
        a
        for a in anomalies
        if a.kind == "SILENT_MOVE" and not is_neo_or_crypto_instrument(a.ticker)
    ]
    priced_in = [a for a in anomalies if a.kind == "PRICED_IN"]
    if not silent and not priced_in:
        return (
            "<b>🕵️ Аномалии «Новости vs Цена» (/anomalies)</b>\n"
            "• Сейчас нет резких движений без новостей или громких новостей без реакции."
        )
    lines = ["<b>🕵️ Аномалии «Новости vs Цена» (/anomalies)</b>"]
    if silent:
        lines.append("\n<b>Движение без новостей (40 лент тихо):</b>")
        lines.extend(
            f"• 🤫 <b>{html.escape(a.ticker)}</b> ({signed_float(a.move_pct, 2)}%) — {html.escape(a.detail_ru)}"
            for a in silent[:8]
        )
    if priced_in:
        lines.append("\n<b>Новость без реакции (уже в цене?):</b>")
        for a in priced_in[:8]:
            src_html = format_news_sources_html(
                a.sources,
                url=a.url,
                source_urls=a.source_urls,
                max_sources=2,
            )
            src_suffix = f" <i>({src_html})</i>" if src_html else ""
            lines.append(
                f"• 🧊 <b>{html.escape(a.ticker)}</b> ({signed_float(a.move_pct, 2)}%) — "
                f"{html.escape(a.title_ru)}{src_suffix}\n"
                f"  <i>{html.escape(a.detail_ru)}</i>"
            )
    return "\n".join(lines)
