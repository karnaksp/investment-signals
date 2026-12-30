"""Domain models and formatters for Professional Trade Desk Copilot."""

from __future__ import annotations

import html
import re
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import Any
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.futures_expiration import (
    _KNOWN_QUARTERLY_ROOTS,
    _MONTHLY_FORTS_ROOTS,
)
from tinvest_signal_engine.domain.number_format import signed_float

_MSK = ZoneInfo("Europe/Moscow")
_CARD_STATUS_LABELS_RU: dict[str, str] = {
    "WORKED_OUT": "ОТРАБОТАЛА",
    "STOPPED_OUT": "ВЫБИТА ПО СТОПУ",
    "EXPIRED": "ИСТЕКЛА",
    "CANCELLED": "ОТМЕНЕНА",
    "INVALIDATED": "ОТМЕНЕНА",
    "TARGET_HIT": "ДОСТИГЛА ЦЕЛИ",
    "IN_PROGRESS": "В РАБОТЕ",
}
_TERMINAL_CARD_STATUSES: frozenset[str] = frozenset(
    {"WORKED_OUT", "STOPPED_OUT", "EXPIRED", "CANCELLED", "INVALIDATED", "TARGET_HIT"}
)


def _format_age_ru(age_minutes: int) -> str:
    if age_minutes < 60:
        return f"{age_minutes} мин"
    hours, mins = divmod(age_minutes, 60)
    return f"{hours} ч {mins} мин" if mins else f"{hours} ч"


def format_reply_card_freshness_ru(
    *,
    opened_at_utc: datetime | None,
    now_utc: datetime,
    post_status: str = "",
    horizon: str = "INTRADAY",
    entry_price: float | None = None,
) -> str | None:
    """Classify a replied signal card as fresh vs stale/completed for Copilot prompt grounding."""
    if opened_at_utc is None:
        return None
    opened = (
        opened_at_utc.replace(tzinfo=UTC)
        if opened_at_utc.tzinfo is None
        else opened_at_utc.astimezone(UTC)
    )
    now = now_utc.replace(tzinfo=UTC) if now_utc.tzinfo is None else now_utc.astimezone(UTC)
    age_min = max(0, int((now - opened).total_seconds() // 60))
    age_label = _format_age_ru(age_min)
    opened_msk = opened.astimezone(_MSK).strftime("%d.%m %H:%M")
    status_norm = str(post_status or "").strip().upper()
    status_ru = _CARD_STATUS_LABELS_RU.get(status_norm, "")
    status_part = f", статус: {status_ru}" if status_ru else ""
    entry_part = f", вход {entry_price:g}" if (entry_price is not None and entry_price > 0) else ""
    is_swing = str(horizon or "").strip().upper() == "SWING"
    is_stale = (
        status_norm in _TERMINAL_CARD_STATUSES
        or (age_min > 72 * 60 if is_swing else age_min > 90)
    )
    if is_stale:
        return (
            f"⚠️ ВНИМАНИЕ: КАРТОЧКА УСТАРЕЛА / ЗАВЕРШЕНА "
            f"(опубликована {opened_msk} МСК, прошло {age_label}{status_part}{entry_part}). "
            "КАТЕГОРИЧЕСКИ ЗАПРЕЩЕНО описывать её импульс, уровни стопа/цели, дельту, "
            "позиционирование или «раскорреляцию» в настоящем времени как текущую ситуацию! "
            f"Сначала прямо предупреди пользователя, что эта карточка от {opened_msk} МСК "
            "уже устарела/завершена, и дай разбор СТРОГО по АКТУАЛЬНЫМ текущим данным ниже "
            "(а если торги сейчас закрыты — прямо укажи, что биржа закрыта)."
        )
    return (
        f"Статус исходной карточки: актуальна "
        f"(опубликована {opened_msk} МСК, {age_label} назад{status_part})."
    )

_USD_COMMODITY_ROOTS: frozenset[str] = frozenset({"BR", "BM", "NG", "GD", "SV", "PT", "PD"})
_FORTS_MONTH_CODES: frozenset[str] = frozenset("FGHJKMNQUVXZ")
_KNOWN_FORTS_ROOTS: frozenset[str] = _KNOWN_QUARTERLY_ROOTS | _MONTHLY_FORTS_ROOTS | {"MM"}
_RUB_PERPETUALS: frozenset[str] = frozenset(
    {"USDRUBF", "CNYRUBF", "EURRUBF", "GLDRUBF", "SBERF", "GAZPF"}
)


def _fmt_price_num(price: float) -> str:
    ap = abs(price)
    if ap >= 10:
        return f"{price:.2f}"
    if ap >= 0.1:
        raw = f"{price:.4f}".rstrip("0")
        int_part, _, frac = raw.partition(".")
        if len(frac) < 2:
            frac = frac.ljust(2, "0")
        return f"{int_part}.{frac}"
    raw = f"{price:.6f}".rstrip("0")
    int_part, _, frac = raw.partition(".")
    if len(frac) < 4:
        frac = frac.ljust(4, "0")
    return f"{int_part}.{frac}"


def _format_market_context_price(ticker: str, instrument_id: str | None, price: float) -> str:
    sym = (ticker or "").strip().upper().split("_")[0]
    is_spbfut = "_SPBFUT" in (instrument_id or "").upper() or "_SPBFUT" in (ticker or "").upper()
    is_forts_code = (
        len(sym) == 4
        and sym[2] in _FORTS_MONTH_CODES
        and sym[3].isdigit()
        and (is_spbfut or sym[:2] in _KNOWN_FORTS_ROOTS)
    )
    root = (
        sym[:2]
        if (is_forts_code or (is_spbfut and len(sym) >= 2))
        else (sym if sym in _USD_COMMODITY_ROOTS else "")
    )
    num = _fmt_price_num(price)
    if root in _USD_COMMODITY_ROOTS:
        return f"${num}"
    if sym in _RUB_PERPETUALS:
        return f"{num} ₽"
    if is_spbfut or is_forts_code or sym == "IMOEXF":
        return num
    return f"{num} ₽"


@dataclass(frozen=True)
class DialogueMessage:
    """Historical message in the conversation thread."""

    role: str  # "user", "trader", "system"
    text: str
    user_name: str = ""

    def to_dict(self) -> dict[str, Any]:
        return {
            "role": self.role,
            "text": self.text,
            "user_name": self.user_name,
        }


@dataclass(frozen=True)
class TraderDeskQuery:
    """User query or reply to a signal directed at the trading desk copilot."""

    query_text: str
    ticker: str | None = None
    user_id: int | None = None
    user_name: str | None = None
    chat_id: int | str | None = None
    message_id: int | None = None
    reply_to_text: str | None = None
    desk_context: str | None = None
    reply_meta_command: str | None = None
    reply_meta_ticker: str | None = None
    reply_rich_context: str | None = None
    reply_card_freshness_note: str | None = None
    command_docs_context: str | None = None
    signal_catalog_context: str | None = None
    market_overview_summary: str | None = None
    intent_kind: str | None = None
    allow_trade_setup_sections: bool | None = None
    dialogue_history: tuple[DialogueMessage, ...] = ()
    created_at: datetime = field(default_factory=lambda: datetime.now(tz=UTC))

    def to_dict(self) -> dict[str, Any]:
        return {
            "query_text": self.query_text,
            "ticker": self.ticker,
            "user_id": self.user_id,
            "user_name": self.user_name,
            "chat_id": self.chat_id,
            "message_id": self.message_id,
            "reply_to_text": self.reply_to_text,
            "desk_context": self.desk_context,
            "reply_meta_command": self.reply_meta_command,
            "reply_meta_ticker": self.reply_meta_ticker,
            "reply_rich_context": self.reply_rich_context,
            "reply_card_freshness_note": self.reply_card_freshness_note,
            "command_docs_context": self.command_docs_context,
            "signal_catalog_context": self.signal_catalog_context,
            "market_overview_summary": self.market_overview_summary,
            "intent_kind": self.intent_kind,
            "allow_trade_setup_sections": self.allow_trade_setup_sections,
            "dialogue_history": [m.to_dict() for m in self.dialogue_history],
            "created_at": self.created_at.isoformat(),
        }


@dataclass(frozen=True)
class MarketContextSnapshot:
    """Live market microstructure data for the queried instrument."""

    ticker: str
    instrument_id: str | None = None
    last_price: float | None = None
    bid_price: float | None = None
    ask_price: float | None = None
    spread_bps: float | None = None
    vwap: float | None = None
    volume_24h: float | None = None
    change_pct: float | None = None
    change_5m_pct: float | None = None
    change_30m_pct: float | None = None
    change_60m_pct: float | None = None
    pdh: float | None = None
    pdl: float | None = None
    prev_close: float | None = None
    pivot_summary: str | None = None
    positions_ratio_summary: str | None = None
    global_venues_summary: str | None = None
    recent_signals_summary: tuple[str, ...] = ()
    last_tick_at: datetime | None = None
    captured_at: datetime = field(default_factory=lambda: datetime.now(tz=UTC))

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticker": self.ticker,
            "instrument_id": self.instrument_id,
            "last_price": self.last_price,
            "bid_price": self.bid_price,
            "ask_price": self.ask_price,
            "spread_bps": self.spread_bps,
            "vwap": self.vwap,
            "volume_24h": self.volume_24h,
            "change_pct": self.change_pct,
            "change_5m_pct": self.change_5m_pct,
            "change_30m_pct": self.change_30m_pct,
            "change_60m_pct": self.change_60m_pct,
            "pdh": self.pdh,
            "pdl": self.pdl,
            "prev_close": self.prev_close,
            "pivot_summary": self.pivot_summary,
            "positions_ratio_summary": self.positions_ratio_summary,
            "global_venues_summary": self.global_venues_summary,
            "recent_signals_summary": list(self.recent_signals_summary),
            "last_tick_at": self.last_tick_at.isoformat() if self.last_tick_at else None,
            "captured_at": self.captured_at.isoformat(),
        }


@dataclass(frozen=True)
class InternetNewsItem:
    """Internet news item retrieved for real-time market background."""

    title: str
    source: str = ""
    summary: str = ""
    url: str = ""
    published_at: str = ""
    source_urls: tuple[tuple[str, str], ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "title": self.title,
            "source": self.source,
            "summary": self.summary,
            "url": self.url,
            "published_at": self.published_at,
            "source_urls": dict(self.source_urls),
        }


@dataclass(frozen=True)
class TraderCopilotResponse:
    """Institutional professional trader's consultation and trade thesis."""

    ticker: str | None
    market_stance: str  # BULLISH, BEARISH, NEUTRAL, CAUTIOUS, ARBITRAGE
    thesis_title: str
    microstructure_analysis: str
    news_drivers_analysis: str
    key_levels: tuple[str, ...] = ()
    actionable_setup: str = ""
    risk_factors: tuple[str, ...] = ()
    news_catalysts: tuple[str, ...] = ()
    direct_answer: str = ""
    model_used: str = ""
    tokens_used: int = 0
    created_at: datetime = field(default_factory=lambda: datetime.now(tz=UTC))
    news_items: tuple[InternetNewsItem, ...] = ()

    def to_dict(self) -> dict[str, Any]:
        return {
            "ticker": self.ticker,
            "market_stance": self.market_stance,
            "thesis_title": self.thesis_title,
            "microstructure_analysis": self.microstructure_analysis,
            "news_drivers_analysis": self.news_drivers_analysis,
            "key_levels": list(self.key_levels),
            "actionable_setup": self.actionable_setup,
            "risk_factors": list(self.risk_factors),
            "news_catalysts": list(self.news_catalysts),
            "direct_answer": self.direct_answer,
            "model_used": self.model_used,
            "tokens_used": self.tokens_used,
            "created_at": self.created_at.isoformat(),
        }


def format_trader_response_html(
    response: TraderCopilotResponse,
    *,
    market_context: MarketContextSnapshot | None = None,
) -> str:
    """Format professional trader response into clean classical HTML without emojis or robotic banners."""
    lines: list[str] = []

    # Live price details only when both response and market context target an instrument
    if (
        market_context
        and response.ticker is not None
        and market_context.last_price is not None
        and market_context.last_price > 0
    ):
        formatted_price = _format_market_context_price(
            market_context.ticker,
            market_context.instrument_id,
            market_context.last_price,
        )
        price_str = f"<b>{html.escape(market_context.ticker)}:</b> <code>{formatted_price}</code>"
        if market_context.change_pct is not None:
            price_str += f" ({signed_float(market_context.change_pct, 2)}%)"
        if market_context.spread_bps is not None and market_context.spread_bps > 0:
            price_str += f" (спред: {market_context.spread_bps:.1f} б.п.)"
        if market_context.last_tick_at is not None:
            tick_utc = (
                market_context.last_tick_at.replace(tzinfo=UTC)
                if market_context.last_tick_at.tzinfo is None
                else market_context.last_tick_at.astimezone(UTC)
            )
            cap_utc = (
                market_context.captured_at.replace(tzinfo=UTC)
                if market_context.captured_at.tzinfo is None
                else market_context.captured_at.astimezone(UTC)
            )
            if (cap_utc - tick_utc).total_seconds() > 1200:
                price_str += f" · котировка от {tick_utc.astimezone(_MSK).strftime('%d.%m %H:%M МСК')}"
        lines.append(price_str)
        if market_context.positions_ratio_summary:
            lines.append(f"<b>Позиции:</b> {html.escape(market_context.positions_ratio_summary)}")
        lines.append("")

    # Direct answer text or analytical body
    if response.direct_answer:
        lines.append(html.escape(response.direct_answer))
    else:
        if response.thesis_title and response.thesis_title not in {"Ответ деска", "Консультация", ""}:
            lines.append(f"<i>{html.escape(response.thesis_title)}</i>\n")
        if response.microstructure_analysis:
            lines.append(html.escape(response.microstructure_analysis))
            lines.append("")
        if response.news_drivers_analysis:
            lines.append(html.escape(response.news_drivers_analysis))
            lines.append("")

    if response.actionable_setup:
        lines.append("")
        lines.append(f"<b>Торговый сетап:</b> <i>{html.escape(response.actionable_setup)}</i>")

    if response.key_levels:
        lines.append("")
        lines.append("<b>Ключевые уровни:</b>")
        lines.extend(f"• {html.escape(lvl)}" for lvl in response.key_levels)

    if response.risk_factors:
        lines.append("")
        lines.append("<b>Факторы риска:</b>")
        lines.extend(f"• {html.escape(rf)}" for rf in response.risk_factors)

    if response.news_catalysts:
        from tinvest_signal_engine.domain.news_intelligence import (
            format_news_article_sources_html,
            is_safe_http_url,
        )

        lines.append("")
        lines.append("<b>Источники:</b>")
        used_item_indices: set[int] = set()
        linkable_items = [
            (i, item)
            for i, item in enumerate(response.news_items)
            if is_safe_http_url(item.url) or bool(item.source_urls)
        ]
        for idx, cat in enumerate(response.news_catalysts[:2]):
            matched_item: InternetNewsItem | None = None
            if linkable_items:
                cat_low = cat.lower()
                cat_words = set(re.findall(r"[a-zа-яё0-9]{3,}", cat_low))
                best_score = 0
                best_i: int | None = None
                for i, item in linkable_items:
                    if i in used_item_indices:
                        continue
                    title_low = item.title.lower()
                    if title_low and (title_low in cat_low or cat_low in title_low):
                        best_score = 100
                        best_i = i
                        matched_item = item
                        break
                    title_words = set(re.findall(r"[a-zа-яё0-9]{3,}", title_low))
                    overlap = len(cat_words & title_words)
                    if overlap > best_score:
                        best_score = overlap
                        best_i = i
                        matched_item = item
                if matched_item is not None and best_score >= 2 and best_i is not None:
                    used_item_indices.add(best_i)
                else:
                    matched_item = None
                    unused = [(i, it) for i, it in linkable_items if i not in used_item_indices]
                    if idx < len(response.news_items):
                        cand = response.news_items[idx]
                        if (is_safe_http_url(cand.url) or bool(cand.source_urls)) and idx not in used_item_indices:
                            matched_item = cand
                            used_item_indices.add(idx)
                    if matched_item is None and unused:
                        best_i, matched_item = unused[0]
                        used_item_indices.add(best_i)
            if matched_item is not None:
                src_links = format_news_article_sources_html(
                    matched_item,
                    max_sources=2,
                    default_label="Ссылка",
                )
                if src_links and "<a href=" in src_links:
                    lines.append(f"• <i>{html.escape(cat)}</i> ({src_links})")
                    continue
            lines.append(f"• <i>{html.escape(cat)}</i>")

    return "\n".join(lines).strip()
