"""Application use case and ports for Professional Trade Desk Copilot."""

from __future__ import annotations

import logging
import re
from dataclasses import replace
from typing import TYPE_CHECKING, Any, Protocol

from tinvest_signal_engine.domain.copilot_intent import (
    COMPANY_SEARCH_NAMES,
    FUTURES_PREFIX_MAP,
    KNOWN_EQUITY_TICKERS,
    TICKER_PATTERNS,
    build_copilot_news_search_query,
    classify_copilot_intent,
    extract_ticker_from_text,
    extract_user_factcheck_query,
    format_matching_bot_commands_context,
    is_global_macro_or_commodity_ticker,
    resolve_base_ticker,
)
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    MarketContextSnapshot,
    TraderCopilotResponse,
    TraderDeskQuery,
)

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

__all__ = [
    "COMPANY_SEARCH_NAMES",
    "FUTURES_PREFIX_MAP",
    "KNOWN_EQUITY_TICKERS",
    "TICKER_PATTERNS",
    "InternetNewsSearchPort",
    "LocalNewsHubPort",
    "MarketDataProviderPort",
    "MarketOverviewProviderPort",
    "SignalCatalogProviderPort",
    "TraderCopilotUseCase",
    "TraderLlmPort",
    "extract_ticker_from_text",
    "resolve_base_ticker",
]


class InternetNewsSearchPort(Protocol):
    """Port for searching real-time internet financial news."""

    def search_news(
        self, query: str, *, limit: int = 6
    ) -> tuple[InternetNewsItem, ...]: ...


class MarketDataProviderPort(Protocol):
    """Port for fetching live market prices, spreads, orderbook, and signals."""

    def get_market_snapshot(
        self, ticker: str
    ) -> MarketContextSnapshot | None: ...

    def get_recent_signals(
        self, ticker: str, *, limit: int = 5
    ) -> tuple[str, ...]: ...


class MarketOverviewProviderPort(Protocol):
    """Optional port for fetching concise MOEX market overview snapshots."""

    def get_market_overview(self) -> str | None: ...


class LocalNewsHubPort(Protocol):
    """Optional port for fetching verified fresh local Russian RSS news."""

    def get_ticker_news(
        self, ticker: str, *, max_age_hours: float = 72.0, limit: int = 4
    ) -> tuple[InternetNewsItem, ...]: ...

    def get_top_market_news(
        self, *, max_age_hours: float = 48.0, limit: int = 5
    ) -> tuple[InternetNewsItem, ...]: ...


class SignalCatalogProviderPort(Protocol):
    """Optional port supplying dynamic active/shadow signal catalog and trading playbooks."""

    def get_copilot_signal_context(self, query_text: str = "") -> str | None: ...


class TraderLlmPort(Protocol):
    """Port for consulting the LLM as a senior prop-desk trader."""

    def consult_trader(
        self,
        query: TraderDeskQuery,
        *,
        market_context: MarketContextSnapshot | None = None,
        news_items: Sequence[InternetNewsItem] = (),
    ) -> TraderCopilotResponse: ...


_MACRO_SYNONYMS: tuple[str, ...] = ("fomc", "fed", "фрс", "минут", "протокол")
_GLOBAL_MACRO_NEWS_FILTER: tuple[str, ...] = (
    "fomc",
    "фрс",
    "fed",
    "минут",
    "протокол",
    "cpi",
    "nfp",
    "цб",
    "ставк",
    "инфляц",
    "опек",
    "сырь",
    "золот",
    "серебр",
    "нефт",
    "газ",
    "доллар",
    "dxy",
)


def _norm_title_key(title: str) -> str:
    return re.sub(r"[^a-zа-яё0-9]+", " ", (title or "").lower()).strip()[:90]


def _matches_factcheck_item(item: InternetNewsItem, keywords: Sequence[str]) -> bool:
    blob = f"{item.title} {item.summary}".lower()
    if any(kw in blob for kw in keywords):
        return True
    if any(syn in " ".join(keywords) for syn in _MACRO_SYNONYMS):
        return any(syn in blob for syn in _MACRO_SYNONYMS)
    return False


def _merge_news_items(
    primary: Sequence[InternetNewsItem],
    secondary: Sequence[InternetNewsItem],
    *,
    limit: int = 5,
) -> tuple[InternetNewsItem, ...]:
    out: list[InternetNewsItem] = []
    seen: set[str] = set()
    for item in (*primary, *secondary):
        key = _norm_title_key(item.title)
        if not key or key in seen:
            continue
        seen.add(key)
        out.append(item)
        if len(out) >= limit:
            break
    return tuple(out)


class TraderCopilotUseCase:
    """Orchestrates intent routing, selective context gathering, and LLM consultation."""

    def __init__(
        self,
        *,
        llm: TraderLlmPort,
        market_data: MarketDataProviderPort,
        news_search: InternetNewsSearchPort,
        market_overview: MarketOverviewProviderPort | None = None,
        local_news: LocalNewsHubPort | None = None,
        signal_catalog: SignalCatalogProviderPort | None = None,
    ) -> None:
        self._llm = llm
        self._market_data = market_data
        self._news_search = news_search
        self._signal_catalog = signal_catalog
        self._market_overview: Any = (
            market_overview
            if market_overview is not None
            else (market_data if callable(getattr(market_data, "get_market_overview", None)) else None)
        )
        self._local_news: Any = (
            local_news
            if local_news is not None
            else (
                market_data
                if callable(getattr(market_data, "get_ticker_news", None))
                and callable(getattr(market_data, "get_top_market_news", None))
                else None
            )
        )

    def answer_query(
        self, query: TraderDeskQuery
    ) -> tuple[TraderCopilotResponse, MarketContextSnapshot | None]:
        # 1. Deterministic intent classification & ticker resolution
        decision = classify_copilot_intent(
            query.query_text,
            explicit_ticker=query.ticker,
            reply_to_text=query.reply_to_text,
            reply_meta_ticker=query.reply_meta_ticker,
            reply_meta_command=query.reply_meta_command,
            dialogue_history_texts=tuple(m.text for m in query.dialogue_history),
        )
        ticker = decision.target_ticker
        base_ticker = resolve_base_ticker(ticker) if ticker else ""

        # 2. Grounded bot command/glossary documentation when relevant
        command_docs: str | None = None
        if decision.needs_command_docs:
            docs_text = format_matching_bot_commands_context(
                query.query_text,
                extra_commands=decision.matched_commands,
            )
            command_docs = docs_text or None

        # 3. Live market snapshot ONLY when the intent needs a specific ticker quote
        market_context: MarketContextSnapshot | None = None
        if decision.needs_live_market_quote and ticker:
            market_context = self._market_data.get_market_snapshot(ticker)
            if not market_context and base_ticker and base_ticker != ticker:
                market_context = self._market_data.get_market_snapshot(base_ticker)

        # 4. Broad MOEX market overview ONLY for market overview / portfolio queries
        market_overview_summary: str | None = None
        if decision.needs_market_overview and self._market_overview is not None:
            try:
                market_overview_summary = self._market_overview.get_market_overview()
            except Exception as exc:
                logger.debug("Market overview fetch failed: %s", type(exc).__name__)
                market_overview_summary = None

        # 5. Strictly fresh news: fact-check user events/links first, then ticker/macro news
        user_fact_query = extract_user_factcheck_query(
            query.query_text, reply_to_text=query.reply_to_text
        )
        fact_local_items: list[InternetNewsItem] = []
        fact_web_items: tuple[InternetNewsItem, ...] = ()
        if user_fact_query:
            try:
                fact_web_items = tuple(self._news_search.search_news(user_fact_query, limit=4))
            except Exception as exc:
                logger.debug("User fact-check web search failed: %s", type(exc).__name__)
            if self._local_news is not None:
                try:
                    fact_kws = [w.lower() for w in re.findall(r"[A-Za-zА-Яа-яЁё0-9]{3,}", user_fact_query)]
                    top_candidates = tuple(
                        self._local_news.get_top_market_news(max_age_hours=36.0, limit=15)
                    )
                    for item in top_candidates:
                        if _matches_factcheck_item(item, fact_kws):
                            fact_local_items.append(item)
                except Exception as exc:
                    logger.debug("Local fact-check news lookup failed: %s", type(exc).__name__)

        local_items: list[InternetNewsItem] = []
        macro_items: list[InternetNewsItem] = []
        web_items: tuple[InternetNewsItem, ...] = ()
        news_items: tuple[InternetNewsItem, ...] = ()
        if decision.needs_ticker_news and ticker:
            if self._local_news is not None:
                try:
                    local_items.extend(
                        self._local_news.get_ticker_news(
                            ticker,
                            max_age_hours=72.0,
                            limit=3,
                        )
                    )
                    if base_ticker and base_ticker != ticker and len(local_items) < 3:
                        local_items.extend(
                            self._local_news.get_ticker_news(
                                base_ticker,
                                max_age_hours=72.0,
                                limit=3,
                            )
                        )
                except Exception as exc:
                    logger.debug("Local ticker news fetch failed: %s", type(exc).__name__)
                if is_global_macro_or_commodity_ticker(ticker, base_ticker):
                    try:
                        top_macro = tuple(
                            self._local_news.get_top_market_news(max_age_hours=36.0, limit=8)
                        )
                        for item in top_macro:
                            blob = f"{item.title} {item.summary}".lower()
                            if any(kw in blob for kw in _GLOBAL_MACRO_NEWS_FILTER):
                                macro_items.append(item)
                    except Exception as exc:
                        logger.debug("Macro news fetch for commodity/FX failed: %s", type(exc).__name__)
            try:
                search_query = build_copilot_news_search_query(ticker, base_ticker)
                web_items = tuple(self._news_search.search_news(search_query, limit=4))
            except Exception as exc:
                logger.debug("Internet news search failed: %s", type(exc).__name__)
            news_items = _merge_news_items(
                (*fact_local_items, *fact_web_items),
                (*local_items, *macro_items, *web_items),
                limit=6,
            )
        elif decision.needs_market_overview and self._local_news is not None:
            try:
                overview_items = tuple(
                    self._local_news.get_top_market_news(max_age_hours=48.0, limit=5)
                )
            except Exception as exc:
                logger.debug("Top market news fetch failed: %s", type(exc).__name__)
                overview_items = ()
            news_items = _merge_news_items(
                (*fact_local_items, *fact_web_items),
                overview_items,
                limit=6,
            )
        elif fact_local_items or fact_web_items:
            news_items = _merge_news_items(fact_local_items, fact_web_items, limit=6)

        # 6. Gate personal portfolio context strictly to PORTFOLIO_QUESTION
        gated_desk_context = query.desk_context if decision.needs_portfolio_context else None

        # 7. Dynamic live signal catalog & trading playbooks when query touches signals
        signal_catalog_ctx: str | None = None
        if self._signal_catalog is not None and (
            decision.needs_signal_catalog
            or (market_context is not None and bool(market_context.recent_signals_summary))
        ):
            try:
                signal_catalog_ctx = self._signal_catalog.get_copilot_signal_context(
                    f"{query.query_text} {query.reply_to_text or ''}".strip()
                )
            except Exception as exc:
                logger.debug("Signal catalog context fetch failed: %s", type(exc).__name__)
                signal_catalog_ctx = None

        reply_card_freshness = query.reply_card_freshness_note
        if (
            reply_card_freshness is None
            and query.chat_id is not None
            and query.message_id is not None
            and (query.reply_to_text or query.reply_rich_context)
        ):
            freshness_fn = getattr(self._market_data, "get_reply_card_freshness", None)
            if callable(freshness_fn):
                try:
                    reply_card_freshness = freshness_fn(
                        query.chat_id,
                        query.message_id,
                        now_utc=query.created_at,
                    )
                except Exception as exc:
                    logger.debug("Reply card freshness lookup failed: %s", type(exc).__name__)

        effective_query = TraderDeskQuery(
            query_text=query.query_text,
            ticker=ticker,
            user_id=query.user_id,
            user_name=query.user_name,
            chat_id=query.chat_id,
            message_id=query.message_id,
            reply_to_text=query.reply_to_text,
            desk_context=gated_desk_context,
            reply_meta_command=query.reply_meta_command,
            reply_meta_ticker=query.reply_meta_ticker,
            reply_rich_context=query.reply_rich_context,
            reply_card_freshness_note=reply_card_freshness,
            command_docs_context=command_docs or query.command_docs_context,
            signal_catalog_context=signal_catalog_ctx or query.signal_catalog_context,
            market_overview_summary=market_overview_summary or query.market_overview_summary,
            intent_kind=decision.intent_kind.value,
            allow_trade_setup_sections=decision.allow_trade_setup_sections,
            dialogue_history=query.dialogue_history,
            created_at=query.created_at,
        )

        # 7. Consult Trader LLM
        response = self._llm.consult_trader(
            effective_query,
            market_context=market_context,
            news_items=news_items,
        )
        if response.news_catalysts and not response.news_items and news_items:
            response = replace(response, news_items=tuple(news_items[:6]))

        return response, (market_context if ticker else None)
