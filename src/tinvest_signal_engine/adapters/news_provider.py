"""News provider adapters implementing NewsProviderPort."""

from __future__ import annotations

import logging
import re
import time
from datetime import datetime
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

from urllib.parse import urlparse

from tinvest_signal_engine.adapters.llm_http import create_llm_http_client
from tinvest_signal_engine.adapters.xml_safety import parse_safe_xml_root

if TYPE_CHECKING:
    from collections.abc import Sequence

    import httpx

import contextlib

from tinvest_signal_engine.application.signal_llm import NewsProviderPort
from tinvest_signal_engine.domain.news_intelligence import is_safe_http_url
from tinvest_signal_engine.domain.signal_llm import (
    NewsArticle,
    resolve_benchmark_note,
    resolve_instrument_info,
)

logger = logging.getLogger(__name__)
GEMINI_API_BASE = "https://generativelanguage.googleapis.com/v1beta"

# Common ticker to company Russian alias keywords
TICKER_ALIASES: dict[str, tuple[str, ...]] = {
    "SBER": ("СБЕР", "СБЕРБАНК", "SBER"),
    "GAZP": ("ГАЗПРОМ", "GAZP"),
    "LKOH": ("ЛУКОЙЛ", "LKOH"),
    "GMKN": ("НОРНИКЕЛЬ", "НОРИЛЬСКИЙ НИКЕЛЬ", "GMKN"),
    "ROSN": ("РОСНЕФТЬ", "ROSN"),
    "NVTK": ("НОВАТЭК", "NVTK"),
    "YNDX": ("ЯНДЕКС", "YNDX"),
    "MGNT": ("МАГНИТ", "MGNT"),
    "VTBR": ("ВТБ", "VTBR"),
    "TATN": ("ТАТНЕФТЬ", "TATN"),
    "ALRS": ("АЛРОСА", "ALRS"),
    "CHMF": ("СЕВЕРСТАЛЬ", "CHMF"),
    "NLMK": ("НЛМК", "NLMK"),
    "PLZL": ("ПОЛЮС", "PLZL"),
    "MOEX": ("МОСБИРЖА", "МОСКОВСКАЯ БИРЖА", "MOEX"),
    "AFLT": ("АЭРОФЛОТ", "AFLT"),
    "SNGS": ("СУРГУТНЕФТЕГАЗ", "SNGS"),
    "MTSS": ("МТС", "MTSS"),
    # Commodities and Currencies for Position Reports
    "GOLD": ("ЗОЛОТО", "GOLD", "XAU"),
    "SILVER": ("СЕРЕБРО", "SILVER", "XAG"),
    "PLATINUM": ("ПЛАТИНА", "PLATINUM"),
    "PALLADIUM": ("ПАЛЛАДИЙ", "PALLADIUM"),
    "COPPER": ("МЕДЬ", "COPPER"),
    "WTI": ("WTI", "НЕФТЬ", "НЕФТИ"),
    "BRENT": ("BRENT", "НЕФТЬ", "НЕФТИ"),
    "NATURAL_GAS": ("ГАЗ", "ГАЗА", "HENRY HUB"),
    "WHEAT_SRW": ("ПШЕНИЦА", "ПШЕНИЦЫ", "ЗЕРНО"),
    "USD_RUB": ("ДОЛЛАР", "РУБЛЬ", "ВАЛЮТА", "ЦБ"),
    "CNY_RUB": ("ЮАНЬ", "РУБЛЬ", "ВАЛЮТА"),
    "EUR_RUB": ("ЕВРО", "РУБЛЬ", "ВАЛЮТА"),
}

FUTURES_TICKER_ALIASES: dict[str, tuple[str, ...]] = {
    "EU": ("ЕВРО", "EUR", "РУБЛЬ", "ВАЛЮТА", "ЦБ"),
    "SI": ("ДОЛЛАР", "USD", "РУБЛЬ", "ВАЛЮТА", "ЦБ"),
    "CR": ("ЮАНЬ", "CNY", "РУБЛЬ", "ВАЛЮТА", "ЦБ"),
    "ED": ("EUR/USD", "ЕВРО", "ДОЛЛАР"),
    "RI": ("РТС", "ИНДЕКС РТС", "RTS"),
    "MX": ("МОСБИРЖ", "ИНДЕКС МОСБИРЖИ", "IMOEX"),
    "MM": ("ИНДЕКС МОСБИРЖИ", "IMOEX"),
    "GD": ("ЗОЛОТО", "GOLD", "XAU"),
    "GL": ("ЗОЛОТО", "GOLD", "XAU"),
    "SV": ("СЕРЕБРО", "SILVER", "XAG"),
    "BR": ("НЕФТЬ", "BRENT", "WTI", "ОПЕК"),
    "BM": ("НЕФТЬ", "BRENT", "WTI", "ОПЕК"),
    "NG": ("ГАЗ", "ГАЗА", "HENRY HUB"),
    "PD": ("ПАЛЛАДИЙ", "PALLADIUM", "XPD"),
    "PT": ("ПЛАТИНА", "PLATINUM", "XPT"),
    "SR": ("СБЕР", "СБЕРБАНК", "SBER"),
    "GZ": ("ГАЗПРОМ", "GAZP"),
    "LK": ("ЛУКОЙЛ", "LKOH"),
    "RN": ("РОСНЕФТЬ", "ROSN"),
    "VB": ("ВТБ", "VTBR"),
    "MN": ("МАГНИТ", "MGNT"),
    "AL": ("АЛРОСА", "ALRS"),
    "CH": ("СЕВЕРСТАЛЬ", "CHMF"),
    "NL": ("НЛМК", "NLMK"),
    "PZ": ("ПОЛЮС", "PLZL"),
    "AF": ("АЭРОФЛОТ", "AFLT"),
    "SN": ("СУРГУТНЕФТЕГАЗ", "SNGS"),
    "TT": ("Т-ТЕХНОЛОГИИ", "ТКС", "ТИНЬКОФФ"),
    "YD": ("ЯНДЕКС", "YNDX"),
}


def resolve_ticker_keywords(ticker: str) -> tuple[str, ...]:
    clean = (ticker or "").upper().strip()
    if not clean:
        return ()
    if clean in TICKER_ALIASES:
        return TICKER_ALIASES[clean]
    if len(clean) >= 4 and clean[:2] in FUTURES_TICKER_ALIASES:
        return FUTURES_TICKER_ALIASES[clean[:2]]
    if clean.endswith("P") and clean[:-1] in TICKER_ALIASES:
        return TICKER_ALIASES[clean[:-1]]
    return (clean,)


def get_search_query_for_ticker(ticker: str) -> str:
    clean = (ticker or "").upper().strip()
    if clean.startswith("EU"):
        return "курс евро рубль"
    if clean.startswith("SI"):
        return "курс доллар рубль"
    if clean.startswith("CR"):
        return "курс юань рубль"
    if clean.startswith(("BR", "BM")):
        return "нефть Brent цена котировки"
    if clean.startswith(("GD", "GL")):
        return "цена золота XAU котировки"
    if clean.startswith("SV"):
        return "цена серебра XAG котировки"
    if clean.startswith("PT"):
        return "цена платины котировки"
    if clean.startswith("PD"):
        return "цена палладия котировки"
    if clean.startswith("NG"):
        return "газ Henry Hub котировки фьючерс"
    if clean.startswith("RI"):
        return "индекс РТС Мосбиржа"
    if clean.startswith(("MX", "MM")) or clean == "IMOEX":
        return "индекс Мосбиржи акции"
    if clean.startswith("BTC"):
        return "bitcoin BTC price news"
    if clean.startswith("ETH"):
        return "ethereum ETH price news"
    if clean.startswith("SOL"):
        return "solana SOL price news"
    if clean.startswith("XRP"):
        return "ripple XRP price news"
    if clean.startswith("TRX"):
        return "tron TRX price news"
    us_perp_queries = {
        "NVDAPERPA": "NVIDIA NVDA stock news",
        "TSLAPERPA": "Tesla TSLA stock news",
        "AMDPERPA": "AMD stock news",
        "AAPLPERPA": "Apple AAPL stock news",
        "AMZNPERPA": "Amazon AMZN stock news",
        "GOOGLPERPA": "Alphabet GOOGL stock news",
        "MSTRPERPA": "MicroStrategy Strategy MSTR stock news",
        "COINPERPA": "Coinbase COIN stock news",
        "INTCPERPA": "Intel INTC stock news",
        "MUPERPA": "Micron MU stock news",
        "HOODPERPA": "Robinhood HOOD stock news",
        "NFLXPERPA": "Netflix NFLX stock news",
    }
    if clean in us_perp_queries:
        return us_perp_queries[clean]
    if clean in ("SBER", "SBERP") or clean.startswith("SR"):
        return "Сбербанк акции"
    if clean == "GAZP" or clean.startswith("GZ"):
        return "Газпром акции"
    if clean == "LKOH" or clean.startswith("LK"):
        return "Лукойл акции"
    if clean == "ROSN" or clean.startswith("RN"):
        return "Роснефть акции"
    if clean == "NVTK":
        return "Новатэк акции"
    if clean == "VTBR" or clean.startswith("VB"):
        return "ВТБ банк акции"
    if clean in ("YNDX", "YDEX") or clean.startswith("YD"):
        return "Яндекс акции"
    if clean == "AFLT" or clean.startswith("AF"):
        return "Аэрофлот акции"
    if clean == "MGNT" or clean.startswith("MN"):
        return "Магнит акции"
    if clean == "PLZL" or clean.startswith("PZ"):
        return "Полюс золото акции"
    if clean == "ALRS" or clean.startswith("AL"):
        return "Алроса акции"
    if clean == "CHMF" or clean.startswith("CH"):
        return "Северсталь акции"
    if clean == "NLMK" or clean.startswith("NL"):
        return "НЛМК акции"
    if clean == "GMKN":
        return "Норникель акции"
    if clean in ("TATN", "TATNP"):
        return "Татнефть акции"
    if clean in ("SNGS", "SNGSP"):
        return "Сургутнефтегаз акции"
    if clean == "MTSS":
        return "МТС акции"
    if clean == "OZON":
        return "Ozon акции"
    if clean == "VKCO":
        return "VK акции"
    if clean == "AFKS":
        return "АФК Система акции"
    if clean == "IRAO":
        return "Интер РАО акции"
    if clean == "HYDR":
        return "РусГидро акции"
    if clean == "RUAL":
        return "РУСАЛ акции"
    if clean == "TRNFP":
        return "Транснефть акции"
    if clean == "POSI":
        return "Positive Technologies акции"
    if clean == "ASTR":
        return "Группа Астра акции"
    if clean == "BSPB":
        return "Банк Санкт-Петербург акции"
    if clean == "SELG":
        return "Селигдар акции"
    if clean == "UGLD":
        return "ЮГК Южуралзолото акции"
    if clean in ("T", "TCSG") or clean.startswith("TT"):
        return "Т-Технологии ТКС акции"
    if clean == "MOEX":
        return "Московская Биржа акции"
    return f"{clean} акции новости"


class PayloadNewsProvider(NewsProviderPort):
    """Extracts news items directly from signal payload if present."""

    def __init__(self, payload_key: str = "news") -> None:
        self._payload_key = payload_key

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del max_age_hours
        if payload is not None:
            return self.extract_from_payload(ticker, payload)[:limit]
        return ()

    def extract_from_payload(
        self, ticker: str, payload: dict[str, Any]
    ) -> tuple[NewsArticle, ...]:
        raw_list = payload.get(self._payload_key) or payload.get("news_items")
        if not isinstance(raw_list, list):
            return ()

        results: list[NewsArticle] = []
        for item in raw_list:
            if isinstance(item, str):
                results.append(NewsArticle(title=item, ticker=ticker))
            elif isinstance(item, dict):
                results.append(
                    NewsArticle(
                        title=str(item.get("title") or "").strip(),
                        summary=str(item.get("summary") or item.get("text") or "").strip(),
                        source=str(item.get("source") or "").strip(),
                        url=str(item.get("url") or "").strip(),
                        ticker=ticker,
                    )
                )
        return tuple(results)


class RssNewsProvider(NewsProviderPort):
    """Fetches financial RSS feeds with in-memory caching and ticker keyword matching."""

    def __init__(
        self,
        rss_urls: Sequence[str] | None = None,
        cache_ttl_seconds: float = 300.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._urls = tuple(
            rss_urls
            or (
                "https://rssexport.rbc.ru/rbcnews/news/30/full.rss",
            )
        )
        self._ttl = cache_ttl_seconds
        self._client = client or create_llm_http_client(timeout_seconds=4.0, follow_redirects=True)
        self._cached_articles: list[NewsArticle] = []
        self._last_fetch_ts: float = 0.0

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del max_age_hours, payload
        self._ensure_cache()
        keywords = resolve_ticker_keywords(ticker)

        matched: list[NewsArticle] = []
        for article in self._cached_articles:
            text_to_search = f"{article.title} {article.summary}".upper()
            if any(re.search(rf"(?:\b|_){re.escape(kw)}", text_to_search) for kw in keywords):
                matched.append(article)
                if len(matched) >= limit:
                    break

        return tuple(matched)

    def _ensure_cache(self) -> None:
        now = time.time()
        if (now - self._last_fetch_ts) < self._ttl and self._cached_articles:
            return

        articles: list[NewsArticle] = []
        for url in self._urls:
            try:
                resp = self._client.get(url)
                if resp.status_code != 200:
                    continue
                root = parse_safe_xml_root(resp.content)
                for item in root.findall(".//item"):
                    title = (item.findtext("title") or "").strip()
                    desc = (item.findtext("description") or "").strip()
                    link = (item.findtext("link") or "").strip()
                    pub_date = (item.findtext("pubDate") or "").strip()
                    if title:
                        articles.append(
                            NewsArticle(
                                title=title,
                                summary=desc[:300],
                                source="RSS",
                                url=link,
                                published_at=pub_date,
                            )
                        )
            except Exception as ex:
                logger.debug("Failed to fetch RSS from %s: %s", url, ex)

        if articles:
            self._cached_articles = articles
            self._last_fetch_ts = now


class GoogleNewsProvider(NewsProviderPort):
    """Fetches real-time financial news for a ticker via Google News RSS search."""

    def __init__(
        self,
        search_adapter: Any | None = None,
        cache_ttl_seconds: float = 120.0,
    ) -> None:
        if search_adapter is None:
            from tinvest_signal_engine.adapters.internet_news_search import (
                GoogleNewsRssSearchAdapter,
            )

            self._search_adapter = GoogleNewsRssSearchAdapter()
        else:
            self._search_adapter = search_adapter
        self._ttl = cache_ttl_seconds
        self._cache: dict[str, tuple[float, tuple[NewsArticle, ...]]] = {}

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del max_age_hours, payload
        clean_t = (ticker or "").upper().strip()
        if not clean_t:
            return ()

        now = time.time()
        cached = self._cache.get(clean_t)
        if cached and (now - cached[0]) < self._ttl:
            return cached[1][:limit]

        query = get_search_query_for_ticker(clean_t)
        try:
            raw_items = self._search_adapter.search_news(query, limit=limit)
            articles: list[NewsArticle] = []
            for it in raw_items:
                summary_val = getattr(it, "summary", "") or getattr(it, "snippet", "")
                articles.append(
                    NewsArticle(
                        title=it.title,
                        summary=summary_val,
                        source=it.source or "Google News",
                        url=it.url,
                        published_at=it.published_at,
                        ticker=clean_t,
                    )
                )
            result = tuple(articles)
        except Exception as ex:
            logger.warning("GoogleNewsProvider failed for %s: %s", clean_t, ex)
            result = ()

        self._cache[clean_t] = (now, result)
        return result[:limit]


def _clean_grounding_source_label(title: str, url: str) -> str:
    raw = (title or "").strip()
    if raw and "." not in raw and len(raw) <= 28:
        return raw
    host = (urlparse(url).netloc or "").lower().removeprefix("www.")
    if host:
        label = host.split(".")[0]
        return label.capitalize() if len(label) > 3 else label.upper()
    return "Источник"


def _canonical_search_cache_key(ticker: str) -> str:
    clean = (ticker or "").upper().split("_")[0].strip()
    if len(clean) == 4 and clean[2].isalpha() and clean[3].isdigit():
        return clean[:2]
    return clean


class GeminiWebSearchNewsProvider(NewsProviderPort):
    """Live Google Search Grounding fallback via Gemini Flash when feeds and RSS miss."""

    def __init__(
        self,
        *,
        api_key: str,
        model: str = "gemini-3.8-flash",
        fallback_models: Sequence[str] = ("gemini-flash-latest", "gemini-3-flash-preview"),
        timeout_seconds: float = 20.0,
        cache_ttl_seconds: float = 900.0,
        client: httpx.Client | None = None,
    ) -> None:
        self._api_key = api_key.strip()
        self._models = (model, *fallback_models)
        self._timeout = timeout_seconds
        self._ttl = cache_ttl_seconds
        self._client = client or create_llm_http_client(timeout_seconds=timeout_seconds)
        self._cache: dict[str, tuple[float, tuple[NewsArticle, ...]]] = {}

    def close(self) -> None:
        with contextlib.suppress(Exception):
            self._client.close()

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 24,
        limit: int = 3,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del max_age_hours, payload
        clean_t = (ticker or "").upper().split("_")[0].strip()
        if not self._api_key or not clean_t:
            return ()

        cache_key = _canonical_search_cache_key(clean_t)
        now = time.time()
        cached = self._cache.get(cache_key)
        if cached and (now - cached[0]) < self._ttl:
            return cached[1][:limit]

        inst_name, _asset_cls = resolve_instrument_info(clean_t)
        benchmark_note = resolve_benchmark_note(clean_t)
        query_hint = get_search_query_for_ticker(clean_t)
        today_msk = datetime.now(tz=ZoneInfo("Europe/Moscow")).strftime("%d.%m.%Y %H:%M МСК")
        prompt = (
            f"Сегодня: {today_msk}.\n"
            f"Найди в Google главные свежие новости, макро-статистику или рыночные причины за последние 24–48 часов, "
            f"которые реально двигают инструмент: {inst_name} ({clean_t}).\n"
            + (f"Важный контекст базового актива: {benchmark_note}\n" if benchmark_note else "")
            + f"Поисковый ориентир: {query_hint}.\n"
            "Сформулируй 1–2 коротких фактических предложения на русском языке с ключевой причиной движения. "
            "Запрещено выдумывать цены, даты, события или называть разницу между закрытой зарубежной биржей и живыми торгами MOEX арбитражем. "
            "Не добавляй воду, заголовки или дисклеймеры. "
            "Если значимых свежих новостей за последние 48 часов нет — ответь строго: НЕТ_ДАННЫХ."
        )
        req_body: dict[str, Any] = {
            "contents": [{"parts": [{"text": prompt}]}],
            "tools": [{"google_search": {}}],
            "generationConfig": {
                "temperature": 0.1,
                "maxOutputTokens": 450,
            },
        }
        headers = {"x-goog-api-key": self._api_key}
        result: tuple[NewsArticle, ...] = ()

        for candidate_model in self._models:
            url = f"{GEMINI_API_BASE}/models/{candidate_model}:generateContent"
            try:
                resp = self._client.post(
                    url, headers=headers, json=req_body, timeout=self._timeout
                )
                if resp.status_code != 200:
                    logger.warning(
                        "GeminiWebSearchNewsProvider model %s returned HTTP %s for %s",
                        candidate_model,
                        resp.status_code,
                        clean_t,
                    )
                    if resp.status_code in {401, 403}:
                        break
                    continue
                body = resp.json()
                candidates = body.get("candidates") or []
                if not candidates:
                    continue
                cand = candidates[0]
                parts = cand.get("content", {}).get("parts") or []
                text = "".join(
                    str(p.get("text") or "")
                    for p in parts
                    if isinstance(p, dict) and not p.get("thought")
                ).strip()
                if not text or "НЕТ_ДАННЫХ" in text.upper():
                    result = ()
                    break
                text_clean = " ".join(text.split())
                grounding_meta = cand.get("groundingMetadata") or {}
                chunks = grounding_meta.get("groundingChunks") or []
                source_urls: list[tuple[str, str]] = []
                seen_urls: set[str] = set()
                for ch in chunks:
                    if not isinstance(ch, dict):
                        continue
                    web = ch.get("web") or {}
                    uri = str(web.get("uri") or "").strip()
                    if not uri or not is_safe_http_url(uri) or uri in seen_urls:
                        continue
                    seen_urls.add(uri)
                    label = _clean_grounding_source_label(str(web.get("title") or ""), uri)
                    source_urls.append((label, uri))
                    if len(source_urls) >= 3:
                        break
                primary_source = source_urls[0][0] if source_urls else "Веб-поиск"
                primary_url = source_urls[0][1] if source_urls else ""
                result = (
                    NewsArticle(
                        title=text_clean[:260],
                        summary=text_clean[:400],
                        source=primary_source,
                        url=primary_url,
                        ticker=clean_t,
                        source_urls=tuple(source_urls),
                    ),
                )
                break
            except Exception as ex:
                logger.warning(
                    "GeminiWebSearchNewsProvider error (%s) for %s: %s",
                    candidate_model,
                    clean_t,
                    type(ex).__name__,
                )
                continue

        self._cache[cache_key] = (now, result)
        return result[:limit]

    def search_swing_macro_and_events(
        self,
        *,
        ticker: str,
        instrument_name: str = "",
        direction: str = "long",
        holding_window_ru: str = "",
        limit: int = 3,
    ) -> tuple[NewsArticle, ...]:
        """Search live internet for current world backdrop AND upcoming scheduled events."""
        clean_t = (ticker or "").upper().split("_")[0].strip()
        if not self._api_key or not clean_t:
            return ()

        cache_key = f"swing:{_canonical_search_cache_key(clean_t)}"
        now = time.time()
        cached = self._cache.get(cache_key)
        if cached and (now - cached[0]) < self._ttl:
            return cached[1][:limit]

        resolved_name, _asset_cls = resolve_instrument_info(clean_t)
        display_name = (instrument_name or resolved_name or clean_t).strip()
        benchmark_note = resolve_benchmark_note(clean_t)
        query_hint = get_search_query_for_ticker(clean_t)
        dir_label = "рост (ЛОНГ)" if str(direction).strip().lower() == "long" else "снижение (ШОРТ)"
        horizon = (holding_window_ru or "3–14 дней").strip()
        today_msk = datetime.now(tz=ZoneInfo("Europe/Moscow")).strftime("%d.%m.%Y %H:%M МСК")
        prompt = (
            f"Сегодня: {today_msk}.\n"
            f"Выполни поиск в Google для среднесрочного торгового анализа инструмента "
            f"{display_name} ({clean_t}), гипотеза: {dir_label}, горизонт {horizon}.\n"
            + (f"Базовый актив / привязка: {benchmark_note}\n" if benchmark_note else "")
            + f"Поисковый ориентир: {query_hint}.\n"
            "Собери СТРОГО по фактам (без воды и дисклеймеров) 2 пункта:\n"
            "1) Ключевые мировые, макроэкономические, геополитические, сырьевые или корпоративные события "
            "за последние 3–5 дней, влияющие на этот актив или сектор.\n"
            "2) Значимые ПРЕДСТОЯЩИЕ события в ближайшие 7–14 дней (заседания ЦБ РФ/ФРС, инфляция, отчётности, "
            "дивиденды, ОПЕК+, аукционы Минфина, геополитика/санкции, экспирации), способные повлиять на цену.\n"
            "Запрещено выдумывать события, даты, цены или называть разницу между закрытой зарубежной биржей и живыми торгами MOEX арбитражем.\n"
            "Если ни значимых текущих, ни предстоящих событий нет — ответь строго: НЕТ_ДАННЫХ."
        )
        req_body: dict[str, Any] = {
            "contents": [{"parts": [{"text": prompt}]}],
            "tools": [{"google_search": {}}],
            "generationConfig": {
                "temperature": 0.1,
                "maxOutputTokens": 650,
            },
        }
        headers = {"x-goog-api-key": self._api_key}
        result: tuple[NewsArticle, ...] = ()

        for candidate_model in self._models:
            url = f"{GEMINI_API_BASE}/models/{candidate_model}:generateContent"
            try:
                resp = self._client.post(
                    url, headers=headers, json=req_body, timeout=self._timeout
                )
                if resp.status_code != 200:
                    logger.warning(
                        "GeminiWebSearchNewsProvider swing search %s returned HTTP %s for %s",
                        candidate_model,
                        resp.status_code,
                        clean_t,
                    )
                    if resp.status_code in {401, 403}:
                        break
                    continue
                body = resp.json()
                candidates = body.get("candidates") or []
                if not candidates:
                    continue
                cand = candidates[0]
                parts = cand.get("content", {}).get("parts") or []
                text = "".join(
                    str(p.get("text") or "")
                    for p in parts
                    if isinstance(p, dict) and not p.get("thought")
                ).strip()
                if not text or "НЕТ_ДАННЫХ" in text.upper():
                    result = ()
                    break
                text_clean = " ".join(text.split())
                grounding_meta = cand.get("groundingMetadata") or {}
                chunks = grounding_meta.get("groundingChunks") or []
                source_urls: list[tuple[str, str]] = []
                seen_urls: set[str] = set()
                for ch in chunks:
                    if not isinstance(ch, dict):
                        continue
                    web = ch.get("web") or {}
                    uri = str(web.get("uri") or "").strip()
                    if not uri or not is_safe_http_url(uri) or uri in seen_urls:
                        continue
                    seen_urls.add(uri)
                    label = _clean_grounding_source_label(str(web.get("title") or ""), uri)
                    source_urls.append((label, uri))
                    if len(source_urls) >= 3:
                        break
                primary_source = source_urls[0][0] if source_urls else "Веб-поиск"
                primary_url = source_urls[0][1] if source_urls else ""
                result = (
                    NewsArticle(
                        title=f"Мировой фон и предстоящие события ({clean_t})",
                        summary=text_clean[:1200],
                        source=primary_source,
                        url=primary_url,
                        ticker=clean_t,
                        source_urls=tuple(source_urls),
                    ),
                )
                break
            except Exception as ex:
                logger.warning(
                    "GeminiWebSearchNewsProvider swing search error (%s) for %s: %s",
                    candidate_model,
                    clean_t,
                    type(ex).__name__,
                )
                continue

        self._cache[cache_key] = (now, result)
        return result[:limit]


class CompositeNewsProvider(NewsProviderPort):
    """Queries multiple providers in priority order."""

    def __init__(self, providers: Sequence[NewsProviderPort]) -> None:
        self._providers = tuple(providers)

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        collected: list[NewsArticle] = []
        for p in self._providers:
            try:
                items = p.get_recent_news(
                    ticker,
                    max_age_hours=max_age_hours,
                    limit=limit - len(collected),
                    payload=payload,
                )
                collected.extend(items)
                if len(collected) >= limit:
                    break
            except Exception as ex:
                logger.warning("News provider %s failed: %s", type(p).__name__, ex)
        return tuple(collected)


class NullNewsProvider(NewsProviderPort):
    """No-op provider returning nothing."""

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del ticker, max_age_hours, limit, payload
        return ()
