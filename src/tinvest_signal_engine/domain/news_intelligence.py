"""Deterministic zero-token Russian financial news intelligence & fallback card builder."""

from __future__ import annotations

import hashlib
import html
import re
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from enum import StrEnum
from typing import TYPE_CHECKING

from tinvest_signal_engine.domain.signal_llm import LlmAnalysisResult, LlmSignalContext

if TYPE_CHECKING:
    from collections.abc import Sequence


def is_safe_http_url(url: str) -> bool:
    """Return True only for absolute http(s) URLs safe for Telegram HTML links."""
    from urllib.parse import urlparse

    clean = (url or "").strip()
    if not clean or any(ord(ch) < 32 or ch.isspace() for ch in clean):
        return False
    parsed = urlparse(clean)
    return parsed.scheme in {"http", "https"} and bool(parsed.hostname) and not parsed.username


def format_news_source_link_html(label: str, url: str) -> str:
    """Format a single news source label as a safe clickable HTML link when URL is valid."""
    clean_label = (label or "").strip()
    clean_url = (url or "").strip()
    if is_safe_http_url(clean_url):
        return f'<a href="{html.escape(clean_url, quote=True)}">{html.escape(clean_label)}</a>'
    return html.escape(clean_label)


def _normalize_source_urls(raw: object) -> tuple[tuple[str, str], ...]:
    """Normalize mapping or sequence of (source, url) pairs, keeping only safe http(s) URLs."""
    pairs: list[tuple[str, str]] = []
    seen: set[str] = set()
    items: list[tuple[object, object]] = []
    if isinstance(raw, Mapping):
        items = list(raw.items())
    elif isinstance(raw, (list, tuple)):
        items.extend(
            (entry[0], entry[1])
            for entry in raw
            if isinstance(entry, (list, tuple)) and len(entry) == 2
        )
    for k, v in items:
        key = str(k or "").strip()
        val = str(v or "").strip()
        if not key or key in seen or not is_safe_http_url(val):
            continue
        seen.add(key)
        pairs.append((key, val))
    return tuple(pairs)


def format_news_sources_html(
    sources: Sequence[str],
    *,
    url: str = "",
    source_urls: Mapping[str, str] | Sequence[tuple[str, str]] = (),
    max_sources: int | None = None,
    sep: str = ", ",
    default_label: str = "",
) -> str:
    """Format one or more news sources as clickable Telegram HTML links with safe fallback."""
    url_map = dict(_normalize_source_urls(source_urls))
    url_map_low = {k.lower(): v for k, v in url_map.items()}
    fallback_url = (url or "").strip() if is_safe_http_url(url) else ""
    clean_sources = [str(s).strip() for s in sources if str(s).strip()]
    if max_sources is not None:
        clean_sources = clean_sources[:max_sources]
    if not clean_sources:
        return format_news_source_link_html(default_label, fallback_url) if default_label else ""
    rendered = [
        format_news_source_link_html(
            src,
            url_map.get(src) or url_map_low.get(src.lower()) or (fallback_url if idx == 0 else ""),
        )
        for idx, src in enumerate(clean_sources)
    ]
    return sep.join(rendered)


def format_cluster_sources_html(
    cluster: object,
    *,
    max_sources: int | None = None,
    sep: str = ", ",
    default_label: str = "",
) -> str:
    """Duck-typed wrapper formatting a NewsCluster's sources as clickable HTML links."""
    sources = tuple(getattr(cluster, "sources", ()) or ())
    url = str(getattr(cluster, "url", "") or "")
    source_urls = getattr(cluster, "source_urls", ()) or ()
    return format_news_sources_html(
        sources,
        url=url,
        source_urls=source_urls,
        max_sources=max_sources,
        sep=sep,
        default_label=default_label,
    )


def format_news_article_sources_html(
    article: object,
    *,
    max_sources: int = 2,
    sep: str = ", ",
    default_label: str = "",
) -> str:
    """Format a NewsArticle or InternetNewsItem's comma-separated sources as clickable HTML links."""
    raw_source = str(getattr(article, "source", "") or "")
    sources = [s.strip() for s in raw_source.split(",") if s.strip()]
    url = str(getattr(article, "url", "") or "")
    source_urls = getattr(article, "source_urls", ()) or ()
    effective_default = default_label or ("Источник" if is_safe_http_url(url) else "")
    return format_news_sources_html(
        sources,
        url=url,
        source_urls=source_urls,
        max_sources=max_sources,
        sep=sep,
        default_label=effective_default,
    )


class NewsEventCategory(StrEnum):
    DIVIDENDS = "DIVIDENDS"
    EARNINGS_RSBU_IFRS = "EARNINGS_RSBU_IFRS"
    SANCTIONS_GEO = "SANCTIONS_GEO"
    CBR_RATE_FX = "CBR_RATE_FX"
    OPEC_ENERGY = "OPEC_ENERGY"
    GLOBAL_METALS = "GLOBAL_METALS"
    CRYPTO = "CRYPTO"
    TAX_REGULATION = "TAX_REGULATION"
    M_AND_A_SPO = "M_AND_A_SPO"
    ACCIDENT_OUTAGE = "ACCIDENT_OUTAGE"
    GENERAL_MARKET = "GENERAL_MARKET"
    NOISE = "NOISE"


NEWS_CATEGORY_LABELS_RU: dict[NewsEventCategory, str] = {
    NewsEventCategory.DIVIDENDS: "Дивиденды",
    NewsEventCategory.EARNINGS_RSBU_IFRS: "Отчётность",
    NewsEventCategory.SANCTIONS_GEO: "Санкции / Гео",
    NewsEventCategory.CBR_RATE_FX: "ЦБ и ставка",
    NewsEventCategory.OPEC_ENERGY: "Нефть и газ",
    NewsEventCategory.GLOBAL_METALS: "Металлы",
    NewsEventCategory.CRYPTO: "Крипта",
    NewsEventCategory.TAX_REGULATION: "Налоги / Рег.",
    NewsEventCategory.M_AND_A_SPO: "Сделки / SPO",
    NewsEventCategory.ACCIDENT_OUTAGE: "Инциденты",
    NewsEventCategory.GENERAL_MARKET: "Рынок",
    NewsEventCategory.NOISE: "Шум",
}


def news_category_label_ru(category: NewsEventCategory | str) -> str:
    """Return a clean Russian display label for a news event category."""
    if isinstance(category, NewsEventCategory):
        return NEWS_CATEGORY_LABELS_RU.get(category, "Рынок")
    raw = str(category or "").strip().upper()
    try:
        return NEWS_CATEGORY_LABELS_RU[NewsEventCategory(raw)]
    except ValueError:
        return "Рынок"


def _normalize_source_items(raw: object) -> tuple[tuple[str, str, str], ...]:
    """Normalize stored per-source (source, title, summary) triples with deduplication and bounds."""
    items: list[tuple[str, str, str]] = []
    seen: set[tuple[str, str]] = set()
    if not isinstance(raw, (list, tuple)):
        return ()
    for entry in raw:
        if isinstance(entry, Mapping):
            src = str(entry.get("source") or "").strip()[:60]
            ttl = " ".join(str(entry.get("title") or "").split())[:300]
            body = " ".join(str(entry.get("summary") or "").split())[:800]
        elif isinstance(entry, (list, tuple)) and len(entry) >= 2:
            src = str(entry[0] or "").strip()[:60]
            ttl = " ".join(str(entry[1] or "").split())[:300]
            body = " ".join(str(entry[2] or "").split())[:800] if len(entry) >= 3 else ""
        else:
            continue
        if not ttl and not body:
            continue
        key = (src.lower(), ttl.lower())
        if key in seen:
            continue
        seen.add(key)
        items.append((src, ttl, body))
        if len(items) >= 6:
            break
    return tuple(items)


def _merge_source_items(
    existing: NewsCluster,
    incoming: NewsCluster,
) -> tuple[tuple[str, str, str], ...]:
    """Preserve distinct per-source headlines and summaries across a merged NewsCluster."""
    base_existing = existing.source_items or (
        ((existing.sources[0] if existing.sources else ""), existing.title, existing.summary),
    )
    base_incoming = incoming.source_items or (
        ((incoming.sources[0] if incoming.sources else ""), incoming.title, incoming.summary),
    )
    merged: list[tuple[str, str, str]] = []
    index_by_key: dict[tuple[str, str], int] = {}
    for src, ttl, body in (*base_existing, *base_incoming):
        clean_src = str(src or "").strip()[:60]
        clean_ttl = " ".join(str(ttl or "").split())[:300]
        clean_body = " ".join(str(body or "").split())[:800]
        if not clean_ttl and not clean_body:
            continue
        key = (clean_src.lower(), clean_ttl.lower())
        if key in index_by_key:
            idx = index_by_key[key]
            if len(clean_body) > len(merged[idx][2]):
                merged[idx] = (clean_src, clean_ttl, clean_body)
            continue
        if len(merged) >= 6:
            break
        index_by_key[key] = len(merged)
        merged.append((clean_src, clean_ttl, clean_body))
    return tuple(merged)


@dataclass(frozen=True, slots=True)
class NewsCluster:
    """Deduplicated news cluster stored in bounded Redis ring-buffer."""

    cluster_id: str
    title: str
    summary: str
    published_at: datetime
    category: NewsEventCategory
    sentiment: str  # POSITIVE | NEGATIVE | MIXED | NEUTRAL
    impact_score: int  # 0..100
    tickers: tuple[str, ...]
    sources: tuple[str, ...]
    url: str = ""
    source_urls: tuple[tuple[str, str], ...] = ()
    source_items: tuple[tuple[str, str, str], ...] = ()

    def to_dict(self) -> dict[str, object]:
        data: dict[str, object] = {
            "cluster_id": self.cluster_id,
            "title": self.title,
            "summary": self.summary,
            "published_at": self.published_at.isoformat(),
            "category": self.category.value,
            "sentiment": self.sentiment,
            "impact_score": self.impact_score,
            "tickers": list(self.tickers),
            "sources": list(self.sources),
            "url": self.url,
            "source_urls": dict(self.source_urls),
        }
        if self.source_items:
            data["source_items"] = [
                {"source": src, "title": ttl, "summary": body}
                for src, ttl, body in self.source_items
            ]
        return data

    @classmethod
    def from_dict(cls, data: dict[str, object]) -> NewsCluster:
        sources = tuple(str(x) for x in (data.get("sources") or ()))  # type: ignore[union-attr]
        url = str(data.get("url") or "")
        parsed_su = _normalize_source_urls(data.get("source_urls"))
        if not parsed_su and sources and is_safe_http_url(url):
            parsed_su = ((sources[0], url.strip()),)
        parsed_items = _normalize_source_items(data.get("source_items"))
        return cls(
            cluster_id=str(data["cluster_id"]),
            title=str(data["title"]),
            summary=str(data.get("summary") or ""),
            published_at=datetime.fromisoformat(str(data["published_at"])),
            category=NewsEventCategory(str(data.get("category") or "GENERAL_MARKET")),
            sentiment=str(data.get("sentiment") or "NEUTRAL"),
            impact_score=int(data.get("impact_score") or 0),  # type: ignore[arg-type]
            tickers=tuple(str(x) for x in (data.get("tickers") or ())),  # type: ignore[union-attr]
            sources=sources,
            url=url,
            source_urls=parsed_su,
            source_items=parsed_items,
        )


# Entity graph for MOEX equities, prefs, futures prefixes, commodities, and macro actors.
ENTITY_TICKER_KEYWORDS: dict[str, tuple[str, ...]] = {
    "SBER": ("сбербанк", "сбер", "sber", "греф"),
    "GAZP": ("газпром", "gazp", "миллер"),
    "LKOH": ("лукойл", "lkoh"),
    "ROSN": ("роснефт", "rosn", "сечин"),
    "NVTK": ("новатэк", "новэтек", "nvtk", "спг"),
    "GMKN": ("норникел", "норильск", "gmkn", "никел", "палладий", "nickel", "copper"),
    "VTBR": ("втб", "vtbr", "костин"),
    "T": ("т-технолог", "т-банк", "ткс", "tcsg", "тинькофф"),
    "YDEX": ("яндекс", "ydex", "yndx"),
    "MGNT": ("магнит", "магнита", "магниту", "магнитом", "магните", "mgnt"),
    "TATN": ("татнефт", "tatn"),
    "SNGS": ("сургутнефтегаз", "sngs"),
    "PLZL": ("полюс", "plzl", "золотодобыч"),
    "ALRS": ("алрос", "alrs", "алмаз"),
    "MOEX": ("мосбирж", "московская бирж", "московской бирж", "московскую бирж", "московск бирж", "moex"),
    "AFLT": ("аэрофлот", "aflt"),
    "MTSS": ("мтс", "mtss"),
    "CHMF": ("северсталь", "chmf", "российскую сталь", "российской стали", "сталь и алюминий", "пошлину на сталь"),
    "NLMK": ("нлмк", "nlmk", "российскую сталь", "российской стали", "сталь и алюминий", "пошлину на сталь"),
    "MAGN": ("ммк", "magn", "российскую сталь", "российской стали", "сталь и алюминий", "пошлину на сталь"),
    "RUAL": ("русал", "rual", "алюминий", "aluminum", "aluminium"),
    "OZON": ("ozon", "озон"),
    "GD": ("золот", "xau", "gold", "comex", "bullion", "gold futures", "gold price", "spot gold"),
    "SV": ("серебр", "xag", "silver", "silver futures", "silver price", "spot silver"),
    "PT": ("платин", "platinum", "xpt", "platinum price"),
    "PD": ("паллади", "palladium", "xpd", "palladium price"),
    "BR": ("brent", "нефт", "опек", "opec", "ормузск", "crude oil", "oil price", "wti", "strait of hormuz", "oil output"),
    "NG": ("henry hub", "природн газ", "природный газ", "природного газа", "природному газу", "природным газом", "nymex", "eia", "цены на газ", "цен на газ", "газ в европ", "ttf", "natural gas", "lng", "natgas"),
    "BTC": ("bitcoin", "биткоин", "биткоина", "биткоину", "btc", "spot bitcoin etf"),
    "ETH": ("ethereum", "эфириум", "эфириума", "eth"),
    "CRYPTO": ("криптовалют", "крипторын", "cryptocurrency", "crypto", "binance", "coinbase", "stablecoin", "usdt", "tether", "solana", "xrp"),
    "SI": ("доллар", "usd/rub", "валютн", "экспортер"),
    "CR": ("юан", "cny/rub", "cny", "курс юан", "народный банк китая"),
    "IMOEX": ("имоекс", "imoex", "индекс мосбирж", "индекса мосбирж", "российск акци", "российские акци", "российских акци", "российским акци", "рынок акций рф"),
    # Expanded MOEX blue-chip entity graph (Stage 151, 0 LLM tokens)
    "PHOR": ("фосагро", "phor"),
    "PIKK": ("гк пик", "пик", "pikk"),
    "SMLT": ("самолет", "самолёт", "smlt"),
    "FLOT": ("совкомфлот", "flot"),
    "AFKS": ("афк система", "afks"),
    "RTKM": ("ростелеком", "rtkm"),
    "IRAO": ("интер рао", "irao"),
    "HYDR": ("русгидро", "hydr"),
    "FEES": ("россети", "фск еэс", "fees"),
    "TRNFP": ("транснефт", "trnfp"),
    "HEAD": ("headhunter", "хэдхантер", "head"),
    "POSI": ("группа позитив", "positive technologies", "posi"),
    "ASTR": ("группа астра", "astra linux", "astr"),
    "VKCO": ("vkco", "холдинг vk", "вконтакте"),
    "X5": ("x5", "х5", "пятёрочк", "пятерочк", "перекрёсток", "перекресток"),
    "SVCB": ("совкомбанк", "svcb"),
    "BSPB": ("банк санкт-петербург", "бспб", "bspb"),
    "CBOM": ("мкб", "московский кредитный банк", "cbom"),
    "UGLD": ("южуралзолот", "югк", "ugld"),
    "SELG": ("селигдар", "selg"),
    "BANE": ("башнефт", "bane"),
    "MDMG": ("мать и дитя", "mdmg"),
    # Final live MOEX equity parity (Stage 199)
    "BELU": ("новабев", "белуга групп", "belu"),
    "DATA": ("аренадата", "arenadata"),
    "DIAS": ("диасофт", "diasoft", "dias"),
    "MVID": ("м.видео", "мвидео", "mvid"),
    "FIXR": ("фикс прайс", "fix price", "fixr"),
    "WUSH": ("вуш холдинг", "whoosh", "wush"),
    "ETLN": ("группа эталон", "эталон групп", "etln"),
    "SGZH": ("сегежа", "segezha", "sgzh"),
    "RNFT": ("русснефт", "rnft"),
    "SIBN": ("газпром нефт", "газпромнефт", "sibn"),
    "MTLR": ("мечел", "mtlr"),
    "AKRN": ("акрон", "akrn"),
    "ENPG": ("эн+ груп", "en+ group", "enpg"),
    "RENI": ("ренессанс страхован", "reni"),
    "EUTR": ("евротранс", "eutr"),
    "NKHP": ("нкхп", "новороссийский комбинат хлебопродуктов", "nkhp"),
    # US equities traded via MOEX perpetual futures (NVDAperpA, AMDperpA, etc.)
    "NVDA": ("nvidia", "нвидиа", "нвидия", "nvda", "nvdaperpa"),
    "AMD": ("advanced micro devices", "amd", "amdperpa"),
    "NFLX": ("netflix", "нетфликс", "nflx", "nflxperpa"),
    "INTC": ("intel", "интел", "intc", "intcperpa"),
    "NBIS": ("nebius", "небиус", "nbis", "nbisperpa"),
    "TSLA": ("tesla", "тесла", "tsla", "tslaperpa"),
    "AAPL": ("apple", "эппл", "aapl", "aaplperpa"),
    "AMZN": ("amazon", "амазон", "amzn", "amznperpa"),
    "GOOGL": ("alphabet", "google", "гугл", "googl", "googlperpa"),
    "MSTR": ("microstrategy", "strategy inc", "mstr", "mstrperpa"),
    "COIN": ("coinbase", "коинбейс", "coinperpa"),
    "MU": ("micron technology", "micron", "микрон", "muperpa"),
    "HOOD": ("robinhood", "робингуд", "hoodperpa"),
    "MSFT": ("microsoft", "майкрософт", "msft"),
    "META": ("meta platforms", "facebook", "zuckerberg", "цукерберг"),
}

_CATEGORY_RULES: tuple[tuple[NewsEventCategory, int, tuple[str, ...]], ...] = (
    (NewsEventCategory.CBR_RATE_FX, 78, ("ключев ставк", "банк россии", "цб рф", "набиуллин", "курс рубл", "валютн интервенц", "минфин", "цб ужесточил", "цб смягчил", "сигнал цб", "ставку разминают", "цб сохранил", "цб повысил", "цб снизил", "fomc", "federal reserve", "fed rate", "rate cut", "rate hike", "powell", "ecb rate")),
    (NewsEventCategory.SANCTIONS_GEO, 76, ("санкц", "ofac", "ограничен", "эмбарго", "пошлин", "переговор", "перемири", "геополит", "sanctions", "tariff", "tariffs", "embargo", "export ban")),
    (NewsEventCategory.DIVIDENDS, 72, ("дивиденд", "отсечк", "выплат", "совет директор", "реестр акционер")),
    (NewsEventCategory.EARNINGS_RSBU_IFRS, 68, ("рсбу", "мсфо", "чист прибыл", "выручк", "ebitda", "квартальн отчет", "финансов результат")),
    (NewsEventCategory.TAX_REGULATION, 66, ("налог", "ндпи", "акциз", "тариф", "регулирован", "фас", "господдержк")),
    (NewsEventCategory.CRYPTO, 62, ("bitcoin", "btc", "ethereum", "eth", "биткоин", "эфириум", "криптовалют", "binance", "coinbase", "stablecoin", "crypto etf", "spot etf")),
    (NewsEventCategory.M_AND_A_SPO, 65, ("выкуп", "байбэк", "buyback", "spo", "ipo", "сделк", "сделок", "поглощен", "делистинг", "реорганизац", "санаци", "реструктуризац")),
    (NewsEventCategory.ACCIDENT_OUTAGE, 70, ("авари", "пожар", "остановк", "простой", "форс-мажор", "взрыв", "нпз")),
    (NewsEventCategory.OPEC_ENERGY, 64, ("опек", "opec", "добыч нефт", "brent", "запасы нефти", "запасы газа", "природный газ", "природного газа", "henry hub", "eia", "спг", "ормузск", "подрыве двух танкеров", "подрыве танкеров", "crude oil", "oil price", "wti", "strait of hormuz", "natural gas", "lng", "pipeline", "refinery", "oil output", "oil inventory")),
    (NewsEventCategory.GLOBAL_METALS, 62, ("золот", "серебр", "платин", "паллади", "comex", "lme", "shfe", "фьючерс на металл", "gold price", "gold futures", "silver price", "silver futures", "platinum", "palladium", "copper", "aluminum", "aluminium", "nickel", "gallium", "bullion")),
)

_NOISE_KEYWORDS: tuple[str, ...] = (
    "гороскоп", "погод", "футбол", "хоккей", "сериал", "актер", "мошенник",
    "кибермошен", "дтп", "убийств", "порно", "аферист", "скидк", "промокод",
    "дипфейк", "криминал", "лотере", "турист",
    # Expanded precision guards from live 2026-12-19 audit
    "срочник", "присяг", "фигурист", "фигурн катан", "евпатор", "клад",
    "археолог", "чемпионат", "олимпиад", "матч", "сборн", "мчс",
    "пожарн служб", "призывник", "футбол", "теннис", "бокс", "баскетбол",
    "театр", "кинофестив", "концерт", "премьер фильм", "певец", "певиц",
    "школьник", "детск сад", "вакцин", "аварийн откл", "в харьковской области",
    "на дне моря", "оплату работникам",
    # Expanded live 2026-12-19 Redis audit guards (Stage 151)
    "фонд омс", "фонда омс", "социальные гарантии", "образование и социальн",
    "в адг ", "аир татарстана", "бюджет лнр", "сферу лнр", "доходов в лнр",
    "в бугульме", "протестам из-за", "во франции готовятся", "кремниевого занавеса",
    # CBR HR/PR/insurance noise guards (Stage 155)
    "стажировк", "в осаго", "формы кид", "форму кид", "цифровыми инновациями",
    "страхового рынка",
    # Holiday/lifestyle interview guards (Stage 159)
    "подарок хотел", "на новый год", "новогодн подар",
    # Live 84-cluster SmartLab/Prime/Vedomosti audit guards (Stage 163)
    "импорт киви", "миллиардеров", "евродепутата",
    "разрешают детям учиться копить", "смягчить критику трампа",
    # Street protest noise guards (Stage 219)
    "акциях протеста", "акции протеста", "акция протеста", "акций протеста", "протеста задержали",
    # Live 71-cluster precision guards (Batch 133)
    "акция против", "акции против", "акций против", "при разгоне сторонников",
    "декларацию о доходах", "декларация о доходах", "переводы между родственниками",
    # Live 68-cluster precision guards (Batch 144)
    "землетрясени", "магнитуд",
    # Non-market diplomacy commentary guard (Batch 193)
    "зрелой дипломатией",
    # Russian Telegram ad / promo / service-post guards
    "erid:", "#реклама", "на правах рекламы", "реклама.", "розыгрыш",
    "live stream finished", "channel created", "подписывайтесь на наш",
)

_CBR_MARKET_ANCHORS: tuple[str, ...] = (
    "ставк", "инфляц", "курс", "валют", "рубл", "юан", "интервенц",
    "резерв", "ликвидност", "кредит", "депозит", "дкп", "ключев",
    "минфин", "бюджет", "офз", "облигац", "заседани",
    "санкц", "экспорт", "импорт", "платежн баланс",
    "энергоносител", "рынок", "экономик",
    "fed", "fomc", "rate", "inflation", "cpi", "monetary", "yield", "treasury", "ecb", "dollar",
)

_FINANCIAL_DOMAIN_ANCHORS: tuple[str, ...] = (
    "акци", "фьючерс", "бирж", "мосбирж", "moex", "котировк",
    "курс рубл", "рублев", "укреплен рубл", "ослаблен рубл", "рубля к", "к рублю",
    "доллар", "юан", "курс евро", "евро к", "к евро", "евро/", "ключев ставк", "банк россии", "цб рф",
    "цб ужесточил", "цб смягчил", "сигнал цб", "цб сохранил", "цб повысил", "цб снизил", "ставку разминают",
    "набиуллин", "минфин", "росстат", "инфляц", "дивиденд", "рсбу",
    "мсфо", "выручк", "чист прибыл", "ebitda", "квартальн отчет",
    "финансов результат", "баррел", "brent", "опек", "opec", "henry hub",
    "eia", "comex", "lme", "shfe", "nymex", "эмитент", "облигац", "офз",
    "нефтегаз", "газпром", "сбербанк", "сбер ", "лукойл", "роснефт",
    "новатэк", "норникел", "полюс", "втб", "яндекс", "татнефт", "магнит ", "магнита", "«магнит",
    "алрос", "северстал", "нлмк", "ммк", "русал", "ozon", "аэрофлот",
    "т-технолог", "т-банк", "ткс", "сургутнефтегаз", "мтс", "индекс",
    "ввп", "экспорт", "импорт", "пошлин", "тариф", "санкц", "ofac",
    "байбэк", "buyback", "spo", "ipo", "делистинг", "реорганизац",
    "нпз", "месторожден", "трубопровод", "спг-терминал", "ндпи", "акциз",
    "фрс", "fed", "ецб", "ecb", "нефт", "валютн", "фондов рын",
    "рынок акций", "трейдер", "инвестор", "капитализац", "кредитн ставк",
    "нкхп",
    "oil", "brent", "wti", "opec", "natural gas", "lng", "pipeline",
    "gold", "silver", "copper", "platinum", "palladium", "nickel", "aluminum", "gallium", "bullion",
    "bitcoin", "btc", "ethereum", "eth", "crypto", "binance", "coinbase", "etf",
    "fomc", "federal reserve", "interest rate", "inflation", "cpi",
    "futures", "commodities", "stock", "market", "sanctions", "tariff",
    "дестабилизац", "торгового дня", "клиринг", "листинг",
)

_GOLD_MARKET_ANCHORS: tuple[str, ...] = (
    "унци", "comex", "котировк", "цен", "фьючерс", "слитк", "добыч",
    "полюс", "бирж", "резерв", "цб", "xau", "xag", "xpt", "xpd", "селигдар", "югк", "металл",
    "подешевел", "подорожал", "драгметалл", "спот", "spot", "вырос", "упал", "снизил",
    "обвал", "взлет", "ралли", "rally", "drop", "slump", "surge", "plunge",
    "gold", "silver", "copper", "platinum", "palladium", "nickel",
    "aluminum", "aluminium", "gallium", "bullion", "ounce", "futures",
    "price", "lme", "shfe", "metal", "mining", "mine",
)

_SMLT_DEVELOPER_ANCHORS: tuple[str, ...] = (
    "гк ", "групп", "девелопер", "застройщик", "стройкомпан", "жиль",
    "недвижим", "ипотек", "акци", "облигац", "мсфо", "рсбу", "выручк",
    "прибыл", "пик", "smlt", "самолет плюс", "самолёт плюс",
)

_SI_FX_ANCHORS: tuple[str, ...] = (
    "курс доллар", "usd/rub", "usdrub", "доллар к рубл", "к рублю", "рубл",
    "валютн", "цб", "банк россии", "мосбирж", "официальн курс", "экспортер",
)

_SI_NON_FX_PHRASES: tuple[str, ...] = (
    "долларов за баррел", "доллара за баррел",
    "доллара за тысячу кубов", "долларов за тысячу кубов",
    "долларовых миллиардер",
)

_COMMON_CORP_ANCHORS: tuple[str, ...] = (
    "дивиденд",
    "рсбу",
    "мсфо",
    "чист прибыл",
    "выручк",
    "ebitda",
    "отчетност",
    "отчётност",
    "выкуп",
    "байбэк",
    "buyback",
    "допэмисс",
    "акци",
    "облигац",
    "кредитн портфел",
    "капитал",
    "суборд",
    "совет директор",
    "инвестпрограмм",
    "добыч",
    "нпз",
    "месторожден",
    "спг",
    "трубопровод",
)

_CEO_TICKER_GUARDS: dict[str, tuple[tuple[str, ...], str, tuple[str, ...]]] = {
    "VTBR": (
        (
            "глава втб",
            "главы втб",
            "главе втб",
            "главу втб",
            "главой втб",
            "председатель правления втб",
            "руководитель втб",
        ),
        r"(?<!\w)втб(?!\w)",
        ("банк втб", "банка втб", "групп втб", "vtbr"),
    ),
    "SBER": (
        (
            "глава сбера",
            "главы сбера",
            "главе сбера",
            "главу сбера",
            "главой сбера",
            "глава сбербанка",
            "главы сбербанка",
            "главе сбербанка",
            "главу сбербанка",
            "главой сбербанка",
            "председатель правления сбербанка",
            "президент сбербанка",
        ),
        r"(?<!\w)сбер(?:банк[а-я]*)?(?!\w)",
        ("sber",),
    ),
    "GAZP": (
        (
            "глава газпрома",
            "главы газпрома",
            "главе газпрома",
            "главу газпрома",
            "главой газпрома",
            "председатель правления газпрома",
        ),
        r"(?<!\w)газпром[а-я]*(?!\w)",
        ("gazp",),
    ),
    "ROSN": (
        (
            "глава роснефти",
            "главы роснефти",
            "главе роснефти",
            "главу роснефти",
            "главой роснефти",
            "руководитель роснефти",
        ),
        r"(?<!\w)роснефт[а-я]*(?!\w)",
        ("rosn",),
    ),
}

_INDUSTRIAL_OUTAGE_ANCHORS: tuple[str, ...] = (
    "нпз", "завод", "шахт", "месторожден", "трубопровод", "терминал",
    "спг", "порт", "комбинат", "энергоблок", "электростанц",
)

_DIVIDEND_ANCHORS: tuple[str, ...] = (
    "дивиденд", "акционер", "реестр", "отсечк",
)

_GEO_COMMENTARY_PHRASES: tuple[str, ...] = (
    "guardian:",
    "раскритиковали новые санкц",
    "раскритиковал санкц",
    "никак не сказываются",
    "не оказывают влияния на росси",
)

_SANCTIONS_ANCHORS: tuple[str, ...] = (
    "ofac", "минфин", "ес", "сша", "банк", "экспорт", "нефт", "газ",
    "пошлин", "торгов", "эмбарго", "валют", "актив", "компани", "рф",
    "росси", "экономик", "финанс",
    "sanctions", "tariff", "tariffs", "oil", "gas", "metal", "russia",
    "china", "us ", "eu ", "export", "import", "trade", "bank",
)

_POSITIVE_WORDS: tuple[str, ...] = (
    "вырос", "рост", "рекорд", "прибыл", "одобр", "повыс", "увеличен",
    "утверд", "выкуп", "смягчен", "укрепил", "выше ожиданий", "снят санкц",
    "выплатит дивиденд", "выплатят дивиденд", "выплате дивиденд", "выплату дивиденд",
    "рекомендовал дивиденд",
    "surge", "rally", "jump", "record high", "inflow", "rate cut",
)

_NEGATIVE_WORDS: tuple[str, ...] = (
    "упал", "паден", "снижен", "убыток", "санкц", "отказ", "штраф",
    "авари", "пожар", "запрет", "ослаб", "ниже ожиданий", "отмен дивиденд",
    "дефолт", "обвал", "резк сократ",
    "добанкр", "санаци", "подрыв", "взрыв",
    "plunge", "slide", "drop", "crash", "hack", "outflow", "ban", "sanctions", "rate hike",
)

# Russian macro/policy sentiment overrides (Stage 167, 0 LLM tokens)
_MACRO_POSITIVE_PHRASES: tuple[str, ...] = (
    "снижения ключевой ставки", "снижению ключевой ставки", "снижении ключевой ставки",
    "понижения ключевой ставки", "снизил ключевую ставку", "снизила ключевую ставку",
    "снижении напряженности", "снижения напряженности",
    "снижению инфляции", "снижения инфляции", "замедлени инфляц",
    "продлена", "продлили лицензи", "лицензия продлен",
    "выдерживать санкц", "отменил запрет", "отмена запрета", "смягчени дкп",
    # Live cluster precision overrides (Stage 219)
    "положение девелопера", "стабильное",
    "сниженного норматива продаж бензина", "сниженного до 10% норматива",
    # Sanction-relief overrides (Batch 134)
    "снять санкц", "снятие санкц", "снятии санкц", "снятия санкц",
    "отмена санкц", "отмене санкц", "отмену санкц",
    "ослабление санкц", "ослаблении санкц", "ослабления санкц",
    # Default-relief & cured-default overrides (Batch 144)
    "нет пиковых уровней дефолт",
    "полностью погасил",
    "выплатил просроченный купон",
)

_MACRO_NEGATIVE_PHRASES: tuple[str, ...] = (
    "повышение ключевой ставки", "повышения ключевой ставки",
    "повысил ключевую ставку", "повысила ключевую ставку", "повысил ставку",
    "ужесточил сигнал", "жестк сигнал",
    "медвежий", "жесткий сигнал", "жёсткий сигнал", "жестких сигналов", "жёстких сигналов",
    "ввела пошлин", "ввел пошлин", "ввели пошлин",
    "новые санкц", "под санкц", "ускорен инфляц", "рост инфляц",
    "инфляционные ожидания выросли", "ожидания населения в декабре выросли",
    "повышение прогноза цб", "повышения прогноза цб",
    "повысит прогноз цб", "повысит прогноз по ставк", "пересмотрит прогноз вверх",
    # Central-bank rate-hike forms (Batch 144)
    "повысил основные процентные ставки", "повысила основные процентные ставки",
    "повысил процентные ставки", "повысила процентные ставки",
    "повысил процентную ставку", "повысила процентную ставку",
    "повышение процентных ставок", "повышения процентных ставок",
    # Live 67-cluster NewsHub v9 negative market & nationalization cues (Batch 171)
    "не удержался в плюсе", "не удержалась в плюсе", "не удержался в росте",
    "закрылся в минусе", "ушел в минус", "ушёл в минус",
    "в доход государства", "обратил в доход государства", "обратила в доход государства",
    "национализац", "изъяти акци",
)

_ROUTINE_CBR_FX_FIXING_PHRASES: tuple[str, ...] = (
    "официальный курс доллара", "официальный курс евро",
    "официальный курс юаня", "официальный курс валют",
    "установил официальный курс", "установила официальный курс",
)

_OFF_MOEX_CRYPTO_PHRASES: tuple[str, ...] = (
    "binance", "kucoin", "bybit", "okx",
    "криптобирж", "криптосервис", "криптообменник",
)

_OVERRIDDEN_BY_MACRO_POS: frozenset[str] = frozenset({"снижен", "запрет", "санкц", "дефолт"})
_OVERRIDDEN_BY_MACRO_NEG: frozenset[str] = frozenset({"повыс", "вырос", "рост"})

_OFFICIAL_SOURCES: tuple[str, ...] = ("цб", "cbr", "tg_cbr", "moex", "мосбирж", "e-disclosure", "интерфакс", "interfax", "тасс", "tass", "прайм", "1prime", "ведомости", "vedomosti", "tbank_pulse_news")

_STOPWORDS = frozenset(
    {"в", "и", "на", "с", "по", "о", "за", "из", "к", "для", "от", "до", "при", "что", "как", "не", "а", "но", "или"}
)

_DEDUP_STOPWORDS: frozenset[str] = _STOPWORDS | frozenset(
    {
        "год", "года", "году", "руб", "рубл", "млн", "млрд", "тыс", "проц",
        "сми", "тасс", "прайм", "ofac", "россии", "россия", "российск",
        "действие", "действия", "сообщил", "заявил", "также", "после",
        "будет", "может",
        "цена", "цены", "цену", "стоим", "вперв", "начал", "конца", "конец",
        "сегод", "утром", "вечер", "торга", "торго", "бирже", "долла", "рубле",
        "январ", "февра", "марта", "апрел", "июня", "июля", "авгус", "сентя",
        "октяб", "ноябр", "декаб",
    }
)


def headline_token_set(title: str) -> frozenset[str]:
    """Return normalized stemmed token set for cross-source fuzzy headline matching."""
    clean = re.sub(r"[^a-zа-я0-9\s]", " ", title.lower().replace("ё", "е"))
    tokens: set[str] = set()
    for tok in clean.split():
        if tok.isdigit():
            continue
        if len(tok) >= 4:
            if tok in _DEDUP_STOPWORDS:
                continue
            stem = tok[:5]
            if stem in _DEDUP_STOPWORDS:
                continue
            tokens.add(stem)
        elif tok.isalpha() and len(tok) == 3 and tok not in _STOPWORDS:
            tokens.add(tok)
    return frozenset(tokens)


def are_similar_headlines(
    title_a: str,
    title_b: str,
    *,
    tickers_a: Sequence[str] = (),
    tickers_b: Sequence[str] = (),
) -> bool:
    """Detect rephrased cross-source duplicates deterministically (0 LLM tokens)."""
    if tickers_a and tickers_b:
        exp_a: set[str] = set()
        for t in tickers_a:
            exp_a.update(expand_news_ticker_tags(t))
        exp_b: set[str] = set()
        for t in tickers_b:
            exp_b.update(expand_news_ticker_tags(t))
        if exp_a and exp_b and not (exp_a & exp_b):
            return False
    ta = headline_token_set(title_a)
    tb = headline_token_set(title_b)
    min_len = min(len(ta), len(tb))
    if min_len < 3:
        return False
    overlap = len(ta & tb)
    if overlap / min_len >= 0.60:
        return True
    return bool(set(tickers_a) & set(tickers_b)) and overlap >= 3 and (overlap / min_len) >= 0.45


_HEADLINE_AGENCY_TAILS: frozenset[str] = frozenset({
    "интерфакс", "interfax", "прайм", "prime", "тасс", "tass",
    "риа", "риа новости", "рбк", "rbc", "ведомости",
    "коммерсантъ", "коммерсант", "финам", "finam",
    "smart-lab", "смартлаб", "reuters", "bloomberg",
})


def clean_news_headline(title: str) -> str:
    """Clean redundant '//' second sub-headline or trailing wire-agency suffix."""
    clean = " ".join(str(title or "").split()).strip()
    clean = re.sub(r"\s*—\s*", " — ", clean).strip()
    if " // " in clean:
        left, right = clean.split(" // ", 1)
        left, right = left.strip(), right.strip()
        if left and right.lower().rstrip(".") in _HEADLINE_AGENCY_TAILS:
            return left
        return left if len(left) >= 25 else (right or left)
    return clean


def _headline_lead_key(title: str) -> str:
    """Return normalized 6-char leading-word key for headline diversity capping."""
    clean = clean_news_headline(title)
    words = clean.lower().replace("ё", "е").split()
    if not words:
        return ""
    return "".join(ch for ch in words[0] if ch.isalnum())[:6]


def select_diverse_top_news(
    clusters: Sequence[object],
    *,
    limit: int = 6,
    max_per_lead: int = 1,
    max_per_category: int = 2,
) -> list[object]:
    """Reorder priority-sorted news clusters so top `limit` slots stay diverse and deduplicated.

    Preserves every cluster (same length and multiset): deferred items follow after `top`.
    """
    if limit <= 0 or len(clusters) <= 1:
        return list(clusters)

    lead_counts: dict[str, int] = {}
    cat_counts: dict[str, int] = {}
    picked_meta: list[tuple[str, tuple[str, ...]]] = []
    top: list[object] = []
    deferred: list[object] = []

    for c in clusters:
        if len(top) >= limit:
            deferred.append(c)
            continue
        title = str(getattr(c, "title", "") or "")
        tkrs = tuple(str(t).upper() for t in (getattr(c, "tickers", ()) or ()))
        lead = _headline_lead_key(title)
        cat_obj = getattr(c, "category", "GENERAL_MARKET")
        cat_val = str(getattr(cat_obj, "value", cat_obj) or "GENERAL_MARKET")

        is_dup = any(
            are_similar_headlines(title, pt, tickers_a=tkrs, tickers_b=ptkrs)
            for pt, ptkrs in picked_meta
        )
        if (
            is_dup
            or (max_per_lead > 0 and lead and lead_counts.get(lead, 0) >= max_per_lead)
            or (max_per_category > 0 and cat_counts.get(cat_val, 0) >= max_per_category)
        ):
            deferred.append(c)
            continue
        top.append(c)
        if lead:
            lead_counts[lead] = lead_counts.get(lead, 0) + 1
        cat_counts[cat_val] = cat_counts.get(cat_val, 0) + 1
        picked_meta.append((title, tkrs))

    still_deferred: list[object] = []
    if len(top) < limit and deferred:
        dup_deferred: list[object] = []
        for c in deferred:
            if len(top) >= limit:
                still_deferred.append(c)
                continue
            title = str(getattr(c, "title", "") or "")
            tkrs = tuple(str(t).upper() for t in (getattr(c, "tickers", ()) or ()))
            if any(
                are_similar_headlines(title, pt, tickers_a=tkrs, tickers_b=ptkrs)
                for pt, ptkrs in picked_meta
            ):
                dup_deferred.append(c)
                continue
            top.append(c)
            picked_meta.append((title, tkrs))
        still_deferred = dup_deferred + still_deferred
        if len(top) < limit and still_deferred:
            need = limit - len(top)
            top.extend(still_deferred[:need])
            still_deferred = still_deferred[need:]
    else:
        still_deferred = deferred

    return [*top, *still_deferred]


def normalize_headline_fingerprint(title: str) -> str:
    """Create a stable cluster fingerprint for cross-source deduplication."""
    clean = re.sub(r"[^a-zа-яё0-9\s]", " ", title.lower())
    tokens = [tok[:6] for tok in clean.split() if len(tok) >= 3 and tok not in _STOPWORDS]
    key = " ".join(sorted(set(tokens))[:8])
    if not key:
        key = clean.strip()[:64]
    return hashlib.sha256(key.encode("utf-8")).hexdigest()[:16]


_EXACT_BOUNDARY_KEYWORDS: frozenset[str] = frozenset(
    {
        "озон", "ozon", "ммк", "нлмк", "мтс", "втб", "ткс", "спг",
        "sber", "gazp", "lkoh", "rosn", "nvtk", "gmkn", "vtbr", "tcsg",
        "ydex", "yndx", "mgnt", "tatn", "sngs", "plzl", "alrs", "moex",
        "aflt", "mtss", "chmf", "nlmk", "magn", "rual", "eia", "opec",
        "xau", "xag", "gold", "brent", "опек",
        "пик", "вк", "мкб", "югк", "x5", "х5", "cny",
        "phor", "pikk", "smlt", "flot", "afks", "rtkm", "irao", "hydr",
        "fees", "head", "posi", "astr", "vkco", "svcb", "bspb", "cbom",
        "ugld", "selg", "bane", "mdmg", "trnfp",
        "belu", "dias", "mvid", "fixr", "wush", "etln",
        "sgzh", "rnft", "akrn", "enpg", "reni", "eutr",
        "магнит", "магнита", "магниту", "магнитом", "магните",
        "btc", "eth", "xrp", "wti", "lng", "fed", "ecb",
        "xpt", "xpd", "nvda", "amd", "nflx", "intc", "intel", "интел",
        "nbis", "tsla", "aapl", "amzn", "googl", "mstr", "msft", "micron", "микрон",
    }
)

_ENTITY_PATTERNS: tuple[tuple[str, tuple[re.Pattern[str], ...]], ...] = tuple(
    (
        ticker,
        tuple(
            re.compile(rf"(?<!\w){re.escape(kw)}(?!\w)", re.IGNORECASE)
            if kw in _EXACT_BOUNDARY_KEYWORDS
            else re.compile(rf"(?<!\w){re.escape(kw)}", re.IGNORECASE)
            for kw in keywords
        ),
    )
    for ticker, keywords in ENTITY_TICKER_KEYWORDS.items()
)


_FORTS_MONTH_CODES: frozenset[str] = frozenset("FGHJKMNQUVXZ")
_NEWS_TAG_SYNONYMS: dict[str, tuple[str, ...]] = {
    "BM": ("BR", "BM"),
    "BR": ("BR", "BM"),
    "BRENT": ("BR", "BM"),
    "OIL": ("BR", "BM"),
    "SI": ("SI",),
    "USD": ("SI",),
    "USDRUB": ("SI",),
    "CR": ("CR",),
    "CNY": ("CR",),
    "GD": ("GD", "GL"),
    "GL": ("GD", "GL"),
    "GOLD": ("GD", "GL"),
    "XAU": ("GD", "GL"),
    "GLD": ("GD", "GL"),
    "SV": ("SV",),
    "SILVER": ("SV",),
    "SILV": ("SV",),
    "XAG": ("SV",),
    "SLV": ("SV",),
    "PT": ("PT",),
    "PLT": ("PT",),
    "PLATINUM": ("PT",),
    "XPT": ("PT",),
    "PD": ("PD",),
    "PLD": ("PD",),
    "PALLADIUM": ("PD",),
    "XPD": ("PD",),
    "NG": ("NG",),
    "GAS": ("NG",),
    "MX": ("IMOEX", "MOEX"),
    "RI": ("IMOEX", "MOEX"),
    "IMOEX": ("IMOEX", "MOEX"),
    "RTS": ("IMOEX", "MOEX"),
    "SR": ("SBER",),
    "GZ": ("GAZP",),
    "LK": ("LKOH",),
    "RN": ("ROSN",),
    "VB": ("VTBR",),
    "GK": ("GMKN",),
    "YN": ("YDEX",),
    "YNDX": ("YDEX",),
    "TN": ("TATN",),
    "OZ": ("OZON",),
    "AF": ("AFLT",),
    "AL": ("ALRS",),
    "CH": ("CHMF",),
    "NV": ("NVTK",),
    "PL": ("PLZL",),
    "TCSG": ("T",),
    "FIVE": ("X5",),
    "HHRU": ("HEAD",),
    "MM": ("IMOEX", "MOEX"),
    "IMOEXF": ("IMOEX", "MOEX"),
    "USDRUBF": ("SI",),
    "CNYRUBF": ("CR",),
    "EURRUBF": ("EU",),
    "GLDRUBF": ("GD", "GL"),
    "SBERP": ("SBER",),
    "TATNP": ("TATN",),
    "SNGSP": ("SNGS",),
    "RTKMP": ("RTKM",),
    "MTLRP": ("MTLR",),
}


def expand_news_ticker_tags(ticker: str) -> frozenset[str]:
    """Expand a futures contract or alias into canonical NewsHub ticker tags."""
    clean = str(ticker or "").upper().split("_")[0].strip()
    if not clean:
        return frozenset()
    tags: set[str] = {clean}
    if clean.endswith("PERPA") and len(clean) > 5:
        base = clean[:-5]
        tags.add(base)
        tags.update(_NEWS_TAG_SYNONYMS.get(base, ()))
        if base.endswith("USD") and len(base) > 3:
            tags.add(base[:-3])
    elif clean.endswith(("PERP", "USDF", "RUBF")) and len(clean) > 4:
        base = clean[:-4]
        tags.add(base)
        tags.update(_NEWS_TAG_SYNONYMS.get(base, ()))
    if len(clean) == 4 and clean[2] in _FORTS_MONTH_CODES and clean[3].isdigit():
        root = clean[:2]
        tags.add(root)
        tags.update(_NEWS_TAG_SYNONYMS.get(root, ()))
    tags.update(_NEWS_TAG_SYNONYMS.get(clean, ()))
    return frozenset(tags)


def cluster_matches_ticker(cluster_tickers: Sequence[str], ticker_filter: str) -> bool:
    """Return True if a cluster's tagged tickers match the requested contract/alias."""
    wanted = expand_news_ticker_tags(ticker_filter)
    if not wanted:
        return True
    return any(str(t).upper() in wanted for t in (cluster_tickers or ()))


def match_tickers(text: str) -> tuple[str, ...]:
    lowered = text.lower()
    found: list[str] = []
    for ticker, patterns in _ENTITY_PATTERNS:
        matched = False
        for pat in patterns:
            if isinstance(pat, re.Pattern):
                if pat.search(lowered):
                    matched = True
                    break
            elif pat in lowered:
                matched = True
                break
        if matched:
            found.append(ticker)
    return tuple(found)


_TV_DIGEST_URL_RE = re.compile(r"/tv/\d{2}/\d{2}/\d{4}/", re.IGNORECASE)
_HOURLY_ROUNDUP_RE = re.compile(r"главн[а-яё]*\s+(?:на|к)\s+\d{1,2}[:.]\d{2}", re.IGNORECASE)


def classify_news_item(
    *,
    title: str,
    summary: str = "",
    source: str = "",
    url: str = "",
    published_at: datetime | None = None,
    extra_tickers: Sequence[str] = (),
) -> NewsCluster:
    """Deterministically score, tag, and cluster a news item using 0 LLM tokens."""
    clean_title = " ".join(title.split()).strip()
    raw_clean_summary = " ".join(html.unescape(re.sub(r"<[^>]+>", " ", summary)).split())
    clean_summary = raw_clean_summary[:400]
    item_summary = raw_clean_summary[:800]
    combined = f"{clean_title} {clean_summary}".lower()
    ts = published_at or datetime.now(tz=UTC)
    if ts.tzinfo is None:
        ts = ts.replace(tzinfo=UTC)

    fp = normalize_headline_fingerprint(clean_title)
    init_source_urls = ((source, url.strip()),) if (source and is_safe_http_url(url)) else ()
    init_source_items = ((source.strip(), clean_title, item_summary),) if (source.strip() or clean_title) else ()
    if (
        any(nk in combined for nk in _NOISE_KEYWORDS)
        or _TV_DIGEST_URL_RE.search(url or "")
        or _HOURLY_ROUNDUP_RE.search(clean_title)
    ):
        return NewsCluster(
            cluster_id=fp,
            title=clean_title,
            summary=clean_summary,
            published_at=ts,
            category=NewsEventCategory.NOISE,
            sentiment="NEUTRAL",
            impact_score=0,
            tickers=(),
            sources=(source,) if source else (),
            url=url,
            source_urls=init_source_urls,
        )

    category = NewsEventCategory.GENERAL_MARKET
    base_score = 32
    is_geo_commentary = False
    is_routine_fx_fixing = False
    short_cat_boundary = {"spo", "ipo", "btc", "eth", "wti", "lng", "eia", "lme"}
    for cat, score, kws in _CATEGORY_RULES:
        matched_cat = any(
            (re.search(rf"(?<!\w){re.escape(kw)}(?!\w)", combined) is not None)
            if kw in short_cat_boundary
            else (kw in combined)
            for kw in kws
        )
        if matched_cat:
            if cat == NewsEventCategory.CBR_RATE_FX and not any(a in combined for a in _CBR_MARKET_ANCHORS):
                continue
            if cat == NewsEventCategory.GLOBAL_METALS and not any(a in combined for a in _GOLD_MARKET_ANCHORS):
                continue
            if cat == NewsEventCategory.ACCIDENT_OUTAGE and not any(a in combined for a in _INDUSTRIAL_OUTAGE_ANCHORS):
                continue
            if cat == NewsEventCategory.DIVIDENDS and not any(a in combined for a in _DIVIDEND_ANCHORS):
                continue
            if cat == NewsEventCategory.SANCTIONS_GEO and not any(a in combined for a in _SANCTIONS_ANCHORS):
                continue
            category = cat
            base_score = score
            break
    if category == NewsEventCategory.CBR_RATE_FX and any(
        p in combined for p in _ROUTINE_CBR_FX_FIXING_PHRASES
    ):
        base_score = 48
        is_routine_fx_fixing = True
    if category == NewsEventCategory.SANCTIONS_GEO and any(
        p in combined for p in _GEO_COMMENTARY_PHRASES
    ):
        category = NewsEventCategory.GENERAL_MARKET
        base_score = 32
        is_geo_commentary = True

    tickers = match_tickers(combined)
    # Prevent non-market "gold" (e.g. shipwreck treasure) from tagging GD
    if "GD" in tickers and not any(a in combined for a in _GOLD_MARKET_ANCHORS):
        tickers = tuple(t for t in tickers if t != "GD")
    # Prevent aviation "самолет" from tagging developer SMLT
    if "SMLT" in tickers and not any(a in combined for a in _SMLT_DEVELOPER_ANCHORS):
        tickers = tuple(t for t in tickers if t != "SMLT")
    # Prevent commodity/wealth USD mentions from tagging USD/RUB futures SI
    if "SI" in tickers and (
        any(p in combined for p in _SI_NON_FX_PHRASES)
        or not any(a in combined for a in _SI_FX_ANCHORS)
    ):
        tickers = tuple(t for t in tickers if t != "SI")
    # Prevent blue-chip CEO macro-economy commentary from falsely tagging company stock
    for ceo_ticker, (role_phrases, direct_pat, extra_anchors) in _CEO_TICKER_GUARDS.items():
        if ceo_ticker not in tickers:
            continue
        if any(a in combined for a in extra_anchors) or any(a in combined for a in _COMMON_CORP_ANCHORS):
            continue
        stripped = combined
        for role_phrase in role_phrases:
            stripped = stripped.replace(role_phrase, " ")
        if not re.search(direct_pat, stripped):
            tickers = tuple(t for t in tickers if t != ceo_ticker)

    if extra_tickers:
        merged_tickers: list[str] = list(tickers)
        for raw_t in extra_tickers:
            clean_t = str(raw_t or "").upper().strip()
            if (
                not clean_t
                or len(clean_t) > 8
                or not clean_t.isalnum()
                or clean_t.startswith(("RU000", "SU26", "SU29"))
            ):
                continue
            expanded = sorted(expand_news_ticker_tags(clean_t), key=lambda x: (len(x), x))
            for tag in expanded:
                if tag not in merged_tickers:
                    merged_tickers.append(tag)
        tickers = tuple(merged_tickers)

    if not tickers and any(p in combined for p in _OFF_MOEX_CRYPTO_PHRASES):
        category = NewsEventCategory.GENERAL_MARKET
        base_score = min(base_score, 34)
        is_geo_commentary = True

    has_financial_anchor = bool(tickers) or any(a in combined for a in _FINANCIAL_DOMAIN_ANCHORS)
    if not has_financial_anchor:
        return NewsCluster(
            cluster_id=fp,
            title=clean_title,
            summary=clean_summary,
            published_at=ts,
            category=NewsEventCategory.NOISE,
            sentiment="NEUTRAL",
            impact_score=0,
            tickers=(),
            sources=(source,) if source else (),
            url=url,
            source_urls=init_source_urls,
        )

    if tickers:
        base_score += 8
    src_lower = source.lower()
    if any(official in src_lower for official in _OFFICIAL_SOURCES):
        base_score += 6

    macro_pos = sum(1 for p in _MACRO_POSITIVE_PHRASES if p in combined)
    macro_neg = sum(1 for p in _MACRO_NEGATIVE_PHRASES if p in combined)
    pos = sum(
        1
        for w in _POSITIVE_WORDS
        if w in combined and not (macro_neg > 0 and w in _OVERRIDDEN_BY_MACRO_NEG)
    ) + macro_pos * 2
    neg = sum(
        1
        for w in _NEGATIVE_WORDS
        if w in combined and not (macro_pos > 0 and w in _OVERRIDDEN_BY_MACRO_POS)
    ) + macro_neg * 2
    if is_geo_commentary or is_routine_fx_fixing:
        sentiment = "NEUTRAL"
    elif pos > neg:
        sentiment = "POSITIVE"
    elif neg > pos:
        sentiment = "NEGATIVE"
    elif pos > 0 and neg > 0:
        sentiment = "MIXED"
    else:
        sentiment = "NEUTRAL"

    return NewsCluster(
        cluster_id=fp,
        title=clean_title,
        summary=clean_summary,
        published_at=ts,
        category=category,
        sentiment=sentiment,
        impact_score=min(100, max(0, base_score)),
        tickers=tickers,
        sources=(source,) if source else (),
        url=url,
        source_urls=init_source_urls,
        source_items=init_source_items,
    )


def merge_news_clusters(existing: NewsCluster, incoming: NewsCluster) -> NewsCluster:
    """Merge duplicate reports across sources and boost confidence/impact."""
    sources_list = list(existing.sources)
    for s in incoming.sources:
        if s and s not in sources_list:
            sources_list.append(s)
    tickers_list = list(existing.tickers)
    for t in incoming.tickers:
        if t not in tickers_list:
            tickers_list.append(t)
    merged_su: dict[str, str] = dict(_normalize_source_urls(existing.source_urls))
    if existing.sources and is_safe_http_url(existing.url) and existing.sources[0] not in merged_su:
        merged_su[existing.sources[0]] = existing.url.strip()
    for k, v in _normalize_source_urls(incoming.source_urls):
        if k not in merged_su:
            merged_su[k] = v
    if incoming.sources and is_safe_http_url(incoming.url) and incoming.sources[0] not in merged_su:
        merged_su[incoming.sources[0]] = incoming.url.strip()
    boost = 10 if len(sources_list) >= 2 and len(existing.sources) < 2 else 0
    return NewsCluster(
        cluster_id=existing.cluster_id,
        title=existing.title if len(existing.title) >= len(incoming.title) else incoming.title,
        summary=existing.summary if len(existing.summary) >= len(incoming.summary) else incoming.summary,
        published_at=min(existing.published_at, incoming.published_at),
        category=existing.category if existing.category != NewsEventCategory.GENERAL_MARKET else incoming.category,
        sentiment=existing.sentiment if existing.sentiment != "NEUTRAL" else incoming.sentiment,
        impact_score=min(100, max(existing.impact_score, incoming.impact_score) + boost),
        tickers=tuple(tickers_list),
        sources=tuple(sources_list),
        url=existing.url or incoming.url,
        source_urls=tuple(merged_su.items()),
        source_items=_merge_source_items(existing, incoming),
    )


def reclassify_stored_cluster(cluster: NewsCluster) -> NewsCluster:
    """Re-run deterministic classifier on a stored NewsCluster, preserving identity & multi-source boost."""
    reclassified = classify_news_item(
        title=cluster.title,
        summary=cluster.summary,
        source=" ".join(cluster.sources),
        url=cluster.url,
        published_at=cluster.published_at,
    )
    impact = reclassified.impact_score
    if len(cluster.sources) >= 2 and reclassified.category != NewsEventCategory.NOISE:
        impact = min(100, impact + 10)
    return NewsCluster(
        cluster_id=cluster.cluster_id,
        title=cluster.title,
        summary=cluster.summary,
        published_at=cluster.published_at,
        category=reclassified.category,
        sentiment=reclassified.sentiment,
        impact_score=impact,
        tickers=reclassified.tickers,
        sources=cluster.sources,
        url=cluster.url,
        source_urls=cluster.source_urls,
        source_items=cluster.source_items,
    )


TIER1_NEWS_SOURCES: frozenset[str] = frozenset(
    {
        "cbr",
        "цб",
        "tg_cbr",
        "interfax",
        "prime",
        "tass",
        "moex",
        "e-disclosure",
        "rbc",
        "ria",
        "fed",
        "cnbc_energy",
        "cnbc_tech",
        "cnbc_topnews",
        "tbank_pulse_news",
    }
)
TIER2_NEWS_SOURCES: frozenset[str] = frozenset(
    {
        "kommersant",
        "vedomostieco",
        "vedomostifin",
        "finam",
        "smartlab",
        "frankmedia",
        "oilprice",
        "naturalgasintel",
        "investing_comm_ru",
        "investing_comm_en",
        "investing_macro_ru",
        "yahoo_us_equities",
        "yahoo_metals",
        "investing_stocks_en",
        "investing_stocks_ru",
        "goldseek",
        "silverseek",
        "forklog",
        "cointelegraph",
        "cryptoslate",
        "decrypt",
        "investing_crypto_ru",
        "tg_markettwits",
        "tg_cbrstocks",
        "tg_headlinestraders",
        "tg_ifmarketnews",
        "tg_newsmartlab",
        "tg_tinvest",
        "tg_bcsexpress",
        "tg_alfainvest",
        "tg_sberinvest",
        "tg_finamalert",
        "tg_stocksi",
        "tg_oilcapital",
        "tg_decenter",
        "tg_cryptohd",
        "tg_oninvest",
    }
)
_DIGEST_REPRINT_MARKERS: tuple[str, ...] = (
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
    "главное на ",
    "главное к ",
    "выпуск новостей",
    "главные новости к ",
    "главные новости на ",
    "главное за час",
    "итоги торгов",
    "картина дня",
    "утренний обзор",
    "вечерний обзор",
    "напомним,",
    "напомним ",
    "ранее сообщалось",
    "по итогам прошлой недели",
    "here's what happened",
    "here’s what happened",
    "weekly wrap",
    "week ahead",
    "market wrap",
    "daily roundup",
    "price prediction",
    "bold prediction",
    "смелые прогнозы",
)


def has_tier1_source(sources: Sequence[str]) -> bool:
    """Return True when at least one primary Tier-1 wire/official source confirms the cluster."""
    return any((s or "").strip().lower() in TIER1_NEWS_SOURCES for s in sources)


def is_digest_or_reprint(title: str, summary: str = "", url: str = "") -> bool:
    """Return True when a title, summary, or URL looks like a digest, TV roundup, or reprint."""
    if _TV_DIGEST_URL_RE.search(url or ""):
        return True
    blob = " ".join(f"{title or ''} {summary or ''}".lower().split())
    return any(marker in blob for marker in _DIGEST_REPRINT_MARKERS) or bool(
        _HOURLY_ROUNDUP_RE.search(blob)
    )


_TARGETED_RETAIL_NOISE_MARKERS: tuple[str, ...] = (
    "кэшбэк",
    "промокод",
    "скидк",
    "розыгрыш",
    "ваканси",
    "тариф мобильн",
    "ювелирн украшен",
    "кольц",
    "серьг",
    "что произошло за неделю",
    "по итогам прошлой недели",
)

_TARGETED_MARKET_CONTEXT_WORDS: tuple[str, ...] = (
    "цен",
    "котировк",
    "фьючерс",
    "акци",
    "курс",
    "рынок",
    "рынк",
    "бирж",
    "торг",
    "доллар",
    "рубл",
    "ставк",
    "инфляц",
    "фрс",
    "цб",
    "опек",
    "запас",
    "отчет",
    "отчёт",
    "дивиденд",
    "санкц",
    "спрос",
    "предложен",
    "подешевел",
    "подорожал",
    "рост",
    "паден",
    "снижен",
    "коррекц",
    "price",
    "futures",
    "market",
    "rate",
    "yield",
    "dollar",
    "demand",
    "supply",
    "rally",
    "drop",
    "slump",
    "surge",
    "gold",
    "silver",
    "brent",
    "oil",
    "gas",
)


def is_news_relevant_deterministic(ticker: str, title: str, summary: str = "") -> bool:
    """Zero-token replacement for per-headline LLM gatekeeper calls."""
    cluster = classify_news_item(title=title, summary=summary)
    if cluster.category == NewsEventCategory.NOISE or cluster.impact_score < 45:
        return False
    if cluster.tickers and cluster_matches_ticker(cluster.tickers, ticker):
        return True
    return (
        cluster.category in {
            NewsEventCategory.CBR_RATE_FX,
            NewsEventCategory.SANCTIONS_GEO,
            NewsEventCategory.TAX_REGULATION,
        }
        and cluster.impact_score >= 70
    )


def is_targeted_search_news_relevant(ticker: str, title: str, summary: str = "") -> bool:
    """Relevance filter for Stage 2/3 targeted ticker/commodity internet search results."""
    clean_title = (title or "").strip()
    if not clean_title:
        return False
    combined = " ".join(f"{clean_title} {summary or ''}".lower().split())
    if any(nk in combined for nk in _NOISE_KEYWORDS) or _HOURLY_ROUNDUP_RE.search(clean_title):
        return False
    if any(marker in combined for marker in _TARGETED_RETAIL_NOISE_MARKERS):
        return False
    if is_news_relevant_deterministic(ticker, clean_title, summary):
        return True
    if not any(w in combined for w in _TARGETED_MARKET_CONTEXT_WORDS):
        return False
    matched_tickers = match_tickers(combined)
    if matched_tickers and cluster_matches_ticker(matched_tickers, ticker):
        return True
    clean_t = str(ticker or "").upper().split("_")[0].strip()
    base_tags = expand_news_ticker_tags(clean_t)
    if any(len(tag) >= 3 and tag.lower() in combined for tag in base_tags):
        return True
    if clean_t.startswith("SV"):
        return any(k in combined for k in ("серебр", "silver", "xag", "драгметалл"))
    if clean_t.startswith(("GD", "GL")):
        return any(k in combined for k in ("золот", "gold", "xau", "драгметалл"))
    if clean_t.startswith("PT"):
        return any(k in combined for k in ("платин", "platinum", "xpt"))
    if clean_t.startswith("PD"):
        return any(k in combined for k in ("паллади", "palladium", "xpd"))
    if clean_t.startswith(("BR", "BM")):
        return any(k in combined for k in ("нефт", "brent", "wti", "опек", "opec", "oil"))
    if clean_t.startswith("NG"):
        return any(k in combined for k in ("газ", "henry hub", "natural gas", "спг", "lng"))
    return False


def _fmt_pct_2(val: float) -> str:
    return "0.00%" if abs(val) < 0.005 else f"{val:+.2f}%"


def build_deterministic_signal_analysis(
    context: LlmSignalContext,
    *,
    reason: str = "budget_fallback",
) -> LlmAnalysisResult:
    """Deterministic Russian analysis card used when LLM budget is hit or API fails."""
    sig = context.signal_type.lower()
    if sig.endswith("_long") or context.trade_direction in {"вверх", "long", "up"}:
        bias = "LONG"
        action = "WATCH_CONFIRMATION"
    elif sig.endswith("_short") or context.trade_direction in {"вниз", "short", "down"}:
        bias = "SHORT"
        action = "WATCH_CONFIRMATION"
    else:
        bias = "NEUTRAL"
        action = "WAIT_CONFIRMATION"

    flow_parts: list[str] = []
    if context.price_change_pct is not None:
        flow_parts.append(f"импульс {_fmt_pct_2(context.price_change_pct)}")
    if context.volume_ratio is not None:
        flow_parts.append(f"объём {context.volume_ratio:.1f}x")
    if context.signed_delta_lots is not None:
        dl = context.signed_delta_lots
        flow_parts.append(f"дельта {'0' if abs(dl) < 0.5 else f'{dl:+.0f}'}")
    if context.orderbook_imbalance is not None:
        obi = context.orderbook_imbalance
        flow_parts.append(f"OBI {'0.00' if abs(obi) < 0.005 else f'{obi:+.2f}'}")

    catalyst = context.news_items[0].title if context.news_items else ""
    return LlmAnalysisResult(
        has_catalyst=bool(context.news_items),
        catalyst_summary=catalyst,
        reaction_type="TECHNICAL_FLOW" if not context.news_items else "NEWS_CATALYST",
        trade_bias=bias,
        suggested_action=action,
        risk_factor="",
        invalidation_level="",
        market_context_summary=context.market_regime or "",
        confidence_score=0.55,
        model_used=f"deterministic:{reason}",
        tokens_used=0,
        orderflow_interpretation=", ".join(flow_parts) if flow_parts else context.headline_ru,
    )
