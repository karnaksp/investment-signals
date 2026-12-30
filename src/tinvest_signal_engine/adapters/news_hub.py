"""Zero-bloat multi-source Russian financial NewsHub backed by bounded Redis ring-buffer."""

from __future__ import annotations

import contextlib
import html
import json
import logging
import os
import re
import ssl
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any
from zoneinfo import ZoneInfo

import httpx

from tinvest_signal_engine.adapters.xml_safety import parse_safe_xml_root
from tinvest_signal_engine.application.signal_llm import NewsProviderPort
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    are_similar_headlines,
    classify_news_item,
    expand_news_ticker_tags,
    merge_news_clusters,
    reclassify_stored_cluster,
)
from tinvest_signal_engine.domain.signal_llm import NewsArticle
from tinvest_signal_engine.domain.text_utils import truncate_text_ellipsis

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)
_MSK = ZoneInfo("Europe/Moscow")
_ATOM_NS = "{http://www.w3.org/2005/Atom}"


@dataclass(frozen=True, slots=True)
class NewsFeedSpec:
    """Verified news feed specification with route and parser kind."""

    name: str
    url: str
    use_proxy: bool = False
    kind: str = "rss"  # "rss" | "moex_json" | "tbank_pulse_json" | "telegram_public"


# Verified HTTP 200 Russian & international trading news feeds (2026-12-20 live VM check).
DEFAULT_NEWS_FEEDS: tuple[NewsFeedSpec, ...] = (
    # Russian primary & financial wires (direct)
    NewsFeedSpec("Prime", "https://1prime.ru/export/rss2/index.xml"),
    NewsFeedSpec("Interfax", "https://www.interfax.ru/rss.asp"),
    NewsFeedSpec("TASS", "https://tass.ru/rss/v2.xml"),
    NewsFeedSpec("RBC", "https://rssexport.rbc.ru/rbcnews/news/30/full.rss"),
    NewsFeedSpec("RIA", "https://ria.ru/export/rss2/archive/index.xml"),
    NewsFeedSpec("MOEX", "https://iss.moex.com/iss/sitenews.json?iss.meta=off&start=0", kind="moex_json"),
    NewsFeedSpec("CBR", "https://www.cbr.ru/rss/eventrss"),
    NewsFeedSpec("Kommersant", "https://www.kommersant.ru/RSS/section-economics.xml"),
    NewsFeedSpec("Finam", "https://www.finam.ru/analysis/conews/rsspoint/"),
    NewsFeedSpec("VedomostiEco", "https://www.vedomosti.ru/rss/rubric/economics.xml"),
    NewsFeedSpec("VedomostiFin", "https://www.vedomosti.ru/rss/rubric/finance.xml"),
    NewsFeedSpec("SmartLab", "https://smart-lab.ru/news/rss/"),
    NewsFeedSpec("FrankMedia", "https://frankmedia.ru/feed"),
    # International oil / gas / metals / macro (via proxy)
    NewsFeedSpec("Fed", "https://www.federalreserve.gov/feeds/press_monetary.xml", use_proxy=True),
    NewsFeedSpec("CNBC_Energy", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19836768", use_proxy=True),
    NewsFeedSpec("OilPrice", "https://oilprice.com/rss/main", use_proxy=True),
    NewsFeedSpec("NaturalGasIntel", "https://naturalgasintel.com/feed/", use_proxy=True),
    NewsFeedSpec("Investing_Comm_RU", "https://ru.investing.com/rss/news_11.rss", use_proxy=True),
    NewsFeedSpec("Investing_Comm_EN", "https://www.investing.com/rss/news_11.rss", use_proxy=True),
    NewsFeedSpec("Investing_Macro_RU", "https://ru.investing.com/rss/news_14.rss", use_proxy=True),
    # US equities & tech (MOEX US stock perpetuals: NVDAperpA, AMDperpA, NFLXperpA, INTCperpA, NBISperpA, TSLAperpA, etc.)
    NewsFeedSpec("CNBC_Tech", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=19854910", use_proxy=True),
    NewsFeedSpec("CNBC_TopNews", "https://search.cnbc.com/rs/search/combinedcms/view.xml?partnerId=wrss01&id=100003114", use_proxy=True),
    NewsFeedSpec(
        "Yahoo_US_Equities",
        "https://feeds.finance.yahoo.com/rss/2.0/headline?s=NVDA,AMD,NFLX,INTC,NBIS,TSLA,AAPL,AMZN,GOOGL,MSTR,COIN,MU,HOOD&region=US&lang=en-US",
        use_proxy=True,
    ),
    NewsFeedSpec("Investing_Stocks_EN", "https://www.investing.com/rss/news_25.rss", use_proxy=True),
    NewsFeedSpec("Investing_Stocks_RU", "https://ru.investing.com/rss/news_25.rss", use_proxy=True),
    # Precious metals (gold, silver, platinum, palladium — verified HTTP 200 via proxy)
    NewsFeedSpec(
        "Yahoo_Metals",
        "https://feeds.finance.yahoo.com/rss/2.0/headline?s=GC=F,SI=F,PL=F,PA=F,GLD,SLV&region=US&lang=en-US",
        use_proxy=True,
    ),
    NewsFeedSpec("GoldSeek", "https://goldseek.com/rss.xml", use_proxy=True),
    NewsFeedSpec("SilverSeek", "https://silverseek.com/rss.xml", use_proxy=True),
    # Crypto (via proxy)
    NewsFeedSpec("ForkLog", "https://forklog.com/feed", use_proxy=True),
    NewsFeedSpec("CoinTelegraph", "https://cointelegraph.com/rss", use_proxy=True),
    # CryptoSlate /feed/ returns HTTP 403 Cloudflare challenge; replaced with verified HTTP 200 RSS feed Decrypt.
    NewsFeedSpec("Decrypt", "https://decrypt.co/feed", use_proxy=True),
    NewsFeedSpec("Investing_Crypto_RU", "https://ru.investing.com/rss/news_301.rss", use_proxy=True),
    # T-Bank Pulse official news bot (direct JSON API, structured MOEX/FORTS tickers)
    NewsFeedSpec(
        "TBank_Pulse_News",
        "https://www.tbank.ru/api/invest-gw/social/v1/profile/255c9724-1c4e-4df4-b33b-5508d7a94f03/post?limit=20&appName=invest&platform=web",
        use_proxy=False,
        kind="tbank_pulse_json",
    ),
    # Public Telegram official / trader / broker / sector channels (via proxy, no API key)
    NewsFeedSpec("TG_CBR", "https://t.me/s/centralbank_russia", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_MarketTwits", "https://t.me/s/markettwits", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_CBRStocks", "https://t.me/s/cbrstocks", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_HeadlinesTraders", "https://t.me/s/headlines_for_traders", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_IFMarketNews", "https://t.me/s/if_market_news", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_NewSmartLab", "https://t.me/s/newssmartlab", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_TInvest", "https://t.me/s/tb_invest_official", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_BCSExpress", "https://t.me/s/bcs_express", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_AlfaInvest", "https://t.me/s/alfa_investments", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_SberInvest", "https://t.me/s/sberinvestments", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_FinamAlert", "https://t.me/s/finamalert", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_Stocksi", "https://t.me/s/stocksi", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_OilCapital", "https://t.me/s/oil_capital", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_DeCenter", "https://t.me/s/DeCenter", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_CryptoHD", "https://t.me/s/crypto_hd", use_proxy=True, kind="telegram_public"),
    NewsFeedSpec("TG_Oninvest", "https://t.me/s/oninvest_media", use_proxy=True, kind="telegram_public"),
)

KEY_CLUSTERS_ZSET = "news:clusters:zset"
KEY_CLUSTER_HASH = "news:clusters:data"
KEY_FEED_HEALTH = "news:feeds:health"
KEY_BREAKING_SENT = "news:breaking:sent"
KEY_NEWS_SPEED = "news:speed:stats:v1"
KEY_MACRO_BOT_EVENTS = "macro_bot:events:recent"
NEWS_SPEED_TTL_SECONDS = 14 * 86_400
MAX_CLUSTERS = 1200
CLUSTER_TTL_SECONDS = 86_400  # 24h
DEFAULT_NEWS_MAX_AGE_HOURS = 72.0
_MAX_FUTURE_SKEW = timedelta(minutes=15)
TICKER_LIST_MAX = 10
TICKER_TTL_SECONDS = 43_200  # 12h


_GLOBAL_MACRO_KEYWORDS: tuple[str, ...] = (
    "fomc",
    "фрс",
    "федрезерв",
    "federal reserve",
    "fed minutes",
    "fed december",
    "fed's",
    "минутки",
    "протоколы fomc",
    "протоколы фрс",
    "powell",
    "пауэлл",
    "инфляция сша",
    "us cpi",
    "nonfarm",
    "nfp",
    "ставка фрс",
    "dxy",
    "treasury yield",
)


def _ticker_asset_family_match(clean_ticker: str, title: str, summary: str, category: str = "") -> bool:
    """Match macro/commodity news clusters when direct ticker tags are absent."""
    t_up = (clean_ticker or "").upper().strip()
    blob = f"{title} {summary}".lower()
    cat = (category or "").upper()
    has_global_macro = any(k in blob for k in _GLOBAL_MACRO_KEYWORDS)
    if t_up in {"SILV", "SILVER"} or t_up.startswith("SV"):
        return has_global_macro or any(k in blob for k in ("серебр", "silver", "xag", "драгметалл"))
    if t_up in {"GOLD", "GL"} or t_up.startswith(("GD", "GL")) or t_up in {"PLZL", "UGLD", "SELG"}:
        return has_global_macro or any(k in blob for k in ("золот", "gold", "xau", "драгметалл"))
    if t_up in {"PLAT"} or t_up.startswith("PT"):
        return has_global_macro or any(k in blob for k in ("платин", "platinum", "xpt"))
    if t_up in {"PALL"} or t_up.startswith("PD") or t_up == "GMKN":
        return has_global_macro or any(k in blob for k in ("паллади", "palladium", "xpd", "никел", "металл"))
    if t_up in {"BRENT"} or t_up.startswith(("BR", "BM")) or t_up in {"LKOH", "ROSN", "TATN", "TATNP", "SIBN"}:
        return any(k in blob for k in ("нефт", "brent", "wti", "опек", "opec", "crude oil"))
    if t_up == "NG" or t_up.startswith("NG") or t_up in {"NVTK", "GAZP"}:
        return any(k in blob for k in ("henry hub", "natural gas", "природн газ", "спг", "lng", "запасы газа"))
    if t_up in {"IMOEX", "RTS"} or t_up.startswith(("SI", "CR", "EU", "ED", "RI", "MX", "MM")):
        return has_global_macro or cat in {NewsEventCategory.CBR_RATE_FX.value, NewsEventCategory.SANCTIONS_GEO.value}
    if t_up.startswith(("BTC", "ETH", "SOL", "XRP", "TRX")):
        coin_map = {
            "BTC": ("биткоин", "bitcoin", "btc"),
            "ETH": ("эфир", "ethereum", "eth"),
            "SOL": ("солан", "solana", "sol"),
            "XRP": ("ripple", "xrp"),
            "TRX": ("tron", "trx"),
        }
        kws = coin_map.get(t_up[:3], ())
        return cat == NewsEventCategory.CRYPTO.value and any(k in blob for k in kws)
    return False


class RedisNewsHubStore(NewsProviderPort):
    """Stores deduplicated news clusters in a bounded Redis ring-buffer (< 5 MB)."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def upsert_cluster(self, cluster: NewsCluster) -> NewsCluster:
        if cluster.category == NewsEventCategory.NOISE:
            return cluster
        incoming_source = cluster.sources[0] if cluster.sources else ""
        incoming_pub = cluster.published_at
        merged_from: NewsCluster | None = None
        raw_existing = self._client.hget(KEY_CLUSTER_HASH, cluster.cluster_id)
        if raw_existing:
            try:
                text = (
                    raw_existing.decode("utf-8")
                    if isinstance(raw_existing, (bytes, bytearray))
                    else str(raw_existing)
                )
                existing = NewsCluster.from_dict(json.loads(text))
                merged_from = existing
                cluster = merge_news_clusters(existing, cluster)
            except Exception as exc:
                logger.debug("Failed merging existing news cluster: %s", exc)
        else:
            try:
                recent = self.recent_clusters(limit=80, min_impact=0)
            except Exception:
                recent = ()
            for cand in recent:
                age_diff = abs((cluster.published_at - cand.published_at).total_seconds())
                if age_diff > 36 * 3600:
                    continue
                if are_similar_headlines(
                    cand.title,
                    cluster.title,
                    tickers_a=cand.tickers,
                    tickers_b=cluster.tickers,
                ):
                    merged_from = cand
                    cluster = merge_news_clusters(cand, cluster)
                    break

        self._record_speed_stat(merged_from, incoming_source, incoming_pub)

        score = cluster.published_at.timestamp()
        encoded = json.dumps(cluster.to_dict(), ensure_ascii=False)
        pipe = self._client.pipeline()
        pipe.hset(KEY_CLUSTER_HASH, cluster.cluster_id, encoded)
        pipe.zadd(KEY_CLUSTERS_ZSET, {cluster.cluster_id: score})
        pipe.expire(KEY_CLUSTERS_ZSET, CLUSTER_TTL_SECONDS)
        pipe.expire(KEY_CLUSTER_HASH, CLUSTER_TTL_SECONDS)
        for ticker in cluster.tickers:
            tkey = f"news:ticker:{ticker}"
            pipe.zadd(tkey, {cluster.cluster_id: score})
            pipe.zremrangebyrank(tkey, 0, -(TICKER_LIST_MAX + 1))
            pipe.expire(tkey, TICKER_TTL_SECONDS)
        pipe.execute()
        self._trim_ring_buffer()
        return cluster

    def _trim_ring_buffer(self) -> None:
        total = int(self._client.zcard(KEY_CLUSTERS_ZSET) or 0)
        if total <= MAX_CLUSTERS:
            return
        overflow = self._client.zrange(KEY_CLUSTERS_ZSET, 0, total - MAX_CLUSTERS - 1)
        if overflow:
            pipe = self._client.pipeline()
            pipe.zrem(KEY_CLUSTERS_ZSET, *overflow)
            pipe.hdel(KEY_CLUSTER_HASH, *overflow)
            pipe.execute()

    def recent_clusters(
        self,
        *,
        limit: int = 20,
        min_impact: int = 0,
        max_age_hours: float | None = DEFAULT_NEWS_MAX_AGE_HOURS,
    ) -> tuple[NewsCluster, ...]:
        now_utc = datetime.now(tz=UTC)
        out: list[NewsCluster] = []
        batch_size = max(limit * 2, 60)
        offset = 0
        max_scan = max(batch_size, 400)
        while offset < max_scan and len(out) < limit:
            ids = self._client.zrevrange(KEY_CLUSTERS_ZSET, offset, offset + batch_size - 1) or []
            if not ids:
                break
            raw_values = self._client.hmget(KEY_CLUSTER_HASH, ids) or []
            too_old = False
            for raw in raw_values:
                if not raw:
                    continue
                try:
                    text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                    cluster = NewsCluster.from_dict(json.loads(text))
                    if max_age_hours is not None:
                        pub_utc = (
                            cluster.published_at.replace(tzinfo=UTC)
                            if cluster.published_at.tzinfo is None
                            else cluster.published_at.astimezone(UTC)
                        )
                        if (now_utc - pub_utc).total_seconds() > max_age_hours * 3600.0:
                            too_old = True
                            continue
                    if cluster.impact_score >= min_impact:
                        out.append(cluster)
                        if len(out) >= limit:
                            break
                except Exception as exc:
                    logger.debug("Skipping malformed stored news cluster: %s", exc)
                    continue
            if len(ids) < batch_size or too_old:
                break
            offset += batch_size
        return tuple(out)

    def get_recent_news(
        self,
        ticker: str,
        *,
        max_age_hours: int = 4,
        limit: int = 5,
        payload: dict[str, Any] | None = None,
    ) -> tuple[NewsArticle, ...]:
        del payload
        from tinvest_signal_engine.domain.futures_expiration import (
            _TICKER_RESOLVE_ALIASES,
        )

        clean = (ticker or "").upper().split("_")[0].strip()
        if not clean:
            return ()
        raw_keys: list[str] = [clean]
        alias = _TICKER_RESOLVE_ALIASES.get(clean)
        if alias:
            raw_keys.append(alias)
        raw_keys.extend(sorted(expand_news_ticker_tags(clean)))
        if len(clean) >= 4:
            root = clean[:2]
            raw_keys.append(root)
            if root == "BM":
                raw_keys.append("BR")
            elif root == "BR":
                raw_keys.append("BM")
        elif clean == "BM":
            raw_keys.append("BR")
        elif clean == "BR":
            raw_keys.append("BM")
        keys = list(dict.fromkeys(raw_keys))
        min_ts = time.time() - (max_age_hours * 3600)
        candidate_ids: list[Any] = []
        for k in keys:
            ids = self._client.zrevrangebyscore(
                f"news:ticker:{k}", "+inf", min_ts, start=0, num=limit
            ) or []
            candidate_ids.extend(ids)
        seen_ids: set[Any] = set()
        unique_ids = [i for i in candidate_ids if not (i in seen_ids or seen_ids.add(i))][:limit]
        articles: list[NewsArticle] = []
        seen_titles: set[str] = set()
        if unique_ids:
            raw_values = self._client.hmget(KEY_CLUSTER_HASH, unique_ids) or []
            for raw in raw_values:
                if not raw:
                    continue
                try:
                    text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                    c = NewsCluster.from_dict(json.loads(text))
                    t_norm = " ".join(c.title.lower().split())
                    if t_norm in seen_titles:
                        continue
                    seen_titles.add(t_norm)
                    articles.append(
                        NewsArticle(
                            title=c.title,
                            summary=c.summary,
                            source=", ".join(c.sources),
                            url=c.url,
                            published_at=c.published_at.isoformat(),
                            ticker=clean,
                            source_urls=c.source_urls,
                        )
                    )
                except Exception as exc:
                    logger.debug("Skipping malformed news article cluster: %s", exc)
                    continue

        if len(articles) < limit:
            articles.extend(
                self._load_macro_bot_events(
                    clean,
                    max_age_hours=max_age_hours,
                    limit=limit - len(articles),
                    seen_titles=seen_titles,
                )
            )

        if len(articles) < limit:
            try:
                fallback_clusters = self.recent_clusters(
                    limit=40,
                    min_impact=50,
                    max_age_hours=float(max_age_hours),
                )
            except Exception as exc:
                logger.debug("Skipping NewsHub asset-family fallback scan: %s", exc)
                fallback_clusters = ()
            for c in fallback_clusters:
                if len(articles) >= limit:
                    break
                cat_str = str(getattr(c.category, "value", c.category))
                if cat_str in {NewsEventCategory.CBR_RATE_FX.value, NewsEventCategory.SANCTIONS_GEO.value} and c.impact_score < 65:
                    continue
                if not _ticker_asset_family_match(clean, c.title, c.summary, cat_str):
                    continue
                t_norm = " ".join(c.title.lower().split())
                if t_norm in seen_titles:
                    continue
                seen_titles.add(t_norm)
                articles.append(
                    NewsArticle(
                        title=c.title,
                        summary=c.summary,
                        source=", ".join(c.sources),
                        url=c.url,
                        published_at=c.published_at.isoformat(),
                        ticker=clean,
                        source_urls=c.source_urls,
                    )
                )

        return tuple(articles[:limit])

    def _load_macro_bot_events(
        self,
        clean_ticker: str,
        *,
        max_age_hours: int,
        limit: int,
        seen_titles: set[str],
    ) -> list[NewsArticle]:
        """Read optional macro-alert bridge list published by external macro bot into Redis."""
        if limit <= 0:
            return []
        try:
            raw_macro = self._client.get(KEY_MACRO_BOT_EVENTS)
        except Exception as exc:
            logger.debug("Macro bot Redis bridge read failed: %s", exc)
            return []
        if not raw_macro:
            return []
        try:
            text = raw_macro.decode("utf-8") if isinstance(raw_macro, (bytes, bytearray)) else str(raw_macro)
            rows = json.loads(text)
        except Exception as exc:
            logger.debug("Malformed macro bot Redis bridge payload: %s", exc)
            return []
        if not isinstance(rows, list):
            return []
        cutoff_ts = time.time() - (max_age_hours * 3600)
        matched: list[NewsArticle] = []
        for row in rows:
            if not isinstance(row, dict) or len(matched) >= limit:
                break
            title = str(row.get("title") or "").strip()
            summary = str(row.get("summary") or "").strip()
            if not title:
                continue
            pub_raw = str(row.get("published_at") or "").strip()
            if pub_raw:
                try:
                    dt_pub = datetime.fromisoformat(pub_raw.replace("Z", "+00:00"))
                    if dt_pub.tzinfo is None:
                        dt_pub = dt_pub.replace(tzinfo=UTC)
                    if dt_pub.timestamp() < cutoff_ts:
                        continue
                except ValueError:
                    pass
            raw_tags = row.get("tags") or row.get("tickers") or ()
            tag_set = {str(t).upper().strip() for t in raw_tags if str(t).strip()} if isinstance(raw_tags, (list, tuple)) else set()
            cat_val = str(row.get("category") or "")
            if clean_ticker not in tag_set and not _ticker_asset_family_match(clean_ticker, title, summary, cat_val):
                continue
            t_norm = " ".join(title.lower().split())
            if t_norm in seen_titles:
                continue
            seen_titles.add(t_norm)
            url = str(row.get("url") or "").strip()
            source = str(row.get("source") or "Макро-бот").strip()
            src_urls = ((source, url),) if url.startswith(("https://", "http://")) else ()
            matched.append(
                NewsArticle(
                    title=title,
                    summary=summary,
                    source=source,
                    url=url,
                    published_at=pub_raw,
                    ticker=clean_ticker,
                    source_urls=src_urls,
                )
            )
        return matched

    def reclassify_buffer(self, *, dry_run: bool = False) -> dict[str, int]:
        """Re-run deterministic classifier over stored RSS clusters and sync ticker indexes."""
        ids = self._client.zrevrange(KEY_CLUSTERS_ZSET, 0, -1) or []
        if not ids:
            return {"scanned": 0, "updated": 0, "dropped_noise": 0, "unchanged": 0}
        raw_values = self._client.hmget(KEY_CLUSTER_HASH, ids) or []
        scanned = 0
        updated = 0
        dropped_noise = 0
        unchanged = 0
        pipe = None if dry_run else self._client.pipeline()
        has_ops = False

        for raw in raw_values:
            if not raw:
                continue
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                cluster = NewsCluster.from_dict(json.loads(text))
            except Exception as exc:
                logger.debug("Skipping malformed cluster during reclassify: %s", exc)
                continue
            scanned += 1
            rebuilt = reclassify_stored_cluster(cluster)
            cid = cluster.cluster_id
            if rebuilt.category == NewsEventCategory.NOISE:
                dropped_noise += 1
                if pipe is not None:
                    pipe.zrem(KEY_CLUSTERS_ZSET, cid)
                    pipe.hdel(KEY_CLUSTER_HASH, cid)
                    for t in cluster.tickers:
                        pipe.zrem(f"news:ticker:{t}", cid)
                    has_ops = True
                continue
            if (
                rebuilt.category,
                rebuilt.sentiment,
                rebuilt.impact_score,
                rebuilt.tickers,
            ) != (
                cluster.category,
                cluster.sentiment,
                cluster.impact_score,
                cluster.tickers,
            ):
                updated += 1
                if pipe is not None:
                    encoded = json.dumps(rebuilt.to_dict(), ensure_ascii=False)
                    pipe.hset(KEY_CLUSTER_HASH, cid, encoded)
                    old_set = set(cluster.tickers)
                    new_set = set(rebuilt.tickers)
                    for t in old_set - new_set:
                        pipe.zrem(f"news:ticker:{t}", cid)
                    score = rebuilt.published_at.timestamp()
                    for t in new_set - old_set:
                        tkey = f"news:ticker:{t}"
                        pipe.zadd(tkey, {cid: score})
                        pipe.zremrangebyrank(tkey, 0, -(TICKER_LIST_MAX + 1))
                        pipe.expire(tkey, TICKER_TTL_SECONDS)
                    has_ops = True
                continue
            unchanged += 1

        if pipe is not None and has_ops:
            pipe.execute()
        return {
            "scanned": scanned,
            "updated": updated,
            "dropped_noise": dropped_noise,
            "unchanged": unchanged,
        }

    def save_feed_health(self, status: dict[str, str]) -> None:
        self._client.set(KEY_FEED_HEALTH, json.dumps(status, ensure_ascii=False), ex=3600)

    def _record_speed_stat(
        self,
        existing: NewsCluster | None,
        incoming_source: str,
        incoming_pub: datetime,
    ) -> None:
        """Update per-source speed leaderboard on new cluster or cross-source merge (fail-open)."""
        if not incoming_source:
            return
        try:
            from tinvest_signal_engine.domain.news_speed import (
                compute_merge_speed_delta,
            )

            if existing is None:
                raw = self._client.hget(KEY_NEWS_SPEED, incoming_source)
                rec = self._decode_speed_rec(raw)
                rec["solo_first"] = rec.get("solo_first", 0) + 1
                self._client.hset(KEY_NEWS_SPEED, incoming_source, json.dumps(rec))
                self._client.expire(KEY_NEWS_SPEED, NEWS_SPEED_TTL_SECONDS)
                return

            delta = compute_merge_speed_delta(
                existing.sources,
                existing.published_at,
                incoming_source,
                incoming_pub,
            )
            if delta is None:
                return
            winner, loser, lag_sec = delta
            w_rec = self._decode_speed_rec(self._client.hget(KEY_NEWS_SPEED, winner))
            l_rec = self._decode_speed_rec(self._client.hget(KEY_NEWS_SPEED, loser))
            w_rec["wins"] = w_rec.get("wins", 0) + 1
            l_rec["losses"] = l_rec.get("losses", 0) + 1
            l_rec["lag_sum_sec"] = round(float(l_rec.get("lag_sum_sec", 0.0)) + lag_sec, 1)
            l_rec["lag_count"] = l_rec.get("lag_count", 0) + 1
            pipe = self._client.pipeline()
            pipe.hset(KEY_NEWS_SPEED, winner, json.dumps(w_rec))
            pipe.hset(KEY_NEWS_SPEED, loser, json.dumps(l_rec))
            pipe.expire(KEY_NEWS_SPEED, NEWS_SPEED_TTL_SECONDS)
            pipe.execute()
        except Exception as exc:
            logger.debug("Speed stat update skipped: %s", exc)

    @staticmethod
    def _decode_speed_rec(raw: Any) -> dict[str, Any]:
        if not raw:
            return {"wins": 0, "losses": 0, "solo_first": 0, "lag_sum_sec": 0.0, "lag_count": 0}
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            if isinstance(data, dict):
                return data
        except Exception as exc:
            logger.debug("Ignored recoverable error: %s", type(exc).__name__)
        return {"wins": 0, "losses": 0, "solo_first": 0, "lag_sum_sec": 0.0, "lag_count": 0}

    def load_speed_stats(self) -> dict[str, dict[str, float]]:
        try:
            raw_map = self._client.hgetall(KEY_NEWS_SPEED) or {}
        except Exception:
            return {}
        out: dict[str, dict[str, float]] = {}
        for k, v in raw_map.items():
            name = k.decode("utf-8") if isinstance(k, (bytes, bytearray)) else str(k)
            rec = self._decode_speed_rec(v)
            out[name] = {
                "wins": float(rec.get("wins") or 0),
                "losses": float(rec.get("losses") or 0),
                "solo_first": float(rec.get("solo_first") or 0),
                "lag_sum_sec": float(rec.get("lag_sum_sec") or 0.0),
                "lag_count": float(rec.get("lag_count") or 0),
            }
        return out

    def load_feed_health(self) -> dict[str, str]:
        raw = self._client.get(KEY_FEED_HEALTH)
        if not raw:
            return {}
        try:
            text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
            data = json.loads(text)
            return {str(k): str(v) for k, v in data.items()} if isinstance(data, dict) else {}
        except Exception:
            return {}


_TG_DIV_TOKEN_RE = re.compile(r"<(/?)div\b[^>]*>", re.IGNORECASE)


def _extract_tg_message_inner_html(block: str) -> str:
    """Extract inner HTML of ``tgme_widget_message_text`` tracking nested ``<div>`` tags."""
    open_m = re.search(r'<div class="tgme_widget_message_text[^"]*"[^>]*>', block)
    if not open_m:
        return ""
    start = open_m.end()
    depth = 1
    for tok in _TG_DIV_TOKEN_RE.finditer(block, start):
        if tok.group(1):
            depth -= 1
            if depth == 0:
                return block[start : tok.start()]
        else:
            depth += 1
    return block[start:]


class MultiSourceNewsPoller:
    """Polls verified RU & global RSS/Atom/JSON feeds with dual routing and circuit breakers."""

    def __init__(
        self,
        *,
        store: RedisNewsHubStore,
        feeds: Sequence[NewsFeedSpec | tuple[str, str]] = DEFAULT_NEWS_FEEDS,
        timeout_seconds: float = 6.0,
        failure_backoff_seconds: float = 180.0,
        max_age_hours: float = DEFAULT_NEWS_MAX_AGE_HOURS,
        client: httpx.Client | None = None,
        proxy_url: str | None = None,
        max_workers: int = 8,
    ) -> None:
        self._store = store
        self._feeds: tuple[NewsFeedSpec, ...] = tuple(
            f if isinstance(f, NewsFeedSpec) else NewsFeedSpec(name=f[0], url=f[1])
            for f in feeds
        )
        self._backoff = failure_backoff_seconds
        self._max_age_hours = float(max_age_hours)
        self._max_workers = max(1, int(max_workers))
        self._owns_client = client is None
        if client is not None:
            self._direct_client = client
            self._proxy_client = client
        else:
            ssl_ctx = ssl.create_default_context()
            timeout = httpx.Timeout(timeout_seconds, connect=min(timeout_seconds, 5.0))
            headers = {"User-Agent": "Mozilla/5.0"}
            self._direct_client = httpx.Client(
                timeout=timeout,
                headers=headers,
                follow_redirects=True,
                trust_env=False,
                verify=ssl_ctx,
            )
            resolved_proxy = (
                proxy_url
                or os.getenv("HTTPS_PROXY")
                or os.getenv("GEMINI_HTTPS_PROXY")
                or ""
            ).strip()
            self._proxy_client = (
                httpx.Client(
                    timeout=httpx.Timeout(max(timeout_seconds, 12.0), connect=6.0),
                    headers=headers,
                    follow_redirects=True,
                    proxy=resolved_proxy,
                )
                if resolved_proxy
                else self._direct_client
            )
        self._proxy_sem = threading.Semaphore(4)
        self._etags: dict[str, str] = {}
        self._last_modified: dict[str, str] = {}
        self._skip_until: dict[str, float] = {}
        self._failures: dict[str, int] = {}

    def close(self) -> None:
        if not self._owns_client:
            return
        with contextlib.suppress(Exception):
            self._direct_client.close()
        if self._proxy_client is not self._direct_client:
            with contextlib.suppress(Exception):
                self._proxy_client.close()

    def _fetch_one(self, spec: NewsFeedSpec) -> tuple[NewsFeedSpec, httpx.Response | None, Exception | None]:
        headers: dict[str, str] = {}
        if spec.name in self._etags:
            headers["If-None-Match"] = self._etags[spec.name]
        if spec.name in self._last_modified:
            headers["If-Modified-Since"] = self._last_modified[spec.name]
        client = self._proxy_client if spec.use_proxy else self._direct_client
        guard = self._proxy_sem if spec.use_proxy else contextlib.nullcontext()
        transient = (
            httpx.ReadError,
            httpx.RemoteProtocolError,
            httpx.ConnectError,
            httpx.ConnectTimeout,
        )
        for attempt in range(2):
            try:
                with guard:
                    return spec, client.get(spec.url, headers=headers), None
            except transient as exc:
                if attempt == 0:
                    time.sleep(0.4)
                    continue
                return spec, None, exc
            except Exception as exc:
                return spec, None, exc
        return spec, None, RuntimeError("unreachable")

    def poll_once(self) -> tuple[NewsCluster, ...]:
        now_mono = time.monotonic()
        health: dict[str, str] = {}
        high_impact: list[NewsCluster] = []
        active: list[NewsFeedSpec] = []

        for spec in self._feeds:
            if now_mono < self._skip_until.get(spec.name, 0.0):
                health[spec.name] = "backoff"
            else:
                active.append(spec)

        if self._owns_client and len(active) > 1 and self._max_workers > 1:
            with ThreadPoolExecutor(max_workers=min(self._max_workers, len(active))) as pool:
                fetched = list(pool.map(self._fetch_one, active))
        else:
            fetched = [self._fetch_one(spec) for spec in active]

        for spec, resp, err in fetched:
            name = spec.name
            if err is not None or resp is None:
                fails = self._failures.get(name, 0) + 1
                self._failures[name] = fails
                delay = min(1800.0, self._backoff * (2 ** min(fails - 1, 3)))
                self._skip_until[name] = now_mono + delay
                health[name] = f"err:{type(err).__name__ if err else 'Empty'}"
                continue
            if resp.status_code == 304:
                health[name] = "ok_304"
                self._failures.pop(name, None)
                continue
            if resp.status_code != 200:
                fails = self._failures.get(name, 0) + 1
                self._failures[name] = fails
                delay = min(1800.0, self._backoff * (2 ** min(fails - 1, 3)))
                self._skip_until[name] = now_mono + delay
                health[name] = f"err:HTTP{resp.status_code}"
                continue
            try:
                if spec.kind == "moex_json":
                    clusters = self._parse_moex_json(name, resp.content)
                elif spec.kind == "tbank_pulse_json":
                    clusters = self._parse_tbank_pulse_json(name, resp.content)
                elif spec.kind == "telegram_public":
                    clusters = self._parse_telegram_public(name, resp.content)
                else:
                    clusters = self._parse_feed(name, resp.content)
                # Update HTTP cache validators ONLY after parsing succeeds.
                if resp.headers.get("ETag"):
                    self._etags[name] = resp.headers["ETag"]
                if resp.headers.get("Last-Modified"):
                    self._last_modified[name] = resp.headers["Last-Modified"]
                self._failures.pop(name, None)
                self._skip_until.pop(name, None)
                health[name] = f"ok:{len(clusters)}"
            except Exception as exc:
                fails = self._failures.get(name, 0) + 1
                self._failures[name] = fails
                delay = min(1800.0, self._backoff * (2 ** min(fails - 1, 3)))
                self._skip_until[name] = now_mono + delay
                health[name] = f"err:{type(exc).__name__}"
                logger.debug("News feed %s error: %s", name, exc)
                continue
            for cluster in clusters:
                try:
                    merged = self._store.upsert_cluster(cluster)
                    if merged.impact_score >= 80:
                        high_impact.append(merged)
                except Exception as exc:
                    logger.warning("NewsHub store upsert failed for %s: %s", name, type(exc).__name__)
                    break

        self._store.save_feed_health(health)
        return tuple(high_impact)

    def _parse_moex_json(
        self,
        source: str,
        content: bytes,
        *,
        now: datetime | None = None,
    ) -> list[NewsCluster]:
        try:
            payload = json.loads(content.decode("utf-8"))
        except Exception:
            return []
        if not isinstance(payload, dict):
            return []
        rows = (payload.get("sitenews") or {}).get("data") or []
        ref_now = now or datetime.now(tz=UTC)
        clusters: list[NewsCluster] = []
        for row in rows[:30]:
            if not isinstance(row, list) or len(row) < 4:
                continue
            news_id, _tag, title, pub_raw = row[0], row[1], str(row[2] or "").strip(), str(row[3] or "").strip()
            if not title or not pub_raw:
                continue
            try:
                dt = datetime.fromisoformat(pub_raw.replace(" ", "T"))
                pub_dt = dt.replace(tzinfo=_MSK).astimezone(UTC) if dt.tzinfo is None else dt.astimezone(UTC)
            except ValueError:
                continue
            if pub_dt > ref_now + _MAX_FUTURE_SKEW:
                continue
            if (ref_now - pub_dt).total_seconds() > self._max_age_hours * 3600.0:
                continue
            cluster = classify_news_item(
                title=title,
                summary="",
                source=source,
                url=f"https://www.moex.com/n{news_id}",
                published_at=pub_dt,
            )
            if cluster.category != NewsEventCategory.NOISE:
                clusters.append(cluster)
                if len(clusters) >= 25:
                    break
        return clusters

    def _parse_tbank_pulse_json(
        self,
        source: str,
        content: bytes,
        *,
        now: datetime | None = None,
    ) -> list[NewsCluster]:
        try:
            payload = json.loads(content.decode("utf-8"))
        except Exception:
            return []
        if not isinstance(payload, dict):
            return []
        items = (payload.get("payload") or {}).get("items") or []
        ref_now = now or datetime.now(tz=UTC)
        clusters: list[NewsCluster] = []
        for item in items[:30]:
            if not isinstance(item, dict):
                continue
            content_obj = item.get("content") or {}
            if not isinstance(content_obj, dict):
                content_obj = {}
            title = str(content_obj.get("title") or "").strip()
            if not title:
                raw_text = str(content_obj.get("text") or "").strip()
                first_line = next((ln.strip() for ln in raw_text.splitlines() if ln.strip()), "")
                title = truncate_text_ellipsis(first_line, 200)
            if not title:
                continue
            summary = str(content_obj.get("announce") or content_obj.get("text") or "").strip()
            inserted_raw = str(item.get("inserted") or "").strip()
            if not inserted_raw:
                continue
            try:
                iso = datetime.fromisoformat(inserted_raw)
                pub_dt = iso.replace(tzinfo=UTC) if iso.tzinfo is None else iso.astimezone(UTC)
            except ValueError:
                continue
            if pub_dt > ref_now + _MAX_FUTURE_SKEW:
                continue
            if (ref_now - pub_dt).total_seconds() > self._max_age_hours * 3600.0:
                continue
            raw_instruments = item.get("instruments") or content_obj.get("instruments") or []
            raw_tickers = [
                str(ins.get("ticker") or "").strip()
                for ins in raw_instruments
                if isinstance(ins, dict) and str(ins.get("ticker") or "").strip()
            ]
            post_id = str(item.get("id") or "").strip()
            url = (
                f"https://www.tbank.ru/invest/social/profile/T_News/{post_id}/"
                if post_id
                else "https://www.tbank.ru/invest/social/profile/T_News/"
            )
            cluster = classify_news_item(
                title=title,
                summary=summary,
                source=source,
                url=url,
                published_at=pub_dt,
                extra_tickers=raw_tickers,
            )
            if cluster.category != NewsEventCategory.NOISE:
                clusters.append(cluster)
                if len(clusters) >= 25:
                    break
        return clusters

    def _parse_telegram_public(
        self,
        source: str,
        content: bytes,
        *,
        now: datetime | None = None,
    ) -> list[NewsCluster]:
        raw_html = content.decode("utf-8", errors="replace")
        blocks = raw_html.split('<div class="tgme_widget_message_wrap')
        if len(blocks) <= 1:
            return []
        ref_now = now or datetime.now(tz=UTC)
        clusters: list[NewsCluster] = []
        leading_glyphs = "⚡️❗️🔴🟢🔥‼️🚨📌📊•–—- \t"
        watermark_prefixes = ("@", "👉", "🔗", "подпис", "читать")
        for block in reversed(blocks[1:]):
            post_m = re.search(r'data-post="([^"]+)"', block)
            if not post_m:
                continue
            post_ref = post_m.group(1).strip()
            time_m = re.search(r'<time[^>]+datetime="([^"]+)"', block)
            if not time_m:
                continue
            pub_raw = time_m.group(1).strip()
            try:
                iso = datetime.fromisoformat(pub_raw)
                pub_dt = iso.replace(tzinfo=UTC) if iso.tzinfo is None else iso.astimezone(UTC)
            except ValueError:
                continue
            if pub_dt > ref_now + _MAX_FUTURE_SKEW:
                continue
            if (ref_now - pub_dt).total_seconds() > self._max_age_hours * 3600.0:
                continue
            msg_html = _extract_tg_message_inner_html(block)
            if not msg_html:
                continue
            msg_html = re.sub(r"<br\s*/?>", "\n", msg_html, flags=re.IGNORECASE)
            msg_text = html.unescape(re.sub(r"<[^>]+>", " ", msg_html))
            cleaned_lines: list[str] = []
            for raw_line in msg_text.splitlines():
                ln = " ".join(raw_line.split()).strip()
                if not ln:
                    continue
                if len(ln) < 60 and ln.lower().startswith(watermark_prefixes):
                    continue
                cleaned_lines.append(ln)
            full_text = "\n".join(cleaned_lines).strip()
            if len(full_text) < 20:
                continue
            first_line = cleaned_lines[0] if cleaned_lines else full_text
            title = truncate_text_ellipsis(first_line.lstrip(leading_glyphs).strip(), 200)
            if not title:
                title = truncate_text_ellipsis(full_text.lstrip(leading_glyphs).strip(), 200)
            rest = " ".join(cleaned_lines[1:]).strip()
            summary = truncate_text_ellipsis(rest, 300)
            url = f"https://t.me/{post_ref}"
            cluster = classify_news_item(
                title=title,
                summary=summary,
                source=source,
                url=url,
                published_at=pub_dt,
            )
            if cluster.category == NewsEventCategory.NOISE:
                continue
            if (
                source != "TG_CBR"
                and cluster.category == NewsEventCategory.GENERAL_MARKET
                and not cluster.tickers
                and cluster.impact_score < 45
            ):
                continue
            clusters.append(cluster)
            if len(clusters) >= 20:
                break
        return clusters

    def _parse_feed(
        self,
        source: str,
        content: bytes,
        *,
        now: datetime | None = None,
    ) -> list[NewsCluster]:
        try:
            root = parse_safe_xml_root(content)
        except Exception:
            return []
        non_finance_categories = {
            "спорт", "культура", "общество", "происшествия", "армия",
            "армия и опк", "наука", "москва", "северный кавказ", "туризм",
            "мода", "стиль", "авто", "кино", "музыка", "шоу-бизнес",
            "здоровье", "образование", "ситуация на украине", "политика",
            "в мире", "лайфстайл", "технологии",
        }
        finance_categories = {
            "экономика", "финансы", "бизнес", "рынки", "нефть и газ",
            "тэк", "промышленность", "металлургия", "компании", "банки",
            "макроэкономика", "экономика и бизнес", "инвестиции", "биржи",
            "криптовалюты", "сырье",
        }
        general_wires = {"TASS", "Interfax", "RBC", "RIA"}
        clusters: list[NewsCluster] = []
        scan_limit = 60 if source in general_wires else 25
        items = root.findall(".//item")
        is_atom = False
        if not items:
            items = root.findall(f".//{_ATOM_NS}entry") or root.findall(".//entry")
            is_atom = bool(items)

        for item in items[:scan_limit]:
            if not is_atom:
                raw_cats = [
                    (c.text or "").strip().lower()
                    for c in item.findall("category")
                    if (c.text or "").strip()
                ]
                if source in general_wires and raw_cats:
                    has_fin_cat = any(
                        c in finance_categories
                        or "эконом" in c
                        or "финанс" in c
                        or "бизнес" in c
                        or "рын" in c
                        or "крипт" in c
                        for c in raw_cats
                    )
                    only_non_fin = all(c in non_finance_categories for c in raw_cats)
                    if only_non_fin or (not has_fin_cat and any(c in non_finance_categories for c in raw_cats)):
                        continue
                title = (item.findtext("title") or "").strip()
                desc = (item.findtext("description") or "").strip()
                link = (item.findtext("link") or "").strip()
                pub_raw = (item.findtext("pubDate") or "").strip()
            else:
                title = (item.findtext(f"{_ATOM_NS}title") or item.findtext("title") or "").strip()
                desc = (
                    item.findtext(f"{_ATOM_NS}summary")
                    or item.findtext(f"{_ATOM_NS}content")
                    or item.findtext("summary")
                    or ""
                ).strip()
                link_el = item.find(f"{_ATOM_NS}link")
                if link_el is None:
                    link_el = item.find("link")
                link = (link_el.attrib.get("href", "") if link_el is not None else "").strip()
                pub_raw = (
                    item.findtext(f"{_ATOM_NS}published")
                    or item.findtext(f"{_ATOM_NS}updated")
                    or item.findtext("published")
                    or item.findtext("updated")
                    or ""
                ).strip()
            if not title or not pub_raw:
                continue
            pub_dt: datetime | None = None
            try:
                parsed = parsedate_to_datetime(pub_raw)
                pub_dt = parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed.astimezone(UTC)
            except (TypeError, ValueError):
                try:
                    iso = datetime.fromisoformat(pub_raw)
                    pub_dt = iso.replace(tzinfo=UTC) if iso.tzinfo is None else iso.astimezone(UTC)
                except ValueError as exc:
                    logger.debug("Skipping feed item with unparseable date %r: %s", pub_raw, exc)
                    continue
            ref_now = now or datetime.now(tz=UTC)
            if pub_dt > ref_now + _MAX_FUTURE_SKEW:
                continue
            if (ref_now - pub_dt).total_seconds() > self._max_age_hours * 3600.0:
                continue
            cluster = classify_news_item(
                title=title,
                summary=desc,
                source=source,
                url=link,
                published_at=pub_dt,
            )
            if cluster.category != NewsEventCategory.NOISE:
                clusters.append(cluster)
                if len(clusters) >= 25:
                    break
        return clusters
