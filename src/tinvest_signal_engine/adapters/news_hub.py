"""Zero-bloat multi-source Russian financial NewsHub backed by bounded Redis ring-buffer."""

from __future__ import annotations

import contextlib
import json
import logging
import time
from datetime import UTC, datetime, timedelta
from email.utils import parsedate_to_datetime
from typing import TYPE_CHECKING, Any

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

if TYPE_CHECKING:
    from collections.abc import Sequence

logger = logging.getLogger(__name__)

# Verified HTTP 200 Russian financial/macro RSS feeds from live VM check (2026-12-19).
DEFAULT_NEWS_FEEDS: tuple[tuple[str, str], ...] = (
    ("Prime", "https://1prime.ru/export/rss2/index.xml"),
    ("Interfax", "https://www.interfax.ru/rss.asp"),
    ("TASS", "https://tass.ru/rss/v2.xml"),
    ("Kommersant", "https://www.kommersant.ru/RSS/section-economics.xml"),
    ("Finam", "https://www.finam.ru/analysis/conews/rsspoint/"),
    ("CBR", "https://www.cbr.ru/rss/eventrss"),
    ("VedomostiEco", "https://www.vedomosti.ru/rss/rubric/economics.xml"),
    ("VedomostiFin", "https://www.vedomosti.ru/rss/rubric/finance.xml"),
    ("SmartLab", "https://smart-lab.ru/news/rss/"),
)

KEY_CLUSTERS_ZSET = "news:clusters:zset"
KEY_CLUSTER_HASH = "news:clusters:data"
KEY_FEED_HEALTH = "news:feeds:health"
KEY_BREAKING_SENT = "news:breaking:sent"
MAX_CLUSTERS = 500
CLUSTER_TTL_SECONDS = 86_400  # 24h
DEFAULT_NEWS_MAX_AGE_HOURS = 72.0
_MAX_FUTURE_SKEW = timedelta(minutes=15)
TICKER_LIST_MAX = 10
TICKER_TTL_SECONDS = 43_200  # 12h


class RedisNewsHubStore(NewsProviderPort):
    """Stores deduplicated news clusters in a bounded Redis ring-buffer (< 5 MB)."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def upsert_cluster(self, cluster: NewsCluster) -> NewsCluster:
        if cluster.category == NewsEventCategory.NOISE:
            return cluster
        raw_existing = self._client.hget(KEY_CLUSTER_HASH, cluster.cluster_id)
        if raw_existing:
            try:
                text = (
                    raw_existing.decode("utf-8")
                    if isinstance(raw_existing, (bytes, bytearray))
                    else str(raw_existing)
                )
                existing = NewsCluster.from_dict(json.loads(text))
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
                    cluster = merge_news_clusters(cand, cluster)
                    break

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
        ids = self._client.zrevrange(KEY_CLUSTERS_ZSET, 0, max(limit * 2, 40) - 1) or []
        if not ids:
            return ()
        raw_values = self._client.hmget(KEY_CLUSTER_HASH, ids) or []
        now_utc = datetime.now(tz=UTC)
        out: list[NewsCluster] = []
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
                        continue
                if cluster.impact_score >= min_impact:
                    out.append(cluster)
                    if len(out) >= limit:
                        break
            except Exception as exc:
                logger.debug("Skipping malformed stored news cluster: %s", exc)
                continue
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
        if not candidate_ids:
            return ()
        seen: set[Any] = set()
        unique_ids = [i for i in candidate_ids if not (i in seen or seen.add(i))][:limit]
        raw_values = self._client.hmget(KEY_CLUSTER_HASH, unique_ids) or []
        articles: list[NewsArticle] = []
        for raw in raw_values:
            if not raw:
                continue
            try:
                text = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
                c = NewsCluster.from_dict(json.loads(text))
                articles.append(
                    NewsArticle(
                        title=c.title,
                        summary=c.summary,
                        source=", ".join(c.sources),
                        url=c.url,
                        published_at=c.published_at.isoformat(),
                        ticker=clean,
                    )
                )
            except Exception as exc:
                logger.debug("Skipping malformed news article cluster: %s", exc)
                continue
        return tuple(articles)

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


class MultiSourceNewsPoller:
    """Polls verified RSS feeds with ETag/If-Modified-Since and per-feed circuit breakers."""

    def __init__(
        self,
        *,
        store: RedisNewsHubStore,
        feeds: Sequence[tuple[str, str]] = DEFAULT_NEWS_FEEDS,
        timeout_seconds: float = 6.0,
        failure_backoff_seconds: float = 180.0,
        max_age_hours: float = DEFAULT_NEWS_MAX_AGE_HOURS,
        client: httpx.Client | None = None,
    ) -> None:
        self._store = store
        self._feeds = tuple(feeds)
        self._backoff = failure_backoff_seconds
        self._max_age_hours = float(max_age_hours)
        self._owns_client = client is None
        self._client = client or httpx.Client(
            timeout=httpx.Timeout(timeout_seconds, connect=min(timeout_seconds, 5.0)),
            headers={"User-Agent": "Mozilla/5.0"},
            follow_redirects=True,
            trust_env=False,
        )
        self._etags: dict[str, str] = {}
        self._last_modified: dict[str, str] = {}
        self._skip_until: dict[str, float] = {}
        self._failures: dict[str, int] = {}

    def close(self) -> None:
        if not self._owns_client:
            return
        with contextlib.suppress(Exception):
            self._client.close()

    def poll_once(self) -> tuple[NewsCluster, ...]:
        now_mono = time.monotonic()
        health: dict[str, str] = {}
        high_impact: list[NewsCluster] = []

        for name, url in self._feeds:
            if now_mono < self._skip_until.get(name, 0.0):
                health[name] = "backoff"
                continue
            headers: dict[str, str] = {}
            if name in self._etags:
                headers["If-None-Match"] = self._etags[name]
            if name in self._last_modified:
                headers["If-Modified-Since"] = self._last_modified[name]
            try:
                resp = self._client.get(url, headers=headers)
            except Exception as exc:
                fails = self._failures.get(name, 0) + 1
                self._failures[name] = fails
                delay = min(1800.0, self._backoff * (2 ** min(fails - 1, 3)))
                self._skip_until[name] = now_mono + delay
                health[name] = f"err:{type(exc).__name__}"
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
                health[name] = "err:RuntimeError"
                continue
            try:
                if resp.headers.get("ETag"):
                    self._etags[name] = resp.headers["ETag"]
                if resp.headers.get("Last-Modified"):
                    self._last_modified[name] = resp.headers["Last-Modified"]
                clusters = self._parse_feed(name, resp.content)
                for cluster in clusters:
                    merged = self._store.upsert_cluster(cluster)
                    if merged.impact_score >= 80:
                        high_impact.append(merged)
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

        self._store.save_feed_health(health)
        return tuple(high_impact)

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
            "здоровье", "образование", "ситуация на украине",
        }
        finance_categories = {
            "экономика", "финансы", "бизнес", "рынки", "нефть и газ",
            "тэк", "промышленность", "металлургия", "компании", "банки",
            "макроэкономика", "экономика и бизнес", "инвестиции", "биржи",
        }
        clusters: list[NewsCluster] = []
        scan_limit = 60 if source in {"TASS", "Interfax"} else 25
        for item in root.findall(".//item")[:scan_limit]:
            raw_cats = [
                (c.text or "").strip().lower()
                for c in item.findall("category")
                if (c.text or "").strip()
            ]
            if source in {"TASS", "Interfax"} and raw_cats:
                has_fin_cat = any(c in finance_categories or "эконом" in c or "финанс" in c or "бизнес" in c or "рын" in c for c in raw_cats)
                only_non_fin = all(c in non_finance_categories for c in raw_cats)
                if only_non_fin or (not has_fin_cat and any(c in non_finance_categories for c in raw_cats)):
                    continue
            title = (item.findtext("title") or "").strip()
            if not title:
                continue
            desc = (item.findtext("description") or "").strip()
            link = (item.findtext("link") or "").strip()
            pub_raw = (item.findtext("pubDate") or "").strip()
            if not pub_raw:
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
                    logger.debug("Skipping RSS item with unparseable pubDate %r: %s", pub_raw, exc)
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
