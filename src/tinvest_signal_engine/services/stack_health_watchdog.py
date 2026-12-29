"""Lightweight Redis-only stack health watchdog (avoids heavy audit imports)."""

from __future__ import annotations

import json
import logging
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from collections.abc import Callable

logger = logging.getLogger(__name__)


def run_stack_health_watchdog(
    *,
    redis_client_factory: Callable[[], Any | None] | None = None,
    regime_store_cls: type[Any] | None = None,
    budget_store_cls: type[Any] | None = None,
    news_hub_store_cls: type[Any] | None = None,
    clusters_zset_key: str | None = None,
) -> dict[str, object]:
    """Lightweight health check logging Redis regime freshness, feeds, and LLM spend."""
    if redis_client_factory is None:
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        redis_client_factory = build_redis_client
    rc = redis_client_factory()
    if rc is None:
        logger.warning("Stack watchdog: Redis unavailable")
        return {"redis": "unavailable"}

    if regime_store_cls is None:
        from tinvest_signal_engine.adapters.redis_market_regime import (
            RedisMarketRegimeStore,
        )

        regime_store_cls = RedisMarketRegimeStore
    if budget_store_cls is None:
        from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore

        budget_store_cls = RedisLlmBudgetStore
    if news_hub_store_cls is None or clusters_zset_key is None:
        from tinvest_signal_engine.adapters.news_hub import (
            KEY_CLUSTERS_ZSET,
            RedisNewsHubStore,
        )

        if news_hub_store_cls is None:
            news_hub_store_cls = RedisNewsHubStore
        if clusters_zset_key is None:
            clusters_zset_key = KEY_CLUSTERS_ZSET

    regime = regime_store_cls(rc).load_regime()
    budget = budget_store_cls(rc).snapshot()
    news_hub = news_hub_store_cls(rc)
    feeds = news_hub.load_feed_health()
    clusters = int(rc.zcard(clusters_zset_key) or 0)
    snapshot: dict[str, object] = {
        "checked_at": datetime.now(tz=UTC).isoformat(),
        "redis": "ok",
        "regime_fresh": regime is not None,
        "news_clusters": clusters,
        "feeds_ok": sum(1 for v in feeds.values() if v.startswith("ok")),
        "feeds_total": len(feeds),
        "llm_used": budget.total_used,
        "llm_limit": budget.daily_limit,
        "stats_cache_30d_ttl": int(rc.ttl("stats:channel_perf:obs:30d")),
        "shadow_audit_fresh": bool(rc.exists("shadow:audit:latest")),
    }
    rc.set("stack:watchdog:latest", json.dumps(snapshot, ensure_ascii=False), ex=7200)
    logger.info("Stack watchdog: %s", json.dumps(snapshot, ensure_ascii=False))
    return snapshot
