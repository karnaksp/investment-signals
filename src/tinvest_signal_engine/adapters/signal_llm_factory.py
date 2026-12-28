"""Factory for instantiating LLM signal enrichment service."""

from __future__ import annotations

import logging
import os
from typing import Any

from tinvest_signal_engine.adapters.gemini_analyzer import GeminiLlmAnalyzer
from tinvest_signal_engine.adapters.news_provider import (
    CompositeNewsProvider,
    GeminiWebSearchNewsProvider,
    GoogleNewsProvider,
    PayloadNewsProvider,
    RssNewsProvider,
)
from tinvest_signal_engine.application.signal_llm import (
    SignalLlmEnrichmentUseCase,
)

logger = logging.getLogger(__name__)

_LLM_STATE: dict[str, SignalLlmEnrichmentUseCase | None] = {"service": None}


def create_llm_enrichment_service(
    *,
    api_key: str | None = None,
    enabled: bool | None = None,
    gatekeeper_model: str = "gemini-3.8-flash",
    analyzer_model: str = "gemini-pro-latest",
    timeout_seconds: float = 35.0,
    cooldown_seconds: int = 180,
    min_quality_score: float = 0.65,
    rss_urls: list[str] | None = None,
) -> SignalLlmEnrichmentUseCase | None:
    """Create a configured SignalLlmEnrichmentUseCase, or None if disabled."""
    from tinvest_signal_engine.config import load_secret

    key = (
        api_key
        or os.getenv("GEMINI_API_KEY")
        or load_secret("GEMINI_API_KEY", service_name="delivery_worker")
        or ""
    ).strip()
    is_enabled = (
        enabled
        if enabled is not None
        else (os.getenv("GEMINI_ENABLED", "true").lower() in {"1", "true", "yes"} and bool(key))
    )

    if not is_enabled or not key:
        logger.debug("LLM enrichment is disabled or API key is not configured")
        return None

    eff_gatekeeper = os.getenv("GEMINI_GATEKEEPER_MODEL") or gatekeeper_model
    eff_analyzer = os.getenv("GEMINI_ANALYZER_MODEL") or analyzer_model
    raw_timeout = float(os.getenv("GEMINI_TIMEOUT_SECONDS", str(timeout_seconds)))
    eff_timeout = max(raw_timeout, 35.0) if "pro" in eff_analyzer.lower() else raw_timeout

    analyzer = GeminiLlmAnalyzer(
        api_key=key,
        gatekeeper_model=eff_gatekeeper,
        analyzer_model=eff_analyzer,
        timeout_seconds=eff_timeout,
    )

    rss_provider = RssNewsProvider(rss_urls=rss_urls)
    payload_provider = PayloadNewsProvider()
    providers: list[Any] = [payload_provider]
    budget_store: Any | None = None
    regime_provider = None

    try:
        from tinvest_signal_engine.adapters.news_hub import RedisNewsHubStore
        from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
        from tinvest_signal_engine.adapters.redis_market_regime import (
            RedisMarketRegimeStore,
        )
        from tinvest_signal_engine.domain.llm_budget import LlmBudgetPolicy
        from tinvest_signal_engine.services.market_pulse import build_redis_client

        redis_client = build_redis_client()
        if redis_client is not None:
            providers.append(RedisNewsHubStore(redis_client))
            daily_limit = int(os.getenv("LLM_DAILY_TOKEN_BUDGET") or "1500000")
            budget_store = RedisLlmBudgetStore(
                redis_client,
                policy=LlmBudgetPolicy(daily_total_tokens=daily_limit),
            )
            regime_store = RedisMarketRegimeStore(redis_client)

            def _read_regime() -> str:
                snap = regime_store.load_regime()
                if snap is None:
                    return ""
                if snap.trading_guidance_ru:
                    return f"{snap.compact_badge_ru} — {snap.trading_guidance_ru}"
                return snap.compact_badge_ru

            regime_provider = _read_regime
    except Exception as exc:
        logger.debug("Redis LLM helpers unavailable; falling back to RSS: %s", exc)

    providers.append(rss_provider)
    primary_news = CompositeNewsProvider(providers)
    fallback_providers = (
        GoogleNewsProvider(),
        GeminiWebSearchNewsProvider(api_key=key),
    )

    use_case = SignalLlmEnrichmentUseCase(
        news_provider=primary_news,
        fallback_news_providers=fallback_providers,
        llm_analyzer=analyzer,
        enabled=True,
        min_quality_score=min_quality_score,
        cooldown_seconds=cooldown_seconds,
        use_llm_news_gatekeeper=False,
        budget_store=budget_store,
        market_regime_provider=regime_provider,
    )

    logger.info(
        "Initialized Gemini LLM signal enrichment service (%s / %s, zero-token-gate=True, budget=%s)",
        eff_gatekeeper,
        eff_analyzer,
        budget_store is not None,
    )
    return use_case


def get_global_llm_service() -> SignalLlmEnrichmentUseCase | None:
    """Return the globally configured LLM service, if any."""
    if _LLM_STATE["service"] is None:
        _LLM_STATE["service"] = create_llm_enrichment_service()
    return _LLM_STATE["service"]


def set_global_llm_service(service: SignalLlmEnrichmentUseCase | None) -> None:
    """Explicitly set or reset the global LLM enrichment service."""
    _LLM_STATE["service"] = service
