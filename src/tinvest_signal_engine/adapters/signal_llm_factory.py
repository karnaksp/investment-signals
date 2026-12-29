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
from tinvest_signal_engine.domain.llm_budget import parse_lightweight_signal_types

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

    lightweight_types = parse_lightweight_signal_types(os.getenv("LLM_LIGHTWEIGHT_SIGNAL_TYPES"))
    analyzer = GeminiLlmAnalyzer(
        api_key=key,
        gatekeeper_model=eff_gatekeeper,
        analyzer_model=eff_analyzer,
        timeout_seconds=eff_timeout,
        lightweight_signal_types=lightweight_types,
    )

    rss_provider = RssNewsProvider(rss_urls=rss_urls)
    payload_provider = PayloadNewsProvider()
    providers: list[Any] = [payload_provider]
    budget_store: Any | None = None
    regime_provider = None
    positioning_provider = None
    calendar_provider = None
    global_quotes_provider = None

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

            def _read_calendar() -> tuple[str, ...]:
                try:
                    events = regime_store.load_calendar()
                    out: list[str] = []
                    for ev in events[:8]:
                        lbl = str(getattr(ev, "date_label", "") or "").strip()
                        title = str(getattr(ev, "title", "") or "").strip()
                        if title:
                            out.append(f"{lbl}: {title}" if lbl else title)
                    return tuple(out)
                except Exception:
                    return ()

            def _read_global_quotes() -> str:
                try:
                    quotes = regime_store.load_global_quotes()
                    parts: list[str] = []
                    for q in quotes[:20]:
                        name = str(getattr(q, "label", "") or getattr(q, "symbol", "") or "").strip()
                        price = getattr(q, "price", None)
                        chg = getattr(q, "change_pct", None)
                        if not name or price is None:
                            continue
                        chg_txt = f" ({float(chg):+.2f}%)" if chg is not None else ""
                        parts.append(f"{name}: {float(price):g}{chg_txt}")
                    return " · ".join(parts)
                except Exception:
                    return ""

            calendar_provider = _read_calendar
            global_quotes_provider = _read_global_quotes

            import time as _time

            pos_cache: list[Any] = [0.0, None]
            gv_cache: list[Any] = [0.0, ()]
            cp_cache: list[Any] = [0.0, None]

            def _read_positioning(ticker: str, direction_hint: str) -> str:
                chunks: list[str] = []
                now_m = _time.monotonic()
                try:
                    from tinvest_signal_engine.adapters.moex_forts_positioning import (
                        RedisFortsPositioningStore,
                    )
                    from tinvest_signal_engine.domain.moex_forts_positioning import (
                        format_positioning_badge_ru,
                        resolve_positioning_for_ticker,
                        resolve_positioning_zscores_for_ticker,
                    )

                    if (now_m - float(pos_cache[0])) >= 60.0:
                        pos_cache[1] = RedisFortsPositioningStore(redis_client).load()
                        pos_cache[0] = now_m
                    p_snap = pos_cache[1]
                    if p_snap is not None:
                        f_pos = resolve_positioning_for_ticker(p_snap, ticker)
                        if f_pos is not None:
                            f_z = resolve_positioning_zscores_for_ticker(p_snap, ticker)
                            moex_b = format_positioning_badge_ru(
                                f_pos,
                                signal_direction=direction_hint,
                                requested_ticker=ticker,
                                z_scores=f_z,
                            )
                            if moex_b:
                                chunks.append(moex_b)
                except Exception:
                    pass
                try:
                    from tinvest_signal_engine.adapters.redis_global_venues import (
                        RedisGlobalVenueStore,
                    )
                    from tinvest_signal_engine.domain.global_venues import (
                        format_external_venues_badge_ru,
                    )

                    if (now_m - float(gv_cache[0])) >= 60.0:
                        gv_cache[1] = RedisGlobalVenueStore(redis_client).load_quotes()
                        gv_cache[0] = now_m
                    if gv_cache[1]:
                        ext_b = format_external_venues_badge_ru(ticker, gv_cache[1])
                        if ext_b:
                            chunks.append(ext_b)
                except Exception:
                    pass
                try:
                    from tinvest_signal_engine.adapters.redis_commodity_positions import (
                        RedisCommodityPositionsStore,
                    )
                    from tinvest_signal_engine.domain.commodity_positions import (
                        format_global_commodity_positioning_badge_ru,
                    )

                    if (now_m - float(cp_cache[0])) >= 300.0:
                        cp_cache[1] = RedisCommodityPositionsStore(redis_client).load_payload()
                        cp_cache[0] = now_m
                    if cp_cache[1] is not None:
                        gp_b = format_global_commodity_positioning_badge_ru(
                            ticker,
                            cp_cache[1],
                            signal_direction=direction_hint,
                        )
                        if gp_b:
                            chunks.append(gp_b)
                except Exception:
                    pass
                return "\n".join(chunks)

            positioning_provider = _read_positioning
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
        positioning_provider=positioning_provider,
        calendar_provider=calendar_provider,
        global_quotes_provider=global_quotes_provider,
    )

    logger.info(
        "Initialized Gemini LLM signal enrichment service (%s / %s, lightweight_types=%d, zero-token-gate=True, budget=%s)",
        eff_gatekeeper,
        eff_analyzer,
        len(lightweight_types),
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
