"""Composition root for durable Telegram and webhook delivery."""

from __future__ import annotations

import contextlib
import gc
import logging
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

from tinvest_signal_engine.adapters.delivery_recovery import (
    QueuedDeliveryRecoveryAdapter,
)
from tinvest_signal_engine.adapters.delivery_senders import (
    ConfiguredDeliverySender,
)
from tinvest_signal_engine.adapters.postgres_reliability import (
    connect_delivery_queue,
)
from tinvest_signal_engine.adapters.reliability_metrics import (
    PrometheusReliabilityMetrics,
    start_reliability_metrics_server,
)
from tinvest_signal_engine.adapters.worker_health_file import WorkerHealthFileSink
from tinvest_signal_engine.application.delivery import DurableDeliveryWorker
from tinvest_signal_engine.application.delivery_recovery import (
    DeliveryRecoveryGuard,
)
from tinvest_signal_engine.application.worker_health import WorkerHealthTracker
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.delivery_recovery import (
    DeliveryFreshnessPolicy,
)
from tinvest_signal_engine.logging_utils import configure_logging
from tinvest_signal_engine.services.graceful_shutdown import graceful_shutdown_event

logger = logging.getLogger(__name__)


def main() -> None:
    settings = RuntimeSettings.from_env(service_name="delivery_worker")
    configure_logging(settings.log_level)
    start_reliability_metrics_server(settings.delivery_worker_metrics_listen_port)
    metrics = PrometheusReliabilityMetrics()

    def clock() -> datetime:
        return datetime.now(tz=UTC)

    recovery_guard = QueuedDeliveryRecoveryAdapter(
        DeliveryRecoveryGuard(
            policy=DeliveryFreshnessPolicy(
                maximum_event_age_seconds=(
                    settings.signal_delivery_max_event_age_seconds
                ),
                five_minute_pattern_max_event_age_seconds=(
                    settings.signal_delivery_five_minute_max_event_age_seconds
                ),
            ),
            metrics=metrics,
            clock=clock,
        )
    )

    from tinvest_signal_engine.adapters.signal_llm_factory import (
        create_llm_enrichment_service,
        set_global_llm_service,
    )
    llm_service = create_llm_enrichment_service(
        api_key=settings.gemini_api_key,
        enabled=settings.gemini_enabled,
        analyzer_model=settings.gemini_analyzer_model,
        gatekeeper_model=settings.gemini_gatekeeper_model,
        timeout_seconds=settings.gemini_timeout_seconds,
        cooldown_seconds=settings.gemini_cooldown_seconds,
        min_quality_score=settings.gemini_min_quality_score,
        rss_urls=(
            [u.strip() for u in settings.gemini_news_rss_urls.split(",") if u.strip()]
            if settings.gemini_news_rss_urls
            else None
        ),
    )
    set_global_llm_service(llm_service)

    import threading

    bg_stop_event = threading.Event()

    # Start Trade Desk Copilot Telegram listener in background daemon thread
    if (
        settings.telegram_command_listener_enabled
        and settings.telegram_bot_token
        and settings.gemini_enabled
        and settings.gemini_api_key
    ):
        from tinvest_signal_engine.services.trader_copilot_service import (
            run_telegram_listener,
        )

        def _start_copilot() -> None:
            try:
                run_telegram_listener(
                    bot_token=settings.telegram_bot_token,
                    poll_timeout_seconds=8,
                    stop_event=bg_stop_event,
                )
            except Exception as ex:
                logger.warning("Trade Desk Copilot listener exited: %s", ex)

        copilot_thread = threading.Thread(
            target=_start_copilot,
            name="trader-copilot-listener",
            daemon=True,
        )
        copilot_thread.start()
        logger.info("Started Trade Desk Copilot Telegram listener thread")
    elif not settings.telegram_command_listener_enabled:
        logger.info("Trade Desk Copilot Telegram listener disabled for this worker")

    # Lightweight background daemon refreshing GlobalQuotes, NewsHub, and MarketRegime in Redis
    # Only the primary worker (listener owner) runs this loop to prevent duplicate polling.
    if (
        settings.telegram_command_listener_enabled
        and os.getenv("MARKET_NEWS_PULSE_ENABLED", "true").lower() in {"1", "true", "yes"}
    ):
        import threading
        import time as _time

        def _run_market_news_pulse() -> None:
            from tinvest_signal_engine.adapters.news_hub import (
                MultiSourceNewsPoller,
                RedisNewsHubStore,
            )
            from tinvest_signal_engine.services.market_pulse import (
                build_redis_client,
                refresh_market_regime_once,
            )

            rc: Any = None
            next_news_at = 0.0
            next_global_venues_at = 0.0
            next_regime_at = 0.0
            next_crowd_at = 0.0
            next_guardian_at = 0.0
            global_venues_interval = max(
                60.0, float(os.getenv("GLOBAL_VENUES_REFRESH_INTERVAL_SECONDS", "180"))
            )
            regime_interval = max(
                60.0, float(os.getenv("MARKET_REGIME_REFRESH_INTERVAL_SECONDS", "180"))
            )
            news_interval = max(
                60.0, float(os.getenv("NEWS_HUB_POLL_INTERVAL_SECONDS", "180"))
            )
            gc_interval = 600.0
            next_gc_at = _time.monotonic() + gc_interval
            poller: MultiSourceNewsPoller | None = None
            while not bg_stop_event.is_set():
                if rc is not None:
                    try:
                        rc.ping()
                    except Exception:
                        rc = None
                        if poller is not None:
                            with contextlib.suppress(Exception):
                                poller.close()
                            poller = None
                if rc is None:
                    rc = build_redis_client()
                if rc is not None:
                    try:
                        from tinvest_signal_engine.services.shadow_evaluator import (
                            refresh_moex_caches_in_redis,
                        )

                        refresh_moex_caches_in_redis(rc)
                    except Exception as exc:
                        logger.debug("MOEX cache refresh error: %s", exc)
                if rc is not None and _time.monotonic() >= next_global_venues_at:
                    try:
                        from tinvest_signal_engine.services.global_venues_service import (
                            refresh_global_venues_once,
                        )

                        refresh_global_venues_once(rc)
                    except Exception as exc:
                        logger.debug("Global venues pulse error: %s", exc)
                    next_global_venues_at = _time.monotonic() + global_venues_interval
                if _time.monotonic() >= next_regime_at:
                    try:
                        refresh_market_regime_once()
                    except Exception as exc:
                        logger.debug("Market regime pulse error: %s", exc)
                    next_regime_at = _time.monotonic() + regime_interval
                if rc is not None:
                    try:
                        from tinvest_signal_engine.services.shadow_evaluator import (
                            check_price_alerts_once,
                            check_signal_lifecycles_once,
                            evaluate_live_shadow_once,
                            refresh_news_flow_anomalies_once,
                        )

                        check_signal_lifecycles_once(rc)
                        check_price_alerts_once(rc)
                        evaluate_live_shadow_once(rc)
                        refresh_news_flow_anomalies_once(rc)
                    except Exception as exc:
                        logger.debug("MOEX/lifecycle/shadow pulse error: %s", exc)
                    if settings.telegram_bot_token:
                        try:
                            from tinvest_signal_engine.services.weekend_quiz_service import (
                                check_and_resolve_due_quiz_once,
                            )

                            check_and_resolve_due_quiz_once(rc, telegram_token=settings.telegram_bot_token)
                        except Exception as exc:
                            logger.debug("Weekend quiz resolve check error: %s", exc)
                if _time.monotonic() >= next_guardian_at and rc is not None and settings.telegram_bot_token:
                    try:
                        from tinvest_signal_engine.services.portfolio_guardian_worker import (
                            check_portfolio_guardian_once,
                        )

                        check_portfolio_guardian_once(rc, telegram_token=settings.telegram_bot_token)
                    except Exception as exc:
                        logger.debug("Portfolio guardian pulse error: %s", exc)
                    try:
                        from tinvest_signal_engine.services.shadow_evaluator import (
                            refresh_carry_anomalies_once,
                        )

                        refresh_carry_anomalies_once(rc)
                    except Exception as exc:
                        logger.debug("Carry anomaly pulse error: %s", exc)
                    next_guardian_at = _time.monotonic() + 300.0
                if _time.monotonic() >= next_crowd_at and rc is not None:
                    try:
                        from tinvest_signal_engine.adapters.tbank_pulse_crowd import (
                            TBankPulseCrowdAdapter,
                        )

                        crowd_adapter = TBankPulseCrowdAdapter()
                        try:
                            crowd_adapter.refresh_in_redis(rc)
                        finally:
                            crowd_adapter.close()
                    except Exception as exc:
                        logger.debug("Pulse crowd refresh error: %s", exc)
                    next_crowd_at = _time.monotonic() + 600.0
                if _time.monotonic() >= next_news_at:
                    try:
                        if poller is None and rc is not None:
                            poller = MultiSourceNewsPoller(store=RedisNewsHubStore(rc))
                        if poller is not None:
                            poller.poll_once()
                            if rc is not None:
                                from tinvest_signal_engine.services.shadow_evaluator import (
                                    dispatch_breaking_news_once,
                                )

                                dispatch_breaking_news_once(rc)
                    except Exception as exc:
                        logger.warning("NewsHub pulse error: %s", exc)
                    next_news_at = _time.monotonic() + news_interval
                okx_fast_enabled = (
                    os.getenv("OKX_FAST_LOOP_ENABLED", "true").lower() in {"1", "true", "yes"}
                )
                for tick in range(3):
                    if bg_stop_event.wait(20.0):
                        break
                    if tick < 2 and okx_fast_enabled and rc is not None:
                        try:
                            from tinvest_signal_engine.services.global_venues_service import (
                                refresh_okx_crypto_fast_once,
                            )
                            from tinvest_signal_engine.services.shadow_evaluator import (
                                evaluate_fast_crypto_shadow_once,
                            )

                            refresh_okx_crypto_fast_once(rc)
                            evaluate_fast_crypto_shadow_once(rc)
                        except Exception as exc:
                            logger.debug("OKX fast crypto tick error: %s", exc)
                if _time.monotonic() >= next_gc_at:
                    gc.collect()
                    next_gc_at = _time.monotonic() + gc_interval

        threading.Thread(
            target=_run_market_news_pulse,
            name="market-news-pulse",
            daemon=True,
        ).start()
        logger.info("Started lightweight market-news-pulse background thread")

    # Real-time per-user T-Invest Read-Only PositionsStream manager (Variant 2)
    tinvest_stream_stop = None
    if (
        settings.telegram_command_listener_enabled
        and settings.telegram_bot_token
        and os.getenv("TINVEST_PORTFOLIO_STREAM_ENABLED", "true").lower() in {"1", "true", "yes"}
    ):
        import threading

        tinvest_stream_stop = threading.Event()

        def _run_tinvest_portfolio_streams() -> None:
            from tinvest_signal_engine.adapters.tinvest_portfolio_sync import (
                TInvestRealtimePortfolioManager,
            )
            from tinvest_signal_engine.adapters.tinvest_token_vault import (
                RedisTInvestBrokerStore,
            )
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            rc = build_redis_client()
            if rc is None:
                logger.warning("Redis unavailable; T-Invest portfolio stream manager skipped")
                return
            manager = TInvestRealtimePortfolioManager(
                store=RedisTInvestBrokerStore(rc),
                redis_client=rc,
                telegram_token=settings.telegram_bot_token,
            )
            manager.run_forever(stop_event=tinvest_stream_stop)

        threading.Thread(
            target=_run_tinvest_portfolio_streams,
            name="tinvest-portfolio-streams",
            daemon=True,
        ).start()
        logger.info("Started T-Invest real-time portfolio stream manager thread")

    queue = connect_delivery_queue(settings)
    sender = ConfiguredDeliverySender(settings)
    worker = DurableDeliveryWorker(
        queue=queue,
        sender=sender,
        metrics=metrics,
        clock=clock,
        lease_seconds=settings.delivery_worker_claim_lease_seconds,
        maximum_attempts=settings.delivery_worker_max_attempts,
        retry_base_seconds=settings.delivery_worker_retry_base_seconds,
        retry_maximum_seconds=settings.delivery_worker_retry_max_seconds,
        recovery_guard=recovery_guard,
    )
    logger.info("Starting durable delivery worker")
    health = WorkerHealthTracker(
        worker_id="delivery_worker",
        sink=WorkerHealthFileSink(
            Path(
                os.getenv("DELIVERY_HEALTH_SNAPSHOT_PATH")
                or (Path(tempfile.gettempdir()) / "delivery-worker-health.json")
            )
        ),
        stale_after_seconds=int(
            os.getenv("DELIVERY_HEALTH_STALE_AFTER_SECONDS") or "180"
        ),
    )
    try:
        with graceful_shutdown_event(
            logger=logger,
            worker="delivery_worker",
        ) as stop_event:
            while not stop_event.is_set():
                health.heartbeat()
                try:
                    result = worker.run_once()
                except Exception:
                    health.failed("worker_cycle_failed")
                    raise
                health.succeeded(force=result.outcome != "idle")
                if result.outcome == "idle":
                    stop_event.wait(settings.delivery_worker_poll_seconds)
    finally:
        bg_stop_event.set()
        if tinvest_stream_stop is not None:
            tinvest_stream_stop.set()
        sender.close()
        queue.close()
        with contextlib.suppress(Exception):
            from tinvest_signal_engine.services.market_pulse import (
                close_cached_redis_clients,
            )

            close_cached_redis_clients()


if __name__ == "__main__":
    main()
