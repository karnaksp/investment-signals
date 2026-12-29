"""Composition root for one dated SHFE gold/silver report."""

from __future__ import annotations

import argparse
import json
import logging
import os
from datetime import UTC, datetime
from pathlib import Path

from tinvest_signal_engine.adapters.asset_position_cards import (
    asset_report_payload,
    render_asset_positions_html,
    render_asset_positions_png,
)
from tinvest_signal_engine.adapters.asset_position_publisher import (
    PostgresAssetPositionPublisher,
)
from tinvest_signal_engine.adapters.daily_positions_report import (
    PostgresDailyPositionPublisher,
    comparison_payload,
    render_daily_positions_html,
)
from tinvest_signal_engine.adapters.postgres_reliability import (
    connect_reliable_processing_store,
)
from tinvest_signal_engine.adapters.shfe_positions import ShfePositionSource
from tinvest_signal_engine.adapters.weekly_positions import WeeklyPositionSource
from tinvest_signal_engine.application.asset_positions import (
    build_asset_position_reports,
)
from tinvest_signal_engine.application.daily_positions import (
    CollectDailyPositions,
    DailyPositionReceipt,
)
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.daily_positions import (
    normalize_daily_position_report_mode,
)
from tinvest_signal_engine.domain.reliable_processing import DeliveryTarget
from tinvest_signal_engine.logging_utils import configure_logging

logger = logging.getLogger(__name__)


class _RedisCachingPublisher:
    def __init__(self, inner, redis_store) -> None:
        self._inner = inner
        self._redis_store = redis_store

    def publish(self, comparison, *, generated_at: datetime, context=None) -> bool:
        try:
            self._redis_store.save_payload(comparison_payload(comparison, context))
        except Exception as exc:
            logger.debug("Redis commodity positions cache update skipped: %s", exc)
        return self._inner.publish(comparison, generated_at=generated_at, context=context)


class _PreviewPublisher:
    def __init__(self, *, mode: str = "cards") -> None:
        self._mode = mode

    def publish(self, comparison, *, generated_at: datetime, context=None) -> bool:
        del generated_at
        if self._mode == "digest":
            print(render_daily_positions_html(comparison_payload(comparison, context)))
            return True
        for report in build_asset_position_reports(comparison, context):
            payload = asset_report_payload(report)
            print(render_asset_positions_html(payload))
            directory = Path("var/shfe-daily-positions/cards")
            directory.mkdir(parents=True, exist_ok=True)
            (directory / (report.commodity + ".png")).write_bytes(render_asset_positions_png(payload))
        return True


def run_once(
    settings: RuntimeSettings | None = None, *, dry_run: bool = False,
    as_of: datetime | None = None,
) -> DailyPositionReceipt:
    policy_path = Path(os.getenv("SHFE_DAILY_POSITION_POLICY_FILE", "conf/shfe-daily-positions.json"))
    policy = json.loads(policy_path.read_text())
    if policy.get("version") != 1 or type(policy.get("enabled")) is not bool:
        raise ValueError("daily position policy requires version 1 and an explicit enabled flag")
    if not policy["enabled"]:
        return DailyPositionReceipt("disabled")
    source = ShfePositionSource(cache_dir=Path(os.getenv(
        "SHFE_DAILY_POSITION_CACHE_DIR", "var/shfe-daily-positions/raw",
    )))
    store = None
    context_sources = tuple(WeeklyPositionSource(name, cache_dir=Path(os.getenv(
        "COMMODITY_POSITION_CONTEXT_CACHE_DIR", "var/shfe-daily-positions/context",
    ))) for name in ("CFTC", "ICE"))
    mode = normalize_daily_position_report_mode(os.getenv("DAILY_POSITIONS_REPORT_MODE"))
    try:
        if dry_run:
            publisher = _PreviewPublisher(mode=mode)
        else:
            settings = settings or RuntimeSettings.from_env(service_name="dagster")
            # Only the delivery worker owns the bot credential. The producer
            # needs the destination identity to create its durable outbox task.
            if not settings.telegram_chat_id:
                raise ValueError("Telegram destination must be configured for daily position reports")
            store = connect_reliable_processing_store(settings)
            target = DeliveryTarget("telegram", (
                f"{settings.telegram_chat_id}:{settings.telegram_message_thread_id or ''}"
            ))
            publisher_cls = (
                PostgresDailyPositionPublisher
                if mode == "digest"
                else PostgresAssetPositionPublisher
            )
            publisher = publisher_cls(store=store, target=target)
            try:
                from tinvest_signal_engine.adapters.redis_commodity_positions import (
                    RedisCommodityPositionsStore,
                )
                from tinvest_signal_engine.services.market_pulse import build_redis_client

                rc = build_redis_client()
                if rc is not None:
                    publisher = _RedisCachingPublisher(publisher, RedisCommodityPositionsStore(rc))
            except Exception as exc:
                logger.debug("Redis commodity positions caching disabled: %s", exc)
        receipt = CollectDailyPositions(source=source, publisher=publisher, context_sources=context_sources).execute(
            as_of=as_of or datetime.now(UTC),
        )
        if dry_run and receipt.status == "queued":
            receipt = DailyPositionReceipt("preview", receipt.trading_day, receipt.previous_day)
        logger.info("SHFE daily positions: mode=%s status=%s date=%s previous=%s",
                    mode, receipt.status, receipt.trading_day, receipt.previous_day)
        return receipt
    finally:
        source.close()
        for context_source in context_sources:
            context_source.close()
        if store is not None:
            store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Render without database writes or Telegram delivery")
    args = parser.parse_args()
    configure_logging("INFO")
    run_once(dry_run=args.dry_run)


if __name__ == "__main__":
    main()
