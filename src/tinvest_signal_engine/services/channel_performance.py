"""Composition root for the weekly Telegram channel performance dashboard."""

from __future__ import annotations

import argparse
import logging
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.adapters.channel_performance_card import (
    TelegramChannelPerformancePublisher,
    render_channel_performance_caption,
    render_channel_performance_png,
)
from tinvest_signal_engine.adapters.channel_performance_sources import (
    ClickHouseForwardPriceSource,
    PostgresDeliveredSignalSource,
)
from tinvest_signal_engine.adapters.postgres_reliability import (
    connect_reliable_processing_store,
)
from tinvest_signal_engine.application.channel_performance import (
    GenerateChannelPerformanceReport,
)
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.logging_utils import configure_logging

if TYPE_CHECKING:
    from tinvest_signal_engine.domain.channel_performance import (
        ChannelPerformanceReport,
    )


logger = logging.getLogger(__name__)


def run_once(
    settings: RuntimeSettings | None = None,
    *,
    dry_run: bool = False,
    as_of: datetime | None = None,
    lookback_days: int = 7,
    fallback_days: int = 30,
    output_path: Path | None = None,
    today_only: bool = False,
) -> ChannelPerformanceReport:
    resolved = settings or RuntimeSettings.from_env(service_name="channel_performance")
    if not resolved.clickhouse_http_url:
        raise ValueError("CLICKHOUSE_HTTP_URL must be configured for channel performance report")
    if not dry_run and (not resolved.telegram_bot_token or not resolved.telegram_chat_id):
        raise ValueError("Telegram destination must be configured for channel performance report")

    store = connect_reliable_processing_store(resolved)
    price_source = ClickHouseForwardPriceSource(
        http_url=resolved.clickhouse_http_url,
        database="signal_engine",
        username=resolved.clickhouse_http_username,
        password=resolved.clickhouse_http_password,
    )
    publisher = (
        None
        if dry_run
        else TelegramChannelPerformancePublisher(
            bot_token=resolved.telegram_bot_token or "",
            chat_id=resolved.telegram_chat_id or "",
            message_thread_id=resolved.telegram_message_thread_id,
        )
    )
    try:
        use_case = GenerateChannelPerformanceReport(
            signal_source=PostgresDeliveredSignalSource(store.connection),
            price_source=price_source,
            publisher=publisher,
        )
        resolved_as_of = as_of or datetime.now(UTC)
        since_override = None
        eff_lookback = lookback_days
        eff_fallback = fallback_days
        if today_only:
            since_override = (
                resolved_as_of.astimezone(ZoneInfo("Europe/Moscow"))
                .replace(hour=0, minute=0, second=0, microsecond=0)
                .astimezone(UTC)
            )
            eff_lookback = 1
            eff_fallback = 1
        report = use_case.execute(
            as_of=resolved_as_of,
            lookback_days=eff_lookback,
            fallback_days=eff_fallback,
            send=not dry_run,
            since_override=since_override,
        )
        if dry_run:
            png_bytes = render_channel_performance_png(report)
            if output_path is not None:
                target = output_path
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(png_bytes)
            else:
                target = Path("var/channel-performance/dashboard.png")
                try:
                    target.parent.mkdir(parents=True, exist_ok=True)
                    target.write_bytes(png_bytes)
                except OSError:
                    target = Path(tempfile.gettempdir()) / "channel-performance-dashboard.png"
                    target.write_bytes(png_bytes)
            logger.info("Dry-run caption:\n%s", render_channel_performance_caption(report))
            logger.info("Dry-run PNG saved to %s", target)
        logger.info(
            "Channel performance report: evaluated=%s positive=%s total_return_pct=%.2f",
            report.total_evaluated,
            report.positive_count,
            report.total_return_pct,
        )
        return report
    finally:
        price_source.close()
        store.close()


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Render PNG locally without sending to Telegram")
    parser.add_argument("--output", type=Path, default=None, help="Output PNG path when --dry-run is set")
    parser.add_argument("--today", action="store_true", help="Generate 1-day dashboard for today since 00:00 MSK")
    parser.add_argument("--days", type=int, default=None, help="Optional custom lookback window in days")
    args = parser.parse_args()
    configure_logging("INFO")
    lookback = args.days if args.days is not None else 7
    fallback = args.days if args.days is not None else 30
    run_once(
        dry_run=args.dry_run,
        output_path=args.output,
        today_only=args.today,
        lookback_days=lookback,
        fallback_days=fallback,
    )


if __name__ == "__main__":
    main()
