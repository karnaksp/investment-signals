"""Composition root for the weekly Friday 23:00 MSK SWING Telegram dashboard."""

from __future__ import annotations

import argparse
import json
import logging
import os
import tempfile
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from tinvest_signal_engine.adapters.clickhouse_swing_store import ClickHouseSwingStore
from tinvest_signal_engine.adapters.redis_audience_analytics import (
    track_published_topic_post,
)
from tinvest_signal_engine.adapters.swing_dashboard_card import (
    TelegramSwingDashboardPublisher,
    render_swing_dashboard_caption,
    render_swing_dashboard_png,
)
from tinvest_signal_engine.domain.swing_dashboard import (
    SwingWeeklyDashboardReport,
    build_swing_weekly_dashboard_report,
)
from tinvest_signal_engine.logging_utils import configure_logging

if TYPE_CHECKING:
    pass

logger = logging.getLogger(__name__)

_DEFAULT_SWING_THREAD_SECRET_FILE = Path(
    "/var/lib/investment-signals-pro/signalctl/runtime-secrets/delivery-worker/swing-telegram-message-thread-id"
)


def resolve_swing_dashboard_target(
    *,
    thread_secret_file: Path = _DEFAULT_SWING_THREAD_SECRET_FILE,
) -> tuple[str | None, str | None, int | None]:
    """Resolve dedicated SWING topic target; NEVER falls back to TELEGRAM_MESSAGE_THREAD_ID."""
    from tinvest_signal_engine.config import load_secret

    def _get(name: str) -> str | None:
        val = (os.getenv(name) or load_secret(name, service_name="delivery_worker") or "").strip()
        return val or None

    thread_raw = _get("SWING_TELEGRAM_MESSAGE_THREAD_ID")
    if not thread_raw and os.getenv("SWING_TELEGRAM_MESSAGE_THREAD_ID") is None:
        try:
            if thread_secret_file.is_file():
                thread_raw = thread_secret_file.read_text(encoding="utf-8").strip() or None
        except OSError as exc:
            logger.debug("SWING thread secret file unreadable: %s", exc)
    if not thread_raw:
        return None, None, None
    try:
        thread_id = int(thread_raw)
    except ValueError:
        return None, None, None
    if thread_id <= 0:
        return None, None, None
    token = _get("SWING_TELEGRAM_BOT_TOKEN") or _get("TELEGRAM_BOT_TOKEN")
    chat_id = _get("SWING_TELEGRAM_CHAT_ID") or _get("TELEGRAM_CHAT_ID")
    return token, chat_id, thread_id


def _load_live_moex_prices(redis_client: Any | None) -> dict[str, Any]:
    client = redis_client
    if client is None:
        try:
            from tinvest_signal_engine.services.market_pulse import build_redis_client

            client = build_redis_client()
        except Exception as exc:
            logger.debug("Redis unavailable for SWING dashboard MTM: %s", type(exc).__name__)
            return {}
    if client is None:
        return {}
    try:
        raw = client.get("market:moex:prices")
        if not raw:
            return {}
        txt = raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw)
        data = json.loads(txt)
        return data if isinstance(data, dict) else {}
    except Exception as exc:
        logger.warning("Failed to load market:moex:prices for SWING dashboard: %s", type(exc).__name__)
        return {}


def run_swing_weekly_dashboard(
    *,
    dry_run: bool = False,
    as_of: datetime | None = None,
    lookback_days: int = 7,
    fallback_days: int = 30,
    output_path: Path | None = None,
    store: Any | None = None,
    redis_client: Any | None = None,
    publisher: Any | None = None,
) -> SwingWeeklyDashboardReport:
    """Build and optionally publish the weekly SWING PNG dashboard."""
    resolved_as_of = as_of or datetime.now(UTC)
    active_store = store or ClickHouseSwingStore()
    live_prices = _load_live_moex_prices(redis_client)

    records = active_store.load_recent_outcomes(days=lookback_days, limit=500)
    report = build_swing_weekly_dashboard_report(
        records,
        as_of=resolved_as_of,
        lookback_days=lookback_days,
        live_prices=live_prices,
        used_fallback=False,
    )
    if report.total_count == 0 and fallback_days > lookback_days:
        fallback_records = active_store.load_recent_outcomes(days=fallback_days, limit=500)
        report = build_swing_weekly_dashboard_report(
            fallback_records,
            as_of=resolved_as_of,
            lookback_days=fallback_days,
            live_prices=live_prices,
            used_fallback=True,
        )

    if dry_run:
        png_bytes = render_swing_dashboard_png(report)
        if output_path is not None:
            target = output_path
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_bytes(png_bytes)
        else:
            target = Path("var/swing-dashboard/weekly_dashboard.png")
            try:
                target.parent.mkdir(parents=True, exist_ok=True)
                target.write_bytes(png_bytes)
            except OSError:
                target = Path(tempfile.gettempdir()) / "swing-weekly-dashboard.png"
                target.write_bytes(png_bytes)
        logger.info("SWING dashboard dry-run caption:\n%s", render_swing_dashboard_caption(report))
        logger.info("SWING dashboard dry-run PNG saved to %s (%d bytes)", target, len(png_bytes))
    else:
        resolved_thread_id: int | None = None
        if publisher is not None:
            active_publisher = publisher
            resolved_thread_id = getattr(publisher, "_message_thread_id", None)
        else:
            token, chat_id, thread_id = resolve_swing_dashboard_target()
            if not token or not chat_id or thread_id is None:
                raise ValueError(
                    "Dedicated SWING Telegram target (bot token, chat id, SWING_TELEGRAM_MESSAGE_THREAD_ID) must be configured"
                )
            resolved_thread_id = thread_id
            active_publisher = TelegramSwingDashboardPublisher(
                bot_token=token,
                chat_id=chat_id,
                message_thread_id=thread_id,
            )
        msg_id = active_publisher.publish(report)
        track_published_topic_post(
            thread_id=resolved_thread_id,
            category="briefing",
            label="Дашборд SWING (неделя)",
            message_id=msg_id,
        )

    logger.info(
        "SWING weekly dashboard: total=%s closed=%s open=%s realized=%.2f mtm=%.2f fallback=%s",
        report.total_count,
        report.closed_count,
        report.open_count,
        report.realized_return_pct,
        report.open_mtm_total_pct,
        report.used_fallback,
    )
    return report


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--dry-run", action="store_true", help="Render PNG locally without sending to Telegram")
    parser.add_argument("--output", type=Path, default=None, help="Output PNG path when --dry-run is set")
    parser.add_argument("--days", type=int, default=7, help="Primary lookback window in days")
    parser.add_argument("--fallback-days", type=int, default=30, help="Fallback window if primary is empty")
    args = parser.parse_args()
    configure_logging("INFO")
    run_swing_weekly_dashboard(
        dry_run=args.dry_run,
        output_path=args.output,
        lookback_days=args.days,
        fallback_days=args.fallback_days,
    )


if __name__ == "__main__":
    main()
