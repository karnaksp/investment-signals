"""Realtime Telegram notifications for market opens, closes and breaks."""

import argparse
import json
import logging
import os
import tempfile
from datetime import UTC, datetime, timedelta
from pathlib import Path

from tinvest_signal_engine.adapters.postgres_reliability import (
    connect_reliable_processing_store,
)
from tinvest_signal_engine.adapters.session_calendar import ExchangeSessionCalendar
from tinvest_signal_engine.adapters.session_open_message import (
    boundary_payload,
    render_session_boundary_html,
)
from tinvest_signal_engine.adapters.session_open_publisher import (
    PostgresSessionBoundaryPublisher,
)
from tinvest_signal_engine.adapters.worker_health_file import WorkerHealthFileSink
from tinvest_signal_engine.application.session_open import AnnounceSessionBoundaries
from tinvest_signal_engine.application.worker_health import WorkerHealthTracker
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.reliable_processing import DeliveryTarget
from tinvest_signal_engine.domain.session_open import (
    filter_session_boundaries_for_mode,
    normalize_session_alert_mode,
    parse_key_session_ids,
)
from tinvest_signal_engine.logging_utils import configure_logging
from tinvest_signal_engine.services.graceful_shutdown import graceful_shutdown_event

logger = logging.getLogger(__name__)


def load_calendar() -> ExchangeSessionCalendar:
    path = Path(os.getenv("SESSION_OPEN_POLICY_FILE", "conf/market-sessions.json"))
    return ExchangeSessionCalendar(json.loads(path.read_text()))


def classify_session_calendar_health(
    *,
    unavailable: tuple[str, ...],
    unexpected_unavailable: tuple[str, ...],
    session_count: int,
) -> tuple[bool, str | None]:
    """Treat partial expired coverage as healthy degraded-free partial service.

    Mark the worker unhealthy only on unexpected calendar failures or when no
    configured session remains covered.
    """
    if unexpected_unavailable:
        return False, "session_calendar_unavailable"
    if session_count <= 0 or len(unavailable) >= session_count:
        return False, "session_calendar_unavailable"
    return True, None


def session_delivery_target(settings: RuntimeSettings) -> DeliveryTarget:
    if settings.session_alert_telegram_enabled:
        chat_id = settings.session_alert_telegram_chat_id
        thread_id = settings.session_alert_telegram_message_thread_id
    else:
        chat_id = settings.telegram_chat_id
        thread_id = settings.telegram_message_thread_id
    if not chat_id:
        raise ValueError("Telegram destination is required for session notifications")
    return DeliveryTarget("telegram", f"{chat_id}:{thread_id or ''}")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preview", action="store_true", help="Print the next 24 hours; no database or sending")
    parser.add_argument("--at", type=datetime.fromisoformat, help="Preview time with an explicit UTC offset")
    args = parser.parse_args()
    if args.at and not args.preview:
        parser.error("--at is available only with --preview")
    configure_logging("INFO")
    calendar = load_calendar()
    if not calendar.enabled:
        logger.info("Session opening notifications disabled")
        return
    if args.preview:
        from collections import defaultdict

        now = args.at or datetime.now(UTC)
        upcoming = {item.session_id + item.event_kind + item.event_at.isoformat(): item
                    for day in (now, now + timedelta(days=1))
                    for item in calendar.boundaries(now=day)
                    if now <= item.event_at < now + timedelta(days=1)}
        groups = defaultdict(list)
        for item in upcoming.values():
            groups[(item.event_at, item.event_kind)].append(item)
        alert_mode = normalize_session_alert_mode(os.getenv("SESSION_ALERT_MODE"))
        key_session_ids = parse_key_session_ids(os.getenv("SESSION_ALERT_KEY_SESSIONS"))
        loud_count = silent_count = suppressed_count = 0
        for (at, _), events in sorted(groups.items()):
            selected, disable_notification = filter_session_boundaries_for_mode(
                tuple(sorted(events, key=lambda e: e.session_id)),
                mode=alert_mode,
                key_session_ids=key_session_ids,
            )
            if not selected:
                suppressed_count += 1
                continue
            if disable_notification:
                silent_count += 1
                tag = "[SILENT]"
            else:
                loud_count += 1
                tag = "[LOUD]"
            print(tag, at.isoformat(), render_session_boundary_html(
                boundary_payload(selected, display_timezone=calendar.display_timezone)), "\n")
        print(
            f"Summary (mode={alert_mode}): total={len(groups)} "
            f"loud={loud_count} silent={silent_count} suppressed={suppressed_count}"
        )
        if calendar.unavailable:
            raise RuntimeError("Some session calendars are unavailable")
        return
    settings = RuntimeSettings.from_env(service_name="session_open_worker")
    target = session_delivery_target(settings)
    store = connect_reliable_processing_store(settings)
    publisher = PostgresSessionBoundaryPublisher(store=store, target=target,
        display_timezone=calendar.display_timezone)
    use_case = AnnounceSessionBoundaries(
        calendar=calendar,
        publisher=publisher,
        alert_mode=settings.session_alert_mode,
        key_session_ids=settings.session_alert_key_sessions,
    )
    health = WorkerHealthTracker(worker_id="session_open_worker", sink=WorkerHealthFileSink(
        Path(
            os.getenv("SESSION_OPEN_HEALTH_PATH")
            or (Path(tempfile.gettempdir()) / "session-open-worker.json")
        )), stale_after_seconds=60)
    last_unavailable: tuple[str, ...] = ()
    try:
        with graceful_shutdown_event(logger=logger, worker="session_open_worker") as stop:
            while not stop.is_set():
                health.heartbeat()
                try:
                    # Warm the day's calendars before sampling the delivery
                    # timestamp, so cold-start computation cannot backdate alerts.
                    calendar.boundaries(now=datetime.now(UTC))
                    queued = use_case.execute(now=datetime.now(UTC))
                    is_healthy, reason_code = classify_session_calendar_health(
                        unavailable=calendar.unavailable,
                        unexpected_unavailable=calendar.unexpected_unavailable,
                        session_count=calendar.session_count,
                    )
                    if not is_healthy:
                        health.failed(reason_code or "session_calendar_unavailable")
                    else:
                        if calendar.unavailable and calendar.unavailable != last_unavailable:
                            logger.warning(
                                "Session worker healthy with partial coverage; suppressed expired sessions: %s",
                                ",".join(calendar.unavailable),
                            )
                        health.succeeded(force=bool(queued))
                    last_unavailable = calendar.unavailable
                    if queued:
                        logger.info("Session boundary notices queued: %s", queued)
                except Exception:
                    health.failed("session_open_cycle_failed")
                    logger.exception("Session opening cycle failed")
                    raise  # Supervisor restart also recreates a broken DB connection.
                stop.wait(5)
    finally:
        store.close()


if __name__ == "__main__":
    main()
