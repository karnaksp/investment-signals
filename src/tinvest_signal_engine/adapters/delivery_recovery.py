"""Map durable delivery payloads to the application recovery guard."""

from __future__ import annotations

from datetime import UTC, date, datetime
from typing import TYPE_CHECKING
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.asset_positions import (
    ASSET_REPORT_VERSION,
    asset_report_freshness,
)
from tinvest_signal_engine.domain.bond_convergence import (
    BOND_CONVERGENCE_MAX_DELIVERY_AGE_SECONDS,
    BOND_CONVERGENCE_SIGNAL_TYPE,
    bond_convergence_freshness,
)
from tinvest_signal_engine.domain.commodity_positions import DIGEST_VERSION
from tinvest_signal_engine.domain.daily_positions import (
    REPORT_SIGNAL_TYPE,
    REPORT_VERSION,
    daily_report_freshness,
)
from tinvest_signal_engine.domain.delivery_recovery import (
    DeliveryFreshnessDecision,
)
from tinvest_signal_engine.domain.session_open import (
    SESSION_OPEN_VERSION,
    SESSION_SIGNAL_TYPES,
    SESSION_VERSION,
    session_boundary_freshness,
)
from tinvest_signal_engine.serialization import parse_timestamp

if TYPE_CHECKING:
    from collections.abc import Callable

    from tinvest_signal_engine.application.delivery_recovery import (
        DeliveryRecoveryGuard,
    )
    from tinvest_signal_engine.domain.reliable_processing import DeliveryTask


def _validate_session_event_at(task: DeliveryTask) -> datetime:
    payload = task.payload["payload"]
    if payload["session_version"] not in {SESSION_OPEN_VERSION, SESSION_VERSION}:
        raise ValueError("unknown session version")
    if payload["session_version"] == SESSION_OPEN_VERSION and task.payload["signal_type"] != "market_session_open":
        raise ValueError("legacy notices support openings only")
    if payload["session_version"] == SESSION_VERSION:
        kind = payload["event_kind"]
        if task.payload["signal_type"] != "market_session_" + kind or not payload.get("events"):
            raise ValueError("session kind/source mismatch")
    raw_open, raw_source = payload.get("event_at") or payload.get("opens_at"), task.payload["source_event_at"]
    if not isinstance(raw_open, str) or not isinstance(raw_source, str):
        raise ValueError("session times must be ISO timestamps")
    opens_at = datetime.fromisoformat(raw_open)
    if opens_at != datetime.fromisoformat(raw_source):
        raise ValueError("session source time mismatch")
    return opens_at


def _evaluate_report_freshness(payload: object, now: datetime) -> DeliveryFreshnessDecision:
    if not isinstance(payload, dict):
        raise ValueError("unknown daily report version")
    if payload.get("daily_report_version") == ASSET_REPORT_VERSION:
        primary = payload["sections"][0]
        if ((payload.get("source_exchange"), payload.get("period")) not in {
            ("SHFE", "daily"), ("CFTC", "weekly"), ("ICE", "weekly"), ("MOEX", "daily"),
        } or any(payload[key] != primary[field] for key, field in (
            ("source_exchange", "source"), ("period", "period"),
            ("trading_day", "trading_day"), ("previous_day", "previous_day"),
        ))):
            raise ValueError("invalid asset report primary source")
        return asset_report_freshness(
            trading_day=date.fromisoformat(payload["trading_day"]),
            previous_day=date.fromisoformat(payload["previous_day"]), period=payload["period"],
            generated_at=parse_timestamp(payload["report_generated_at"]), evaluated_at=now,
        )
    legacy = payload.get("daily_report_version") == REPORT_VERSION and payload.get("source_exchange") == "SHFE"
    digest = (payload.get("daily_report_version") == DIGEST_VERSION
              and payload.get("source_exchange") == "MULTI" and payload.get("primary_source") == "SHFE")
    if not (legacy or digest):
        raise ValueError("unknown daily report source")
    return daily_report_freshness(
        trading_day=date.fromisoformat(payload["trading_day"]),
        previous_day=date.fromisoformat(payload["previous_day"]),
        generated_at=parse_timestamp(payload["report_generated_at"]), evaluated_at=now,
    )


class QueuedDeliveryRecoveryAdapter:
    def __init__(self, guard: DeliveryRecoveryGuard, *, clock: Callable[[], datetime] | None = None) -> None:
        self._guard = guard
        self._clock = clock or (lambda: datetime.now(UTC))

    def evaluate(self, task: DeliveryTask) -> DeliveryFreshnessDecision:
        if task.payload.get("signal_type") in SESSION_SIGNAL_TYPES:
            now = self._clock()
            try:
                return session_boundary_freshness(
                    event_at=_validate_session_event_at(task),
                    evaluated_at=now,
                )
            except (KeyError, TypeError, ValueError):
                return DeliveryFreshnessDecision(
                    allow_external_delivery=False,
                    reason_code="session_boundary_invalid",
                    event_age_seconds=None,
                    maximum_event_age_seconds=60,
                    source_session=None,
                    evaluated_session=now.date().isoformat(),
                )
        if task.payload.get("signal_type") == REPORT_SIGNAL_TYPE:
            payload = task.payload.get("payload")
            now = self._clock()
            try:
                return _evaluate_report_freshness(payload, now)
            except (IndexError, KeyError, TypeError, ValueError):
                return DeliveryFreshnessDecision(
                    allow_external_delivery=False,
                    reason_code="daily_report_invalid",
                    event_age_seconds=None,
                    maximum_event_age_seconds=21600,
                    source_session=None,
                    evaluated_session=now.date().isoformat(),
                )
        if task.payload.get("signal_type") == BOND_CONVERGENCE_SIGNAL_TYPE:
            now = self._clock()
            try:
                raw_source = task.payload.get("source_event_at")
                raw_detected = task.payload.get("detected_at")
                if not isinstance(raw_source, (str, datetime)) or not isinstance(raw_detected, (str, datetime)):
                    raise ValueError("bond convergence timestamps missing")
                source_at = parse_timestamp(raw_source)
                detected_at = parse_timestamp(raw_detected)
                return bond_convergence_freshness(
                    source_event_at=source_at,
                    detected_at=detected_at,
                    evaluated_at=now,
                )
            except (KeyError, TypeError, ValueError):
                return DeliveryFreshnessDecision(
                    allow_external_delivery=False,
                    reason_code="bond_convergence_invalid",
                    event_age_seconds=None,
                    maximum_event_age_seconds=BOND_CONVERGENCE_MAX_DELIVERY_AGE_SECONDS,
                    source_session=None,
                    evaluated_session=now.astimezone(ZoneInfo("Europe/Moscow")).date().isoformat(),
                )
        raw_source_at = task.payload.get("source_event_at")
        source_event_at: datetime | None = None
        if isinstance(raw_source_at, (str, datetime)):
            try:
                source_event_at = parse_timestamp(raw_source_at)
            except (TypeError, ValueError):
                source_event_at = None
        signal_type = str(task.payload.get("signal_type") or "unknown")
        return self._guard.evaluate(
            source_event_at=source_event_at,
            signal_type=signal_type,
        )
