"""Framework-independent records and invariants for reliable processing."""

from __future__ import annotations

from dataclasses import dataclass
from hashlib import sha256
from typing import TYPE_CHECKING
from uuid import UUID, uuid5

if TYPE_CHECKING:
    from collections.abc import Iterable
    from datetime import datetime


_OUTBOX_NAMESPACE = UUID("f5bdc8cb-3731-5755-8136-f510a6c4c2e3")
DELIVERY_DESTINATIONS = frozenset({"telegram", "webhook"})
PROVENANCE_STATUSES = frozenset({"complete", "legacy"})
_MANUALLY_RETRYABLE_DELIVERY_FAILURES = frozenset(
    {
        "delivery_network_error",
        "delivery_timeout",
        "delivery_http_429",
    }
)
_POLICY_SUPPRESSED_DELIVERY_REASONS = frozenset(
    {
        "session_boundary_outside_minute",
        "delivery_event_age_exceeded",
        "delivery_event_crossed_session",
        "delivery_event_time_unavailable",
        "delivery_event_time_in_future",
        "notional_below_delivery_threshold",
        "detector_muted_in_cockpit",
        "us_session_unlinked_instrument",
        "thin_session_structural_blocked",
        "pattern_dampened_below_threshold",
        "asset_report_stale_or_invalid",
        "quiet_hours_msk_blocked",
        "shadow_manual_override",
        "config_shadow_override",
        "shadow_policy_not_promoted",
        "short_not_available_in_tinvest",
        "us_market_holiday_blocked",
    }
)
_POLICY_SUPPRESSED_DELIVERY_PREFIXES = ("pre_entry_",)


class EventReplayConflict(RuntimeError):
    """An event id or broker position was reused with different content."""


@dataclass(frozen=True)
class SignalRecord:
    signal_id: str
    detected_at: datetime
    instrument_id: str
    ticker: str
    class_code: str
    alias: str
    source_event_type: str
    signal_type: str
    severity: int
    metric_value: float
    baseline_value: float
    z_score: float
    window_seconds: int
    summary: str
    payload: dict[str, object]
    source_event_id: str | None
    source_event_at: datetime | None
    signal_schema_version: str
    expectation_catalog_version: str | None
    detector_config_version: str | None
    delivery_config_version: str | None
    cost_model_version: str | None
    provenance_status: str

    def __post_init__(self) -> None:
        if self.provenance_status not in PROVENANCE_STATUSES:
            raise ValueError("unsupported signal provenance_status")
        if self.provenance_status == "complete":
            required = (
                self.source_event_id,
                self.source_event_at,
                self.expectation_catalog_version,
                self.detector_config_version,
                self.delivery_config_version,
                self.cost_model_version,
            )
            if any(value is None or value == "" for value in required):
                raise ValueError("complete signal provenance requires all versions")


@dataclass(frozen=True)
class DeliveryTarget:
    destination_type: str
    destination_key: str

    def __post_init__(self) -> None:
        if self.destination_type not in DELIVERY_DESTINATIONS:
            raise ValueError(
                f"Unsupported delivery destination: {self.destination_type!r}"
            )
        if not self.destination_key:
            raise ValueError("delivery destination key must not be empty")

    @property
    def key_hash(self) -> bytes:
        return sha256(self.destination_key.encode("utf-8")).digest()


@dataclass(frozen=True)
class PreparedSignal:
    signal: SignalRecord
    delivery_targets: tuple[DeliveryTarget, ...] = ()


@dataclass(frozen=True)
class DeliveryTask:
    outbox_id: str
    signal_id: str
    destination_type: str
    payload: dict[str, object]
    attempt_count: int
    previous_error_code: str | None = None

    def __post_init__(self) -> None:
        if self.destination_type not in DELIVERY_DESTINATIONS:
            raise ValueError(
                f"Unsupported delivery destination: {self.destination_type!r}"
            )
        if self.attempt_count < 1:
            raise ValueError("claimed delivery attempt_count must be positive")


@dataclass(frozen=True)
class DeadLetterDelivery:
    """Minimal sealed state used to decide an operator-requested retry."""

    outbox_id: str
    destination_type: str
    status: str
    attempt_count: int
    last_error_code: str | None

    def __post_init__(self) -> None:
        if self.destination_type not in DELIVERY_DESTINATIONS:
            raise ValueError(
                f"Unsupported delivery destination: {self.destination_type!r}"
            )
        if self.attempt_count < 0:
            raise ValueError("delivery attempt_count must not be negative")


@dataclass(frozen=True)
class ManualDeliveryRetryDecision:
    allowed: bool
    reason_code: str


def manual_delivery_retry_decision(
    delivery: DeadLetterDelivery,
) -> ManualDeliveryRetryDecision:
    """Allow a manual replay only for transient, terminal delivery failures.

    Permanent configuration and Telegram 4xx failures are deliberately excluded:
    replaying them cannot heal the cause and may create duplicate notifications.
    """
    if delivery.status != "dead_letter":
        return ManualDeliveryRetryDecision(
            allowed=False,
            reason_code="delivery_not_dead_letter",
        )
    if is_transient_delivery_failure(delivery.last_error_code):
        return ManualDeliveryRetryDecision(
            allowed=True,
            reason_code="transient_failure_retry_allowed",
        )
    return ManualDeliveryRetryDecision(
        allowed=False,
        reason_code="delivery_failure_not_retryable",
    )


def is_transient_delivery_failure(reason_code: str | None) -> bool:
    """Return whether an external send failed after a retryable attempt.

    These failures also prove that the signal passed the realtime freshness
    gate before the first external attempt. A bounded retry may therefore
    continue without converting the original failure into a stale-event error.
    """
    reason = (reason_code or "").strip().lower()
    if reason in _MANUALLY_RETRYABLE_DELIVERY_FAILURES:
        return True
    if reason.startswith("delivery_http_"):
        status_code = reason.removeprefix("delivery_http_")
        return status_code.isdigit() and 500 <= int(status_code) <= 599
    return False


def is_policy_suppressed_delivery_reason(reason_code: str | None) -> bool:
    """Return whether a dead-letter reason reflects a delivery policy/freshness gate."""
    reason = (reason_code or "").strip().lower()
    if not reason:
        return False
    return reason in _POLICY_SUPPRESSED_DELIVERY_REASONS or reason.startswith(
        _POLICY_SUPPRESSED_DELIVERY_PREFIXES
    )


def classify_delivery_outbox_outcome(
    status: str | None,
    last_error_code: str | None,
) -> str:
    """Classify a delivery_outbox row without mixing policy drops with transport errors."""
    norm_status = (status or "").strip().lower()
    if norm_status == "delivered":
        return "delivered"
    if norm_status in {"pending", "delivering"}:
        return "in_flight"
    if norm_status == "dead_letter":
        if is_policy_suppressed_delivery_reason(last_error_code):
            return "policy_suppressed"
        return "failed_transport"
    if norm_status in {"failed", "expired"}:
        return "failed_transport"
    return "other"


def summarize_delivery_outbox_counts(
    rows: Iterable[tuple[str | None, str | None, int]],
) -> dict[str, int]:
    """Aggregate grouped (status, last_error_code, count) rows into explicit telemetry."""
    delivered = 0
    failed_transport = 0
    policy_suppressed = 0
    dead_letter = 0
    in_flight = 0
    total = 0
    for status, last_error_code, raw_count in rows:
        cnt = max(0, int(raw_count or 0))
        if cnt == 0:
            continue
        total += cnt
        norm_status = (status or "").strip().lower()
        if norm_status == "dead_letter":
            dead_letter += cnt
        bucket = classify_delivery_outbox_outcome(status, last_error_code)
        if bucket == "delivered":
            delivered += cnt
        elif bucket == "policy_suppressed":
            policy_suppressed += cnt
        elif bucket == "failed_transport":
            failed_transport += cnt
        elif bucket == "in_flight":
            in_flight += cnt
    return {
        "delivered_24h": delivered,
        "failed_24h": failed_transport,
        "failed_transport_24h": failed_transport,
        "policy_suppressed_24h": policy_suppressed,
        "dead_letter_24h": dead_letter,
        "in_flight_24h": in_flight,
        "total_24h": total,
    }


@dataclass(frozen=True)
class RetryDecision:
    dead_letter: bool
    delay_seconds: int


def retry_decision(
    *,
    attempt_count: int,
    maximum_attempts: int,
    base_delay_seconds: int,
    maximum_delay_seconds: int,
) -> RetryDecision:
    if attempt_count < 1:
        raise ValueError("attempt_count must be positive")
    if maximum_attempts < 1:
        raise ValueError("maximum_attempts must be positive")
    if attempt_count >= maximum_attempts:
        return RetryDecision(dead_letter=True, delay_seconds=0)
    exponent = min(attempt_count - 1, 30)
    delay = max(1, base_delay_seconds) * (2**exponent)
    return RetryDecision(
        dead_letter=False,
        delay_seconds=min(delay, max(1, maximum_delay_seconds)),
    )


def deterministic_outbox_id(
    signal_id: str,
    destination_type: str,
    destination_key_hash: bytes,
) -> str:
    if len(destination_key_hash) != 32:
        raise ValueError("destination_key_hash must be SHA-256")
    name = f"{signal_id}\x1f{destination_type}\x1f{destination_key_hash.hex()}"
    return str(uuid5(_OUTBOX_NAMESPACE, name))
