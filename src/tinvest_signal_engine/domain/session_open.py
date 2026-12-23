"""Scheduled session boundaries, useful only during the event minute."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from zoneinfo import ZoneInfo

from tinvest_signal_engine.domain.delivery_recovery import DeliveryFreshnessDecision

# Retain support for notifications queued by the opening-only release.
SESSION_OPEN_SIGNAL_TYPE = "market_session_open"
SESSION_OPEN_VERSION = "market_sessions_v1"
SESSION_VERSION = "market_sessions_v2"
SESSION_EVENT_KINDS = frozenset({"open", "close", "break_start", "break_end"})
SESSION_SIGNAL_TYPES = frozenset("market_session_" + kind for kind in SESSION_EVENT_KINDS)
DEFAULT_KEY_SESSION_IDS = frozenset({"moex", "moex_futures", "us_stocks"})
KEY_SESSION_EVENT_KINDS = frozenset({"open", "close"})
SESSION_ALERT_MODES = frozenset({"all", "silent_secondary", "key_only"})


def normalize_session_alert_mode(raw: str | None) -> str:
    candidate = (raw or "").strip().lower()
    return candidate if candidate in SESSION_ALERT_MODES else "all"


def parse_key_session_ids(raw: str | None) -> frozenset[str]:
    if not raw:
        return DEFAULT_KEY_SESSION_IDS
    items = frozenset(part.strip().lower() for part in raw.split(",") if part.strip())
    return items or DEFAULT_KEY_SESSION_IDS


def is_key_session_event(
    *,
    session_id: str,
    event_kind: str,
    key_session_ids: frozenset[str] = DEFAULT_KEY_SESSION_IDS,
) -> bool:
    return (
        event_kind in KEY_SESSION_EVENT_KINDS
        and session_id.strip().lower() in key_session_ids
    )


def filter_session_boundaries_for_mode(
    events: tuple["SessionBoundary", ...],
    *,
    mode: str = "all",
    key_session_ids: frozenset[str] = DEFAULT_KEY_SESSION_IDS,
) -> tuple[tuple["SessionBoundary", ...], bool]:
    """Return ``(events_to_publish, disable_notification)`` for the active mode."""
    if not events:
        return (), False
    norm_mode = normalize_session_alert_mode(mode)
    if norm_mode == "all":
        return events, False
    key_events = tuple(
        event
        for event in events
        if is_key_session_event(
            session_id=event.session_id,
            event_kind=event.event_kind,
            key_session_ids=key_session_ids,
        )
    )
    if norm_mode == "key_only":
        return key_events, False
    return events, not bool(key_events)


def should_silence_session_payload(
    signal_type: str,
    payload: dict[str, object],
    *,
    mode: str = "all",
    key_session_ids: frozenset[str] = DEFAULT_KEY_SESSION_IDS,
) -> bool:
    """Return True when a session notification should be sent with disable_notification."""
    if signal_type not in SESSION_SIGNAL_TYPES:
        return False
    if payload.get("disable_notification") is True:
        return True
    if normalize_session_alert_mode(mode) == "all":
        return False
    event_kind = signal_type.removeprefix("market_session_")
    raw_events = payload.get("events")
    if isinstance(raw_events, list) and raw_events:
        session_ids = [
            str(row.get("session_id") or "")
            for row in raw_events
            if isinstance(row, dict)
        ]
    else:
        raw_sid = payload.get("session_id")
        session_ids = [str(raw_sid)] if raw_sid else []
    has_key = any(
        is_key_session_event(
            session_id=sid,
            event_kind=event_kind,
            key_session_ids=key_session_ids,
        )
        for sid in session_ids
    )
    return not has_key


@dataclass(frozen=True, slots=True)
class SessionBoundary:
    session_id: str
    title: str
    instruments: str
    event_at: datetime
    timezone_name: str
    source_url: str
    kind: str = "exchange"
    note: str = ""
    event_kind: str = "open"

    def __post_init__(self) -> None:
        require_aware(self.event_at)
        ZoneInfo(self.timezone_name)
        if self.event_at.second or self.event_at.microsecond:
            raise ValueError("session boundary must have minute precision")
        if not self.session_id or not self.title or not self.instruments:
            raise ValueError("session identity and description are required")
        if self.kind not in {"exchange", "fx_center"} or self.event_kind not in SESSION_EVENT_KINDS:
            raise ValueError("unknown session kind")
        if not self.source_url.startswith("https://"):
            raise ValueError("session source must use HTTPS")

    def is_due(self, now: datetime) -> bool:
        require_aware(now)
        return self.event_at <= now < self.event_at + timedelta(minutes=1)


def session_boundary_freshness(*, event_at: datetime, evaluated_at: datetime) -> DeliveryFreshnessDecision:
    require_aware(event_at)
    require_aware(evaluated_at)
    age = (evaluated_at - event_at).total_seconds()
    allowed = 0 <= age < 60 and not (event_at.second or event_at.microsecond)
    return DeliveryFreshnessDecision(
        allowed, "session_boundary_fresh" if allowed else "session_boundary_outside_minute",
        age, 60, event_at.astimezone(UTC).date().isoformat(),
        evaluated_at.astimezone(UTC).date().isoformat(),
    )


def require_aware(moment: datetime) -> None:
    if moment.tzinfo is None or moment.utcoffset() is None:
        raise ValueError("session time must be timezone-aware")
