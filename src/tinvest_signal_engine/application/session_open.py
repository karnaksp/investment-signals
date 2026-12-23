"""Announce current session boundaries, grouping simultaneous markets."""

from datetime import datetime
from typing import Protocol

from tinvest_signal_engine.domain.session_open import (
    DEFAULT_KEY_SESSION_IDS,
    SessionBoundary,
    filter_session_boundaries_for_mode,
    normalize_session_alert_mode,
    require_aware,
)


class SessionCalendar(Protocol):
    def boundaries(self, *, now: datetime) -> tuple[SessionBoundary, ...]: ...


class SessionPublisher(Protocol):
    def publish(
        self,
        events: tuple[SessionBoundary, ...],
        *,
        generated_at: datetime,
        disable_notification: bool = False,
    ) -> bool: ...


class AnnounceSessionBoundaries:
    def __init__(
        self,
        *,
        calendar: SessionCalendar,
        publisher: SessionPublisher,
        alert_mode: str = "all",
        key_session_ids: frozenset[str] = DEFAULT_KEY_SESSION_IDS,
    ) -> None:
        self._calendar, self._publisher = calendar, publisher
        self._alert_mode = normalize_session_alert_mode(alert_mode)
        self._key_session_ids = key_session_ids

    def execute(self, *, now: datetime) -> int:
        require_aware(now)
        groups: dict[tuple[datetime, str], list[SessionBoundary]] = {}
        for event in self._calendar.boundaries(now=now):
            if event.is_due(now):
                groups.setdefault((event.event_at, event.event_kind), []).append(event)
        published = 0
        for _, events in sorted(groups.items()):
            selected, disable_notification = filter_session_boundaries_for_mode(
                tuple(sorted(events, key=lambda e: e.session_id)),
                mode=self._alert_mode,
                key_session_ids=self._key_session_ids,
            )
            if not selected:
                continue
            if disable_notification:
                published += int(
                    self._publisher.publish(
                        selected,
                        generated_at=now,
                        disable_notification=True,
                    )
                )
            else:
                published += int(self._publisher.publish(selected, generated_at=now))
        return published
