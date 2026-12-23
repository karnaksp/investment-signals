"""Pure-domain configurable night quiet-hours notification policy (Europe/Moscow)."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, datetime
from zoneinfo import ZoneInfo

MOSCOW_TZ = ZoneInfo("Europe/Moscow")
DEFAULT_QUIET_HOURS_START_MSK = 0
DEFAULT_QUIET_HOURS_END_MSK = 8
DEFAULT_QUIET_HOURS_MIN_BREAKING_IMPACT = 85
DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST: frozenset[str] = frozenset(
    {
        "breaking_news",
        "trading_status_changed",
        "market_access_changed",
    }
)
_CRITICAL_PRIORITIES: frozenset[str] = frozenset({"critical", "urgent"})
_HIGH_PRIORITIES: frozenset[str] = frozenset({"high", "critical", "urgent"})
_LOW_PRIORITIES: frozenset[str] = frozenset({"low", "medium", "normal"})


def parse_quiet_hours_allowlist(raw: str | None) -> frozenset[str]:
    """Parse comma-separated signal types allowed to emit sound during quiet hours."""
    if raw is None:
        return DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST
    stripped = raw.strip()
    if not stripped:
        return DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST
    if stripped.lower() == "none":
        return frozenset()
    return frozenset(
        item.strip().lower() for item in stripped.split(",") if item.strip()
    )


@dataclass(frozen=True, slots=True)
class QuietHoursPolicy:
    """Controls Telegram ``disable_notification`` during MSK night hours."""

    enabled: bool = False
    start_hour_msk: int = DEFAULT_QUIET_HOURS_START_MSK
    end_hour_msk: int = DEFAULT_QUIET_HOURS_END_MSK
    sound_allowlist: frozenset[str] = DEFAULT_QUIET_HOURS_SOUND_ALLOWLIST
    min_breaking_impact_for_sound: int = DEFAULT_QUIET_HOURS_MIN_BREAKING_IMPACT

    def __post_init__(self) -> None:
        if not 0 <= int(self.start_hour_msk) <= 23:
            raise ValueError(
                f"start_hour_msk must be in 0..23, got {self.start_hour_msk!r}"
            )
        if not 0 <= int(self.end_hour_msk) <= 23:
            raise ValueError(
                f"end_hour_msk must be in 0..23, got {self.end_hour_msk!r}"
            )
        object.__setattr__(self, "start_hour_msk", int(self.start_hour_msk))
        object.__setattr__(self, "end_hour_msk", int(self.end_hour_msk))
        object.__setattr__(
            self,
            "sound_allowlist",
            frozenset(
                str(item).strip().lower()
                for item in self.sound_allowlist
                if str(item).strip()
            ),
        )
        object.__setattr__(
            self,
            "min_breaking_impact_for_sound",
            max(0, int(self.min_breaking_impact_for_sound)),
        )

    def is_quiet_time(self, at_utc: datetime) -> bool:
        """Return True when ``at_utc`` falls inside ``[start_hour_msk, end_hour_msk)``."""
        if not self.enabled or self.start_hour_msk == self.end_hour_msk:
            return False
        aware = at_utc.replace(tzinfo=UTC) if at_utc.tzinfo is None else at_utc
        hour = aware.astimezone(MOSCOW_TZ).hour
        if self.start_hour_msk < self.end_hour_msk:
            return self.start_hour_msk <= hour < self.end_hour_msk
        return hour >= self.start_hour_msk or hour < self.end_hour_msk

    def should_disable_notification(
        self,
        *,
        signal_type: str,
        at_utc: datetime,
        impact_score: int | None = None,
        priority: str | None = None,
    ) -> bool:
        """Return True if this alert should be sent silently (``disable_notification=True``)."""
        if not self.is_quiet_time(at_utc):
            return False
        st = (signal_type or "").strip().lower()
        prio = (priority or "").strip().lower()
        if st not in self.sound_allowlist:
            return True
        if st != "breaking_news":
            return False
        if prio in _CRITICAL_PRIORITIES:
            return False
        if impact_score is not None:
            return impact_score < self.min_breaking_impact_for_sound
        if prio in _HIGH_PRIORITIES:
            return False
        return prio in _LOW_PRIORITIES
