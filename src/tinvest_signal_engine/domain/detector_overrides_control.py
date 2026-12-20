"""Pure domain validation for hot detector mode toggles (LIVE | SHADOW | OFF) and audit records."""

from __future__ import annotations

import re
from dataclasses import dataclass

ALLOWED_DETECTOR_MODES: frozenset[str] = frozenset({"LIVE", "SHADOW", "OFF"})
_SAFE_DETECTOR_RE = re.compile(r"^[a-zA-Z0-9_.-]{2,80}$")


@dataclass(frozen=True, slots=True)
class DetectorToggleCommand:
    detector_id: str
    new_mode: str  # LIVE | SHADOW | OFF
    scope: str  # "live" | "shadow"
    actor: str = "owner"
    reason: str = ""


@dataclass(frozen=True, slots=True)
class DetectorToggleAuditEntry:
    detector_id: str
    scope: str
    old_mode: str
    new_mode: str
    actor: str
    at_iso: str
    reason: str = ""

    def to_dict(self) -> dict[str, str]:
        return {
            "detector_id": self.detector_id,
            "scope": self.scope,
            "old_mode": self.old_mode,
            "new_mode": self.new_mode,
            "actor": self.actor,
            "at": self.at_iso,
            "reason": self.reason,
        }


def validate_detector_toggle(
    *,
    detector_id: str,
    mode: str,
    scope: str = "shadow",
    actor: str = "owner",
    reason: str = "",
) -> DetectorToggleCommand:
    """Validate detector toggle input before persisting hot-reload overrides."""
    det = (detector_id or "").strip()
    if not _SAFE_DETECTOR_RE.fullmatch(det):
        raise ValueError(f"Invalid detector_id: {detector_id!r}")
    norm_mode = (mode or "").strip().upper()
    if norm_mode not in ALLOWED_DETECTOR_MODES:
        raise ValueError(f"Unsupported mode {mode!r}; expected one of LIVE, SHADOW, OFF")
    norm_scope = (scope or "shadow").strip().lower()
    if norm_scope not in {"live", "shadow"}:
        raise ValueError(f"Unsupported scope {scope!r}; expected 'live' or 'shadow'")
    return DetectorToggleCommand(
        detector_id=det,
        new_mode=norm_mode,
        scope=norm_scope,
        actor=(actor or "owner").strip()[:64],
        reason=(reason or "").strip()[:200],
    )
