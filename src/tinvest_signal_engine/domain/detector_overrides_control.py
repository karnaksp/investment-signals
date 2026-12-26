"""Pure domain validation for hot detector mode toggles (LIVE | SHADOW | OFF) and audit records."""

from __future__ import annotations

import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass

ALLOWED_DETECTOR_MODES: frozenset[str] = frozenset({"LIVE", "SHADOW", "OFF"})
ALLOWED_BULK_DETECTOR_ACTIONS: frozenset[str] = frozenset(
    {"LIVE", "SHADOW", "OFF", "AUTO", "RECALIBRATE"}
)
MAX_BULK_DETECTOR_IDS = 500
_SAFE_DETECTOR_RE = re.compile(r"^[a-zA-Z0-9_.-]{2,80}$")
# Fail-safe precedence when shadow and live manual override maps disagree.
_MODE_RESTRICTIVENESS: dict[str, int] = {"LIVE": 0, "SHADOW": 1, "OFF": 2}


def normalize_override_mode(raw: object) -> str | None:
    """Return normalized mode (LIVE | SHADOW | OFF) or None if unsupported."""
    mode = str(raw or "").strip().upper()
    return mode if mode in ALLOWED_DETECTOR_MODES else None


def normalize_override_map(raw_map: Mapping[object, object] | None) -> dict[str, str]:
    """Filter and normalize a mapping of detector_id -> mode."""
    if not isinstance(raw_map, Mapping):
        return {}
    out: dict[str, str] = {}
    for k, v in raw_map.items():
        det = (
            k.decode("utf-8", errors="ignore").strip()
            if isinstance(k, (bytes, bytearray))
            else str(k).strip()
        )
        mode_raw = (
            v.decode("utf-8", errors="ignore")
            if isinstance(v, (bytes, bytearray))
            else v
        )
        mode = normalize_override_mode(mode_raw)
        if det and mode is not None:
            out[det] = mode
    return out


def merge_manual_overrides(
    shadow_overrides: Mapping[object, object] | None,
    live_overrides: Mapping[object, object] | None,
) -> dict[str, str]:
    """Merge shadow and live manual override maps (restrictive wins: OFF > SHADOW > LIVE)."""
    sh = normalize_override_map(shadow_overrides)
    lv = normalize_override_map(live_overrides)
    merged: dict[str, str] = dict(sh)
    for det, mode in lv.items():
        prev = merged.get(det)
        if prev is None or _MODE_RESTRICTIVENESS[mode] > _MODE_RESTRICTIVENESS[prev]:
            merged[det] = mode
    return merged


def parse_signal_type_csv(raw: str | None) -> frozenset[str]:
    """Parse comma-separated signal type identifiers into a clean frozenset."""
    if not raw:
        return frozenset()
    items = [part.strip() for part in raw.split(",")]
    return frozenset(item for item in items if _SAFE_DETECTOR_RE.fullmatch(item))


def parse_quiet_hour(raw: str | int | None, default: int) -> int:
    """Parse hour-of-day in [0, 23], falling back to ``default`` on invalid input."""
    if raw is None or (isinstance(raw, str) and not raw.strip()):
        return default
    try:
        val = int(raw)
    except (TypeError, ValueError):
        return default
    return val if 0 <= val <= 23 else default


@dataclass(frozen=True, slots=True)
class DetectorRotationConfig:
    """Non-secret env-driven detector rotation & quiet-hours guard configuration."""

    force_shadow_types: frozenset[str] = frozenset()
    promote_shadow_types: frozenset[str] = frozenset()
    quiet_hours_blocked_types: frozenset[str] = frozenset()
    quiet_hours_msk_start: int = 0
    quiet_hours_msk_end: int = 7

    def to_dict(self) -> dict[str, object]:
        return {
            "force_shadow_types": sorted(self.force_shadow_types),
            "promote_shadow_types": sorted(self.promote_shadow_types),
            "quiet_hours_blocked_types": sorted(self.quiet_hours_blocked_types),
            "quiet_hours_msk_start": self.quiet_hours_msk_start,
            "quiet_hours_msk_end": self.quiet_hours_msk_end,
        }


@dataclass(frozen=True, slots=True)
class ResolvedDetectorMode:
    """Single source of truth for effective detector mode across tables and policy."""

    effective_mode: str  # LIVE | SHADOW | OFF
    manual_override: str | None
    override_source: str | None  # shadow | live | both | config | None
    is_manual: bool
    reason_code: str

    def to_dict(self) -> dict[str, object]:
        return {
            "effective_mode": self.effective_mode,
            "manual_override": self.manual_override,
            "override_source": self.override_source,
            "is_manual": self.is_manual,
            "reason_code": self.reason_code,
        }


def resolve_detector_effective_state(
    signal_type: str,
    *,
    policy_state: Mapping[str, object] | None = None,
    shadow_overrides: Mapping[object, object] | None = None,
    live_overrides: Mapping[object, object] | None = None,
    default_mode: str = "SHADOW",
    config_shadow_types: Iterable[str] = (),
    config_promote_shadow_types: Iterable[str] = (),
) -> ResolvedDetectorMode:
    """Resolve effective mode consistently for Shadow Lab, live detectors, and DeliveryPolicy.

    Precedence:
    1. Manual Cockpit overrides across both ``shadow`` and ``live`` namespaces
       (fail-safe: OFF > SHADOW > LIVE).
    2. Env rotation force-shadow list (e.g. ``confirmed_impulse_short`` -> SHADOW).
    3. ``default_mode == "LIVE"`` for built-in live rollout detectors.
    4. Auto-audit ``policy_state``: ``disabled`` -> OFF (config promote cannot override!),
       ``auto_promoted`` -> LIVE.
    5. Env rotation promote list (owner-approved candidate promotion after net audit).
    6. Fallback ``SHADOW``.
    """
    sh = normalize_override_map(shadow_overrides)
    lv = normalize_override_map(live_overrides)
    in_sh = signal_type in sh
    in_lv = signal_type in lv
    if in_sh or in_lv:
        if in_sh and in_lv:
            source = "both"
            merged_mode = (
                lv[signal_type]
                if _MODE_RESTRICTIVENESS[lv[signal_type]] > _MODE_RESTRICTIVENESS[sh[signal_type]]
                else sh[signal_type]
            )
        elif in_sh:
            source = "shadow"
            merged_mode = sh[signal_type]
        else:
            source = "live"
            merged_mode = lv[signal_type]
        return ResolvedDetectorMode(
            effective_mode=merged_mode,
            manual_override=merged_mode,
            override_source=source,
            is_manual=True,
            reason_code="manual_override",
        )

    if signal_type in set(config_shadow_types):
        return ResolvedDetectorMode(
            effective_mode="SHADOW",
            manual_override=None,
            override_source="config",
            is_manual=False,
            reason_code="config_shadow_override",
        )

    if default_mode.upper() == "LIVE":
        return ResolvedDetectorMode(
            effective_mode="LIVE",
            manual_override=None,
            override_source=None,
            is_manual=False,
            reason_code="default_live",
        )

    ps = policy_state or {}
    disabled = set(ps.get("disabled") or ())  # type: ignore[arg-type]
    if signal_type in disabled:
        return ResolvedDetectorMode(
            effective_mode="OFF",
            manual_override=None,
            override_source=None,
            is_manual=False,
            reason_code="shadow_policy_disabled",
        )
    promoted = set(ps.get("auto_promoted") or ())  # type: ignore[arg-type]
    if signal_type in promoted:
        return ResolvedDetectorMode(
            effective_mode="LIVE",
            manual_override=None,
            override_source=None,
            is_manual=False,
            reason_code="shadow_auto_promoted_live",
        )
    if signal_type in set(config_promote_shadow_types):
        return ResolvedDetectorMode(
            effective_mode="LIVE",
            manual_override=None,
            override_source="config",
            is_manual=False,
            reason_code="shadow_config_promoted_live",
        )
    return ResolvedDetectorMode(
        effective_mode="SHADOW",
        manual_override=None,
        override_source=None,
        is_manual=False,
        reason_code="shadow_policy_not_promoted",
    )


def build_override_summary(
    shadow_overrides: Mapping[object, object] | None,
    live_overrides: Mapping[object, object] | None,
    *,
    visible_detector_ids: Iterable[str] = (),
) -> dict[str, object]:
    """Summarize overrides consistently so UI counters explain visible vs unmatched keys."""
    sh = normalize_override_map(shadow_overrides)
    lv = normalize_override_map(live_overrides)
    merged = merge_manual_overrides(sh, lv)
    visible = {str(x).strip() for x in visible_detector_ids if str(x).strip()}
    sources: dict[str, str] = {}
    conflicts: list[str] = []
    for det in sorted(merged):
        in_sh = det in sh
        in_lv = det in lv
        if in_sh and in_lv:
            sources[det] = "both"
            if sh[det] != lv[det]:
                conflicts.append(det)
        elif in_sh:
            sources[det] = "shadow"
        else:
            sources[det] = "live"
    visible_manual = sorted(det for det in merged if det in visible)
    unmatched = sorted(det for det in merged if det not in visible)
    return {
        "total_unique_overrides": len(merged),
        "shadow_count": len(sh),
        "live_count": len(lv),
        "visible_manual_count": len(visible_manual),
        "unmatched_override_ids": unmatched,
        "conflict_ids": conflicts,
        "merged": merged,
        "sources": sources,
    }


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


@dataclass(frozen=True, slots=True)
class BulkDetectorActionCommand:
    detector_ids: tuple[str, ...]
    action: str  # LIVE | SHADOW | OFF | AUTO | RECALIBRATE
    scope: str  # "live" | "shadow"
    actor: str = "admin"
    reason: str = ""


def validate_bulk_detector_action(
    *,
    detector_ids: Iterable[object],
    action: str,
    scope: str = "shadow",
    actor: str = "admin",
    reason: str = "",
) -> BulkDetectorActionCommand:
    """Validate bulk detector mode/lifecycle action before persisting hot-reload overrides."""
    norm_action = (action or "").strip().upper()
    if norm_action not in ALLOWED_BULK_DETECTOR_ACTIONS:
        raise ValueError(
            f"Unsupported action {action!r}; expected one of LIVE, SHADOW, OFF, AUTO, RECALIBRATE"
        )
    norm_scope = (scope or "shadow").strip().lower()
    if norm_scope not in {"live", "shadow"}:
        raise ValueError(f"Unsupported scope {scope!r}; expected 'live' or 'shadow'")
    deduped: list[str] = []
    seen: set[str] = set()
    for raw_id in detector_ids:
        det = str(raw_id or "").strip()
        if not _SAFE_DETECTOR_RE.fullmatch(det):
            raise ValueError(f"Invalid detector_id: {raw_id!r}")
        if det not in seen:
            seen.add(det)
            deduped.append(det)
    if not deduped:
        raise ValueError("detector_ids must be non-empty")
    if len(deduped) > MAX_BULK_DETECTOR_IDS:
        raise ValueError(f"Too many detector_ids ({len(deduped)} > {MAX_BULK_DETECTOR_IDS})")
    return BulkDetectorActionCommand(
        detector_ids=tuple(deduped),
        action=norm_action,
        scope=norm_scope,
        actor=(actor or "admin").strip()[:64],
        reason=(reason or "").strip()[:200],
    )
