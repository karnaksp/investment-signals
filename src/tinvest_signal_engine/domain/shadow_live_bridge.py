"""Pure domain helpers for bridging LIVE Shadow/Alpha Lab triggers into the standard delivery pipeline."""

from __future__ import annotations

import math
from hashlib import sha256
from typing import TYPE_CHECKING
from uuid import UUID, uuid5

from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
)
from tinvest_signal_engine.domain.trade_sizing import (
    _asset_level_profile,
    _round_price,
    calibrate_short_term_levels,
)

if TYPE_CHECKING:
    from collections.abc import Mapping
    from datetime import datetime

SHADOW_BRIDGE_EVENT_TYPE = "shadow_live_bridge"
SHADOW_BRIDGE_TOPIC = "shadow.live.bridge"
SHADOW_BRIDGE_VERSION = "shadow_bridge_v1"
_SHADOW_BRIDGE_NAMESPACE = UUID("d4c19a38-7f6b-5c02-9a14-2b8e6f1c3a90")

# Strictly signals evaluated ONLY in shadow_evaluator.py (never emitted by detector_core.py),
# preventing duplicate Telegram delivery when a detector is switched to LIVE.
SHADOW_EVALUATOR_ONLY_SIGNAL_TYPES: frozenset[str] = (
    ALPHA_LAB_SHADOW_SIGNAL_TYPES
    | frozenset(
        {
            "futures_bull_trap_short",
            "futures_bear_trap_long",
            "tqbr_bull_trap_short",
            "tqbr_bear_trap_long",
            "morning_open_gap_play_long",
            "morning_open_gap_play_short",
            "clearing_trap_rebound_long",
            "clearing_trap_rebound_short",
            "multiday_3d_dump_bounce_long",
            "orb_breakdown_trend_down_short",
        }
    )
)


def is_shadow_bridge_eligible(signal_type: str) -> bool:
    """Return True when ``signal_type`` runs only in shadow_evaluator and needs the delivery bridge."""
    return (signal_type or "").strip() in SHADOW_EVALUATOR_ONLY_SIGNAL_TYPES


def resolve_shadow_instrument_identity(
    ticker: str,
    moex_prices: Mapping[str, object] | None = None,
) -> tuple[str, str, str]:
    """Return ``(clean_ticker, class_code, instrument_id)`` for a shadow trigger ticker."""
    raw = (ticker or "").strip().upper()
    if "_" in raw:
        tkr, cls = raw.split("_", 1)
        clean_tkr = tkr.strip()
        clean_cls = cls.strip() or "TQBR"
        return clean_tkr, clean_cls, f"{clean_tkr}_{clean_cls}"
    if moex_prices:
        for suffix in ("_TQBR", "_SPBFUT", "_SPBDMFUT"):
            cand = f"{raw}{suffix}"
            if cand in moex_prices:
                return raw, suffix[1:], cand
        prefix = f"{raw}_"
        for key in sorted(str(k) for k in moex_prices):
            ku = key.upper()
            if ku.startswith(prefix):
                tkr, cls = ku.split("_", 1)
                return tkr, cls, ku
    is_forts = (
        raw.endswith(("PERPA", "USDF", "RUBF"))
        or (
            len(raw) == 4
            and raw[2] in "FGHJKMNQUVXZ"
            and raw[3].isdigit()
        )
    )
    class_code = "SPBFUT" if is_forts else "TQBR"
    return raw, class_code, f"{raw}_{class_code}"


def infer_shadow_direction(signal_type: str) -> str:
    """Infer 'long' or 'short' from a Shadow/Alpha Lab signal type name."""
    st = (signal_type or "").strip().lower()
    if st.endswith("_long") or "bear_trap" in st or "bounce" in st:
        return "long"
    return "short"


def build_shadow_bridge_event_id(
    *,
    signal_type: str,
    ticker: str,
    detected_at: datetime,
) -> str:
    """Build deterministic idempotent BrokerEvent id for a bridged LIVE shadow trigger."""
    raw = f"shadow_bridge:{signal_type}:{ticker.upper()}:{detected_at.isoformat()}"
    return "sha256:" + sha256(raw.encode("utf-8")).hexdigest()


def build_shadow_bridge_signal_id(event_id: str) -> str:
    """Build deterministic UUID signal id derived from ``event_id``."""
    return str(uuid5(_SHADOW_BRIDGE_NAMESPACE, event_id))


def build_shadow_bridge_offset_id(event_id: str) -> int:
    """Build deterministic non-negative integer pseudo-offset derived from ``event_id``."""
    digest_hex = event_id.removeprefix("sha256:")[:12]
    try:
        return int(digest_hex, 16)
    except ValueError:
        return int(sha256(event_id.encode("utf-8")).hexdigest()[:12], 16)


def build_bridged_shadow_signal_payload(
    *,
    signal_type: str,
    ticker: str,
    entry_price: float,
    detail: str,
    detected_at: datetime,
    class_code: str,
    window_notional: float | None = None,
    window_notional_currency: str = "price_units",
) -> dict[str, object]:
    """Build standard delivery-ready payload with calibrated stop/target levels."""
    if not math.isfinite(entry_price) or entry_price <= 0:
        raise ValueError("entry_price must be finite and positive")
    direction = infer_shadow_direction(signal_type)
    sign = 1.0 if direction == "long" else -1.0
    min_stop_pct, _, _, _, min_tgt_pct, _ = _asset_level_profile(ticker)
    stop_pct = max(min_stop_pct * 1.25, 0.35)
    tgt_pct = max(min_tgt_pct * 1.5, 0.25)
    raw_stop = _round_price(entry_price * (1.0 - sign * stop_pct / 100.0), entry_price)
    raw_target = _round_price(entry_price * (1.0 + sign * tgt_pct / 100.0), entry_price)

    payload: dict[str, object] = {
        "direction": direction,
        "trigger_close": float(entry_price),
        "last_price": float(entry_price),
        "entry_reference_price": float(entry_price),
        "invalidation_price": raw_stop,
        "target_price": raw_target,
        "reason_ru": (detail or "").strip() or "Подтверждённый Shadow/Alpha Lab сигнал.",
        "signal_origin": "shadow_promoted",
        "class_code": class_code,
        "delivery_status": "delivered",
        "delivery_reason": "shadow_manual_live_bridge",
        "delivery_channel": "realtime",
        "outcome_schedule": "shadow_evaluator",
        "bridged_at": detected_at.isoformat(),
    }
    if window_notional is not None and math.isfinite(window_notional) and window_notional > 0.0:
        curr = (window_notional_currency or "price_units").strip()
        payload["window_notional"] = float(window_notional)
        payload["window_notional_currency"] = curr if curr else "price_units"
    return calibrate_short_term_levels(
        payload,
        ticker=ticker,
        signal_type=signal_type,
    )
