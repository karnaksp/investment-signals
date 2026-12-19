"""Pure domain calculator for Risk:Reward, stop/target distances, and lot sizing."""

from __future__ import annotations

from dataclasses import dataclass
import html
import math
from typing import Any


@dataclass(frozen=True, slots=True)
class TradeSizingPlan:
    entry_price: float
    stop_price: float
    target_price: float
    direction: str  # "long" | "short"
    stop_distance_pct: float
    target_distance_pct: float
    risk_reward_ratio: float
    risk_rub: float | None = None
    suggested_units: int | None = None


def _pos_float(val: object) -> float | None:
    if isinstance(val, bool) or val is None:
        return None
    try:
        f = float(val)  # type: ignore[arg-type]
    except (TypeError, ValueError):
        return None
    return f if (math.isfinite(f) and f > 0) else None


def extract_trade_sizing(
    payload: dict[str, Any],
    *,
    signal_type: str = "",
    risk_rub: float | None = None,
    lot_multiplier: float = 1.0,
) -> TradeSizingPlan | None:
    """Derive R:R and optional position size from signal payload levels."""
    entry = (
        _pos_float(payload.get("trigger_close"))
        or _pos_float(payload.get("entry_reference_price"))
        or _pos_float(payload.get("last_price"))
        or _pos_float(payload.get("current_price"))
    )
    stop = (
        _pos_float(payload.get("invalidation_price"))
        or _pos_float(payload.get("initial_stop_price"))
        or _pos_float(payload.get("fakeout_peak"))
        or _pos_float(payload.get("spring_low"))
        or _pos_float(payload.get("sweep_extreme"))
    )
    target = _pos_float(payload.get("target_price"))
    if entry is None or stop is None or target is None:
        return None

    stop_diff = abs(entry - stop)
    target_diff = abs(target - entry)
    if stop_diff <= 1e-9 or target_diff <= 1e-9:
        return None

    st_lower = signal_type.lower()
    if st_lower.endswith("_long") or "sweep_low" in st_lower or "bear_trap" in st_lower:
        direction = "long"
    elif st_lower.endswith("_short") or "sweep_high" in st_lower or "bull_trap" in st_lower:
        direction = "short"
    else:
        direction = "long" if target > entry else "short"

    if direction == "long" and not (stop < entry < target):
        return None
    if direction == "short" and not (target < entry < stop):
        return None

    stop_pct = (stop_diff / entry) * 100.0
    target_pct = (target_diff / entry) * 100.0
    rr = target_diff / stop_diff

    units: int | None = None
    eff_risk = _pos_float(risk_rub)
    mult = _pos_float(lot_multiplier) or 1.0
    if eff_risk is not None:
        raw_units = eff_risk / (stop_diff * mult)
        if math.isfinite(raw_units) and raw_units >= 1.0:
            units = int(math.floor(raw_units))

    return TradeSizingPlan(
        entry_price=entry,
        stop_price=stop,
        target_price=target,
        direction=direction,
        stop_distance_pct=round(stop_pct, 2),
        target_distance_pct=round(target_pct, 2),
        risk_reward_ratio=round(rr, 2),
        risk_rub=eff_risk,
        suggested_units=units,
    )


def format_trade_sizing_html(plan: TradeSizingPlan) -> str:
    """Compact single-line Russian HTML summary for Telegram signal cards."""
    line = (
        f"<b>Сценарий:</b> вход <code>{plan.entry_price:g}</code> · "
        f"стоп <code>{plan.stop_price:g}</code> (-{plan.stop_distance_pct:.2f}%) · "
        f"цель <code>{plan.target_price:g}</code> (+{plan.target_distance_pct:.2f}%) · "
        f"<b>R:R 1:{plan.risk_reward_ratio:.1f}</b>"
    )
    if plan.suggested_units is not None and plan.risk_rub is not None:
        risk_fmt = f"{int(round(plan.risk_rub)):,}".replace(",", " ")
        line += f" · объём ~<code>{plan.suggested_units}</code> под риск {html.escape(risk_fmt)} ₽"
    return line
