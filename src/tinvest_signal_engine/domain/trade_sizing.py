"""Pure domain calculator for Risk:Reward, stop/target distances, and lot sizing."""

from __future__ import annotations

import html
import math
from dataclasses import dataclass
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


def _round_price(val: float, ref_price: float) -> float:
    if ref_price < 1.0:
        return round(val, 5)
    if ref_price < 100.0:
        return round(val, 4)
    if ref_price < 10_000.0:
        return round(val, 2)
    return round(val, 1)


def _infer_direction(
    *,
    entry: float,
    target: float,
    signal_type: str,
) -> str:
    st_lower = signal_type.lower()
    if st_lower.endswith("_long") or "sweep_low" in st_lower or "bear_trap" in st_lower:
        return "long"
    if st_lower.endswith("_short") or "sweep_high" in st_lower or "bull_trap" in st_lower:
        return "short"
    return "long" if target > entry else "short"


def _asset_level_profile(ticker: str) -> tuple[float, float, float, float, float, float]:
    """Return (min_stop_pct, min_buf_pct, buf_ratio, max_stop_pct, min_tgt_pct, max_tgt_pct)."""
    clean = (ticker or "").upper().split("_", maxsplit=1)[0].strip()
    is_fx = clean in {"CR", "SI", "EU", "CNYRUBF", "USDRUBF", "EURRUBF"} or (
        len(clean) == 4 and clean[:2] in {"CR", "SI", "EU"} and clean[3].isdigit()
    )
    if is_fx:
        return (0.22, 0.08, 0.45, 0.85, 0.10, 0.18)
    is_ng = clean == "NG" or (len(clean) == 4 and clean.startswith("NG") and clean[3].isdigit())
    if is_ng:
        return (0.65, 0.25, 0.50, 2.50, 0.25, 0.65)
    return (0.40, 0.15, 0.45, 1.80, 0.15, 0.45)


def calibrate_short_term_levels(
    payload: dict[str, Any],
    *,
    ticker: str = "",
    signal_type: str = "",
) -> dict[str, Any]:
    """Compress inflated short-term targets closer to entry and buffer stops beyond sweep wicks.

    Pure and idempotent: preserves raw levels under ``raw_target_price`` / ``raw_invalidation_price``.
    """
    out = dict(payload)
    if out.get("levels_calibrated"):
        return out

    entry = (
        _pos_float(out.get("trigger_close"))
        or _pos_float(out.get("entry_reference_price"))
        or _pos_float(out.get("last_price"))
        or _pos_float(out.get("current_price"))
    )
    raw_stop = (
        _pos_float(out.get("invalidation_price"))
        or _pos_float(out.get("initial_stop_price"))
        or _pos_float(out.get("fakeout_peak"))
        or _pos_float(out.get("spring_low"))
        or _pos_float(out.get("sweep_extreme"))
    )
    raw_target = _pos_float(out.get("target_price"))
    if entry is None or raw_stop is None or raw_target is None:
        return out

    direction = _infer_direction(entry=entry, target=raw_target, signal_type=signal_type)
    if direction == "long" and not (raw_stop < entry < raw_target):
        return out
    if direction == "short" and not (raw_target < entry < raw_stop):
        return out

    min_stop_pct, min_buf_pct, buf_ratio, max_stop_pct, min_tgt_pct, max_tgt_pct = (
        _asset_level_profile(ticker)
    )

    atr_mult = max(
        _pos_float(out.get(k)) or 0.0
        for k in ("rejection_atr_multiple", "flush_atr_multiple", "reclaim_atr_multiple")
    )
    compress = 0.55 if atr_mult >= 3.0 else 0.65

    raw_tgt_dist = abs(raw_target - entry)
    new_tgt_dist = min(raw_tgt_dist * compress, entry * max_tgt_pct / 100.0)
    new_tgt_dist = max(new_tgt_dist, min(raw_tgt_dist * 0.85, entry * min_tgt_pct / 100.0))

    raw_stop_dist = abs(entry - raw_stop)
    wick_buf = max(raw_stop_dist * buf_ratio, entry * min_buf_pct / 100.0)
    new_stop_dist = max(raw_stop_dist + wick_buf, entry * min_stop_pct / 100.0)
    new_stop_dist = min(new_stop_dist, max(raw_stop_dist * 1.6, entry * max_stop_pct / 100.0))

    if direction == "long":
        new_target = _round_price(entry + new_tgt_dist, entry)
        new_stop = _round_price(entry - new_stop_dist, entry)
    else:
        new_target = _round_price(entry - new_tgt_dist, entry)
        new_stop = _round_price(entry + new_stop_dist, entry)

    # Guarantee valid directional ordering after rounding
    if direction == "long" and not (new_stop < entry < new_target):
        return out
    if direction == "short" and not (new_target < entry < new_stop):
        return out

    out["raw_target_price"] = raw_target
    out["raw_invalidation_price"] = raw_stop
    out["target_price"] = new_target
    out["invalidation_price"] = new_stop
    out["levels_calibrated"] = True
    return out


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
            units = math.floor(raw_units)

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
        risk_fmt = f"{round(plan.risk_rub):,}".replace(",", " ")
        line += f" · объём ~<code>{plan.suggested_units}</code> под риск {html.escape(risk_fmt)} ₽"
    return line
