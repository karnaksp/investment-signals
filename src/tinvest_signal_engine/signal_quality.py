"""Эвристическая оценка «полезности» сигнала (0–100) для снижения шума в аналитике.

Не заменяет офлайн-разметку (hit/miss по forward VWAP), а ранжирует события
по силе отклонения, серьёзности и типу паттерна — в духе internal alert scoring
в торговых мониторингах (z-score / severity / magnitude vs baseline).
"""

from __future__ import annotations

import math
from typing import TYPE_CHECKING, Any

from .domain.indicators import FIVE_MINUTE_PATTERN_SIGNAL_TYPES

if TYPE_CHECKING:
    from .models import TriggerSignal

# Насколько «редкие» типы считаем более содержательными (0..1).
# Ключи совпадают с signal_type из detector_core; устаревшие имена оставлены как алиасы.
_SIGNAL_TYPE_WEIGHT: dict[str, float] = {
    "microstructure_combo_long": 1.0,
    "microstructure_combo_short": 1.0,
    "confirmed_impulse_long": 1.0,
    "confirmed_impulse_short": 1.0,
    **dict.fromkeys(FIVE_MINUTE_PATTERN_SIGNAL_TYPES, 1.0),
    "liquidity_vacuum": 0.95,
    "futures_positioning": 0.95,
    "lead_lag_divergence": 0.95,
    "orderbook_spoofing_bid_pull": 0.9,
    "orderbook_spoofing_ask_pull": 0.9,
    "aggressive_trade_burst": 0.88,
    "obi_dynamics": 0.82,
    "obi_delta_spike": 0.82,
    "volume_spike": 0.75,
    "trade_rate_spike": 0.72,
    "trade_count_spike": 0.72,
    "price_jump": 0.78,
    "price_move_spike": 0.78,
    "spread_widening": 0.7,
    "spread_spike": 0.7,
    "orderbook_imbalance": 0.68,
    "imbalance_spike": 0.68,
    "trading_status_changed": 0.55,
    "market_access_changed": 0.62,
    "orderbook_snapshot_inconsistent": 0.7,
    "price_near_limit_band": 0.74,
    "open_interest_spike": 0.7,
    "candle_range_spike": 0.68,
    "bond_maturity_convergence": 1.0,
}


def _bond_convergence_quality(signal: TriggerSignal) -> dict[str, Any] | None:
    """Оценивает проверенный облигационный сценарий по его выборке, а не z-score."""
    if signal.signal_type != "bond_maturity_convergence":
        return None

    payload = signal.payload or {}
    try:
        success_rate = float(payload["historical_success_rate"])
        wilson_lower = float(payload["historical_wilson_lower_bound"])
        observations = int(payload["historical_eligible_observations"])
        maturities = int(payload["historical_distinct_maturities"])
    except (KeyError, TypeError, ValueError):
        return None

    # Основой служит консервативная нижняя граница доверия. Небольшая добавка
    # за объём независимых погашений не позволяет единичной удачной серии
    # получить высокий балл.
    sample_bonus = min(5.0, max(0.0, (maturities - 30) / 30.0))
    score = int(max(0, min(100, round(wilson_lower * 100.0 + sample_bonus))))
    if score >= 85 and observations >= 100 and maturities >= 100:
        tier = "high"
        tier_ru = "высокая"
        hint = (
            f"Историческая проверка: {success_rate * 100:.1f}% успешных случаев; "
            f"консервативная нижняя граница {wilson_lower * 100:.1f}%."
        )
    elif score >= 65:
        tier = "medium"
        tier_ru = "средняя"
        hint = "Исторический эффект заметен, но выборка ещё требует подтверждения."
    else:
        tier = "low"
        tier_ru = "низкая"
        hint = "Исторических данных недостаточно для уверенной оценки."

    return {
        "quality_score": score,
        "quality_tier": tier,
        "quality_tier_ru": tier_ru,
        "quality_hint_ru": hint,
        "quality_factors": {
            "method": "historical_wilson_lower_bound_v1",
            "historical_success_rate": round(success_rate, 6),
            "historical_wilson_lower_bound": round(wilson_lower, 6),
            "historical_eligible_observations": observations,
            "historical_distinct_maturities": maturities,
        },
    }


def _bull_trap_quality(signal: TriggerSignal) -> dict[str, Any] | None:
    """Оценивает структурные 5m-паттерны прайс-экшена и микроструктуры."""
    if signal.signal_type not in FIVE_MINUTE_PATTERN_SIGNAL_TYPES:
        return None
    p = signal.payload or {}
    try:
        flush_atr = float(p.get("flush_atr_multiple", 2.0))
        vol_ratio = float(p.get("volume_ratio", 1.4))
        reentry = float(p.get("reentry_box_fraction", p.get("wick_ratio", 0.35)))
        er = float(p.get("efficiency_ratio", p.get("atr_compression_ratio", 0.3)))
    except (TypeError, ValueError):
        return None

    atr_bonus = min(10.0, max(0.0, (flush_atr - 1.5) * 4.5))
    vol_bonus = min(8.0, max(0.0, (vol_ratio - 1.30) * 4.5))
    reentry_bonus = min(5.0, max(0.0, (reentry - 0.20) * 6.0))
    compression_bonus = min(4.0, max(0.0, (0.45 - min(er, 0.45)) * 12.0))
    confluence_bonus = 4.0 if p.get("confluence_signals") else 0.0
    score = int(
        max(
            70,
            min(
                95,
                round(
                    69.0
                    + atr_bonus
                    + vol_bonus
                    + reentry_bonus
                    + compression_bonus
                    + confluence_bonus
                ),
            ),
        )
    )
    is_long = str(p.get("direction") or "").lower() == "long" or signal.signal_type.endswith("_long")
    side_word = "лонг" if is_long else "шорт"
    if score >= 74:
        tier = "high"
        tier_ru = "высокая"
        hint = (
            f"Подтверждённый 5m-паттерн прайс-экшена и потока ордеров — "
            f"приоритет проверки {side_word}-сетапа."
        )
    else:
        tier = "medium"
        tier_ru = "средняя"
        hint = (
            f"Структурный 5m-сигнал ({side_word}); "
            "сверить удержание ключевого уровня и реакцию стакана."
        )
    return {
        "quality_score": score,
        "quality_tier": tier,
        "quality_tier_ru": tier_ru,
        "quality_hint_ru": hint,
        "quality_factors": {
            "method": "five_minute_pattern_structure_v1",
            "flush_atr_multiple": round(flush_atr, 3),
            "volume_ratio": round(vol_ratio, 3),
            "reentry_or_wick": round(reentry, 3),
            "compression_metric": round(er, 3),
        },
    }


def compute_signal_quality(signal: TriggerSignal) -> dict[str, Any]:
    bond_quality = _bond_convergence_quality(signal)
    if bond_quality is not None:
        return bond_quality

    bull_trap_quality = _bull_trap_quality(signal)
    if bull_trap_quality is not None:
        return bull_trap_quality

    if (signal.payload.get("curve_version") == "futures_curve_v1"
            and signal.payload.get("curve_strong") is True):
        # A curve's level/baseline ratio can be near one even during a large
        # relative-value shock. Rank the validated anomaly, not the curve level.
        raw_z = abs(float(signal.z_score))
        z = raw_z if math.isfinite(raw_z) else 0.0
        score = min(95, 75 + int(min(20.0, max(0.0, z - 4.5) * 3.0)))
        return {
            "quality_score": score,
            "quality_tier": "high",
            "quality_tier_ru": "высокая",
            "quality_hint_ru": "Сила наблюдаемой аномалии между сроками; это не вероятность прибыли.",
            "quality_factors": {"method": "futures_curve_strength_v1", "abs_z": z},
        }

    raw_z = abs(float(signal.z_score))
    z = raw_z if math.isfinite(raw_z) else 0.0
    # Нормализация |z|: типичный «сильный» хвост от 3 до ~8
    z_raw_norm = (z - 1.5) / 5.5
    z_norm = max(0.0, min(1.0, z_raw_norm)) if math.isfinite(z_raw_norm) else 0.0

    raw_base = abs(float(signal.baseline_value))
    raw_metric = abs(float(signal.metric_value))
    if math.isfinite(raw_base) and math.isfinite(raw_metric):
        mag = raw_metric / (raw_base + 1e-12)
        mag_raw_norm = (mag - 1.0) / 4.0
        mag_norm = max(0.0, min(1.0, mag_raw_norm)) if math.isfinite(mag_raw_norm) else 0.0
    else:
        mag_norm = 0.0

    sev = int(signal.severity)
    sev_norm = max(1, min(3, sev)) / 3.0

    w = _SIGNAL_TYPE_WEIGHT.get(signal.signal_type, 0.65)

    raw = 100.0 * (0.45 * z_norm + 0.20 * mag_norm + 0.22 * sev_norm + 0.13 * w)
    score = int(max(0, min(100, round(raw))))

    if score >= 72:
        tier = "high"
        tier_ru = "высокая"
        hint = "Сильное отклонение и/или редкий паттерн — приоритет просмотра."
    elif score >= 48:
        tier = "medium"
        tier_ru = "средняя"
        hint = "Умеренная аномалия; сверить с контекстом стакана/ленты."
    else:
        tier = "low"
        tier_ru = "низкая"
        hint = "Слабый сигнал: возможен рыночный шум, не действовать только по нему."

    return {
        "quality_score": score,
        "quality_tier": tier,
        "quality_tier_ru": tier_ru,
        "quality_hint_ru": hint,
        "quality_factors": {
            "z_norm": round(z_norm, 4),
            "magnitude_norm": round(mag_norm, 4),
            "severity_norm": round(sev_norm, 4),
            "type_weight": w,
            "abs_z": round(z, 4),
            "magnitude_ratio": round(mag, 4),
        },
    }
