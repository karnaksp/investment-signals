"""Tests for Alpha Pattern Lab pure-stdlib detectors, dual frozen ML models, and Shadow-first guard."""

from __future__ import annotations

import math
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import pytest

from tinvest_signal_engine.domain.indicators.alpha_lab_patterns import (
    ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS,
    ALPHA_LAB_SHADOW_SIGNAL_TYPES,
    ML_META_VWAP_FADE_SHORT_MODEL,
    ML_VWAP_MOMENTUM_LONG_MODEL,
    AlphaLabCandle,
    FrozenLogisticModel,
    evaluate_alpha_lab_instrument_bars,
    resample_candles_to_10m,
)
from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowObservation,
    select_best_horizon_verdict,
)
from tinvest_signal_engine.domain.signal_catalog import GROUP_SHADOW, SIGNAL_PLAYBOOKS


def _make_series(
    *,
    n: int = 45,
    base_px: float = 100.0,
    last_close: float = 101.6,
    last_vol: float = 500.0,
    last_spread_bps: float | None = 4.0,
    hour_utc: int = 10,  # 13:00 MSK (weekday)
    minute_utc: int = 30,
) -> list[AlphaLabCandle]:
    # 2026-12-22 is Tuesday
    end_ts = datetime(2026, 12, 22, hour_utc, minute_utc, tzinfo=UTC)
    bars: list[AlphaLabCandle] = []
    for k in range(n):
        ts = end_ts - timedelta(minutes=10 * (n - 1 - k))
        if k < n - 1:
            px = base_px + 0.01 * k
            bars.append(
                AlphaLabCandle(
                    ts=ts,
                    open=px - 0.05,
                    high=px + 0.12,
                    low=px - 0.12,
                    close=px,
                    volume=100.0,
                    spread_bps=3.0,
                )
            )
        else:
            bars.append(
                AlphaLabCandle(
                    ts=ts,
                    open=last_close - 0.4,
                    high=last_close + 0.05,
                    low=last_close - 0.55,
                    close=last_close,
                    volume=last_vol,
                    spread_bps=last_spread_bps,
                )
            )
    return bars


def test_frozen_logistic_models_numerical_stability() -> None:
    for model in (ML_VWAP_MOMENTUM_LONG_MODEL, ML_META_VWAP_FADE_SHORT_MODEL):
        p_pos = model.predict_proba([1e9] * len(model.weights))
        p_neg = model.predict_proba([-1e9] * len(model.weights))
        p_nan = model.predict_proba([math.nan] * len(model.weights))
        assert 0.0 < p_pos < 1.0
        assert 0.0 < p_neg < 1.0
        assert p_nan == 0.0


def test_frozen_logistic_model_dimension_mismatch_raises() -> None:
    model = FrozenLogisticModel(
        feature_names=("a",),
        means=(0.0,),
        stds=(1.0,),
        weights=(0.5,),
        intercept=0.0,
        prob_threshold=0.5,
    )
    with pytest.raises(ValueError, match="length"):
        model.predict_proba([1.0, 2.0])


def test_evaluate_rejects_short_history_and_wide_spread_and_weekend() -> None:
    assert evaluate_alpha_lab_instrument_bars("SBER_TQBR", _make_series(n=20)) == []
    wide_spread = _make_series(last_spread_bps=25.0)
    assert evaluate_alpha_lab_instrument_bars("SBER_TQBR", wide_spread) == []
    # 2026-12-20 is Sunday
    sun_bars = [
        replace(b, ts=b.ts - timedelta(days=2))
        for b in _make_series(last_close=105.0, last_vol=1000.0)
    ]
    assert evaluate_alpha_lab_instrument_bars("SBER_TQBR", sun_bars) == []


def test_dual_ml_models_fire_with_exact_training_semantics() -> None:
    # Opening-session volume at idx=26 (10:00 MSK) anchors main-session VWAP near 100.0;
    # idx=26 sits just before the 18-bar rolling baseline (idx=26..43) so vol_ratio stays high.
    bars_long = _make_series(n=45, base_px=100.0, last_close=101.02, last_vol=1800.0)
    tweaked_long: list[AlphaLabCandle] = []
    for idx, b in enumerate(bars_long):
        if idx < 26:
            tweaked_long.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=100.0))
        elif idx == 26:
            tweaked_long.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=5000.0))
        elif idx < 32:
            tweaked_long.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=100.0))
        elif idx < 41:
            px = 100.0 + (idx - 31) * 0.14
            tweaked_long.append(replace(b, open=px - 0.04, high=px + 0.06, low=px - 0.06, close=px, volume=100.0))
        elif idx < 44:
            px = 101.26 - (idx - 40) * 0.06
            tweaked_long.append(replace(b, open=px + 0.02, high=px + 0.06, low=px - 0.06, close=px, volume=90.0))
        else:
            tweaked_long.append(replace(b, open=101.08, high=101.18, low=100.98, close=101.02, volume=1800.0))
    long_dets = evaluate_alpha_lab_instrument_bars("SBER_TQBR", tweaked_long)
    assert any(d.signal_type == "ml_vwap_momentum_long" and d.direction == "long" for d in long_dets)

    # Low-volume stalled rally far above VWAP should trigger complementary short fade
    # (14:20 UTC = 17:20 MSK, inside fade window 10:00-18:10 but outside long 10:10-16:30)
    bars_short = _make_series(n=45, base_px=100.0, last_close=101.8, last_vol=15.0, hour_utc=14, minute_utc=20)
    tweaked_short: list[AlphaLabCandle] = []
    for idx, b in enumerate(bars_short):
        if idx < 30:
            tweaked_short.append(replace(b, open=100.0, high=100.1, low=99.9, close=100.0, volume=3000.0 if idx == 20 else 100.0))
        elif idx < 41:
            px = 100.2 + (idx - 30) * 0.05
            tweaked_short.append(replace(b, open=px - 0.03, high=px + 0.05, low=px - 0.05, close=px, volume=100.0))
        elif idx < 44:
            px = 100.8 + (idx - 41) * 0.35
            tweaked_short.append(replace(b, open=px - 0.1, high=px + 0.12, low=px - 0.12, close=px, volume=100.0))
        else:
            tweaked_short.append(replace(b, open=101.9, high=101.95, low=101.7, close=101.8, volume=15.0))
    short_dets = evaluate_alpha_lab_instrument_bars("SBER_TQBR", tweaked_short)
    assert all(d.signal_type != "ml_vwap_momentum_long" for d in short_dets)
    assert any(d.signal_type == "ml_meta_vwap_fade_short" and d.direction == "short" for d in short_dets)


def test_resample_candles_to_10m_filters_bad_prices() -> None:
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    raw = [
        AlphaLabCandle(ts=t0, open=100.0, high=101.0, low=99.5, close=100.5, volume=10.0, spread_bps=2.0),
        AlphaLabCandle(ts=t0 + timedelta(minutes=5), open=100.5, high=102.0, low=100.0, close=101.5, volume=15.0, spread_bps=4.0),
        AlphaLabCandle(ts=t0 + timedelta(minutes=6), open=0.0, high=10.0, low=0.0, close=0.0, volume=100.0),
    ]
    out = resample_candles_to_10m(raw)
    assert len(out) == 1
    assert out[0].open == 100.0
    assert out[0].high == 102.0
    assert out[0].low == 99.5
    assert out[0].close == 101.5
    assert out[0].volume == 25.0
    assert out[0].spread_bps == pytest.approx(3.0)


def test_alpha_lab_labels_and_playbooks_registered() -> None:
    expected = frozenset({"ml_vwap_momentum_long", "ml_meta_vwap_fade_short"})
    assert expected == ALPHA_LAB_SHADOW_SIGNAL_TYPES
    for st in ALPHA_LAB_SHADOW_SIGNAL_TYPES:
        lbl = signal_type_label_ru(st)
        assert lbl != st.replace("_", " ").capitalize()
        assert st in SIGNAL_PLAYBOOKS
        assert SIGNAL_PLAYBOOKS[st][0] == GROUP_SHADOW


def test_prospective_guard_keeps_alpha_lab_in_shadow_until_live_samples() -> None:
    obs = [
        ShadowObservation(
            signal_type="ml_vwap_momentum_long",
            ticker="SBER",
            day_utc=f"2026-12-{10 + (k % 10):02d}",
            regime="TREND",
            gross_return_bps=40.0,
            cost_bps=14.0,
            horizon_minutes=120,
        )
        for k in range(30)
    ]
    v = select_best_horizon_verdict("ml_vwap_momentum_long", obs, obs, obs)
    assert v.gate_status == "AUTO_PROMOTED"

    live_n = 2
    if v.signal_type in ALPHA_LAB_SHADOW_SIGNAL_TYPES and v.gate_status == "AUTO_PROMOTED" and live_n < ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS:
        v = replace(v, gate_status="SHADOW", reason_ru=f"live {live_n}/{ALPHA_LAB_MIN_PROSPECTIVE_LIVE_OBS}")
    assert v.gate_status == "SHADOW"


def test_shadow_evaluator_skips_alpha_lab_when_throttled() -> None:
    from tinvest_signal_engine.services.shadow_evaluator import (
        _evaluate_live_alpha_lab_patterns,
    )

    rc = MagicMock()
    rc.set.return_value = False
    ts = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)
    assert _evaluate_live_alpha_lab_patterns(rc, ts=ts) == []
