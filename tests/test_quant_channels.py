"""Strict causality (non-repainting) and detector tests for quant_channels."""

from __future__ import annotations

import math
from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.domain.indicators.quant_channels import (
    compute_avwap_series,
    compute_causal_rq_kernel_series,
    compute_lorentzian_series,
    compute_range_filter_series,
    compute_regime_series,
    compute_squeeze_momentum_series,
    compute_trend_impulse_channels_series,
    compute_vixfix_series,
    compute_volume_profile_series,
    compute_wavetrend_series,
    detect_quant_channel_candidates,
    precompute_quant_bundle,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    backtest_swing_bars,
)
from tinvest_signal_engine.domain.signal_horizon import (
    SWING_SIGNAL_LABELS_RU,
    SWING_SIGNAL_TYPES,
    classify_signal_horizon,
)


def _synthetic_bars(n: int = 120) -> list[DailyBar]:
    t0 = datetime(2025, 1, 1, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(n):
        wave = 2.4 * math.sin(i / 6.5) + 0.35 * math.cos(i / 2.2)
        drift = 0.25 if i < 65 else -0.30
        if 82 <= i <= 85:
            drift = -2.2
        elif i == 86:
            drift = 3.1
        open_p = px
        close_p = max(20.0, px + wave + drift)
        spread = 1.6 + 0.8 * abs(math.sin(i / 4.0))
        high_p = max(open_p, close_p) + spread
        low_p = max(10.0, min(open_p, close_p) - spread)
        vol = 1000.0 + 450.0 * abs(math.sin(i / 3.0))
        if i % 13 == 0 or i == 86:
            vol *= 2.1
        bars.append(
            DailyBar(
                ts=t0 + timedelta(days=i),
                open=open_p,
                high=high_p,
                low=low_p,
                close=close_p,
                volume=vol,
            )
        )
        px = close_p
    return bars


def test_all_10_quant_indicators_are_strictly_causal_non_repainting() -> None:
    bars = _synthetic_bars(120)
    full = precompute_quant_bundle(bars, flip_mult=2.86, max_step_atr=-0.034, band_mult=2.02, hold_bars=0)

    for idx in (55, 75, 95, 115):
        prefix = bars[: idx + 1]
        assert compute_trend_impulse_channels_series(prefix)[-1] == full.tic[idx]
        assert compute_range_filter_series(prefix)[-1] == full.rf[idx]
        assert compute_avwap_series(prefix)[-1] == full.avwap[idx]
        assert compute_volume_profile_series(prefix)[-1] == full.vp[idx]
        assert compute_regime_series(prefix)[-1] == full.regime[idx]
        assert compute_squeeze_momentum_series(prefix)[-1] == full.sqz[idx]
        assert compute_wavetrend_series(prefix)[-1] == full.wt[idx]
        assert compute_vixfix_series(prefix)[-1] == full.vixfix[idx]
        assert compute_lorentzian_series(prefix)[-1] == full.lor[idx]
        assert compute_causal_rq_kernel_series(prefix)[-1] == full.kernel[idx]


def test_trend_impulse_channels_events_and_geometry() -> None:
    bars = _synthetic_bars(120)
    tic = compute_trend_impulse_channels_series(bars, flip_mult=2.86, max_step_atr=-0.034, band_mult=2.02, hold_bars=0)
    assert len(tic) == len(bars)
    events = {s.event for s in tic if s.event}
    assert events
    assert any(e.startswith("flip_") for e in events)
    for st in tic:
        assert st.lower <= st.trend <= st.upper
        assert st.direction in {-1, 1}


def test_volume_profile_vixfix_and_lorentzian_bounds() -> None:
    bars = _synthetic_bars(120)
    vp = compute_volume_profile_series(bars)
    for st in vp[20:]:
        assert st.val <= st.poc <= st.vah

    vf = compute_vixfix_series(bars)
    assert any(st.panic_spike for st in vf)
    assert any(st.panic_cooling for st in vf)

    lor = compute_lorentzian_series(bars)
    for st in lor:
        assert -1.0 <= st.score <= 1.0
        assert st.bull_votes + st.bear_votes <= 8
    assert any(st.n_samples >= 20 for st in lor[80:])


def test_quant_signal_types_registered_and_walk_forward_backtest_runs() -> None:
    expected = {
        "swing_tic_flip_long",
        "swing_tic_flip_short",
        "swing_tic_retest_long",
        "swing_tic_retest_short",
        "swing_tic_step_momentum_long",
        "swing_tic_step_momentum_short",
        "swing_avwap_pinch_breakout_long",
        "swing_avwap_pinch_breakout_short",
        "swing_squeeze_fire_composite_long",
        "swing_squeeze_fire_composite_short",
        "swing_vixfix_panic_reclaim_long",
        "swing_lorentzian_channel_long",
        "swing_lorentzian_channel_short",
        "swing_vp_poc_reclaim_long",
        "swing_vp_poc_rejection_short",
    }
    for sig in expected:
        assert sig in SWING_SIGNAL_TYPES
        assert sig in SWING_SIGNAL_LABELS_RU
        assert classify_signal_horizon(sig).value == "SWING"

    bars = _synthetic_bars(120)
    cands = detect_quant_channel_candidates("SBER", "SBER_TQBR", bars)
    assert isinstance(cands, list)

    bt = backtest_swing_bars({"SBER": bars, "LKOH": _synthetic_bars(140)})
    assert isinstance(bt, dict)
    for summary in bt.values():
        payload = summary.to_dict()
        assert "wf_h1_avg_pct" in payload
        assert "wf_h2_avg_pct" in payload
        assert "wf_stable" in payload


def test_per_class_swing_allowlist_isolation_and_override() -> None:
    from tinvest_signal_engine.services.swing_scanner_service import (
        DEFAULT_APPROVED_SWING_BY_CLASS,
        is_swing_strategy_approved,
    )

    assert is_swing_strategy_approved("swing_tic_step_momentum_long", "BTCUSDPERPA_SPBDMFUT") is True
    assert is_swing_strategy_approved("swing_tic_step_momentum_long", "SBER_TQBR") is False
    assert is_swing_strategy_approved("swing_tic_step_momentum_long", "SRH7_SPBFUT") is False

    assert is_swing_strategy_approved("swing_nr7_mother_expansion_long", "SRH7_SPBFUT") is True
    assert is_swing_strategy_approved("swing_lorentzian_channel_short", "SRH7_SPBFUT") is True
    assert is_swing_strategy_approved("swing_nr7_mother_expansion_long", "SBER_TQBR") is False
    assert is_swing_strategy_approved("swing_lorentzian_channel_short", "SBER_TQBR") is False

    assert is_swing_strategy_approved("swing_vp_poc_rejection_short", "SBER_TQBR") is True
    assert is_swing_strategy_approved("swing_vp_poc_rejection_short", "BTCUSDPERPA_SPBDMFUT") is False

    override = frozenset({"swing_tic_step_momentum_long"})
    assert is_swing_strategy_approved("swing_tic_step_momentum_long", "SBER_TQBR", approved_strategies=override) is True
    assert is_swing_strategy_approved("swing_vcp_breakout_short", "SBER_TQBR", approved_strategies=override) is False

    for strategies in DEFAULT_APPROVED_SWING_BY_CLASS.values():
        assert all("ema" not in s and "pullback_trend_continuation" not in s for s in strategies)
