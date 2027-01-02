"""Unit tests for H-018 lifecycle label accuracy and RANGE auto-dampening."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.domain.pattern_adaptation import evaluate_pattern_dampening
from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
    evaluate_autonomous_shadow_cycle,
    format_shadow_rotation_alert_html,
)
from tinvest_signal_engine.domain.shadow_evaluation import ShadowDetectorVerdict


def _verdict(
    signal_type: str,
    gate_status: str,
    *,
    n: int = 100,
    wr: float = 55.0,
    net_bps: float = 20.0,
    reason_ru: str = "",
) -> ShadowDetectorVerdict:
    return ShadowDetectorVerdict(
        signal_type=signal_type,
        n=n,
        active_days=20,
        gross_avg_bps=net_bps + 8.0,
        net_avg_bps=net_bps,
        avg_cost_bps=8.0,
        gross_win_rate_pct=wr + 5.0,
        net_win_rate_pct=wr,
        max_single_day_share=0.2,
        gate_status=gate_status,
        reason_ru=reason_ru or f"gate={gate_status}",
    )


def test_manual_off_on_auto_promoted_has_accurate_trigger_and_label() -> None:
    now = datetime(2027, 1, 2, 12, 0, tzinfo=UTC)
    dec = evaluate_autonomous_shadow_cycle(
        prev_effective_modes={"us_premarket_neo_lead_lag_short": "LIVE"},
        new_policy={"auto_promoted": ["us_premarket_neo_lead_lag_short"], "shadow": [], "disabled": []},
        verdicts=[
            _verdict(
                "us_premarket_neo_lead_lag_short",
                "AUTO_PROMOTED",
                n=351,
                wr=54.1,
                net_bps=23.55,
                reason_ru="Авто-промоушен в live: net +23.6 б.п.",
            )
        ],
        manual_overrides={"us_premarket_neo_lead_lag_short": "OFF"},
        now=now,
    )
    assert len(dec.transitions) == 1
    tr = dec.transitions[0]
    assert tr.action == "DISABLED_NEGATIVE"
    assert tr.trigger_source == "manual_override"
    assert tr.reason_ru == "Отключён вручную"

    msg = format_shadow_rotation_alert_html(
        dec.transitions,
        effective_modes=dec.effective_modes,
        audited_at_msk="02.01 15:00 МСК",
    )
    assert "Отключён вручную" in msg
    assert "Устойчивый минус" not in msg
    assert "Авто-промоушен" not in msg


def test_manual_shadow_on_auto_promoted_has_accurate_trigger_and_label() -> None:
    now = datetime(2027, 1, 2, 12, 0, tzinfo=UTC)
    dec = evaluate_autonomous_shadow_cycle(
        prev_effective_modes={"local_crypto_venue_spread_short": "LIVE"},
        new_policy={"auto_promoted": ["local_crypto_venue_spread_short"], "shadow": [], "disabled": []},
        verdicts=[
            _verdict(
                "local_crypto_venue_spread_short",
                "AUTO_PROMOTED",
                n=790,
                wr=57.7,
                net_bps=18.5,
                reason_ru="Авто-промоушен в live: net +18.5 б.п.",
            )
        ],
        manual_overrides={"local_crypto_venue_spread_short": "SHADOW"},
        now=now,
    )
    assert len(dec.transitions) == 1
    tr = dec.transitions[0]
    assert tr.action == "DEMOTED_TO_SHADOW"
    assert tr.trigger_source == "manual_override"
    assert tr.reason_ru == "Переведён в SHADOW вручную"

    msg = format_shadow_rotation_alert_html(
        dec.transitions,
        effective_modes=dec.effective_modes,
        audited_at_msk="02.01 15:00 МСК",
    )
    assert "Переведён в SHADOW вручную" in msg
    assert "Пауза по аудиту" not in msg
    assert "Авто-промоушен" not in msg


def test_true_disable_negative_keeps_auto_audit_and_label() -> None:
    now = datetime(2027, 1, 2, 12, 0, tzinfo=UTC)
    dec = evaluate_autonomous_shadow_cycle(
        prev_effective_modes={"bad_pattern_short": "SHADOW"},
        new_policy={"auto_promoted": [], "shadow": [], "disabled": ["bad_pattern_short"]},
        verdicts=[
            _verdict(
                "bad_pattern_short",
                "DISABLE_NEGATIVE",
                n=40,
                wr=35.0,
                net_bps=-15.0,
                reason_ru="Авто-отключён: net -15.0 б.п.",
            )
        ],
        now=now,
    )
    assert len(dec.transitions) == 1
    tr = dec.transitions[0]
    assert tr.action == "DISABLED_NEGATIVE"
    assert tr.trigger_source == "auto_audit"

    msg = format_shadow_rotation_alert_html(
        dec.transitions,
        effective_modes=dec.effective_modes,
        audited_at_msk="02.01 15:00 МСК",
    )
    assert "Устойчивый минус" in msg


def test_range_negative_ev_auto_dampening_calibration() -> None:
    rng_neg = evaluate_pattern_dampening(
        signal_type="confirmed_impulse_long",
        regime="RANGE",
        n=35,
        win_rate_pct=51.4,
        net_avg_bps=-0.12,
        median_minutes=15.0,
    )
    assert rng_neg.dampened is True
    assert rng_neg.notional_multiplier == 1.75

    rng_pos = evaluate_pattern_dampening(
        signal_type="confirmed_impulse_long",
        regime="RANGE",
        n=35,
        win_rate_pct=51.4,
        net_avg_bps=0.5,
        median_minutes=15.0,
    )
    assert rng_pos.dampened is False
    assert rng_pos.notional_multiplier == 1.0

    trend_neg = evaluate_pattern_dampening(
        signal_type="confirmed_impulse_long",
        regime="TREND",
        n=35,
        win_rate_pct=50.0,
        net_avg_bps=-0.12,
        median_minutes=15.0,
    )
    assert trend_neg.dampened is False
    assert trend_neg.notional_multiplier == 1.0
