from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.signal_turnover import normalize_signal_turnover
from tinvest_signal_engine.application.delivery import DeliveryFailure
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.delivery_policy import (
    DeliveryNotionalThresholds,
    DeliveryPolicy,
)
from tinvest_signal_engine.domain.reliable_processing import DeliveryTask
from tinvest_signal_engine.models import TriggerSignal


def _settings(monkeypatch, **env: str) -> RuntimeSettings:
    for key in (
        "SIGNAL_DELIVERY_ENABLED",
        "SIGNAL_DELIVERY_MIN_QUALITY",
        "SIGNAL_DELIVERY_MAX_PER_HOUR",
        "SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS",
        "SIGNAL_DELIVERY_TYPE_RULES_JSON",
        "SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB",
        "SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE",
        "SIGNAL_DELIVERY_MAX_EVENT_AGE_SECONDS",
        "SIGNAL_MIN_QUALITY_SCORE",
    ):
        monkeypatch.delenv(key, raising=False)
    for key, value in env.items():
        monkeypatch.setenv(key, value)
    return RuntimeSettings.from_env()


def _signal(**kwargs) -> TriggerSignal:
    payload = {
        "quality_score": 70,
        "window_notional": 100_000_001.0,
        "price_change_bps": 30.0,
    }
    payload.update(kwargs.pop("payload", {}))
    defaults = {
        "signal_id": "00000000-0000-4000-8000-000000000001",
        "detected_at": datetime(2026, 1, 1, 12, 0, tzinfo=UTC),
        "instrument_id": "SBER_TQBR",
        "ticker": "SBER",
        "class_code": "TQBR",
        "alias": "sber",
        "source_event_type": "trade",
        "signal_type": "volume_spike",
        "severity": 2,
        "metric_value": 100.0,
        "baseline_value": 10.0,
        "z_score": 4.0,
        "window_seconds": 60,
        "summary": "x",
        "payload": payload,
    }
    defaults.update(kwargs)
    return TriggerSignal(**defaults)


def test_combo_score_six_is_delivered(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))
    sig = _signal(
        signal_type="microstructure_combo_long",
        z_score=0.0,
        payload={"quality_score": 30, "score": 6},
    )

    out = policy.apply(sig)

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "combo_score_ge_6"
    assert out.payload["delivery_policy_version"] == "delivery_v9"
    assert out.payload["delivery_priority"] == "high"
    assert out.payload["delivery_channel"] == "realtime"
    assert out.payload["delivery_explanation_ru"]


def test_validated_bond_convergence_is_delivered(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))
    out = policy.apply(
        _signal(
            signal_type="bond_maturity_convergence",
            source_event_type="bond_convergence_observation",
            z_score=0.0,
            payload={
                "quality_score": 94,
                "historical_success_rate": 0.9365,
                "historical_wilson_lower_bound": 0.8923,
                "historical_eligible_observations": 189,
                "window_notional": 0.0,
            },
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "validated_bond_convergence"


def test_low_quality_spread_is_suppressed_without_context(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))
    sig = _signal(
        signal_type="spread_widening",
        source_event_type="orderbook",
        z_score=3.8,
        payload={"quality_score": 50},
    )

    out = policy.apply(sig)

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "orderbook_noise_admin_only"
    assert out.payload["delivery_priority"] in {"low", "medium"}
    assert out.payload["delivery_channel"] == "admin_only"
    assert out.payload["delivery_explanation_ru"]


def test_liquidity_signal_delivered_near_activity_context(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch, SIGNAL_DELIVERY_MIN_QUALITY="90"))
    start = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    policy.apply(
        _signal(
            detected_at=start,
            signal_type="volume_spike",
            payload={"quality_score": 40},
            z_score=3.0,
        )
    )
    out = policy.apply(
        _signal(
            detected_at=start + timedelta(minutes=1),
            signal_type="orderbook_imbalance",
            source_event_type="orderbook",
            payload={"quality_score": 65},
            z_score=3.5,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "orderbook_noise_admin_only"
    assert out.payload["delivery_channel"] == "admin_only"


def test_rate_limit_suppresses_excess_delivery(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_MAX_PER_HOUR="1",
            SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="0",
        )
    )
    start = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    first = policy.apply(
        _signal(detected_at=start, payload={"quality_score": 90}, z_score=7.5)
    )
    second = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000002",
            detected_at=start + timedelta(minutes=10),
            payload={"quality_score": 90},
            z_score=7.5,
            instrument_id="GAZP_TQBR",
            ticker="GAZP",
            alias="gazp",
        )
    )

    assert first.payload["delivery_status"] == "delivered"
    assert second.payload["delivery_status"] == "suppressed"
    assert second.payload["delivery_reason"] == "rate_limit_per_hour"


def test_legacy_quality_floor_applies_only_to_delivery(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch, SIGNAL_MIN_QUALITY_SCORE="85"))
    out = policy.apply(_signal(payload={"quality_score": 70}))

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "momentum_below_quality_and_z"


def test_price_jump_requires_extreme_or_activity_context(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))

    plain = policy.apply(
        _signal(
            signal_type="price_jump",
            payload={"quality_score": 82},
            z_score=6.2,
        )
    )
    extreme = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000003",
            instrument_id="GAZP_TQBR",
            ticker="GAZP",
            alias="gazp",
            signal_type="price_jump",
            payload={"quality_score": 95},
            z_score=8.2,
        )
    )

    assert plain.payload["delivery_status"] == "suppressed"
    assert plain.payload["delivery_reason"] == "price_without_confirmation"
    assert extreme.payload["delivery_status"] == "delivered"
    assert extreme.payload["delivery_reason"] == "price_extreme_quality_and_z"


def test_liquidity_high_quality_without_context_is_suppressed(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))

    out = policy.apply(
        _signal(
            signal_type="spread_widening",
            source_event_type="orderbook",
            payload={"quality_score": 90},
            z_score=20.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "orderbook_noise_admin_only"


def test_instrument_cooldown_suppresses_repeated_delivery(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_MAX_PER_HOUR="10",
            SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="900",
        )
    )
    start = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    first = policy.apply(
        _signal(detected_at=start, payload={"quality_score": 90}, z_score=7.5)
    )
    second = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000004",
            detected_at=start + timedelta(minutes=5),
            signal_type="trade_rate_spike",
            payload={"quality_score": 95},
            z_score=8.0,
        )
    )

    assert first.payload["delivery_status"] == "delivered"
    assert second.payload["delivery_status"] == "suppressed"
    assert second.payload["delivery_reason"] == "instrument_cooldown"


def test_persistent_rate_limit_survives_restart(monkeypatch) -> None:
    def count_since(
        _since: datetime, instrument_id: str | None, signal_type: str | None
    ) -> int:
        assert instrument_id is None
        assert signal_type is None
        return 1

    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_MAX_PER_HOUR="1",
            SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="0",
        ),
        delivered_count_since=count_since,
    )

    out = policy.apply(_signal(payload={"quality_score": 90}, z_score=7.5))

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "rate_limit_per_hour"


def test_experimental_signal_is_admin_only_by_default(monkeypatch) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))
    out = policy.apply(
        _signal(
            signal_type="candle_range_spike",
            source_event_type="candle",
            payload={"quality_score": 99},
            z_score=20.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "experimental_admin_only"
    assert out.payload["delivery_rule"] == "controlled_rollout_admin_only"
    assert out.payload["delivery_channel"] == "admin_only"


def test_realtime_rollout_signal_is_delivered_without_instrument_cooldown(
    monkeypatch,
    tmp_path,
) -> None:
    policy_path = tmp_path / "delivery-notional-policy.json"
    policy_path.write_text(
        json.dumps(
            {
                "default_min_notional_rub": 40_000_000,
                "signal_min_notional_rub": {"confirmed_impulse_long": 0},
            }
        ),
        encoding="utf-8",
    )
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(policy_path),
            SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="900",
            SIGNAL_DELIVERY_MAX_PER_HOUR="10",
        )
    )
    start = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)
    policy.apply(
        _signal(
            detected_at=start,
            payload={"quality_score": 95},
            z_score=8.0,
        )
    )

    out = policy.apply(
        _signal(
            detected_at=start + timedelta(seconds=10),
            signal_type="confirmed_impulse_long",
            source_event_type="trade",
            payload={"quality_score": 10},
            z_score=2.5,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "owner_realtime_rollout"
    assert out.payload["delivery_channel"] == "realtime"


def test_custom_rule_can_explicitly_promote_experimental_signal(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_TYPE_RULES_JSON=json.dumps(
                {"candle_range_spike": {"always": True}}
            ),
        )
    )

    out = policy.apply(
        _signal(
            signal_type="candle_range_spike",
            source_event_type="candle",
            payload={"quality_score": 20},
            z_score=1.0,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "type_rule_always"
    assert out.payload["delivery_channel"] == "realtime"


def test_custom_rule_can_hold_signal_as_digest_candidate(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_TYPE_RULES_JSON=json.dumps(
                {"candle_range_spike": {"channel": "digest", "min_quality": 70}}
            ),
        )
    )

    out = policy.apply(
        _signal(
            signal_type="candle_range_spike",
            source_event_type="candle",
            payload={"quality_score": 90},
            z_score=3.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "type_rule_digest"
    assert out.payload["delivery_channel"] == "digest"
    assert out.payload["delivery_priority"] == "medium"


def test_custom_rule_can_force_admin_only(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_TYPE_RULES_JSON=json.dumps(
                {"volume_spike": {"admin_only": True}}
            ),
        )
    )

    out = policy.apply(_signal(payload={"quality_score": 95}, z_score=9.0))

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "type_rule_admin_only"
    assert out.payload["delivery_channel"] == "admin_only"


@pytest.mark.parametrize(
    "window_notional",
    [None, float("nan"), 99_999_999.0],
)
def test_volume_spike_below_notional_floor_is_not_delivered(
    monkeypatch,
    window_notional: float | None,
) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )
    payload = {"quality_score": 99, "window_notional": window_notional, "price_change_bps": 30.0}

    out = policy.apply(_signal(payload=payload, z_score=20.0))

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "notional_below_delivery_threshold"
    assert (
        out.payload["delivery_rule"] == "signal_notional_gte_configured_threshold"
    )
    assert out.payload["delivery_min_notional_rub"] == 100_000_000.0
    assert out.payload["delivery_notional_field"] == "window_notional"


def test_volume_spike_at_notional_floor_can_be_delivered(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )

    out = policy.apply(
        _signal(
            payload={"quality_score": 99, "window_notional": 100_000_000.0, "price_change_bps": 30.0},
            z_score=20.0,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "momentum_quality_and_z"


def test_volume_spike_above_notional_floor_can_be_delivered(monkeypatch) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )

    out = policy.apply(
        _signal(
            payload={"quality_score": 99, "window_notional": 100_000_000.01, "price_change_bps": 30.0},
            z_score=20.0,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "momentum_quality_and_z"


def test_tqbr_aggressive_trade_burst_below_turnover_floor_is_suppressed(
    monkeypatch,
) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )

    out = policy.apply(
        _signal(
            signal_type="aggressive_trade_burst",
            payload={
                "quality_score": 99,
                "estimated_notional": 19_999_999.0,
                "window_notional": 900_000_000.0,
            },
            z_score=0.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "notional_below_delivery_threshold"
    assert out.payload["delivery_min_notional_rub"] == 100_000_000.0
    assert out.payload["delivery_notional_field"] == "estimated_notional"
    assert out.payload["delivery_observed_notional_rub"] == 19_999_999.0


def test_tqbr_aggressive_trade_burst_at_turnover_floor_is_realtime(
    monkeypatch,
) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )

    out = policy.apply(
        _signal(
            signal_type="aggressive_trade_burst",
            payload={"quality_score": 1, "estimated_notional": 100_000_000.0},
            z_score=0.0,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "owner_realtime_rollout"
    assert out.payload["delivery_min_notional_rub"] == 100_000_000.0
    assert out.payload["delivery_observed_notional_rub"] == 100_000_000.0


def test_spbfut_aggressive_trade_burst_below_turnover_floor_is_suppressed(
    monkeypatch,
) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )

    out = policy.apply(
        _signal(
            instrument_id="SiZ6_SPBFUT",
            ticker="SiZ6",
            class_code="SPBFUT",
            signal_type="aggressive_trade_burst",
            payload={"quality_score": 99, "estimated_notional": 19_999_999.0},
            z_score=0.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "notional_below_delivery_threshold"
    assert out.payload["delivery_min_notional_rub"] == 500_000_000.0
    assert out.payload["delivery_notional_field"] == "estimated_notional"
    assert out.payload["delivery_observed_notional_rub"] == 19_999_999.0


def test_spbfut_aggressive_trade_burst_at_turnover_floor_is_realtime(
    monkeypatch,
) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )

    out = policy.apply(
        _signal(
            instrument_id="SiZ6_SPBFUT",
            ticker="SiZ6",
            class_code="SPBFUT",
            signal_type="aggressive_trade_burst",
            payload={"quality_score": 1, "estimated_notional": 500_000_000.0},
            z_score=0.0,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "owner_realtime_rollout"
    assert out.payload["delivery_min_notional_rub"] == 500_000_000.0
    assert out.payload["delivery_notional_field"] == "estimated_notional"


def test_volume_spike_notional_floor_cannot_be_bypassed_by_custom_rule(
    monkeypatch,
) -> None:
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
            SIGNAL_DELIVERY_TYPE_RULES_JSON=json.dumps(
                {"volume_spike": {"always": True}}
            ),
        )
    )

    out = policy.apply(
        _signal(
            payload={"quality_score": 99, "window_notional": 99_999_999.0},
            z_score=20.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "notional_below_delivery_threshold"


def test_default_notional_floor_affects_other_signal_types(
    monkeypatch,
) -> None:
    policy = DeliveryPolicy(_settings(monkeypatch))

    out = policy.apply(
        _signal(
            signal_type="trade_rate_spike",
            payload={"quality_score": 99, "window_notional": 39_999_999.0},
            z_score=20.0,
        )
    )

    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "notional_below_delivery_threshold"


def test_per_signal_zero_override_disables_notional_gate(monkeypatch, tmp_path) -> None:
    policy_path = tmp_path / "delivery-notional-policy.json"
    policy_path.write_text(
        json.dumps(
            {
                "default_min_notional_rub": 40_000_000,
                "signal_min_notional_rub": {"trading_status_changed": 0},
            }
        ),
        encoding="utf-8",
    )
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(policy_path),
            CONFIG_RELOAD_INTERVAL_SECONDS="0",
        )
    )

    out = policy.apply(
        _signal(
            signal_type="trading_status_changed",
            payload={"quality_score": 0},
            z_score=0.0,
        )
    )

    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_min_notional_rub"] == 0.0


def test_notional_threshold_file_is_hot_reloaded(monkeypatch, tmp_path) -> None:
    policy_path = tmp_path / "delivery-notional-policy.json"
    policy_path.write_text(
        json.dumps(
            {
                "default_min_notional_rub": 150_000_000,
                "signal_min_notional_rub": {},
            }
        ),
        encoding="utf-8",
    )
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(policy_path),
            CONFIG_RELOAD_INTERVAL_SECONDS="0",
        )
    )
    signal = _signal(
        signal_type="trade_rate_spike",
        payload={"quality_score": 99, "window_notional": 120_000_000},
        z_score=20.0,
    )

    assert policy.apply(signal).payload["delivery_status"] == "suppressed"

    policy_path.write_text(
        json.dumps(
            {
                "default_min_notional_rub": 150_000_000,
                "signal_min_notional_rub": {"trade_rate_spike": 110_000_000},
            }
        ),
        encoding="utf-8",
    )

    assert policy.apply(signal).payload["delivery_status"] == "delivered"


@pytest.mark.parametrize("kind", [
    "obi_dynamics", "confirmed_impulse_long", "confirmed_impulse_short",
    "liquidity_vacuum", "futures_positioning", "aggressive_trade_burst",
])
@pytest.mark.parametrize("amount", [None, 0, 99_999_999.99, float("nan"), float("inf")])
def test_rollout_signals_cannot_bypass_mandatory_turnover(monkeypatch, kind, amount):
    policy = DeliveryPolicy(_settings(
        monkeypatch,
        SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
    ))
    signal = _signal(signal_type=kind, payload={
        "quality_score": 99, "window_notional": amount, "estimated_notional": amount,
    })
    assert policy.apply(signal).payload["delivery_reason"] == "notional_below_delivery_threshold"


@pytest.mark.parametrize("amount", [None, 0, 67_890_000.0, 99_999_999.99, float("nan"), float("inf")])
def test_bull_trap_short_enforces_100m_turnover_floor(monkeypatch, amount):
    policy = DeliveryPolicy(_settings(
        monkeypatch,
        SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
    ))
    signal = _signal(
        ticker="MXH7",
        class_code="SPBFUT",
        signal_type="bull_trap_short",
        payload={"quality_score": 82, "window_notional": amount},
    )
    assert policy.apply(signal).payload["delivery_reason"] == "notional_below_delivery_threshold"


def test_bull_trap_short_delivers_spbfut_at_100m_floor(monkeypatch):
    policy = DeliveryPolicy(_settings(
        monkeypatch,
        SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
    ))
    signal = _signal(
        ticker="MXH7",
        class_code="SPBFUT",
        signal_type="bull_trap_short",
        payload={"quality_score": 82, "window_notional": 500_000_000},
    )
    applied = policy.apply(signal)
    assert applied.payload["delivery_status"] == "delivered"
    assert applied.payload["delivery_min_notional_rub"] == 500_000_000.0


def test_crh7_aggressive_trade_burst_67_89m_suppressed_and_all_trading_types_100m(monkeypatch):
    policy = DeliveryPolicy(_settings(
        monkeypatch,
        SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
    ))
    suppressed = policy.apply(
        _signal(
            instrument_id="CRH7_SPBFUT",
            ticker="CRH7",
            class_code="SPBFUT",
            signal_type="aggressive_trade_burst",
            payload={"quality_score": 95, "estimated_notional": 67_890_000.0},
            z_score=0.0,
        )
    )
    assert suppressed.payload["delivery_status"] == "suppressed"
    assert suppressed.payload["delivery_reason"] == "notional_below_delivery_threshold"
    assert suppressed.payload["delivery_min_notional_rub"] == 450_000_000.0
    assert suppressed.payload["delivery_observed_notional_rub"] == 67_890_000.0

    delivered = policy.apply(
        _signal(
            instrument_id="CRH7_SPBFUT",
            ticker="CRH7",
            class_code="SPBFUT",
            signal_type="aggressive_trade_burst",
            payload={"quality_score": 95, "estimated_notional": 450_000_000.0},
            z_score=0.0,
        )
    )
    assert delivered.payload["delivery_status"] == "delivered"

    thresholds = policy.notional_thresholds
    for st, cls in (
        ("aggressive_trade_burst", "SPBFUT"),
        ("aggressive_trade_burst", "TQBR"),
        ("bull_trap_short", "SPBFUT"),
        ("confirmed_impulse_long", "SPBFUT"),
        ("futures_positioning", "SPBFUT"),
        ("price_jump", "TQBR"),
        ("volume_spike", "SPBFUT"),
    ):
        assert thresholds.minimum_for(st, cls) == 100_000_000.0, f"{st}/{cls}"
    assert thresholds.minimum_for("gold_miner_catchup_long", "TQBR") == 15_000_000.0
    assert thresholds.minimum_for("evening_thin_dislocation_short", "SPBFUT") == 15_000_000.0
    assert thresholds.minimum_for("local_crypto_venue_spread_short", "SPBDMFUT") == 15_000_000.0
    assert thresholds.minimum_for("market_session_open", "SPBFUT") == 0.0


def test_zero_override_cannot_disable_trading_minimum(monkeypatch, tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(json.dumps({
        "default_min_notional_rub": 0,
        "signal_min_notional_rub": {"obi_dynamics": 0},
    }))
    thresholds = DeliveryNotionalThresholds(_settings(
        monkeypatch, SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(path),
    ))
    assert not thresholds.allows("obi_dynamics", {"window_notional": 99_999_999})
    assert thresholds.allows("obi_dynamics", {"window_notional": 100_000_000})


def test_futures_turnover_is_converted_once_and_unknown_specification_fails_closed(tmp_path):
    path = tmp_path / "instruments.yaml"
    path.write_text(
        "instruments:\n- ticker: GDZ6\n  class_code: SPBFUT\n  futures_contract:\n"
        "    settlement_currency: RUB\n    min_price_increment: 0.1\n"
        "    min_price_increment_amount: 8.0\n"
    )
    signal = _signal(ticker="GDZ6", class_code="SPBFUT", payload={
        "window_notional": 1_000_000, "estimated_notional": 600_000,
    })
    normalized = normalize_signal_turnover(signal, path)
    assert normalized.payload["window_notional"] == 80_000_000
    assert normalized.payload["estimated_notional"] == 48_000_000
    assert normalize_signal_turnover(normalized, path) == normalized
    missing = normalize_signal_turnover(_signal(ticker="UNKNOWN", class_code="SPBFUT"), path)
    assert missing.payload["window_notional"] is None


@pytest.mark.parametrize("previous_error", [None, "delivery_network_error"])
def test_queued_signal_below_floor_is_rejected_before_external_delivery(monkeypatch, previous_error):
    settings = _settings(
        monkeypatch, SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
    )
    sender = ConfiguredDeliverySender(settings)
    signal = _signal(signal_type="obi_dynamics", payload={"window_notional": 1_000_000})
    task = DeliveryTask(
        "00000000-0000-4000-8000-000000000099", signal.signal_id,
        "telegram", signal.to_dict(), 2, previous_error,
    )
    monkeypatch.setattr(sender, "_current_telegram_sink", lambda: pytest.fail("weak signal reached Telegram"))
    try:
        with pytest.raises(DeliveryFailure, match="notional_below_delivery_threshold"):
            sender.send(task)
    finally:
        sender.close()


def test_obi_dynamics_cooldown_bounds_orderbook_spam(monkeypatch, tmp_path):
    policy_path = tmp_path / "delivery-notional-policy.json"
    policy_path.write_text(
        json.dumps({"default_min_notional_rub": 100_000_000}),
        encoding="utf-8",
    )
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(policy_path),
            SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="300",
            SIGNAL_DELIVERY_MAX_PER_HOUR="20",
            SIGNAL_DELIVERY_TYPE_RULES_JSON=json.dumps(
                {"obi_dynamics": {"min_abs_z": 5.0}}
            ),
        )
    )
    start = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    # First obi_dynamics passes
    first = policy.apply(
        _signal(
            detected_at=start,
            signal_type="obi_dynamics",
            source_event_type="orderbook",
            payload={"quality_score": 90, "window_notional": 120_000_000},
            z_score=6.0,
        )
    )
    assert first.payload["delivery_status"] == "delivered"

    # Second obi_dynamics 30s later is suppressed
    second = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000002",
            detected_at=start + timedelta(seconds=30),
            signal_type="obi_dynamics",
            source_event_type="orderbook",
            payload={"quality_score": 90, "window_notional": 120_000_000},
            z_score=6.0,
        )
    )
    assert second.payload["delivery_status"] == "suppressed"
    assert second.payload["delivery_reason"] == "instrument_cooldown"

    # Third obi_dynamics after 350s passes
    third = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000003",
            detected_at=start + timedelta(seconds=350),
            signal_type="obi_dynamics",
            source_event_type="orderbook",
            payload={"quality_score": 90, "window_notional": 120_000_000},
            z_score=6.0,
        )
    )
    assert third.payload["delivery_status"] == "delivered"


def test_secondary_signals_suppressed_after_primary_impulse(monkeypatch, tmp_path):
    policy_path = tmp_path / "delivery-notional-policy.json"
    policy_path.write_text(
        json.dumps({"default_min_notional_rub": 100_000_000}),
        encoding="utf-8",
    )
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(policy_path),
            SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="300",
            SIGNAL_DELIVERY_MAX_PER_HOUR="20",
        )
    )
    start = datetime(2026, 1, 1, 12, 0, tzinfo=UTC)

    # Primary directional impulse delivered
    impulse = policy.apply(
        _signal(
            detected_at=start,
            signal_type="confirmed_impulse_long",
            source_event_type="trade",
            payload={"quality_score": 95, "window_notional": 120_000_000},
            z_score=7.0,
        )
    )
    assert impulse.payload["delivery_status"] == "delivered"

    # Secondary trade_rate_spike 10s later is suppressed
    rate_spike = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000002",
            detected_at=start + timedelta(seconds=10),
            signal_type="trade_rate_spike",
            source_event_type="trade",
            payload={"quality_score": 95, "window_notional": 120_000_000},
            z_score=8.0,
        )
    )
    assert rate_spike.payload["delivery_status"] == "suppressed"
    assert rate_spike.payload["delivery_reason"] == "instrument_cooldown"

    # Secondary obi_dynamics 20s later is suppressed (admin-only noise gate)
    obi = policy.apply(
        _signal(
            signal_id="00000000-0000-4000-8000-000000000003",
            detected_at=start + timedelta(seconds=20),
            signal_type="obi_dynamics",
            source_event_type="orderbook",
            payload={"quality_score": 90, "window_notional": 120_000_000},
            z_score=6.0,
        )
    )
    assert obi.payload["delivery_status"] == "suppressed"
    assert obi.payload["delivery_reason"] == "orderbook_noise_admin_only"


@pytest.mark.parametrize(
    ("ticker", "class_code"),
    [
        ("GDH7", "SPBFUT"),
        ("GLH7", "SPBFUT"),
        ("SVH7", "SPBFUT"),
        ("PTH7", "SPBFUT"),
        ("PDH7", "SPBFUT"),
        ("NAH7", "SPBFUT"),
        ("SFH7", "SPBFUT"),
        ("SP500F", "SPBFUT"),
        ("QQQF", "SPBFUT"),
        ("BMF7", "SPBFUT"),
        ("NGZ6", "SPBFUT"),
        ("W4F7", "SPBFUT"),
        ("BTCUSDF", "SPBFUT"),
        ("NVDAperpA", "SPBDMFUT"),
    ],
)
def test_is_global_future_ticker_positive(ticker: str, class_code: str) -> None:
    from tinvest_signal_engine.domain.indicators.wave2_patterns import (
        is_global_future_ticker,
    )

    assert is_global_future_ticker(ticker, class_code) is True


@pytest.mark.parametrize(
    ("ticker", "class_code"),
    [
        ("SBER", "TQBR"),
        ("PLZL", "TQBR"),
        ("MXH7", "SPBFUT"),
        ("RIH7", "SPBFUT"),
        ("SiH7", "SPBFUT"),
        ("CRH7", "SPBFUT"),
        ("EuH7", "SPBFUT"),
        ("SRH7", "SPBFUT"),
        ("GZH7", "SPBFUT"),
    ],
)
def test_is_global_future_ticker_negative(ticker: str, class_code: str) -> None:
    from tinvest_signal_engine.domain.indicators.wave2_patterns import (
        is_global_future_ticker,
    )

    assert is_global_future_ticker(ticker, class_code) is False


def test_global_futures_notional_tiers_and_domestic_100m_preserved(monkeypatch):
    policy = DeliveryPolicy(
        _settings(
            monkeypatch,
            SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
        )
    )
    thresholds = policy.notional_thresholds

    # 5m patterns on thin global futures stay at 40M RUB floor
    for ticker, signal_type in (
        ("SP500F", "us_judas_long"),
        ("BMF7", "fvg_retest_long"),
        ("GLZ6", "bull_trap_short"),
    ):
        assert thresholds.minimum_for(signal_type, "SPBFUT", ticker=ticker) == 40_000_000.0
        ok = policy.apply(
            _signal(
                instrument_id=f"{ticker}_SPBFUT",
                ticker=ticker,
                class_code="SPBFUT",
                signal_type=signal_type,
                payload={"quality_score": 85, "window_notional": 40_000_000.0},
            )
        )
        assert ok.payload["delivery_status"] == "delivered", (ticker, signal_type)
        low = policy.apply(
            _signal(
                instrument_id=f"{ticker}_SPBFUT",
                ticker=ticker,
                class_code="SPBFUT",
                signal_type=signal_type,
                payload={"quality_score": 85, "window_notional": 39_900_000.0},
            )
        )
        assert low.payload["delivery_reason"] == "notional_below_delivery_threshold", (ticker, signal_type)

    # Standard signals on thin global futures stay at 40M RUB floor
    for ticker, class_code, signal_type, field in (
        ("SP500F", "SPBFUT", "volume_spike", "window_notional"),
        ("PTH7", "SPBFUT", "trade_rate_spike", "window_notional"),
        ("PDH7", "SPBFUT", "aggressive_trade_burst", "estimated_notional"),
        ("BMF7", "SPBFUT", "futures_positioning", "window_notional"),
        ("NVDAperpA", "SPBDMFUT", "confirmed_impulse_long", "window_notional"),
    ):
        assert thresholds.minimum_for(signal_type, class_code, ticker=ticker) == 40_000_000.0
        assert thresholds.allows(
            signal_type, {field: 40_000_000.0}, class_code=class_code, ticker=ticker
        )
        assert not thresholds.allows(
            signal_type, {field: 39_900_000.0}, class_code=class_code, ticker=ticker
        )

    # Liquid futures enforce per-root calibrated floors to filter chop
    for ticker, signal_type, expected in (
        ("MXH7", "futures_positioning", 500_000_000.0),
        ("SiH7", "confirmed_impulse_long", 500_000_000.0),
        ("CRH7", "aggressive_trade_burst", 450_000_000.0),
        ("GDH7", "futures_positioning", 350_000_000.0),
        ("NGF7", "ib_sweep_short", 250_000_000.0),
        ("SVH7", "bull_trap_short", 150_000_000.0),
        ("EuH7", "volume_spike", 150_000_000.0),
        ("RIH7", "trade_rate_spike", 150_000_000.0),
        ("BRF7", "fvg_retest_long", 150_000_000.0),
        ("NAH7", "cross_metal_lead_lag_long", 100_000_000.0),
    ):
        assert thresholds.minimum_for(signal_type, "SPBFUT", ticker=ticker) == expected

    # Domestic stock futures and shares stay at 100M RUB
    for ticker, class_code, signal_type in (
        ("SRH7", "SPBFUT", "aggressive_trade_burst"),
        ("GZH7", "SPBFUT", "futures_positioning"),
        ("SBER", "TQBR", "volume_spike"),
    ):
        assert thresholds.minimum_for(signal_type, class_code, ticker=ticker) == 100_000_000.0
        assert not thresholds.allows(
            signal_type,
            {"window_notional": 99_900_000.0, "estimated_notional": 67_890_000.0},
            class_code=class_code,
            ticker=ticker,
        )

    # Promoted shadow signals enforce calibrated crypto (250k) and general promoted (15M) floors
    assert thresholds.minimum_for("local_crypto_venue_spread_short", "SPBDMFUT", ticker="ETHUSDperpA") == 250_000.0
    assert thresholds.minimum_for("us_premarket_neo_lead_lag_short", "SPBDMFUT", ticker="NVDAperpA") == 15_000_000.0


def test_zero_override_cannot_disable_global_futures_minimum(monkeypatch, tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(
        json.dumps(
            {
                "default_min_notional_rub": 0,
                "global_futures_min_notional_rub": 0,
                "global_futures_signal_min_notional_rub": {
                    "futures_positioning": 0,
                    "bull_trap_short": 0,
                },
                "ticker_root_min_notional_rub": {
                    "GD": 0,
                    "SV": 0,
                },
            }
        ),
        encoding="utf-8",
    )
    thresholds = DeliveryNotionalThresholds(
        _settings(monkeypatch, SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(path))
    )
    assert not thresholds.allows(
        "futures_positioning", {"window_notional": 39_999_999.0}, class_code="SPBFUT", ticker="GDH7"
    )
    assert thresholds.allows(
        "futures_positioning", {"window_notional": 40_000_000.0}, class_code="SPBFUT", ticker="GDH7"
    )
    assert not thresholds.allows(
        "bull_trap_short", {"window_notional": 39_999_999.0}, class_code="SPBFUT", ticker="SVH7"
    )
    assert thresholds.allows(
        "bull_trap_short", {"window_notional": 40_000_000.0}, class_code="SPBFUT", ticker="SVH7"
    )


def test_configured_sender_respects_global_futures_and_domestic_notional_tiers(monkeypatch):
    settings = _settings(
        monkeypatch,
        SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE="conf/delivery-notional-policy.json",
    )
    sender = ConfiguredDeliverySender(settings)
    sent: list[str] = []

    class _FakeSink:
        enabled = True

        def send(self, sig, **_kwargs):
            sent.append(sig.ticker)

        def close(self):
            return None

    monkeypatch.setattr(sender, "_current_telegram_sink", lambda **_kwargs: _FakeSink())
    monkeypatch.setattr(sender, "_is_detector_muted_in_cockpit", lambda _st: False)
    monkeypatch.setattr(sender, "_check_pre_entry_alignment", lambda _sig: None)
    monkeypatch.setattr(sender, "_attach_trader_and_sizing_context", lambda _sig: None)
    monkeypatch.setattr(sender, "_try_consolidate_into_active_cluster", lambda _sig, _tg: False)
    try:
        # Liquid global future NAH7 futures_positioning at 105M RUB passes sender gate
        nah7_ok = _signal(
            signal_id="00000000-0000-4000-8000-000000000201",
            instrument_id="NAH7_SPBFUT",
            ticker="NAH7",
            class_code="SPBFUT",
            signal_type="futures_positioning",
            z_score=7.0,
            payload={
                "window_notional": 105_000_000.0,
                "window_notional_currency": "RUB",
                "price_change_bps": 15.0,
            },
        )
        sender.send(
            DeliveryTask(
                "00000000-0000-4000-8000-000000000211",
                nah7_ok.signal_id,
                "telegram",
                nah7_ok.to_dict(),
                1,
                None,
            )
        )
        assert sent == ["NAH7"]

        # Liquid global future NAH7 at 95M RUB rejected (floor 100M)
        nah7_low = _signal(
            signal_id="00000000-0000-4000-8000-000000000202",
            instrument_id="NAH7_SPBFUT",
            ticker="NAH7",
            class_code="SPBFUT",
            signal_type="futures_positioning",
            z_score=7.0,
            payload={
                "window_notional": 95_000_000.0,
                "window_notional_currency": "RUB",
                "price_change_bps": 15.0,
            },
        )
        with pytest.raises(DeliveryFailure, match="notional_below_delivery_threshold"):
            sender.send(
                DeliveryTask(
                    "00000000-0000-4000-8000-000000000212",
                    nah7_low.signal_id,
                    "telegram",
                    nah7_low.to_dict(),
                    1,
                    None,
                )
            )

        # Liquid domestic CRH7 at 400M RUB rejected (floor 450M)
        crh7_low = _signal(
            signal_id="00000000-0000-4000-8000-000000000203",
            instrument_id="CRH7_SPBFUT",
            ticker="CRH7",
            class_code="SPBFUT",
            signal_type="aggressive_trade_burst",
            z_score=7.0,
            payload={
                "estimated_notional": 400_000_000.0,
                "estimated_notional_currency": "RUB",
            },
        )
        with pytest.raises(DeliveryFailure, match="notional_below_delivery_threshold"):
            sender.send(
                DeliveryTask(
                    "00000000-0000-4000-8000-000000000213",
                    crh7_low.signal_id,
                    "telegram",
                    crh7_low.to_dict(),
                    1,
                    None,
                )
            )
    finally:
        sender.close()


def test_liquid_futures_root_notional_thresholds_and_hot_reload(monkeypatch, tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(
        json.dumps({"default_min_notional_rub": 100_000_000}),
        encoding="utf-8",
    )
    thresholds = DeliveryNotionalThresholds(
        _settings(monkeypatch, SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(path))
    )
    # Default built-in liquid floors apply even when runtime JSON omits ticker_root_min_notional_rub
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="MXH7") == 500_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="SiH7") == 500_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="CRH7") == 450_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="GDH7") == 350_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="NGF7") == 250_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="SVH7") == 150_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="EuH7") == 150_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="RIH7") == 150_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="BRF7") == 150_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="NAH7") == 100_000_000.0
    # Thin global futures stay at 40M; domestic stock futures stay at 100M
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="PTH7") == 40_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="BMF7") == 40_000_000.0
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="SRH7") == 100_000_000.0

    # Hot-reload custom override via ticker_root_min_notional_rub
    import os

    path.write_text(
        json.dumps(
            {
                "default_min_notional_rub": 100_000_000,
                "ticker_root_min_notional_rub": {"NG": 300_000_000, "SV": 0},
            }
        ),
        encoding="utf-8",
    )
    st = path.stat()
    os.utime(path, ns=(st.st_atime_ns, st.st_mtime_ns + 1_000_000_000))
    thresholds.refresh(force=True)
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="NGF7") == 300_000_000.0
    # Zero override cannot drop below hard 40M global floor
    assert thresholds.minimum_for("volume_spike", "SPBFUT", ticker="SVH7") == 40_000_000.0


def test_promoted_shadow_notional_floors_bypass_liquid_root_and_allow_crypto(monkeypatch, tmp_path):
    path = tmp_path / "policy.json"
    path.write_text(
        json.dumps({"default_min_notional_rub": 100_000_000}),
        encoding="utf-8",
    )
    thresholds = DeliveryNotionalThresholds(
        _settings(monkeypatch, SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE=str(path))
    )

    # Dynamic Alpha Lab promoted signal bypasses MX (500M) and SV (150M) root floors via signal_origin
    assert thresholds.allows(
        "r2fsi_med_rwgumb215_nofx4_1800_airup45_fade_short",
        {"signal_origin": "shadow_promoted", "window_notional": 195_000_000.0},
        class_code="SPBFUT",
        ticker="MXH7",
    )
    assert thresholds.allows(
        "r2fcrmed_ewjacz0618_nofx4_1230_airdn45_fade_long",
        {"signal_origin": "shadow_promoted", "window_notional": 18_500_000.0},
        class_code="SPBFUT",
        ticker="SVH7",
    )
    assert not thresholds.allows(
        "ml_vwap_regime_rsj_long",
        {"signal_origin": "shadow_promoted", "window_notional": 10_000.0},
        class_code="SPBFUT",
        ticker="GZU7",
    )

    # Promoted crypto-basis signals use the 250k RUB floor
    for ticker in ("BTCUSDF", "ETHUSDF", "SOLUSDF"):
        assert thresholds.minimum_for(
            "okx_moex_basis_jump_mr_short", "SPBFUT", ticker=ticker
        ) == 250_000.0
        assert thresholds.allows(
            "okx_moex_basis_jump_mr_short",
            {"window_notional": 300_000.0},
            class_code="SPBFUT",
            ticker=ticker,
        )
        assert not thresholds.allows(
            "okx_moex_basis_jump_mr_short",
            {"window_notional": 100_000.0},
            class_code="SPBFUT",
            ticker=ticker,
        )

    # Raw detectors continue enforcing LIQUID_FUTURES_ROOT_MIN_NOTIONAL_RUB
    assert not thresholds.allows(
        "confirmed_impulse_long",
        {"window_notional": 195_000_000.0},
        class_code="SPBFUT",
        ticker="MXH7",
    )
    assert thresholds.minimum_for("confirmed_impulse_long", "SPBFUT", ticker="MXH7") == 500_000_000.0
    assert not thresholds.allows(
        "futures_positioning",
        {"window_notional": 18_500_000.0},
        class_code="SPBFUT",
        ticker="SVH7",
    )
    assert thresholds.minimum_for("futures_positioning", "SPBFUT", ticker="SVH7") == 150_000_000.0

