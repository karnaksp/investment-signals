"""Regression tests for non-directional & OBI noise filtering and materiality gates."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta

import pytest

from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.delivery_policy import DeliveryPolicy
from tinvest_signal_engine.models import TriggerSignal


def _policy(monkeypatch, **env: str) -> DeliveryPolicy:
    for key in (
        "SIGNAL_DELIVERY_ENABLED",
        "SIGNAL_DELIVERY_MIN_QUALITY",
        "SIGNAL_DELIVERY_MAX_PER_HOUR",
        "SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS",
        "SIGNAL_DELIVERY_TYPE_RULES_JSON",
        "SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB",
        "SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE",
        "SIGNAL_DELIVERY_FORCE_SHADOW_TYPES",
        "SIGNAL_DELIVERY_PROMOTE_SHADOW_TYPES",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", "conf/delivery-notional-policy.json")
    monkeypatch.setenv("SIGNAL_DELIVERY_MAX_PER_HOUR", "20")
    for k, v in env.items():
        monkeypatch.setenv(k, v)
    return DeliveryPolicy(RuntimeSettings.from_env())


def _sig(
    signal_type: str,
    *,
    detected_at: datetime | None = None,
    ticker: str = "SBER",
    class_code: str = "TQBR",
    z_score: float = 8.0,
    payload: dict | None = None,
    signal_id: str = "00000000-0000-4000-8000-000000000101",
) -> TriggerSignal:
    base_payload = {
        "quality_score": 90,
        "window_notional": 120_000_000.0,
        "price_change_bps": 30.0,
    }
    if payload:
        base_payload.update(payload)
    return TriggerSignal(
        signal_id=signal_id,
        detected_at=detected_at or datetime(2026, 12, 24, 10, 0, tzinfo=UTC),  # Thu 13:00 MSK
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="trade",
        signal_type=signal_type,
        severity=3,
        metric_value=100.0,
        baseline_value=10.0,
        z_score=z_score,
        window_seconds=180,
        summary="test",
        payload=base_payload,
    )


@pytest.mark.parametrize(
    "signal_type",
    ["obi_dynamics", "orderbook_imbalance", "spread_widening", "liquidity_vacuum"],
)
def test_orderbook_noise_signals_default_to_admin_only(monkeypatch, signal_type: str) -> None:
    policy = _policy(monkeypatch)
    out = policy.apply(_sig(signal_type, z_score=12.0, payload={"window_notional": 200_000_000.0}))
    assert out.payload["delivery_status"] == "suppressed"
    assert out.payload["delivery_reason"] == "orderbook_noise_admin_only"
    assert out.payload["delivery_channel"] == "admin_only"


def test_orderbook_noise_can_still_be_explicitly_promoted_via_type_rules(monkeypatch) -> None:
    policy = _policy(
        monkeypatch,
        SIGNAL_DELIVERY_TYPE_RULES_JSON=json.dumps({"obi_dynamics": {"min_abs_z": 8.0}}),
    )
    out = policy.apply(_sig("obi_dynamics", z_score=9.0, payload={"window_notional": 120_000_000.0}))
    assert out.payload["delivery_status"] == "delivered"
    assert out.payload["delivery_reason"] == "type_rule_abs_z"


def test_trade_rate_spike_filters_thin_sessions_and_flat_tape(monkeypatch) -> None:
    policy = _policy(monkeypatch)

    # Morning thin session: 08:30 MSK (05:30 UTC)
    morn = policy.apply(
        _sig("trade_rate_spike", detected_at=datetime(2026, 12, 24, 5, 30, tzinfo=UTC))
    )
    assert morn.payload["delivery_status"] == "suppressed"
    assert morn.payload["delivery_reason"] == "trade_rate_thin_session"

    # Evening thin session: 20:30 MSK (17:30 UTC)
    eve = policy.apply(
        _sig("trade_rate_spike", detected_at=datetime(2026, 12, 24, 17, 30, tzinfo=UTC))
    )
    assert eve.payload["delivery_status"] == "suppressed"
    assert eve.payload["delivery_reason"] == "trade_rate_thin_session"

    # Weekend: Sat 13:00 MSK (10:00 UTC)
    wknd = policy.apply(
        _sig("trade_rate_spike", detected_at=datetime(2026, 12, 26, 10, 0, tzinfo=UTC))
    )
    assert wknd.payload["delivery_status"] == "suppressed"
    assert wknd.payload["delivery_reason"] == "trade_rate_thin_session"

    # Flat tape inside main session
    flat = policy.apply(
        _sig("trade_rate_spike", z_score=8.5, payload={"price_change_bps": 8.0, "window_notional": 120_000_000.0})
    )
    assert flat.payload["delivery_status"] == "suppressed"
    assert flat.payload["delivery_reason"] == "activity_without_price_move"

    # Material main-session spike passes
    good = policy.apply(
        _sig("trade_rate_spike", z_score=8.0, payload={"price_change_bps": -28.0, "window_notional": 120_000_000.0})
    )
    assert good.payload["delivery_status"] == "delivered"
    assert good.payload["delivery_reason"] == "momentum_quality_and_z"


def test_volume_spike_blocks_flat_block_cross_and_allows_real_impulse(monkeypatch) -> None:
    policy = _policy(monkeypatch)

    flat_cross = policy.apply(
        _sig("volume_spike", z_score=9.5, payload={"price_change_bps": 5.0, "window_notional": 600_000_000.0})
    )
    assert flat_cross.payload["delivery_status"] == "suppressed"
    assert flat_cross.payload["delivery_reason"] == "activity_without_price_move"

    real_move = policy.apply(
        _sig("volume_spike", z_score=7.2, payload={"price_change_bps": 28.0, "window_notional": 120_000_000.0})
    )
    assert real_move.payload["delivery_status"] == "delivered"
    assert real_move.payload["delivery_reason"] == "momentum_quality_and_z"


def test_futures_positioning_enforces_ng_threshold_z_and_cooldown(monkeypatch) -> None:
    policy = _policy(monkeypatch, SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="300")
    t0 = datetime(2026, 12, 24, 10, 0, tzinfo=UTC)

    # Weak z-score suppressed
    low_z = policy.apply(
        _sig(
            "futures_positioning",
            ticker="MXH7",
            class_code="SPBFUT",
            z_score=5.8,
            detected_at=t0,
            payload={"price_change_bps": 30.0, "window_notional": 120_000_000.0},
        )
    )
    assert low_z.payload["delivery_status"] == "suppressed"
    assert low_z.payload["delivery_reason"] == "futures_positioning_below_materiality"

    # Natural gas requires >= 40 bps
    ng_weak = policy.apply(
        _sig(
            "futures_positioning",
            ticker="NGZ6",
            class_code="SPBFUT",
            z_score=7.0,
            detected_at=t0,
            payload={"price_change_bps": 32.0, "window_notional": 120_000_000.0},
        )
    )
    assert ng_weak.payload["delivery_status"] == "suppressed"
    assert ng_weak.payload["delivery_reason"] == "futures_positioning_below_materiality"

    # Natural gas >= 40 bps passes
    ng_ok = policy.apply(
        _sig(
            "futures_positioning",
            ticker="NGZ6",
            class_code="SPBFUT",
            z_score=7.0,
            detected_at=t0,
            payload={"price_change_bps": 44.0, "window_notional": 120_000_000.0},
        )
    )
    assert ng_ok.payload["delivery_status"] == "delivered"

    # Repeated NGZ6 5 min later suppressed by 15m cooldown
    ng_dup = policy.apply(
        _sig(
            "futures_positioning",
            signal_id="00000000-0000-4000-8000-000000000102",
            ticker="NGZ6",
            class_code="SPBFUT",
            z_score=8.0,
            detected_at=t0 + timedelta(minutes=5),
            payload={"price_change_bps": 50.0, "window_notional": 120_000_000.0},
        )
    )
    assert ng_dup.payload["delivery_status"] == "suppressed"
    assert ng_dup.payload["delivery_reason"] == "instrument_cooldown"


def test_global_futures_materiality_thresholds_vs_domestic(monkeypatch) -> None:
    policy = _policy(monkeypatch, SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS="300")
    t0 = datetime(2026, 12, 24, 10, 0, tzinfo=UTC)  # Thu 13:00 MSK

    # GDH7 / NAH7 futures_positioning: 12 bps floor & 40M notional
    for idx, ticker in enumerate(("GDH7", "NAH7")):
        ok = policy.apply(
            _sig(
                "futures_positioning",
                signal_id=f"00000000-0000-4000-8000-00000000030{idx}",
                ticker=ticker,
                class_code="SPBFUT",
                z_score=7.0,
                detected_at=t0,
                payload={"price_change_bps": 14.0, "window_notional": 42_000_000.0},
            )
        )
        assert ok.payload["delivery_status"] == "delivered", ticker

        weak = policy.apply(
            _sig(
                "futures_positioning",
                signal_id=f"00000000-0000-4000-8000-00000000031{idx}",
                ticker=ticker,
                class_code="SPBFUT",
                z_score=7.0,
                detected_at=t0,
                payload={"price_change_bps": 10.0, "window_notional": 42_000_000.0},
            )
        )
        assert weak.payload["delivery_status"] == "suppressed", ticker
        assert weak.payload["delivery_reason"] == "futures_positioning_below_materiality"

    # Domestic MXH7 futures_positioning still requires >= 25 bps and >= 100M RUB
    mx_weak = policy.apply(
        _sig(
            "futures_positioning",
            signal_id="00000000-0000-4000-8000-000000000320",
            ticker="MXH7",
            class_code="SPBFUT",
            z_score=7.0,
            detected_at=t0,
            payload={"price_change_bps": 20.0, "window_notional": 120_000_000.0},
        )
    )
    assert mx_weak.payload["delivery_reason"] == "futures_positioning_below_materiality"

    # Global futures volume_spike / trade_rate_spike: 15 bps normal, 12 bps extreme
    t1 = t0 + timedelta(minutes=10)
    for idx, (ticker, st) in enumerate(
        (("GDH7", "volume_spike"), ("NAH7", "trade_rate_spike"), ("SP500F", "volume_spike"))
    ):
        ok = policy.apply(
            _sig(
                st,
                signal_id=f"00000000-0000-4000-8000-00000000033{idx}",
                ticker=ticker,
                class_code="SPBFUT",
                z_score=7.5,
                detected_at=t1,
                payload={"price_change_bps": 16.0, "window_notional": 45_000_000.0},
            )
        )
        assert ok.payload["delivery_status"] == "delivered", (ticker, st)

        flat = policy.apply(
            _sig(
                st,
                signal_id=f"00000000-0000-4000-8000-00000000034{idx}",
                ticker=ticker,
                class_code="SPBFUT",
                z_score=7.5,
                detected_at=t1,
                payload={"price_change_bps": 8.0, "window_notional": 45_000_000.0},
            )
        )
        assert flat.payload["delivery_reason"] == "activity_without_price_move", (ticker, st)

    # Domestic SBER volume_spike still requires >= 25 bps and >= 100M RUB
    sber_flat = policy.apply(
        _sig(
            "volume_spike",
            signal_id="00000000-0000-4000-8000-000000000350",
            ticker="SBER",
            class_code="TQBR",
            z_score=7.5,
            detected_at=t0,
            payload={"price_change_bps": 16.0, "window_notional": 120_000_000.0},
        )
    )
    assert sber_flat.payload["delivery_reason"] == "activity_without_price_move"
