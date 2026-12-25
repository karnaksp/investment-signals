"""Tests for the durable Shadow/Alpha Lab LIVE -> standard delivery outbox bridge."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

import pytest

from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.delivery_policy import (
    DELIVERY_DELIVERED,
    DELIVERY_SUPPRESSED,
    DeliveryPolicy,
)
from tinvest_signal_engine.domain.shadow_live_bridge import (
    build_bridged_shadow_signal_payload,
    build_shadow_bridge_event_id,
    build_shadow_bridge_offset_id,
    build_shadow_bridge_signal_id,
    is_shadow_bridge_eligible,
    resolve_shadow_instrument_identity,
)
from tinvest_signal_engine.domain.trade_sizing import extract_trade_sizing
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import shadow_evaluator as se
from tinvest_signal_engine.signal_interpretation import build_signal_interpretation


def test_shadow_bridge_eligibility_excludes_detector_core_types() -> None:
    # Eligible (shadow_evaluator-only)
    assert is_shadow_bridge_eligible("beta_pidiom100_eq_1500_cont_long") is True
    assert is_shadow_bridge_eligible("ml_vwap_regime_rsj_long") is True
    assert is_shadow_bridge_eligible("okx_moex_basis_z_mr_long") is True
    assert is_shadow_bridge_eligible("futures_bull_trap_short") is True

    # Excluded (already emitted by detector_core.py — zero duplication)
    assert is_shadow_bridge_eligible("evening_thin_dislocation_short") is False
    assert is_shadow_bridge_eligible("vwap_trend_pullback_short") is False
    assert is_shadow_bridge_eligible("us_close_anchor_reversion_short") is False
    assert is_shadow_bridge_eligible("bull_trap_short") is False
    assert is_shadow_bridge_eligible("oi_short_squeeze_fade_short") is False


def test_resolve_identity_and_deterministic_ids() -> None:
    assert resolve_shadow_instrument_identity(
        "BTCUSDF", {"BTCUSDF_SPBFUT": {"last": 50414.5}}
    ) == ("BTCUSDF", "SPBFUT", "BTCUSDF_SPBFUT")
    assert resolve_shadow_instrument_identity("SBER", {"SBER_TQBR": {"last": 270.0}}) == (
        "SBER",
        "TQBR",
        "SBER_TQBR",
    )
    assert resolve_shadow_instrument_identity("RIH7", {}) == ("RIH7", "SPBFUT", "RIH7_SPBFUT")
    assert resolve_shadow_instrument_identity("GAZP", {}) == ("GAZP", "TQBR", "GAZP_TQBR")

    dt = datetime(2026, 12, 25, 9, 59, 15, tzinfo=UTC)
    eid1 = build_shadow_bridge_event_id(
        signal_type="futures_bull_trap_short", ticker="BTCUSDF", detected_at=dt
    )
    eid2 = build_shadow_bridge_event_id(
        signal_type="futures_bull_trap_short", ticker="btcusdf", detected_at=dt
    )
    assert eid1 == eid2
    assert eid1.startswith("sha256:")
    assert build_shadow_bridge_signal_id(eid1) == build_shadow_bridge_signal_id(eid2)
    assert build_shadow_bridge_offset_id(eid1) >= 0


def test_payload_sizing_and_interpretation_for_alpha_lab_signal() -> None:
    dt = datetime(2026, 12, 25, 9, 59, 15, tzinfo=UTC)
    payload = build_bridged_shadow_signal_payload(
        signal_type="futures_bull_trap_short",
        ticker="BTCUSDF",
        entry_price=50414.5,
        detail="Ложный пробой хая 1ч (50549) на объёме x1.5",
        detected_at=dt,
        class_code="SPBFUT",
    )
    assert payload["direction"] == "short"
    assert payload["signal_origin"] == "shadow_promoted"
    plan = extract_trade_sizing(payload, signal_type="futures_bull_trap_short")
    assert plan is not None
    assert plan.direction == "short"
    assert plan.target_price < plan.entry_price < plan.stop_price
    assert plan.risk_reward_ratio > 0

    sig = TriggerSignal(
        signal_id="00000000-0000-0000-0000-000000000001",
        detected_at=dt,
        instrument_id="BTCUSDF_SPBFUT",
        ticker="BTCUSDF",
        class_code="SPBFUT",
        alias="BTCUSDF",
        source_event_type="shadow_live_bridge",
        signal_type="futures_bull_trap_short",
        severity=2,
        metric_value=50414.5,
        baseline_value=50414.5,
        z_score=0.0,
        window_seconds=300,
        summary="BTCUSDF Ложный пробой хая 1ч (50549) на объёме x1.5",
        payload=payload,
    )
    interp = build_signal_interpretation(sig)
    assert "Ложный пробой хая 1ч" in str(interp)
    assert "шорт" in str(interp).lower()


def test_delivery_policy_respects_manual_override_for_bridged_alpha_signal(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.delenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", raising=False)
    settings = RuntimeSettings.from_env()
    dt = datetime(2026, 12, 25, 10, 0, tzinfo=UTC)
    payload = build_bridged_shadow_signal_payload(
        signal_type="beta_pidiom100_eq_1500_cont_long",
        ticker="SBER",
        entry_price=270.0,
        detail="Бета-резидуал отскок 15:00 МСК",
        detected_at=dt,
        class_code="TQBR",
    )
    payload["window_notional"] = 50_000_000.0
    sig = TriggerSignal(
        signal_id="00000000-0000-0000-0000-000000000002",
        detected_at=dt,
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="SBER",
        source_event_type="shadow_live_bridge",
        signal_type="beta_pidiom100_eq_1500_cont_long",
        severity=2,
        metric_value=270.0,
        baseline_value=270.0,
        z_score=0.0,
        window_seconds=300,
        summary="SBER Бета-резидуал отскок",
        payload=payload,
    )
    pol_live = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: (
            {},
            {"beta_pidiom100_eq_1500_cont_long": "LIVE"},
        ),
    )
    assert pol_live.decide(sig, now=dt).status == DELIVERY_DELIVERED

    pol_shadow = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: (
            {},
            {"beta_pidiom100_eq_1500_cont_long": "SHADOW"},
        ),
    )
    assert pol_shadow.decide(sig, now=dt).status == DELIVERY_SUPPRESSED

    pol_off = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: (
            {},
            {"beta_pidiom100_eq_1500_cont_long": "OFF"},
        ),
    )
    assert pol_off.decide(sig, now=dt).status == DELIVERY_SUPPRESSED


def test_persist_shadow_triggers_bridges_only_eligible_live_triggers(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakePipe:
        def lpush(self, *_a: Any, **_k: Any) -> None:
            pass

        def ltrim(self, *_a: Any, **_k: Any) -> None:
            pass

        def expire(self, *_a: Any, **_k: Any) -> None:
            pass

        def execute(self) -> list[Any]:
            return []

    class _FakeRedis:
        def set(self, *_a: Any, **_k: Any) -> bool:
            return True

        def get(self, *_a: Any, **_k: Any) -> None:
            return None

        def pipeline(self) -> _FakePipe:
            return _FakePipe()

    class _FakeChStore:
        def insert_live_events(self, *_a: Any, **_k: Any) -> None:
            pass

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_shadow_store.ClickHouseShadowStore",
        _FakeChStore,
    )
    bridged: list[dict[str, object]] = []

    def _capture(_rc: Any, items: Any) -> int:
        bridged.extend(items)
        return len(items)

    monkeypatch.setattr(se, "_enqueue_live_shadow_signals_to_delivery", _capture)
    now_iso = datetime(2026, 12, 25, 10, 0, tzinfo=UTC).isoformat()
    triggers: list[dict[str, object]] = [
        {"at": now_iso, "signal_type": "futures_bull_trap_short", "ticker": "BTCUSDF", "entry_price": 50414.5, "detail": "trap"},
        {"at": now_iso, "signal_type": "ml_vwap_regime_rsj_long", "ticker": "SBER", "entry_price": 270.0, "detail": "shadow"},
        {"at": now_iso, "signal_type": "evening_thin_dislocation_short", "ticker": "GAZP", "entry_price": 130.0, "detail": "core"},
    ]
    n = se._persist_shadow_triggers(
        _FakeRedis(),
        triggers,
        policy_state={},
        manual_overrides={
            "futures_bull_trap_short": "LIVE",
            "ml_vwap_regime_rsj_long": "SHADOW",
            "evening_thin_dislocation_short": "LIVE",
        },
    )
    assert n == 3
    assert [t["signal_type"] for t in bridged] == ["futures_bull_trap_short"]
