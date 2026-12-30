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
    assert payload["outcome_schedule"] == "shadow_evaluator"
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


def test_build_bridged_payload_preserves_real_notional_and_omits_invalid() -> None:
    dt = datetime(2026, 12, 25, 12, 16, 45, tzinfo=UTC)
    ok = build_bridged_shadow_signal_payload(
        signal_type="okx_moex_basis_jump_mr_short",
        ticker="SOLUSDF",
        entry_price=62.45,
        detail="OKX-MOEX скачок базиса",
        detected_at=dt,
        class_code="SPBFUT",
        window_notional=17_500.55,
        window_notional_currency="price_units",
    )
    assert ok["window_notional"] == pytest.approx(17_500.55)
    assert ok["window_notional_currency"] == "price_units"

    for bad_val in (None, 0.0, -50.0, float("nan"), float("inf")):
        missing = build_bridged_shadow_signal_payload(
            signal_type="okx_moex_basis_jump_mr_short",
            ticker="SOLUSDF",
            entry_price=62.45,
            detail="OKX-MOEX скачок базиса",
            detected_at=dt,
            class_code="SPBFUT",
            window_notional=bad_val,
        )
        assert "window_notional" not in missing
        assert "window_notional_currency" not in missing


def test_configured_delivery_sender_passes_real_normalized_notional_and_blocks_illiquid(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
) -> None:
    from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
    from tinvest_signal_engine.application.delivery import DeliveryFailure
    from tinvest_signal_engine.domain.reliable_processing import DeliveryTask

    instruments_yaml = tmp_path / "instruments.yaml"
    instruments_yaml.write_text(
        """
instruments:
  - ticker: SOLUSDF
    class_code: SPBFUT
    futures_contract:
      min_price_increment: 0.01
      min_price_increment_amount: 0.83211
      settlement_currency: rub
  - ticker: SBER
    class_code: TQBR
""",
        encoding="utf-8",
    )
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("INSTRUMENTS_CONFIG", str(instruments_yaml))
    monkeypatch.delenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", raising=False)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "123456")
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )
    settings = RuntimeSettings.from_env(service_name="delivery_worker")
    sender = ConfiguredDeliverySender(settings)
    sent_signals: list[TriggerSignal] = []

    class _FakeTelegram:
        enabled = True
        chat_id = "123456"
        message_thread_id = None

        def send(self, signal: TriggerSignal, **_kwargs: Any) -> int:
            sent_signals.append(signal)
            return 101

        def close(self) -> None:
            pass

    monkeypatch.setattr(sender, "_current_telegram_sink", lambda **_kw: _FakeTelegram())
    monkeypatch.setattr(
        sender,
        "_resolve_cockpit_manual_override",
        lambda _st: "LIVE",
    )
    monkeypatch.setattr(sender, "_is_short_blocked_by_tinvest", lambda _sig: False)
    monkeypatch.setattr(sender, "_check_pre_entry_alignment", lambda _sig: None)

    dt = datetime(2026, 12, 25, 12, 16, 45, tzinfo=UTC)

    def _make_task(
        *,
        signal_type: str,
        ticker: str,
        class_code: str,
        entry_price: float,
        window_notional: float,
        currency: str,
    ) -> DeliveryTask:
        payload = build_bridged_shadow_signal_payload(
            signal_type=signal_type,
            ticker=ticker,
            entry_price=entry_price,
            detail="Реальный оборот 5m",
            detected_at=dt,
            class_code=class_code,
            window_notional=window_notional,
            window_notional_currency=currency,
        )
        sig_dict: dict[str, object] = {
            "signal_id": "00000000-0000-0000-0000-000000000010",
            "detected_at": dt.isoformat(),
            "instrument_id": f"{ticker}_{class_code}",
            "ticker": ticker,
            "class_code": class_code,
            "alias": ticker,
            "source_event_type": "shadow_live_bridge",
            "signal_type": signal_type,
            "severity": 2,
            "metric_value": entry_price,
            "baseline_value": entry_price,
            "z_score": 0.0,
            "window_seconds": 300,
            "summary": f"{ticker} Реальный оборот 5m",
            "payload": payload,
        }
        return DeliveryTask(
            outbox_id="00000000-0000-0000-0000-000000000020",
            signal_id="00000000-0000-0000-0000-000000000010",
            destination_type="telegram",
            payload=sig_dict,
            attempt_count=1,
        )

    # 1. Real SPBFUT SOLUSDF sum_pv=5,000.0 -> 416,055 RUB (>= 250,000 RUB crypto promoted floor) passes!
    sender.send(
        _make_task(
            signal_type="okx_moex_basis_jump_mr_short",
            ticker="SOLUSDF",
            class_code="SPBFUT",
            entry_price=62.45,
            window_notional=5_000.0,
            currency="price_units",
        )
    )
    # 2. Real TQBR SBER sum_pv=20,000,000 RUB (>= 15,000,000 RUB promoted floor) passes!
    sender.send(
        _make_task(
            signal_type="beta_pidiom100_eq_1500_cont_long",
            ticker="SBER",
            class_code="TQBR",
            entry_price=277.8,
            window_notional=20_000_000.0,
            currency="price_units",
        )
    )
    assert len(sent_signals) == 2
    sol_sig, sber_sig = sent_signals
    assert sol_sig.payload["window_notional_currency"] == "RUB"
    assert sol_sig.payload["window_notional"] == pytest.approx(5_000.0 * (0.83211 / 0.01))
    assert sol_sig.payload["window_notional"] >= 250_000.0
    assert "Оборот 5m" in str(build_signal_interpretation(sol_sig))
    assert sber_sig.payload["window_notional_currency"] == "RUB"
    assert sber_sig.payload["window_notional"] == pytest.approx(20_000_000.0)
    assert "Оборот 5m" in str(build_signal_interpretation(sber_sig))

    # 3. Illiquid SOLUSDF sum_pv=1,000.0 -> 83,211 RUB (< 250,000 RUB) is rejected!
    with pytest.raises(DeliveryFailure, match="notional_below_delivery_threshold"):
        sender.send(
            _make_task(
                signal_type="okx_moex_basis_jump_mr_short",
                ticker="SOLUSDF",
                class_code="SPBFUT",
                entry_price=62.45,
                window_notional=1_000.0,
                currency="price_units",
            )
        )


def test_enqueue_live_shadow_signals_fetches_missing_5m_notional(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("SHADOW_LIVE_DELIVERY_BRIDGE_ENABLED", "true")
    monkeypatch.setenv("POSTGRES_HOST", "postgres")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "test-token")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "123456")

    fetched_ids: list[str] = []
    persisted: list[Any] = []

    class _FakeStore:
        def persist_bridged_shadow_signal_once(self, _ev: Any, prepared: Any) -> Any:
            persisted.append(prepared)
            return type("Stored", (), {"replayed": False})()

        def close(self) -> None:
            pass

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.postgres_reliability.connect_reliable_processing_store",
        lambda _settings: _FakeStore(),
    )
    monkeypatch.setattr(
        se,
        "_load_json_dict",
        lambda _rc, _k: {"SOLUSDF_SPBFUT": {"last": 62.45}, "SBER_TQBR": {"last": 277.8}},
    )

    def _fake_ch_lookup(inst_ids: Any) -> dict[str, float]:
        fetched_ids.extend(inst_ids)
        return {"SOLUSDF_SPBFUT": 17_500.55}

    monkeypatch.setattr(se, "_load_recent_5m_notional_price_units", _fake_ch_lookup)

    now_iso = datetime(2026, 12, 25, 12, 16, 45, tzinfo=UTC).isoformat()
    enqueued = se._enqueue_live_shadow_signals_to_delivery(
        object(),
        [
            {
                "at": now_iso,
                "signal_type": "okx_moex_basis_jump_mr_short",
                "ticker": "SOLUSDF",
                "entry_price": 62.45,
                "detail": "missing notional -> CH lookup",
            },
            {
                "at": now_iso,
                "signal_type": "beta_pidiom100_eq_1500_cont_long",
                "ticker": "SBER",
                "entry_price": 277.8,
                "detail": "already has notional",
                "window_notional": 12_000_000.0,
                "window_notional_currency": "price_units",
            },
        ],
    )
    assert enqueued == 2
    assert fetched_ids == ["SOLUSDF_SPBFUT"]
    by_tk = {p.signal.ticker: p.signal.payload for p in persisted}
    assert by_tk["SOLUSDF"]["window_notional"] == pytest.approx(17_500.55)
    assert by_tk["SOLUSDF"]["window_notional_currency"] == "price_units"
    assert by_tk["SBER"]["window_notional"] == pytest.approx(12_000_000.0)
    assert by_tk["SBER"]["window_notional_currency"] == "price_units"
    assert all(p.signal.signal_schema_version == "1.0.0" for p in persisted)


def test_alpha_lab_live_emit_ts_uses_completion_time_when_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    class _FakeRedis:
        def set(self, *_args: Any, **_kwargs: Any) -> bool:
            return True

        def get(self, *_args: Any, **_kwargs: Any) -> None:
            return None

    start_ts = datetime(2026, 12, 29, 8, 52, 29, tzinfo=UTC)
    finish_ts = datetime(2026, 12, 29, 8, 55, 1, tzinfo=UTC)
    fake_det = SimpleNamespace(
        signal_type="ml_vwap_regime_rsj_long",
        ticker="GZU7",
        entry_price=10120.0,
        reason_ru="test",
    )

    monkeypatch.setattr(
        "tinvest_signal_engine.services.phase6_audit._clickhouse_config",
        lambda: ("http://ch", "signal_engine", "u", "p"),
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.phase6_audit._ch_query",
        lambda _sql: [],
    )
    monkeypatch.setattr(
        se,
        "evaluate_alpha_lab_iter5_5m_universe",
        lambda *_args, **_kwargs: [fake_det],
    )
    monkeypatch.setattr(
        se,
        "datetime",
        type(
            "_FakeDT",
            (datetime,),
            {"now": classmethod(lambda cls, tz=None: finish_ts)},
        ),
    )

    det_out = se._evaluate_live_alpha_lab_patterns(_FakeRedis(), ts=start_ts, use_live_emit_ts=False)
    live_out = se._evaluate_live_alpha_lab_patterns(_FakeRedis(), ts=start_ts, use_live_emit_ts=True)
    assert det_out[0]["at"] == start_ts.isoformat()
    assert live_out[0]["at"] == finish_ts.isoformat()
