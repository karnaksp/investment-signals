"""Tests for migrating promoted Shadow Lab detectors into the standard detector-1 pipeline."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import patch

from tinvest_signal_engine.config import DetectorSettings, RuntimeSettings
from tinvest_signal_engine.delivery_policy import (
    DELIVERY_DELIVERED,
    DELIVERY_SUPPRESSED,
    PROMOTED_SHADOW_MIN_NOTIONAL_RUB,
    PROMOTED_SHADOW_SIGNAL_TYPES,
    DeliveryNotionalThresholds,
    DeliveryPolicy,
)
from tinvest_signal_engine.detector_core import InstrumentState, SignalDetector
from tinvest_signal_engine.detector_state_persist import (
    _deserialize_instrument_state,
    _serialize_instrument_state,
)
from tinvest_signal_engine.domain.indicators import FiveMinuteBar
from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
from tinvest_signal_engine.domain.shadow_evaluation import (
    AUTO_PROMOTE_MIN_NET_AVG_BPS,
    ShadowObservation,
    evaluate_shadow_detector,
)
from tinvest_signal_engine.models import NormalizedEvent, TriggerSignal
from tinvest_signal_engine.services import shadow_evaluator
from tinvest_signal_engine.signal_interpretation import build_signal_interpretation
from tinvest_signal_engine.signal_locale import signal_type_ru


def _mk_event(
    instrument_id: str,
    ticker: str,
    class_code: str,
    ts: datetime,
) -> NormalizedEvent:
    return NormalizedEvent(
        event_id=f"ev-{instrument_id}-{int(ts.timestamp())}",
        event_type="trade",
        source_time=ts,
        received_at=ts,
        instrument_id=instrument_id,
        figi=f"FIGI-{ticker}",
        uid=f"uid-{ticker}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        lot=1,
        payload={},
    )


def _mk_bar(
    ts: datetime,
    close: float,
    *,
    open_px: float | None = None,
    high: float | None = None,
    low: float | None = None,
    volume: float = 100.0,
    oi_close: float | None = None,
) -> FiveMinuteBar:
    o = close if open_px is None else open_px
    h = max(o, close) * 1.001 if high is None else high
    lo = min(o, close) * 0.999 if low is None else low
    return FiveMinuteBar(
        bucket_start=ts,
        open=o,
        high=h,
        low=lo,
        close=close,
        volume=volume,
        notional=close * volume * 1000.0,
        signed_delta_qty=volume * 0.2,
        trade_count=20,
        open_interest_open=oi_close,
        open_interest_close=oi_close,
    )


def test_shadow_promotion_gate_raised_to_15_bps() -> None:
    assert AUTO_PROMOTE_MIN_NET_AVG_BPS == 15.0

    thin = [
        ShadowObservation("oi_short_squeeze_fade_short", "PDH7", f"2026-12-{10 + (i % 5):02d}", "TREND", 16.7, 10.0)
        for i in range(40)
    ]
    verdict_thin = evaluate_shadow_detector("oi_short_squeeze_fade_short", thin)
    assert verdict_thin.gate_status == "SHADOW"
    assert verdict_thin.net_avg_bps < 15.0

    strong = [
        ShadowObservation("gold_miner_catchup_long", "PLZL", f"2026-12-{10 + (i % 7):02d}", "TREND", 45.0, 14.0)
        for i in range(25)
    ]
    verdict_strong = evaluate_shadow_detector("gold_miner_catchup_long", strong)
    assert verdict_strong.gate_status == "AUTO_PROMOTED"


def test_state_persist_roundtrips_session_and_vwap_fields_and_legacy_defaults() -> None:
    st = InstrumentState()
    st.cur_session_date_msk = "2026-12-21"
    st.cur_session_high = 275.0
    st.cur_session_low = 268.0
    st.cur_session_open = 270.0
    st.cur_session_close = 274.0
    st.prev_session_close = 269.0
    st.prev_session_return_bps = -180.0
    st.main_vwap_notional = 54_000.0
    st.main_vwap_volume = 200.0

    blob = _serialize_instrument_state(st)
    assert blob is not None
    restored = _deserialize_instrument_state(blob)
    assert restored.cur_session_open == 270.0
    assert restored.cur_session_close == 274.0
    assert restored.prev_session_close == 269.0
    assert restored.prev_session_return_bps == -180.0
    assert restored.main_vwap_notional == 54_000.0
    assert restored.main_vwap_volume == 200.0

    for k in ("cur_session_open", "cur_session_close", "prev_session_close", "prev_session_return_bps", "main_vwap_notional", "main_vwap_volume"):
        blob.pop(k, None)
    legacy = _deserialize_instrument_state(blob)
    assert legacy.prev_session_close is None
    assert legacy.prev_session_return_bps is None
    assert legacy.main_vwap_volume == 0.0


def test_detector_emits_promoted_shadow_signals_natively() -> None:
    cfg = DetectorSettings()
    det = SignalDetector(cfg)

    # 1. Evening thin dislocation short on TQBR equity (20:00 MSK = 17:00 UTC, Monday)
    ev_ts = datetime(2026, 12, 21, 17, 0, tzinfo=UTC)
    sber_st = det.instrument_states["SBER_TQBR"]
    sber_st.main_vwap_notional = 270.0 * 1000.0
    sber_st.main_vwap_volume = 1000.0
    sber_st.five_minute_bars.append(_mk_bar(ev_ts, 273.0))  # +111 bps above 270
    ev = _mk_event("SBER_TQBR", "SBER", "TQBR", ev_ts)
    sigs = det._candidate_evening_thin_dislocation(ev, sber_st, cfg, source_event_type="trade")  # noqa: SLF001
    assert sigs is not None
    assert sigs.signal_type == "evening_thin_dislocation_short"
    assert sigs.payload["direction"] == "short"
    assert sigs.payload["target_price"] == 270.0
    assert sigs.payload["invalidation_price"] > 273.0

    # 2. VWAP trend pullback short on SPBFUT (13:00 MSK = 10:00 UTC)
    vp_ts = datetime(2026, 12, 21, 10, 0, tzinfo=UTC)
    si_st = det.instrument_states["SiH7_SPBFUT"]
    si_st.main_vwap_notional = 100.0 * 1000.0
    si_st.main_vwap_volume = 1000.0
    si_st.five_minute_bars.append(_mk_bar(vp_ts - timedelta(minutes=30), 99.0))
    for i in range(5):
        si_st.five_minute_bars.append(_mk_bar(vp_ts - timedelta(minutes=25 - i * 5), 99.4))
    si_st.five_minute_bars.append(_mk_bar(vp_ts, 100.0, open_px=100.3))
    ev_vp = _mk_event("SiH7_SPBFUT", "SiH7", "SPBFUT", vp_ts)
    sig_vp = det._candidate_vwap_trend_pullback_short(ev_vp, si_st, cfg, source_event_type="trade")  # noqa: SLF001
    assert sig_vp is not None
    assert sig_vp.signal_type == "vwap_trend_pullback_short"
    assert sig_vp.payload["direction"] == "short"

    # 3. Prev-day open reversion (pump fade short + dump bounce long)
    op_ts = datetime(2026, 12, 21, 7, 10, tzinfo=UTC)  # 10:10 MSK
    lk_st = det.instrument_states["LKOH_TQBR"]
    lk_st.prev_session_close = 7000.0
    lk_st.prev_session_return_bps = 210.0
    lk_st.five_minute_bars.append(_mk_bar(op_ts, 7020.0))
    sig_rev = det._candidate_prev_day_open_reversion(  # noqa: SLF001
        _mk_event("LKOH_TQBR", "LKOH", "TQBR", op_ts),
        lk_st,
        cfg,
        source_event_type="trade",
    )
    assert sig_rev is not None
    assert sig_rev.signal_type == "prev_day_pump_open_fade_short"

    # 4. OI short squeeze fade short on SPBFUT
    oi_ts = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)  # 12:00 MSK
    pd_st = det.instrument_states["PDH7_SPBFUT"]
    pd_st.five_minute_bars.append(_mk_bar(oi_ts - timedelta(minutes=30), 900.0, oi_close=10000.0))
    for i in range(5):
        pd_st.five_minute_bars.append(_mk_bar(oi_ts - timedelta(minutes=25 - i * 5), 902.0, oi_close=9980.0))
    pd_st.five_minute_bars.append(_mk_bar(oi_ts, 905.0, oi_close=9940.0))
    sig_oi = det._candidate_oi_short_squeeze_fade(  # noqa: SLF001
        _mk_event("PDH7_SPBFUT", "PDH7", "SPBFUT", oi_ts),
        pd_st,
        cfg,
        source_event_type="trade",
    )
    assert sig_oi is not None
    assert sig_oi.signal_type == "oi_short_squeeze_fade_short"

    # 5. Gold miner catchup long (GDH7_SPBFUT -> PLZL_TQBR)
    cu_ts = datetime(2026, 12, 21, 9, 30, tzinfo=UTC)  # 12:30 MSK
    gd_st = det.instrument_states["GDH7_SPBFUT"]
    pl_st = det.instrument_states["PLZL_TQBR"]
    gd_st.five_minute_bars.append(_mk_bar(cu_ts - timedelta(minutes=60), 2600.0, volume=100.0))
    pl_st.five_minute_bars.append(_mk_bar(cu_ts - timedelta(minutes=60), 14000.0, volume=100.0))
    for i in range(11):
        t_bar = cu_ts - timedelta(minutes=55 - i * 5)
        gd_st.five_minute_bars.append(_mk_bar(t_bar, 2610.0, volume=100.0))
        pl_st.five_minute_bars.append(_mk_bar(t_bar, 14005.0, volume=100.0))
    gd_st.five_minute_bars.append(_mk_bar(cu_ts, 2630.0, volume=220.0))  # +115 bps, vol > 1.5x
    pl_st.five_minute_bars.append(_mk_bar(cu_ts, 14010.0, volume=110.0))  # +7 bps -> huge lag
    sig_cu = det._candidate_cross_asset_catchup(  # noqa: SLF001
        _mk_event("PLZL_TQBR", "PLZL", "TQBR", cu_ts),
        pl_st,
        cfg,
        source_event_type="trade",
    )
    assert sig_cu is not None
    assert sig_cu.signal_type == "gold_miner_catchup_long"
    assert sig_cu.payload["leader_ticker"] == "GDH7"


def test_delivery_policy_gates_promoted_shadow_and_tqbr_trap_dynamically(monkeypatch) -> None:
    monkeypatch.delenv("TQBR_FIVE_MINUTE_LIVE_DELIVERY_ENABLED", raising=False)
    settings = RuntimeSettings.from_env()
    thresholds = DeliveryNotionalThresholds(settings)
    assert thresholds.minimum_for("gold_miner_catchup_long", "TQBR") == PROMOTED_SHADOW_MIN_NOTIONAL_RUB

    now = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)
    sig_gold = TriggerSignal(
        signal_id="ps-1",
        detected_at=now,
        instrument_id="PLZL_TQBR",
        ticker="PLZL",
        class_code="TQBR",
        alias="plzl",
        source_event_type="trade",
        signal_type="gold_miner_catchup_long",
        severity=2,
        metric_value=80.0,
        baseline_value=45.0,
        z_score=1.8,
        window_seconds=3600,
        summary="gold catchup",
        payload={"window_notional": 100_000_000.0, "direction": "long"},
    )
    sig_tqbr_trap = TriggerSignal(
        signal_id="tq-1",
        detected_at=now,
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        source_event_type="trade",
        signal_type="bull_trap_short",
        severity=2,
        metric_value=30.0,
        baseline_value=10.0,
        z_score=3.0,
        window_seconds=300,
        summary="trap",
        payload={"quality_score": 90, "window_notional": 100_000_000.0, "direction": "short"},
    )

    pol_shadow = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({"auto_promoted": [], "disabled": [], "shadow": ["gold_miner_catchup_long", "tqbr_bull_trap_short"]}, {}),
    )
    assert pol_shadow.apply(sig_gold).payload["delivery_status"] == DELIVERY_SUPPRESSED
    assert pol_shadow.apply(sig_tqbr_trap).payload["delivery_status"] == DELIVERY_SUPPRESSED

    pol_live = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({"auto_promoted": ["gold_miner_catchup_long", "tqbr_bull_trap_short"], "disabled": [], "shadow": []}, {}),
    )
    assert pol_live.apply(sig_gold).payload["delivery_status"] == DELIVERY_DELIVERED
    assert pol_live.apply(sig_tqbr_trap).payload["delivery_status"] == DELIVERY_DELIVERED


def test_promoted_shadow_russian_labels_and_interpretation() -> None:
    now = datetime(2026, 12, 21, 9, 0, tzinfo=UTC)
    for st in PROMOTED_SHADOW_SIGNAL_TYPES:
        lbl = signal_type_ru(st)
        lbl_view = signal_type_label_ru(st)
        assert st not in lbl
        assert st not in lbl_view
        sig = TriggerSignal(
            signal_id=f"i-{st}",
            detected_at=now,
            instrument_id="SBER_TQBR",
            ticker="SBER",
            class_code="TQBR",
            alias="sber",
            source_event_type="trade",
            signal_type=st,
            severity=2,
            metric_value=50.0,
            baseline_value=20.0,
            z_score=2.5,
            window_seconds=300,
            summary="test",
            payload={
                "direction": "long" if st.endswith("_long") else "short",
                "trigger_close": 270.0,
                "target_price": 272.0 if st.endswith("_long") else 268.0,
                "invalidation_price": 268.5 if st.endswith("_long") else 271.5,
                "window_notional": 5_000_000.0,
                "reason_ru": "Тестовое описание",
            },
        )
        interp = build_signal_interpretation(sig)
        assert "вход около" in interp["headline_ru"].lower()
        assert "цель" in interp["headline_ru"].lower()
        assert "отмена" in interp["headline_ru"].lower()
        assert interp["facts"]


def test_shadow_evaluator_no_longer_dispatches_raw_telegram() -> None:
    assert not hasattr(shadow_evaluator, "_dispatch_auto_promoted_shadow_signals")

    class _FakeRedis:
        def get(self, _k: str):
            return None

        def hgetall(self, _k: str):
            return {}

    with patch("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client") as mock_http:
        shadow_evaluator.evaluate_live_shadow_once(_FakeRedis(), now=datetime(2026, 12, 21, 9, 0, tzinfo=UTC))
        mock_http.assert_not_called()
