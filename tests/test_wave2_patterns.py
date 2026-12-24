"""Unit and end-to-end pipeline tests for Wave-2 5-minute institutional patterns."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.signal_turnover import normalize_signal_turnover
from tinvest_signal_engine.application.signal_llm import (
    DEFAULT_RELEVANT_SIGNAL_TYPES,
    SignalLlmEnrichmentUseCase,
)
from tinvest_signal_engine.config import (
    DetectorSettings,
    RuntimeSettings,
    load_detector_config,
)
from tinvest_signal_engine.delivery_policy import (
    DeliveryNotionalThresholds,
    DeliveryPolicy,
)
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.detector_state_persist import (
    export_instrument_state,
    replace_instrument_states,
)
from tinvest_signal_engine.domain.indicators import (
    FIVE_MINUTE_PATTERN_SIGNAL_TYPES,
    WAVE2_PATTERN_SIGNAL_TYPES,
    FiveMinuteBar,
    detect_cross_metal_lead_lag,
    detect_fvg_displacement_retest,
    detect_pdh_pdl_sweep,
    detect_trapped_aggressor_engulfing,
    detect_us_open_judas_swing,
)
from tinvest_signal_engine.domain.signal_llm import LlmAnalysisResult, LlmSignalContext
from tinvest_signal_engine.models import NormalizedEvent
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery
from tinvest_signal_engine.signal_locale import signal_type_ru


def _quotation(price: float) -> dict[str, int]:
    units = int(price)
    nano = round((price - units) * 1_000_000_000)
    return {"units": units, "nano": nano}


def _bar(
    idx: int,
    open_: float,
    high: float,
    low: float,
    close: float,
    *,
    volume: float = 120.0,
    signed_delta_qty: float = 0.0,
    trade_count: int = 30,
    base: datetime = datetime(2026, 12, 4, 7, 0, tzinfo=UTC),
) -> FiveMinuteBar:
    return FiveMinuteBar(
        bucket_start=base + timedelta(minutes=5 * idx),
        open=open_,
        high=high,
        low=low,
        close=close,
        volume=volume,
        notional=close * volume,
        signed_delta_qty=signed_delta_qty,
        trade_count=trade_count,
    )


class _StubNewsProvider:
    def get_recent_news(self, ticker: str, **_kwargs):
        del ticker
        return ()


class _StubWave2LlmAnalyzer:
    def __init__(self) -> None:
        self.contexts: list[LlmSignalContext] = []

    @property
    def enabled(self) -> bool:
        return True

    def is_news_relevant(self, ticker: str, signal_type: str, news_title: str) -> bool:
        del ticker, signal_type, news_title
        return False

    def analyze_signal(self, context: LlmSignalContext) -> LlmAnalysisResult | None:
        self.contexts.append(context)
        is_long = context.signal_type.endswith("_long")
        return LlmAnalysisResult(
            catalyst_summary="Институциональный паттерн подтверждён потоком ордеров.",
            market_context_summary=context.session_price_context[:180] or "Контекст 5m паттерна.",
            orderflow_interpretation=(
                "Преобладание рыночных покупок." if is_long else "Преобладание рыночных продаж."
            ),
            has_catalyst=False,
            reaction_type="LIQUIDITY_SWEEP",
            trade_bias="LONG" if is_long else "SHORT",
            suggested_action="BUY_MOMENTUM" if is_long else "FADE",
            risk_factor="Отмена при обновлении экстремума.",
            invalidation_level="За расчётным стопом паттерна",
            confidence_score=0.84,
            model_used="stub-gemini",
            tokens_used=105,
        )

    def analyze_position_report(self, context) -> None:
        del context

    def generate_premarket_briefing(self, context) -> None:
        del context

    def evaluate_retracement_guard(self, context) -> None:
        del context

    def analyze_loss_attribution(self, context) -> None:
        del context

    def interpret_derivatives_anomaly(self, context) -> None:
        del context

    def check_dividend_gap(self, context) -> None:
        del context


def test_wave2_pdh_pdl_sweep_short_and_long() -> None:
    # Previous day: Dec 3 (PDH = 3680, PDL = 3630)
    prev_base = datetime(2026, 12, 3, 12, 0, tzinfo=UTC)
    bars = [
        _bar(0, 3640.0, 3655.0, 3630.0, 3650.0, base=prev_base),
        _bar(1, 3650.0, 3670.0, 3648.0, 3665.0, base=prev_base),
        _bar(2, 3665.0, 3680.0, 3660.0, 3672.0, base=prev_base),
        _bar(3, 3672.0, 3675.0, 3658.0, 3662.0, base=prev_base),
    ]
    # Current day: Dec 4 morning approaching PDH=3680
    cur_base = datetime(2026, 12, 4, 7, 0, tzinfo=UTC)
    for i in range(12):
        px = 3666.0 + (i % 3) * 1.5
        bars.append(_bar(i, px, px + 3.0, px - 2.0, px + 1.0, volume=110.0, base=cur_base))
    # First sweep above 3680 -> 3686.5 (~17.6 bps) and sharp bearish rejection to 3674.0
    bars.append(
        _bar(
            12,
            3678.5,
            3686.5,
            3673.0,
            3674.0,
            volume=230.0,
            signed_delta_qty=-125.0,
            base=cur_base,
        )
    )
    pat_short = detect_pdh_pdl_sweep(bars)
    assert pat_short is not None
    assert pat_short.direction == "short"
    assert pat_short.prev_day_high == 3680.0
    assert pat_short.sweep_extreme == 3686.5
    assert pat_short.invalidation_price == 3686.5

    # Reject if an earlier bar today (before the 2-bar sweep window) already broke & closed well above PDH
    stale_bars = list(bars)
    stale_bars[9] = _bar(5, 3679.0, 3692.0, 3678.0, 3690.0, volume=180.0, base=cur_base)
    assert detect_pdh_pdl_sweep(stale_bars) is None

    # PDL sweep long below 3630 -> 3623.0 and reclaim to 3634.5
    pdl_bars = bars[:4] + [
        _bar(i, 3636.0, 3639.0, 3633.5, 3635.0, volume=100.0, base=cur_base)
        for i in range(12)
    ]
    pdl_bars.append(
        _bar(
            12,
            3632.0,
            3635.5,
            3623.0,
            3634.5,
            volume=210.0,
            signed_delta_qty=115.0,
            base=cur_base,
        )
    )
    pat_long = detect_pdh_pdl_sweep(pdl_bars)
    assert pat_long is not None
    assert pat_long.direction == "long"
    assert pat_long.swept_level == 3630.0


def test_wave2_us_open_judas_swing_respects_moscow_session_window() -> None:
    # 13:30 MSK == 10:30 UTC; 16:30 MSK == 13:30 UTC.
    eu_base = datetime(2026, 12, 4, 10, 30, tzinfo=UTC)
    bars: list[FiveMinuteBar] = []
    # 36 five-minute bars from 13:30 to 16:25 MSK inside [3650 .. 3662]
    for i in range(36):
        lo = 3650.0 if i == 5 else 3652.0
        hi = 3662.0 if i == 20 else 3659.0
        bars.append(_bar(i, 3655.0, hi, lo, 3656.0, volume=100.0, base=eu_base))

    # 16:30 MSK (idx=36): NYMEX open spikes above 3662 -> 3669.0
    bars.append(
        _bar(36, 3660.0, 3669.0, 3659.5, 3666.0, volume=220.0, signed_delta_qty=90.0, base=eu_base)
    )
    # 16:35 MSK (idx=37): Judas reversal slams back inside EU box to 3656.5 with negative delta
    bars.append(
        _bar(37, 3666.0, 3667.0, 3655.5, 3656.5, volume=260.0, signed_delta_qty=-150.0, base=eu_base)
    )
    pat = detect_us_open_judas_swing(bars)
    assert pat is not None
    assert pat.direction == "short"
    assert pat.eu_high == 3662.0
    assert pat.sweep_extreme == 3669.0

    # Outside US open window (e.g. shifted by +3 hours to 19:35 MSK) -> must return None
    late_base = datetime(2026, 12, 4, 13, 30, tzinfo=UTC)
    late_bars = [
        _bar(i, b.open, b.high, b.low, b.close, volume=b.volume, signed_delta_qty=b.signed_delta_qty, base=late_base)
        for i, b in enumerate(bars)
    ]
    assert detect_us_open_judas_swing(late_bars) is None


def test_wave2_trapped_aggressor_engulfing_short_and_long() -> None:
    bars = [
        _bar(i, 3650.0, 3653.0, 3648.0, 3651.0, volume=100.0, signed_delta_qty=5.0)
        for i in range(13)
    ]
    # Bar 13: breakout buyer trap at new high 3662 with heavy +45% buy delta
    bars.append(
        _bar(13, 3652.0, 3662.0, 3651.5, 3660.5, volume=240.0, signed_delta_qty=110.0)
    )
    # Bar 14: immediate bearish engulfing below 3652.0 with heavy sell delta
    bars.append(
        _bar(14, 3660.5, 3661.0, 3649.0, 3650.0, volume=260.0, signed_delta_qty=-120.0)
    )
    pat_short = detect_trapped_aggressor_engulfing(bars)
    assert pat_short is not None
    assert pat_short.direction == "short"
    assert pat_short.extremum_price == 3662.0
    assert pat_short.trapped_delta_qty == 110.0

    # Reject if prior bar had neutral delta (no trapped market aggressor)
    neutral_trap = [
        *bars[:-2],
        _bar(13, 3652.0, 3662.0, 3651.5, 3660.5, volume=240.0, signed_delta_qty=10.0),
        bars[-1],
    ]
    assert detect_trapped_aggressor_engulfing(neutral_trap) is None


def test_wave2_fvg_displacement_first_retest_only() -> None:
    bars = [
        _bar(i, 3640.0, 3642.5, 3638.5, 3641.0, volume=100.0, signed_delta_qty=5.0)
        for i in range(12)
    ]
    # c1 (idx 12): high = 3643.0
    bars.append(_bar(12, 3641.0, 3643.0, 3640.0, 3642.5, volume=110.0, signed_delta_qty=15.0))
    # c2 (idx 13): displacement up to 3656.0 (body = 13.5 >> 1.8x ATR, vol = 260, delta = +120)
    bars.append(_bar(13, 3642.5, 3657.0, 3642.5, 3656.0, volume=260.0, signed_delta_qty=120.0))
    # c3 (idx 14): low = 3649.0 -> Bullish FVG [3643.0 .. 3649.0] (~16.5 bps)
    bars.append(_bar(14, 3656.0, 3660.0, 3649.0, 3658.0, volume=150.0, signed_delta_qty=30.0))
    # Intermediate bars staying above FVG
    bars.append(_bar(15, 3658.0, 3661.0, 3653.0, 3655.0, volume=110.0, signed_delta_qty=-10.0))
    bars.append(_bar(16, 3655.0, 3656.0, 3650.5, 3651.0, volume=105.0, signed_delta_qty=-15.0))
    # Trigger bar (idx 17): dips into FVG (3646.5) and bounces strongly to 3654.5 with positive delta
    bars.append(_bar(17, 3650.5, 3655.5, 3646.5, 3654.5, volume=190.0, signed_delta_qty=85.0))

    pat = detect_fvg_displacement_retest(bars)
    assert pat is not None
    assert pat.direction == "long"
    assert pat.fvg_low == 3643.0
    assert pat.fvg_high == 3649.0

    # If bar 15 had ALREADY dipped deep into the FVG (3645.0), bar 17 is a stale 2nd retest -> None!
    stale = list(bars)
    stale[15] = _bar(15, 3658.0, 3659.0, 3645.0, 3653.0, volume=140.0, signed_delta_qty=10.0)
    assert detect_fvg_displacement_retest(stale) is None


def test_wave2_cross_metal_lead_lag_gold_to_silver_and_platinum() -> None:
    gd_bars: list[FiveMinuteBar] = []
    sv_bars: list[FiveMinuteBar] = []
    for i in range(10):
        gd_bars.append(_bar(i, 3650.0, 3652.0, 3648.0, 3650.0, volume=200.0, signed_delta_qty=5.0))
        sv_bars.append(_bar(i, 31.00, 31.03, 30.97, 31.00, volume=150.0, signed_delta_qty=2.0))

    # Next 3 bars (15m): Gold rallies +32.9 bps (3650 -> 3662) with strong buy delta, Silver barely moves (+3.2 bps)
    for step, (gd_c, sv_c) in enumerate([(3654.0, 31.00), (3658.5, 31.005), (3662.0, 31.01)], start=10):
        gd_bars.append(
            _bar(step, gd_c - 3.5, gd_c + 0.5, gd_c - 4.0, gd_c, volume=320.0, signed_delta_qty=130.0)
        )
        sv_bars.append(
            _bar(step, 31.00, sv_c + 0.02, 30.99, sv_c, volume=180.0, signed_delta_qty=25.0)
        )

    pat = detect_cross_metal_lead_lag(
        follower_instrument_id="SVZ6_SPBFUT",
        follower_bars=sv_bars,
        bars_by_instrument={"GDZ6_SPBFUT": gd_bars, "SVZ6_SPBFUT": sv_bars},
    )
    assert pat is not None
    assert pat.direction == "long"
    assert pat.leader_ticker == "GDZ6"
    assert pat.beta == 1.20
    assert pat.lag_bps > 30.0

    # Also works for Platinum (PTZ6_SPBFUT, beta = 0.90)
    pt_pat = detect_cross_metal_lead_lag(
        follower_instrument_id="PTZ6_SPBFUT",
        follower_bars=sv_bars,
        bars_by_instrument={"GDZ6_SPBFUT": gd_bars},
    )
    assert pt_pat is not None
    assert pt_pat.beta == 0.90


def test_end_to_end_detector_cross_metal_and_pdh_persistence_and_delivery(
    tmp_path: Path, monkeypatch
) -> None:
    repo_root = Path(__file__).resolve().parents[1]
    loaded_cfg = load_detector_config(repo_root / "conf" / "detectors.yaml").default
    assert loaded_cfg.cross_metal_lead_lag_enabled is True
    assert loaded_cfg.us_judas_swing_enabled is True
    assert loaded_cfg.pdh_pdl_sweep_enabled is True
    assert loaded_cfg.trapped_aggressor_enabled is True
    assert loaded_cfg.fvg_retest_enabled is True
    assert WAVE2_PATTERN_SIGNAL_TYPES.issubset(FIVE_MINUTE_PATTERN_SIGNAL_TYPES)
    assert WAVE2_PATTERN_SIGNAL_TYPES.issubset(DEFAULT_RELEVANT_SIGNAL_TYPES)

    cfg = DetectorSettings(
        cross_metal_lead_lag_enabled=True,
        pdh_pdl_sweep_enabled=True,
        bull_trap_min_bar_trades=2,
        volume_zscore_threshold=999.0,
        trade_count_zscore_threshold=999.0,
        price_return_zscore_threshold=999.0,
    )
    detector = SignalDetector(cfg)

    base_ts = datetime(2026, 12, 4, 8, 0, tzinfo=UTC)
    for i in range(10):
        t = base_ts + timedelta(minutes=5 * i)
        for idx, (px, d, q) in enumerate([(3650.0, "BUY", 40.0), (3651.0, "SELL", 35.0), (3650.0, "BUY", 30.0)]):
            detector.process(
                NormalizedEvent(
                    event_id=f"gd-{i}-{idx}",
                    event_type="trade",
                    source_time=t + timedelta(seconds=idx * 10),
                    received_at=t + timedelta(seconds=idx * 10),
                    instrument_id="GDZ6_SPBFUT",
                    figi="FUTGDZ6",
                    uid="uid-gdz6",
                    ticker="GDZ6",
                    class_code="SPBFUT",
                    alias="gold",
                    lot=1,
                    payload={"price": _quotation(px), "quantity": q, "direction": d},
                )
            )
        for idx, (px, d, q) in enumerate([(31.00, "BUY", 60.0), (31.02, "SELL", 55.0), (31.00, "BUY", 50.0)]):
            detector.process(
                NormalizedEvent(
                    event_id=f"sv-{i}-{idx}",
                    event_type="trade",
                    source_time=t + timedelta(seconds=idx * 10),
                    received_at=t + timedelta(seconds=idx * 10),
                    instrument_id="SVZ6_SPBFUT",
                    figi="FUTSVZ6",
                    uid="uid-svz6",
                    ticker="SVZ6",
                    class_code="SPBFUT",
                    alias="silver",
                    lot=1,
                    payload={"price": _quotation(px), "quantity": q, "direction": d},
                )
            )

    # 3 bars where GDZ6 surges 3650 -> 3663 (+35.6 bps), while SVZ6 lags at 31.01.
    # Crucially, on bar 12 we roll SVZ6 into bar 13 BEFORE GDZ6 rolls into bar 13
    # to prove tick-arrival-order immunity!
    for step, gd_px in [(10, 3653.0), (11, 3655.5), (12, 3663.0)]:
        t = base_ts + timedelta(minutes=5 * step)
        for idx, px in enumerate([gd_px - 2.0, gd_px - 0.5, gd_px]):
            detector.process(
                NormalizedEvent(
                    event_id=f"gd-surge-{step}-{idx}",
                    event_type="trade",
                    source_time=t + timedelta(seconds=idx * 10),
                    received_at=t + timedelta(seconds=idx * 10),
                    instrument_id="GDZ6_SPBFUT",
                    figi="FUTGDZ6",
                    uid="uid-gdz6",
                    ticker="GDZ6",
                    class_code="SPBFUT",
                    alias="gold",
                    lot=1,
                    payload={"price": _quotation(px), "quantity": 90.0, "direction": "BUY"},
                )
            )
        for idx, px in enumerate([31.00, 31.01, 31.01]):
            detector.process(
                NormalizedEvent(
                    event_id=f"sv-lag-{step}-{idx}",
                    event_type="trade",
                    source_time=t + timedelta(seconds=idx * 10),
                    received_at=t + timedelta(seconds=idx * 10),
                    instrument_id="SVZ6_SPBFUT",
                    figi="FUTSVZ6",
                    uid="uid-svz6",
                    ticker="SVZ6",
                    class_code="SPBFUT",
                    alias="silver",
                    lot=1,
                    payload={"price": _quotation(px), "quantity": 120.0, "direction": "BUY"},
                )
            )

    # Roll ONLY SVZ6 into bucket 13 first (GDZ6 is still in active bucket 12!)
    roll_ts = base_ts + timedelta(minutes=5 * 13 + 1)
    emitted = detector.process(
        NormalizedEvent(
            event_id="sv-roll-13",
            event_type="trade",
            source_time=roll_ts,
            received_at=roll_ts,
            instrument_id="SVZ6_SPBFUT",
            figi="FUTSVZ6",
            uid="uid-svz6",
            ticker="SVZ6",
            class_code="SPBFUT",
            alias="silver",
            lot=1,
            payload={"price": _quotation(31.02), "quantity": 10.0, "direction": "BUY"},
        )
    )
    lead_lag_sigs = [s for s in emitted if s.signal_type == "cross_metal_lead_lag_long"]
    assert len(lead_lag_sigs) == 1
    sig = lead_lag_sigs[0]

    # Verify state persistence round-trip preserves session H/L & 320-bar history
    snap = export_instrument_state(detector, "SVZ6_SPBFUT")
    assert snap is not None
    assert snap["state"]["cur_session_date_msk"] == "2026-12-04"
    restored = SignalDetector(cfg)
    replace_instrument_states(restored, [snap])
    assert restored._states["SVZ6_SPBFUT"].cur_session_high == 31.02

    # Verify Ruble turnover normalization, Russian locale/interpretation, LLM enrichment, and 6M RUB DeliveryPolicy
    instruments_file = tmp_path / "instruments.yaml"
    instruments_file.write_text(
        "instruments:\n"
        "- ticker: SVZ6\n"
        "  class_code: SPBFUT\n"
        "  futures_contract:\n"
        "    settlement_currency: RUB\n"
        "    min_price_increment: 0.01\n"
        "    min_price_increment_amount: 9.5\n",
        encoding="utf-8",
    )
    norm_sig = normalize_signal_turnover(sig, instruments_file)
    assert norm_sig.payload["window_notional_currency"] == "RUB"
    assert float(norm_sig.payload["window_notional"]) >= 6_000_000.0

    stub_llm = _StubWave2LlmAnalyzer()
    llm_uc = SignalLlmEnrichmentUseCase(
        news_provider=_StubNewsProvider(),
        llm_analyzer=stub_llm,
        enabled=True,
        min_quality_score=0.65,
    )
    monkeypatch.setenv("TINVEST_TOKEN", "test-token")
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv(
        "SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE",
        str(repo_root / "conf" / "delivery-notional-policy.json"),
    )
    runtime_settings = RuntimeSettings.from_env()
    policy = DeliveryPolicy(runtime_settings)
    thresholds = DeliveryNotionalThresholds(runtime_settings)

    for st in WAVE2_PATTERN_SIGNAL_TYPES:
        assert thresholds.minimum_for(st, "SPBFUT") == 100_000_000.0
        assert signal_type_ru(st) != st.replace("_", " ")

    enriched = enrich_signal_for_delivery(norm_sig, llm_service=llm_uc)
    assert "Тип:" not in enriched.payload["telegram_html"]
    assert "Терминал:" in enriched.payload["telegram_html"]
    assert "Поводырь GDZ6" in str(enriched.payload.get("interpretation_ru", ""))
    assert enriched.payload.get("llm_analysis") is not None
    assert len(stub_llm.contexts) == 1
    assert "GDZ6 -> SVZ6" in stub_llm.contexts[0].session_price_context

    from dataclasses import replace as _replace

    applied = policy.apply(
        _replace(
            enriched,
            detected_at=roll_ts,
            payload={**enriched.payload, "window_notional": 100_000_000.0},
        )
    )
    assert applied.payload["delivery_status"] == "delivered"
    assert applied.payload["delivery_reason"] == "owner_realtime_rollout"


def test_us_judas_restricted_to_us_session_linked_instruments(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
    from tinvest_signal_engine.application.delivery import DeliveryFailure
    from tinvest_signal_engine.config import DetectorSettings, RuntimeSettings
    from tinvest_signal_engine.delivery_policy import DeliveryPolicy
    from tinvest_signal_engine.detector_core import InstrumentState, SignalDetector
    from tinvest_signal_engine.domain.indicators.wave2_patterns import (
        is_us_session_linked_ticker,
    )
    from tinvest_signal_engine.domain.reliable_processing import DeliveryTask
    from tinvest_signal_engine.models import NormalizedEvent, TriggerSignal

    blocked = (
        ("SRH7", "SPBFUT"),
        ("GZH7", "SPBFUT"),
        ("VBH7", "SPBFUT"),
        ("ALH7", "SPBFUT"),
        ("MXH7", "SPBFUT"),
        ("RIH7", "SPBFUT"),
        ("SIH7", "SPBFUT"),
        ("CRH7", "SPBFUT"),
        ("EUH7", "SPBFUT"),
        ("IMOEXF", "SPBFUT"),
        ("USDRUBF", "SPBFUT"),
        ("CNYRUBF", "SPBFUT"),
        ("SBER", "TQBR"),
        ("PLZL", "TQBR"),
        ("LKOH", "TQBR"),
    )
    for tkr, cls in blocked:
        assert is_us_session_linked_ticker(tkr, cls) is False, f"{tkr}_{cls} should be blocked"

    allowed = (
        ("GDH7", "SPBFUT"),
        ("SVH7", "SPBFUT"),
        ("PTH7", "SPBFUT"),
        ("PDH7", "SPBFUT"),
        ("BRF7", "SPBFUT"),
        ("BMF7", "SPBFUT"),
        ("NGF7", "SPBFUT"),
        ("EDH7", "SPBFUT"),
        ("NAH7", "SPBFUT"),
        ("SFH7", "SPBFUT"),
        ("GLDRUBF", "SPBFUT"),
        ("BTCUSDPERPA", "SPBDMFUT"),
        ("NVDAPERPA", "SPBDMFUT"),
        ("TSLAPERPA", "SPBDMFUT"),
    )
    for tkr, cls in allowed:
        assert is_us_session_linked_ticker(tkr, cls) is True, f"{tkr}_{cls} should be allowed"

    monkeypatch.setenv("TINVEST_TOKEN", "test-token")
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", str(Path(__file__).resolve().parents[1] / "conf" / "delivery-notional-policy.json"))
    settings = RuntimeSettings.from_env()
    policy = DeliveryPolicy(settings)

    srh7_sig = TriggerSignal(
        signal_id="usj-srh7",
        instrument_id="SRH7_SPBFUT",
        ticker="SRH7",
        class_code="SPBFUT",
        alias="sber_fut",
        source_event_type="trade",
        signal_type="us_judas_short",
        detected_at=datetime(2026, 12, 22, 13, 35, tzinfo=UTC),
        window_seconds=300,
        metric_value=1.8,
        baseline_value=1.0,
        z_score=2.5,
        severity=2,
        summary="us judas on sber",
        payload={"window_notional": 100_000_000.0, "direction": "short"},
    )
    decision = policy.apply(srh7_sig)
    assert decision.payload["delivery_status"] == "suppressed"
    assert decision.payload["delivery_reason"] == "us_session_unlinked_instrument"

    sender = ConfiguredDeliverySender(settings)
    task = DeliveryTask(
        outbox_id=1,
        signal_id="usj-srh7",
        destination_type="telegram",
        payload=srh7_sig.to_dict(),
        attempt_count=1,
    )
    with pytest.raises(DeliveryFailure, match="us_session_unlinked_instrument"):
        sender.send(task)

    cfg = DetectorSettings(us_judas_swing_enabled=True)
    det = SignalDetector(cfg)
    ev = NormalizedEvent(
        event_id="ev-srh7",
        event_type="trade",
        source_time=datetime(2026, 12, 22, 13, 35, tzinfo=UTC),
        received_at=datetime(2026, 12, 22, 13, 35, tzinfo=UTC),
        instrument_id="SRH7_SPBFUT",
        figi="FUTSRH7",
        uid="uid-srh7",
        ticker="SRH7",
        class_code="SPBFUT",
        alias="sber_fut",
        lot=1,
        payload={"price": _quotation(27806.0), "quantity": 10.0, "direction": "SELL"},
    )
    st = InstrumentState()
    assert det._candidate_us_judas_swing(ev, st, cfg, source_event_type="trade") is None  # noqa: SLF001
