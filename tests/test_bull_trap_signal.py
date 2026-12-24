"""Tests for the 5-minute bull_trap_short signal (consolidation -> fake upward breakout -> dump)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path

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
from tinvest_signal_engine.delivery_policy import DeliveryPolicy
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.detector_state_persist import (
    export_instrument_state,
    replace_instrument_states,
)
from tinvest_signal_engine.domain.indicators import (
    BullTrapShortConfig,
    FiveMinuteBar,
    detect_bull_trap_short,
)
from tinvest_signal_engine.domain.signal_llm import LlmAnalysisResult, LlmSignalContext
from tinvest_signal_engine.models import NormalizedEvent
from tinvest_signal_engine.signal_enrichment import enrich_signal_for_delivery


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
    volume: float = 100.0,
    signed_delta_qty: float = 0.0,
    trade_count: int = 30,
    base: datetime = datetime(2026, 11, 27, 7, 0, tzinfo=UTC),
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


def _gold_consolidation_bars(count: int = 18) -> list[FiveMinuteBar]:
    """Oscillating 5-minute Gold consolidation in [3650.0 .. 3662.0]."""
    bars: list[FiveMinuteBar] = []
    anchors = [
        (3658.0, 3661.5, 3655.5, 3656.5),
        (3656.5, 3658.0, 3652.0, 3653.0),
        (3653.0, 3657.5, 3650.5, 3656.8),
        (3656.8, 3662.0, 3656.0, 3660.2),
        (3660.2, 3661.2, 3654.5, 3655.0),
        (3655.0, 3656.5, 3650.0, 3652.5),
    ]
    for i in range(count):
        o, h, low, c = anchors[i % len(anchors)]
        bars.append(_bar(i, o, h, low, c, volume=120.0, signed_delta_qty=2.0))
    return bars


def test_detect_bull_trap_short_archetype_multi_bar_fakeout_and_dump() -> None:
    """Matches Screenshot 1: ~90m consolidation -> 3-bar fakeout above box -> bearish engulfing dump."""
    bars = _gold_consolidation_bars(18)
    # 2 bars breaking & hovering above 3662.0 ceiling:
    bars.append(_bar(18, 3656.0, 3668.5, 3655.5, 3666.5, volume=180.0, signed_delta_qty=45.0))
    bars.append(_bar(19, 3666.5, 3670.0, 3663.5, 3665.0, volume=160.0, signed_delta_qty=15.0))
    # Trigger bar: sharp bearish dump closing near low deep inside the box:
    bars.append(_bar(20, 3665.2, 3666.0, 3653.5, 3654.5, volume=340.0, signed_delta_qty=-190.0))

    pattern = detect_bull_trap_short(bars)
    assert pattern is not None
    assert pattern.consolidation_bars >= 12
    assert pattern.breakout_bars == 3
    assert pattern.range_high == 3662.0
    assert pattern.range_low == 3650.0
    assert pattern.fakeout_peak == 3670.0
    assert pattern.trigger_close == 3654.5
    assert pattern.flush_drop_bps > 40.0
    assert pattern.volume_ratio > 2.5
    assert not pattern.broke_consolidation_low


def test_detect_bull_trap_short_archetype_single_bar_upthrust_slam() -> None:
    """Matches Screenshot 2: tight consolidation -> upthrust sweep + huge red breakdown candle."""
    bars = _gold_consolidation_bars(22)
    # Single 5m bar sweeps above 3662 up to 3668 and slams straight through 3650 on 4.2x volume:
    bars.append(_bar(22, 3661.0, 3668.0, 3646.5, 3648.0, volume=504.0, signed_delta_qty=-320.0))

    pattern = detect_bull_trap_short(bars)
    assert pattern is not None
    assert pattern.breakout_bars == 1
    assert pattern.fakeout_peak == 3668.0
    assert pattern.broke_consolidation_low is True
    assert pattern.reentry_box_fraction > 1.0


def test_detect_bull_trap_short_rejects_genuine_breakout_and_trending_staircase() -> None:
    # 1. Genuine breakout that holds above consolidation ceiling -> None
    bars = _gold_consolidation_bars(18)
    bars.append(_bar(18, 3660.0, 3672.0, 3659.5, 3670.5, volume=300.0, signed_delta_qty=180.0))
    bars.append(_bar(19, 3670.5, 3671.0, 3664.0, 3665.0, volume=220.0, signed_delta_qty=-40.0))
    assert detect_bull_trap_short(bars) is None

    # 2. Monotonic trending staircase (high Kaufman Efficiency Ratio) -> None
    staircase = [
        _bar(i, 3600.0 + i * 4.0, 3605.0 + i * 4.0, 3599.5 + i * 4.0, 3604.0 + i * 4.0)
        for i in range(18)
    ]
    staircase.append(
        _bar(18, 3672.0, 3682.0, 3652.0, 3654.0, volume=400.0, signed_delta_qty=-200.0)
    )
    assert detect_bull_trap_short(staircase, BullTrapShortConfig(max_box_atr_multiple=20.0)) is None


def test_signal_detector_builds_5m_bars_from_trades_persists_state_and_delivers_spbfut(
    monkeypatch, tmp_path: Path
) -> None:
    """End-to-end verification: trade stream -> 5m bar roll -> state checkpoint -> turnover -> delivery & LLM."""
    cfg = DetectorSettings(
        bull_trap_enabled=True,
        bull_trap_allowed_classes=("SPBFUT",),
        bull_trap_min_bar_trades=2,
    )
    detector_a = SignalDetector(cfg)
    base_ts = datetime(2026, 11, 27, 7, 0, tzinfo=UTC)
    seq = 0

    def push_bar_as_trades(
        det: SignalDetector,
        bar: FiveMinuteBar,
        *,
        ticker: str = "GDZ6",
        class_code: str = "SPBFUT",
    ) -> list:
        nonlocal seq
        q_quarter = bar.volume / 4.0
        is_bearish_delta = bar.signed_delta_qty < 0
        legs = [
            (0, bar.open, q_quarter, "TRADE_DIRECTION_SELL" if is_bearish_delta else "TRADE_DIRECTION_BUY"),
            (60, bar.high, q_quarter, "TRADE_DIRECTION_BUY"),
            (180, bar.low, q_quarter, "TRADE_DIRECTION_SELL" if is_bearish_delta else "TRADE_DIRECTION_BUY"),
            (290, bar.close, q_quarter, "TRADE_DIRECTION_SELL" if is_bearish_delta else "TRADE_DIRECTION_BUY"),
        ]
        emitted = []
        for offset_s, px, qty, direction in legs:
            seq += 1
            ev = NormalizedEvent(
                event_id=f"ev-{seq}",
                event_type="trade",
                instrument_id=f"{ticker}_{class_code}",
                ticker=ticker,
                class_code=class_code,
                alias=ticker.lower(),
                figi=f"FIGI_{ticker}",
                uid=f"uid-{ticker.lower()}",
                lot=1,
                source_time=bar.bucket_start + timedelta(seconds=offset_s),
                received_at=bar.bucket_start + timedelta(seconds=offset_s),
                payload={"price": _quotation(px), "quantity": qty, "direction": direction},
            )
            emitted.extend(det.process(ev))
        return emitted

    cons = _gold_consolidation_bars(18)
    for b in cons[:12]:
        assert [s for s in push_bar_as_trades(detector_a, b) if s.signal_type == "bull_trap_short"] == []

    # Checkpoint & restore into a brand-new detector instance mid-consolidation!
    checkpoint = export_instrument_state(detector_a, "GDZ6_SPBFUT")
    detector_b = SignalDetector(cfg)
    replace_instrument_states(detector_b, [checkpoint])

    for b in cons[12:]:
        assert [s for s in push_bar_as_trades(detector_b, b) if s.signal_type == "bull_trap_short"] == []

    # Fakeout bar + bearish dump bar (volume=2500 contracts on GDZ6 -> >700M RUB notional!)
    fakeout_bar = _bar(18, 3658.0, 3669.5, 3657.5, 3667.0, volume=600.0, signed_delta_qty=300.0)
    dump_bar = _bar(19, 3667.0, 3668.0, 3651.5, 3653.0, volume=2500.0, signed_delta_qty=-2500.0)
    assert [s for s in push_bar_as_trades(detector_b, fakeout_bar) if s.signal_type == "bull_trap_short"] == []
    # Still inside the 08:35..08:40 bucket -> must wait until the 5m bar closes!
    assert [s for s in push_bar_as_trades(detector_b, dump_bar) if s.signal_type == "bull_trap_short"] == []

    # First tick of the NEW 5-minute bucket (08:40:01 UTC) closes the 08:35..08:40 dump bar!
    seq += 1
    roll_tick_time = base_ts + timedelta(minutes=20 * 5, seconds=1)
    roll_event = NormalizedEvent(
        event_id=f"ev-{seq}",
        event_type="trade",
        instrument_id="GDZ6_SPBFUT",
        ticker="GDZ6",
        class_code="SPBFUT",
        alias="gdz6",
        figi="FIGI_GDZ6",
        uid="uid-gdz6",
        lot=1,
        source_time=roll_tick_time,
        received_at=roll_tick_time,
        payload={"price": _quotation(3652.8), "quantity": 5.0, "direction": "TRADE_DIRECTION_SELL"},
    )
    signals = [s for s in detector_b.process(roll_event) if s.signal_type == "bull_trap_short"]
    assert len(signals) == 1
    sig = signals[0]
    assert sig.payload["fakeout_peak"] == 3669.5
    assert sig.payload["trigger_close"] == 3653.0
    assert sig.payload["invalidation_price"] == 3669.5

    # Verify TQBR stock is NOT emitted when bull_trap_allowed_classes=("SPBFUT",)
    detector_stock = SignalDetector(cfg)
    for b in cons:
        push_bar_as_trades(detector_stock, b, ticker="SBER", class_code="TQBR")
    push_bar_as_trades(detector_stock, fakeout_bar, ticker="SBER", class_code="TQBR")
    push_bar_as_trades(detector_stock, dump_bar, ticker="SBER", class_code="TQBR")
    stock_roll = NormalizedEvent(
        event_id="ev-stock-roll",
        event_type="trade",
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        figi="FIGI_SBER",
        uid="uid-sber",
        lot=10,
        source_time=roll_tick_time,
        received_at=roll_tick_time,
        payload={"price": _quotation(3652.8), "quantity": 5.0, "direction": "TRADE_DIRECTION_SELL"},
    )
    assert [
        s for s in detector_stock.process(stock_roll) if s.signal_type == "bull_trap_short"
    ] == []

    # Normalize SPBFUT turnover & enrich with mock LLM + verify DeliveryPolicy
    instruments_file = tmp_path / "instruments.yaml"
    instruments_file.write_text(
        "instruments:\n"
        "- ticker: GDZ6\n"
        "  class_code: SPBFUT\n"
        "  futures_contract:\n"
        "    settlement_currency: RUB\n"
        "    min_price_increment: 0.1\n"
        "    min_price_increment_amount: 8.0\n",
        encoding="utf-8",
    )
    normalized = normalize_signal_turnover(sig, instruments_file)
    assert normalized.payload["window_notional_currency"] == "RUB"
    assert normalized.payload["window_notional"] > 45_000_000

    assert "bull_trap_short" in DEFAULT_RELEVANT_SIGNAL_TYPES

    class _FakeNews:
        def get_recent_news(self, ticker: str, **_kwargs):
            del ticker
            return ()

    captured_contexts: list[LlmSignalContext] = []

    class _FakeAnalyzer:
        def is_news_relevant(self, ticker: str, signal_type: str, news_title: str) -> bool:
            del ticker, signal_type, news_title
            return False

        def analyze_signal(self, context: LlmSignalContext) -> LlmAnalysisResult:
            captured_contexts.append(context)
            return LlmAnalysisResult(
                has_catalyst=False,
                catalyst_summary="Снятие стопов покупателей над верхней границей 5m накопления и разворот вниз.",
                reaction_type="LIQUIDITY_SWEEP",
                trade_bias="SHORT",
                suggested_action="BREAKOUT_FOLLOW",
                risk_factor="Отскок от нижней границы локальной базы.",
                invalidation_level="Закрепление выше 3669.5",
                market_context_summary="Крупный объём рыночных продаж на закрытии 5-минутной свечи поглощения.",
                confidence_score=0.82,
                model_used="test-gemini",
                tokens_used=120,
                orderflow_interpretation="Резкий перевес агрессивных продаж.",
            )

    llm_uc = SignalLlmEnrichmentUseCase(
        news_provider=_FakeNews(),
        llm_analyzer=_FakeAnalyzer(),
        enabled=True,
        min_quality_score=0.65,
    )
    enriched = enrich_signal_for_delivery(normalized, llm_service=llm_uc)
    assert enriched.payload["quality_score"] >= 70
    assert enriched.payload["llm_analysis_status"] == "completed"
    assert "Тип:" not in enriched.payload["telegram_html"]
    assert "Терминал:" in enriched.payload["telegram_html"]
    assert "ШОРТ" in enriched.payload["telegram_html"]
    assert len(captured_contexts) == 1
    assert "bull trap short" in captured_contexts[0].session_price_context

    monkeypatch.setenv("TINVEST_TOKEN", "test-token")
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", "conf/delivery-notional-policy.json")
    policy = DeliveryPolicy(RuntimeSettings.from_env())
    from dataclasses import replace as _replace

    delivered = policy.apply(_replace(enriched, detected_at=roll_tick_time))
    assert delivered.payload["delivery_status"] == "delivered"

    # Also verify calibrated 100M RUB floor passes domestic SPBFUT at >= 100M RUB
    # and suppresses domestic SPBFUT below 100M RUB (e.g. 67.89M RUB)
    mid_cap_sig = normalize_signal_turnover(
        sig.__class__(
            **{
                **sig.__dict__,
                "ticker": "MXH7",
                "instrument_id": "MXH7_SPBFUT",
                "detected_at": roll_tick_time,
                "payload": {**sig.payload, "window_notional": 100_000_000.0, "window_notional_currency": "RUB"},
            }
        ),
        instruments_file,
    )
    assert policy.apply(mid_cap_sig).payload["delivery_status"] == "delivered"

    domestic_below_floor_sig = sig.__class__(
        **{
            **sig.__dict__,
            "ticker": "MXH7",
            "instrument_id": "MXH7_SPBFUT",
            "detected_at": roll_tick_time,
            "payload": {**sig.payload, "window_notional": 67_890_000.0, "window_notional_currency": "RUB"},
        }
    )
    suppressed = policy.apply(domestic_below_floor_sig)
    assert suppressed.payload["delivery_status"] == "suppressed"
    assert suppressed.payload["delivery_reason"] == "notional_below_delivery_threshold"

    # Global futures 5m pattern passes at >= 40M RUB and is suppressed below 40M RUB
    global_sig = sig.__class__(
        **{
            **sig.__dict__,
            "ticker": "BMF7",
            "instrument_id": "BMF7_SPBFUT",
            "detected_at": roll_tick_time,
            "payload": {**sig.payload, "window_notional": 40_000_000.0, "window_notional_currency": "RUB"},
        }
    )
    assert policy.apply(global_sig).payload["delivery_status"] == "delivered"

    global_low_sig = sig.__class__(
        **{
            **sig.__dict__,
            "ticker": "BMF7",
            "instrument_id": "BMF7_SPBFUT",
            "detected_at": roll_tick_time,
            "payload": {**sig.payload, "window_notional": 39_000_000.0, "window_notional_currency": "RUB"},
        }
    )
    global_suppressed = policy.apply(global_low_sig)
    assert global_suppressed.payload["delivery_status"] == "suppressed"
    assert global_suppressed.payload["delivery_reason"] == "notional_below_delivery_threshold"

    # Also verify conf/detectors.yaml loads bull_trap_enabled=True cleanly
    loaded = load_detector_config(Path("conf/detectors.yaml"))
    assert loaded.default.bull_trap_enabled is True
    assert loaded.default.bull_trap_allowed_classes == ("SPBFUT",)
