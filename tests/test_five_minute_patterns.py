"""Tests for the 5-minute microstructure + price-action pattern suite."""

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
    FIVE_MINUTE_PATTERN_SIGNAL_TYPES,
    FiveMinuteBar,
    detect_absorption_pinbar,
    detect_bear_trap_long,
    detect_ib_sweep_fade,
    detect_impulse_shelf_continuation,
    detect_oi_squeeze_breakout,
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
    volume: float = 120.0,
    signed_delta_qty: float = 0.0,
    trade_count: int = 30,
    oi_open: float | None = None,
    oi_close: float | None = None,
    base: datetime = datetime(2026, 12, 2, 7, 0, tzinfo=UTC),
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
        open_interest_open=oi_open,
        open_interest_close=oi_close,
    )


def _consolidation_box(count: int = 18, base_px: float = 3650.0) -> list[FiveMinuteBar]:
    anchors = [
        (base_px + 8.0, base_px + 11.5, base_px + 5.5, base_px + 6.5),
        (base_px + 6.5, base_px + 8.0, base_px + 2.0, base_px + 3.0),
        (base_px + 3.0, base_px + 7.5, base_px + 0.5, base_px + 6.8),
        (base_px + 6.8, base_px + 12.0, base_px + 6.0, base_px + 10.2),
        (base_px + 10.2, base_px + 11.2, base_px + 4.5, base_px + 5.0),
        (base_px + 5.0, base_px + 6.5, base_px + 0.0, base_px + 2.5),
    ]
    return [
        _bar(i, *anchors[i % len(anchors)], volume=120.0, signed_delta_qty=-2.0)
        for i in range(count)
    ]


def test_bear_trap_long_detects_spring_and_rejects_negative_delta() -> None:
    bars = _consolidation_box(18, base_px=3650.0)
    # 2 bars sweeping below 3650.0 floor down to 3641.5, then sharp bullish reclaim to 3657.0
    bars.append(_bar(18, 3652.0, 3652.5, 3641.5, 3644.0, volume=180.0, signed_delta_qty=-60.0))
    bars.append(_bar(19, 3644.0, 3658.5, 3643.5, 3657.0, volume=340.0, signed_delta_qty=210.0))

    pattern = detect_bear_trap_long(bars)
    assert pattern is not None
    assert pattern.spring_low == 3641.5
    assert pattern.trigger_close == 3657.0
    assert pattern.reclaim_rise_bps > 40.0

    # Negative delta on reclaim bar must be rejected
    bad_bars = [
        *bars[:-1],
        _bar(19, 3644.0, 3658.5, 3643.5, 3657.0, volume=340.0, signed_delta_qty=-90.0),
    ]
    assert detect_bear_trap_long(bad_bars) is None


def test_absorption_pinbar_short_and_long() -> None:
    # Build 14 bars stretching upward by >35 bps from 3640 to 3658
    bars: list[FiveMinuteBar] = []
    for i in range(14):
        px = 3640.0 + i * 1.2
        bars.append(_bar(i, px, px + 2.5, px - 1.5, px + 1.0, volume=100.0, signed_delta_qty=15.0))
    # Shooting star climax bar: spikes to 3672, closes near low at 3657 with 2.8x volume & negative delta
    bars.append(_bar(14, 3658.5, 3672.0, 3655.0, 3657.0, volume=280.0, signed_delta_qty=-140.0))
    pat_short = detect_absorption_pinbar(bars)
    assert pat_short is not None
    assert pat_short.direction == "short"
    assert pat_short.wick_ratio >= 0.50
    assert pat_short.invalidation_price == 3672.0

    # Positive delta on upper pinbar must NOT trigger short absorption
    bars_wrong_delta = [
        *bars[:-1],
        _bar(14, 3658.5, 3672.0, 3655.0, 3657.0, volume=280.0, signed_delta_qty=80.0),
    ]
    assert detect_absorption_pinbar(bars_wrong_delta) is None

    # Downward stretch -> hammer absorption long
    dn_bars: list[FiveMinuteBar] = []
    for i in range(14):
        px = 3680.0 - i * 1.3
        dn_bars.append(_bar(i, px, px + 1.5, px - 2.5, px - 1.0, volume=100.0, signed_delta_qty=-15.0))
    dn_bars.append(_bar(14, 3662.0, 3665.0, 3648.0, 3663.5, volume=290.0, signed_delta_qty=150.0))
    pat_long = detect_absorption_pinbar(dn_bars)
    assert pat_long is not None
    assert pat_long.direction == "long"
    assert pat_long.invalidation_price == 3648.0


def test_ib_sweep_fade_uses_moscow_10_to_11_initial_balance() -> None:
    # 07:00..07:55 UTC == 10:00..10:55 MSK -> 12 IB bars inside [3650 .. 3662]
    ib_base = datetime(2026, 12, 2, 7, 0, tzinfo=UTC)
    bars = [
        _bar(
            i,
            3655.0,
            3662.0 if i == 5 else 3660.0,
            3650.0 if i == 2 else 3652.0,
            3656.0,
            volume=120.0,
            base=ib_base,
        )
        for i in range(12)
    ]
    # 11:00..11:25 MSK (idx 12..17): trade quietly inside IB
    bars.extend(_bar(i, 3656.0, 3659.5, 3653.5, 3658.0, volume=110.0, base=ib_base) for i in range(12, 18))
    # 11:30 MSK (idx 18): pokes above IB high 3662 -> 3668.5, 11:35 MSK (idx 19) slams back to 3657.5
    bars.append(_bar(18, 3658.0, 3668.5, 3657.5, 3665.0, volume=150.0, signed_delta_qty=40.0, base=ib_base))
    bars.append(_bar(19, 3665.0, 3666.0, 3656.5, 3657.5, volume=240.0, signed_delta_qty=-130.0, base=ib_base))

    pat = detect_ib_sweep_fade(bars)
    assert pat is not None
    assert pat.direction == "short"
    assert pat.ib_low == 3650.0
    assert pat.ib_high == 3662.0
    assert pat.sweep_extreme == 3668.5
    assert pat.invalidation_price == 3668.5

    # Outside active window (e.g. 18:00 MSK = 15:00 UTC) -> must NOT fire
    late_base = datetime(2026, 12, 2, 14, 0, tzinfo=UTC)
    late_bars = [
        _bar(i, b.open, b.high, b.low, b.close, volume=b.volume, signed_delta_qty=b.signed_delta_qty, base=late_base)
        for i, b in enumerate(bars)
    ]
    assert detect_ib_sweep_fade(late_bars) is None


def test_impulse_shelf_continuation_long() -> None:
    # 6 baseline quiet bars around 3650
    bars = [
        _bar(i, 3650.0, 3652.0, 3649.0, 3650.5, volume=100.0, signed_delta_qty=5.0)
        for i in range(6)
    ]
    # 3 impulse bars surging +42 bps (3650 -> 3665.5) on 2.5x volume and positive delta
    bars.append(_bar(6, 3650.5, 3656.0, 3650.0, 3655.5, volume=250.0, signed_delta_qty=120.0))
    bars.append(_bar(7, 3655.5, 3661.0, 3655.0, 3660.5, volume=260.0, signed_delta_qty=130.0))
    bars.append(_bar(8, 3660.5, 3666.0, 3660.0, 3665.5, volume=240.0, signed_delta_qty=110.0))
    # 6 tight shelf bars holding [3662.5 .. 3666.0] (<25% retracement) on lower volume (130 < 0.9 * 250)
    bars.extend(_bar(i, 3664.0, 3665.8, 3662.8, 3664.5, volume=130.0, signed_delta_qty=5.0) for i in range(9, 15))
    # Continuation breakout bar closing at 3670.5 near high with fresh volume & positive delta
    bars.append(_bar(15, 3664.8, 3671.0, 3664.5, 3670.5, volume=230.0, signed_delta_qty=140.0))

    pat = detect_impulse_shelf_continuation(bars)
    assert pat is not None
    assert pat.direction == "long"
    assert pat.shelf_bars >= 5
    assert pat.invalidation_price == 3662.8
    assert pat.target_price > 3670.5


def test_oi_squeeze_breakout_requires_rising_open_interest() -> None:
    bars: list[FiveMinuteBar] = []
    # First 12 bars wider range (~8 pts) inside [3646 .. 3662]
    for i in range(12):
        lo = 3646.0 if i % 2 == 0 else 3650.0
        hi = 3662.0 if i % 2 == 1 else 3658.0
        bars.append(_bar(i, 3653.0, hi, lo, 3654.0, volume=110.0, oi_open=150_000.0, oi_close=150_000.0))
    # Next 6 bars tightly compressed (~3.5 pts < 0.78 * atr18) inside [3655 .. 3660]
    bars.extend(_bar(i, 3657.0, 3659.5, 3656.0, 3658.0, volume=95.0, oi_open=150_000.0, oi_close=150_100.0) for i in range(12, 18))

    # Breakout bar with RISING OI (150_100 -> 151_400) -> detected!
    up_bar = _bar(
        18,
        3658.5,
        3673.0,
        3658.0,
        3672.0,
        volume=260.0,
        signed_delta_qty=130.0,
        oi_open=150_100.0,
        oi_close=151_400.0,
    )
    pat = detect_oi_squeeze_breakout([*bars, up_bar])
    assert pat is not None
    assert pat.direction == "long"
    assert pat.open_interest_delta == 1300.0

    # Same price/volume breakout with DROPPING OI (short covering / stop hunt) -> rejected!
    drop_oi_bar = _bar(
        18,
        3658.5,
        3673.0,
        3658.0,
        3672.0,
        volume=260.0,
        signed_delta_qty=130.0,
        oi_open=150_100.0,
        oi_close=149_500.0,
    )
    assert detect_oi_squeeze_breakout([*bars, drop_oi_bar]) is None


def test_detector_end_to_end_stream_oi_squeeze_state_persist_and_enrichment(
    monkeypatch, tmp_path: Path
) -> None:
    cfg = DetectorSettings(
        bull_trap_enabled=True,
        bear_trap_enabled=True,
        absorption_pinbar_enabled=True,
        ib_sweep_enabled=True,
        impulse_shelf_enabled=True,
        oi_squeeze_breakout_enabled=True,
        bull_trap_min_bar_trades=2,
    )
    det_a = SignalDetector(cfg)
    base_ts = datetime(2026, 12, 2, 12, 0, tzinfo=UTC)
    seq = 0

    def emit_oi(det: SignalDetector, ts: datetime, oi_val: int) -> None:
        nonlocal seq
        seq += 1
        det.process(
            NormalizedEvent(
                event_id=f"oi-{seq}",
                event_type="open_interest",
                instrument_id="GDZ6_SPBFUT",
                ticker="GDZ6",
                class_code="SPBFUT",
                alias="gold",
                figi="FIGI_GDZ6",
                uid="uid-gdz6",
                lot=1,
                source_time=ts,
                received_at=ts,
                payload={"open_interest": oi_val},
            )
        )

    def emit_bar(det: SignalDetector, bar: FiveMinuteBar) -> list:
        nonlocal seq
        if bar.open_interest_open is not None:
            emit_oi(det, bar.bucket_start + timedelta(seconds=5), int(bar.open_interest_open))
        q = bar.volume / 4.0
        buy_bias = bar.signed_delta_qty >= 0
        legs = [
            (10, bar.open, q, "TRADE_DIRECTION_BUY" if buy_bias else "TRADE_DIRECTION_SELL"),
            (90, bar.high, q, "TRADE_DIRECTION_BUY"),
            (180, bar.low, q, "TRADE_DIRECTION_BUY" if buy_bias else "TRADE_DIRECTION_SELL"),
            (280, bar.close, q, "TRADE_DIRECTION_BUY" if buy_bias else "TRADE_DIRECTION_SELL"),
        ]
        out = []
        for off_s, px, qty, d in legs:
            seq += 1
            ts = bar.bucket_start + timedelta(seconds=off_s)
            out.extend(
                det.process(
                    NormalizedEvent(
                        event_id=f"tr-{seq}",
                        event_type="trade",
                        instrument_id="GDZ6_SPBFUT",
                        ticker="GDZ6",
                        class_code="SPBFUT",
                        alias="gold",
                        figi="FIGI_GDZ6",
                        uid="uid-gdz6",
                        lot=1,
                        source_time=ts,
                        received_at=ts,
                        payload={"price": _quotation(px), "quantity": qty, "direction": d},
                    )
                )
            )
        if bar.open_interest_close is not None:
            emit_oi(det, bar.bucket_start + timedelta(seconds=290), int(bar.open_interest_close))
        return out

    bars: list[FiveMinuteBar] = []
    for i in range(12):
        lo = 3646.0 if i % 2 == 0 else 3650.0
        hi = 3662.0 if i % 2 == 1 else 3658.0
        bars.append(_bar(i, 3653.0, hi, lo, 3654.0, volume=110.0, oi_open=180_000, oi_close=180_000, base=base_ts))
    bars.extend(
        _bar(i, 3657.0, 3659.5, 3656.0, 3658.0, volume=95.0, oi_open=180_000, oi_close=180_100, base=base_ts)
        for i in range(12, 18)
    )

    for b in bars[:10]:
        emit_bar(det_a, b)

    # Persist & restore detector state mid-squeeze (verifies OI bar persistence!)
    snap = export_instrument_state(det_a, "GDZ6_SPBFUT")
    det_b = SignalDetector(cfg)
    replace_instrument_states(det_b, [snap])

    for b in bars[10:]:
        emit_bar(det_b, b)

    breakout_bar = _bar(
        18,
        3658.5,
        3673.0,
        3658.0,
        3672.0,
        volume=400.0,
        signed_delta_qty=200.0,
        oi_open=180_100,
        oi_close=181_800,
        base=base_ts,
    )
    emit_bar(det_b, breakout_bar)

    # Roll bucket at idx 19 to close breakout_bar!
    roll_ts = base_ts + timedelta(minutes=19 * 5, seconds=2)
    emitted = det_b.process(
        NormalizedEvent(
            event_id="tr-roll",
            event_type="trade",
            instrument_id="GDZ6_SPBFUT",
            ticker="GDZ6",
            class_code="SPBFUT",
            alias="gold",
            figi="FIGI_GDZ6",
            uid="uid-gdz6",
            lot=1,
            source_time=roll_ts,
            received_at=roll_ts,
            payload={"price": _quotation(3670.2), "quantity": 5.0, "direction": "TRADE_DIRECTION_BUY"},
        )
    )
    pattern_sigs = [s for s in emitted if s.signal_type in FIVE_MINUTE_PATTERN_SIGNAL_TYPES]
    assert len(pattern_sigs) == 1
    sig = pattern_sigs[0]
    assert sig.signal_type == "oi_squeeze_breakout_long"
    assert sig.payload["open_interest_delta"] == 1700.0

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
    norm_sig = normalize_signal_turnover(sig, instruments_file)

    class _NoNews:
        def get_recent_news(self, ticker: str, **_kwargs):
            del ticker
            return ()

    captured: list[LlmSignalContext] = []

    class _MockLlm:
        def is_news_relevant(self, ticker: str, signal_type: str, news_title: str) -> bool:
            del ticker, signal_type, news_title
            return False

        def analyze_signal(self, context: LlmSignalContext) -> LlmAnalysisResult:
            captured.append(context)
            return LlmAnalysisResult(
                has_catalyst=False,
                catalyst_summary="Выход из сжатия на наборе новых длинных позиций.",
                reaction_type="VOLATILITY_BREAKOUT",
                trade_bias="LONG",
                suggested_action="BREAKOUT_FOLLOW",
                risk_factor="Ложный тест при падении ОИ.",
                invalidation_level="Ниже 3658",
                market_context_summary="Рост ОИ на +1700 контрактов подтверждает вход новых денег.",
                confidence_score=0.86,
                model_used="test-gemini",
                tokens_used=110,
                orderflow_interpretation="Уверенный перевес рыночных покупок.",
            )

    llm_uc = SignalLlmEnrichmentUseCase(
        news_provider=_NoNews(),
        llm_analyzer=_MockLlm(),
        enabled=True,
        min_quality_score=0.65,
    )
    enriched = enrich_signal_for_delivery(norm_sig, llm_service=llm_uc)
    assert "Тип:" not in enriched.payload["telegram_html"]
    assert "Терминал:" in enriched.payload["telegram_html"]
    assert "ΔOI" in enriched.payload["telegram_html"]
    assert len(captured) == 1
    assert "ΔOI +1700" in captured[0].session_price_context

    monkeypatch.setenv("TINVEST_TOKEN", "test-token")
    monkeypatch.setenv("SIGNAL_DELIVERY_ENABLED", "true")
    monkeypatch.setenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", "conf/delivery-notional-policy.json")
    policy = DeliveryPolicy(RuntimeSettings.from_env())
    from dataclasses import replace as _replace

    assert policy.apply(_replace(enriched, detected_at=roll_ts)).payload["delivery_status"] == "delivered"

    # Verify all 10 pattern signal types are registered in LLM & detectors.yaml
    assert FIVE_MINUTE_PATTERN_SIGNAL_TYPES.issubset(DEFAULT_RELEVANT_SIGNAL_TYPES)
    loaded_cfg = load_detector_config(Path("conf/detectors.yaml")).default
    assert loaded_cfg.bear_trap_enabled is True
    assert loaded_cfg.absorption_pinbar_enabled is True
    assert loaded_cfg.ib_sweep_enabled is True
    assert loaded_cfg.impulse_shelf_enabled is True
    assert loaded_cfg.oi_squeeze_breakout_enabled is True
