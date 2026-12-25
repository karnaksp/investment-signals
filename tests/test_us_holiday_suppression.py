"""Tests ensuring US-session checkpoints, phases, detectors, and session alerts stay silent on US holidays."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

import pytest

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.global_venues import (
    CrossVenueComparison,
    CrossVenueSnapshot,
)
from tinvest_signal_engine.domain.indicators.bull_trap import FiveMinuteBar
from tinvest_signal_engine.domain.indicators.wave2_patterns import (
    detect_us_open_judas_swing,
)
from tinvest_signal_engine.domain.intraday_checkpoints import (
    evaluate_pre_us_checkpoint,
)
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    MarketRegimeSnapshot,
    MoexSessionPhase,
    classify_moex_session_phase,
)
from tinvest_signal_engine.domain.reliable_processing import (
    _POLICY_SUPPRESSED_DELIVERY_REASONS,
    DeliveryTask,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services.intraday_pulse_check import run_intraday_check


def _regime_at(dt_utc: datetime) -> MarketRegimeSnapshot:
    return MarketRegimeSnapshot(
        captured_at=dt_utc,
        equity_regime=EquityRegime.TREND_UP,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        imoex_change_pct=1.48,
        rub_change_pct=-0.33,
    )


def _settings(monkeypatch: pytest.MonkeyPatch) -> RuntimeSettings:
    monkeypatch.setenv("SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB", "0")
    return RuntimeSettings.from_env()


def _task(
    *,
    signal_type: str,
    detected_at: datetime,
    ticker: str = "GDH7",
    class_code: str = "SPBFUT",
    payload: dict[str, object] | None = None,
) -> DeliveryTask:
    sig = TriggerSignal(
        signal_id=f"sig-{signal_type}-{detected_at.isoformat()}",
        detected_at=detected_at,
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="trade",
        signal_type=signal_type,
        severity=2,
        metric_value=1.0,
        baseline_value=0.1,
        z_score=3.0,
        window_seconds=60,
        summary="test",
        payload={"quality_score": 85, "window_notional": 100_000_000.0, **(payload or {})},
    )
    return DeliveryTask(
        outbox_id="outbox-us-1",
        signal_id=sig.signal_id,
        destination_type="telegram",
        payload=sig.to_dict(),
        attempt_count=1,
    )


def test_pre_us_checkpoint_silent_on_christmas_active_on_trading_day() -> None:
    xmas_utc = datetime(2026, 12, 25, 13, 15, tzinfo=UTC)  # 16:15 MSK, Christmas Day (NYSE closed)
    cv = CrossVenueSnapshot(
        updated_at=xmas_utc.isoformat(),
        signals=(),
        venue_counts={},
        comparisons=(
            CrossVenueComparison(
                asset_group="us_equity",
                label_ru="Strategy (US)",
                venue="tradingview",
                external_symbol="NASDAQ:MSTR",
                local_ticker="MSTRPERPA",
                external_price=97.5,
                local_price=100.0,
                basis_bps=256.0,
                anchor_price=97.5,
                anchor_label="close",
                obi_top5=None,
                tape_buy_ratio_pct=None,
                funding_rate_bps=None,
                vwap=None,
                note_ru="test",
            ),
        ),
    )
    assert evaluate_pre_us_checkpoint(_regime_at(xmas_utc), cross_venue_snapshot=cv) is None

    # Dec 24 is a US trading day (early close) -> emits normally
    xmas_eve_utc = datetime(2026, 12, 24, 13, 15, tzinfo=UTC)
    cp = evaluate_pre_us_checkpoint(_regime_at(xmas_eve_utc), cross_venue_snapshot=cv)
    assert cp is not None
    assert "Перед США и вечеркой" in cp.title_ru


def test_run_intraday_check_skips_pre_us_on_us_holiday() -> None:
    out = run_intraday_check(
        label="pre_us",
        slot="pre_us",
        send=False,
        today_msk=date(2026, 12, 25),
    )
    assert out is None


def test_session_phase_and_judas_detector_respect_us_holiday() -> None:
    xmas_1635_utc = datetime(2026, 12, 25, 13, 35, tzinfo=UTC)  # 16:35 MSK
    thu_1635_utc = datetime(2026, 12, 24, 13, 35, tzinfo=UTC)  # 16:35 MSK (NYSE open)

    assert classify_moex_session_phase(xmas_1635_utc) == MoexSessionPhase.MAIN_ACTIVE
    assert classify_moex_session_phase(thu_1635_utc) == MoexSessionPhase.US_OPEN

    # Build bars on Dec 25 13:30..16:35 MSK
    start = datetime(2026, 12, 25, 10, 30, tzinfo=UTC)  # 13:30 MSK
    bars = [
        FiveMinuteBar(
            bucket_start=start + timedelta(minutes=5 * i),
            open=100.0,
            high=101.0,
            low=99.0,
            close=100.2,
            volume=1000.0,
            notional=50_000_000.0,
            signed_delta_qty=100.0,
            trade_count=120,
        )
        for i in range(37)
    ]
    bars[-1] = FiveMinuteBar(
        bucket_start=start + timedelta(minutes=5 * 36),  # 16:30 MSK
        open=100.2,
        high=102.5,
        low=99.9,
        close=100.1,
        volume=4000.0,
        notional=150_000_000.0,
        signed_delta_qty=-1600.0,
        trade_count=400,
    )
    assert detect_us_open_judas_swing(bars) is None


def test_delivery_sender_blocks_us_signals_and_session_alert_on_us_holiday(monkeypatch: pytest.MonkeyPatch) -> None:
    from tinvest_signal_engine.application.delivery import DeliveryFailure

    assert "us_market_holiday_blocked" in _POLICY_SUPPRESSED_DELIVERY_REASONS
    sender = ConfiguredDeliverySender(_settings(monkeypatch))
    monkeypatch.setattr(sender, "_is_detector_muted_in_cockpit", lambda _st: False)
    monkeypatch.setattr(sender, "_check_pre_entry_alignment", lambda _sig: None)
    monkeypatch.setattr(sender._notional_thresholds, "allows", lambda *a, **k: True)

    xmas = datetime(2026, 12, 25, 13, 35, tzinfo=UTC)
    with pytest.raises(DeliveryFailure, match="us_market_holiday_blocked"):
        sender.send(_task(signal_type="us_judas_short", detected_at=xmas))

    with pytest.raises(DeliveryFailure, match="us_market_holiday_blocked"):
        sender.send(_task(signal_type="us_premarket_neo_lead_lag_long", detected_at=xmas, ticker="MSTRPERPA", class_code="SPBDMFUT"))

    with pytest.raises(DeliveryFailure, match="us_market_holiday_blocked"):
        sender.send(
            _task(
                signal_type="market_session_open",
                detected_at=xmas,
                ticker="NYSE",
                class_code="US",
                payload={"session_id": "us_stocks", "events": [{"session_id": "us_stocks"}]},
            )
        )
