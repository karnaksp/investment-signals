"""Unit tests for Shadow Lab Wave 2 pure detectors and live OI squeeze fade."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.domain.indicators.moex_wave2_patterns import (
    MOEX_WAVE2_SIGNAL_TYPES,
    detect_multiday_dump_bounce,
    detect_oi_short_squeeze_fade,
    detect_orb_breakdown_trend_down,
    detect_prev_day_open_reversion,
    detect_vwap_trend_pullback_short,
)


class _MemRedis:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}

    def get(self, key: str):
        return self.data.get(key)

    def set(self, key: str, value: str, ex: int | None = None, *, nx: bool = False):
        del ex
        if nx and key in self.data:
            return False
        self.data[key] = value
        return True


def test_prev_day_open_reversion_and_window_guards() -> None:
    open_dt = datetime(2026, 12, 16, 7, 10, tzinfo=UTC)  # Wed 10:10 MSK
    mid_dt = datetime(2026, 12, 16, 9, 0, tzinfo=UTC)    # Wed 12:00 MSK
    wknd_dt = datetime(2026, 12, 20, 7, 10, tzinfo=UTC)  # Sun 10:10 MSK

    pump = detect_prev_day_open_reversion(
        ticker="SBER_TQBR", at=open_dt, is_futures=False,
        prev_day_return_bps=180.0, current_price=275.0, reference_price=274.5,
    )
    assert pump is not None
    assert pump.signal_type == "prev_day_pump_open_fade_short"

    # Equities do not fire prev_day_dump_open_bounce_long
    assert detect_prev_day_open_reversion(
        ticker="SBER_TQBR", at=open_dt, is_futures=False,
        prev_day_return_bps=-160.0, current_price=265.0, reference_price=265.5,
    ) is None

    bounce = detect_prev_day_open_reversion(
        ticker="SRH7_SPBFUT", at=open_dt, is_futures=True,
        prev_day_return_bps=-120.0, current_price=26500.0, reference_price=26520.0,
    )
    assert bounce is not None
    assert bounce.signal_type == "prev_day_dump_open_bounce_long"

    assert detect_prev_day_open_reversion(
        ticker="SBER_TQBR", at=mid_dt, is_futures=False,
        prev_day_return_bps=220.0, current_price=275.0, reference_price=274.5,
    ) is None
    assert detect_prev_day_open_reversion(
        ticker="SRH7_SPBFUT", at=wknd_dt, is_futures=True,
        prev_day_return_bps=-220.0, current_price=26500.0, reference_price=26520.0,
    ) is None


def test_multiday_3d_dump_bounce() -> None:
    open_dt = datetime(2026, 12, 16, 7, 5, tzinfo=UTC)  # Wed 10:05 MSK
    sig = detect_multiday_dump_bounce(
        ticker="MXH7_SPBFUT", at=open_dt, is_futures=True,
        cum_3d_return_bps=-240.0, current_price=280000.0, reference_price=280500.0,
    )
    assert sig is not None
    assert sig.signal_type == "multiday_3d_dump_bounce_long"
    assert detect_multiday_dump_bounce(
        ticker="SBER_TQBR", at=open_dt, is_futures=False,
        cum_3d_return_bps=-300.0, current_price=260.0, reference_price=260.0,
    ) is None
    assert detect_multiday_dump_bounce(
        ticker="MXH7_SPBFUT", at=open_dt, is_futures=True,
        cum_3d_return_bps=-150.0, current_price=280000.0, reference_price=280500.0,
    ) is None


def test_vwap_trend_pullback_short() -> None:
    dt = datetime(2026, 12, 16, 11, 0, tzinfo=UTC)  # Wed 14:00 MSK
    sig = detect_vwap_trend_pullback_short(
        ticker="GZH7_SPBFUT", at=dt, is_futures=True,
        session_vwap=10000.0, price_30m_ago=9920.0, current_price=10005.0, bar_falling=True,
    )
    assert sig is not None
    assert sig.signal_type == "vwap_trend_pullback_short"

    # Must be falling and futures-only and previously >= 60 bps below VWAP
    assert detect_vwap_trend_pullback_short(
        ticker="GZH7_SPBFUT", at=dt, is_futures=True,
        session_vwap=10000.0, price_30m_ago=9920.0, current_price=10005.0, bar_falling=False,
    ) is None
    assert detect_vwap_trend_pullback_short(
        ticker="GAZP_TQBR", at=dt, is_futures=False,
        session_vwap=10000.0, price_30m_ago=9920.0, current_price=10005.0, bar_falling=True,
    ) is None
    assert detect_vwap_trend_pullback_short(
        ticker="GZH7_SPBFUT", at=dt, is_futures=True,
        session_vwap=10000.0, price_30m_ago=9970.0, current_price=10005.0, bar_falling=True,
    ) is None


def test_oi_short_squeeze_fade_and_orb_trend_down() -> None:
    dt = datetime(2026, 12, 16, 9, 0, tzinfo=UTC)  # Wed 12:00 MSK
    oi_sig = detect_oi_short_squeeze_fade(
        ticker="NGZ6_SPBFUT", at=dt, is_futures=True,
        price_move_30m_bps=65.0, oi_change_30m_pct=-0.8, current_price=4.10, reference_price=4.07,
    )
    assert oi_sig is not None
    assert oi_sig.signal_type == "oi_short_squeeze_fade_short"
    # Rising OI is NOT a short-squeeze fade
    assert detect_oi_short_squeeze_fade(
        ticker="NGZ6_SPBFUT", at=dt, is_futures=True,
        price_move_30m_bps=65.0, oi_change_30m_pct=0.5, current_price=4.10, reference_price=4.07,
    ) is None

    orb_sig = detect_orb_breakdown_trend_down(
        ticker="LKOH_TQBR", at=dt, is_futures=False,
        orb_high=7050.0, orb_low=7000.0, current_price=6990.0,
        bar_red=True, volume_ratio=1.8, market_is_trend_down=True,
    )
    assert orb_sig is not None
    assert orb_sig.signal_type == "orb_breakdown_trend_down_short"
    # Blocked outside TREND_DOWN regime
    assert detect_orb_breakdown_trend_down(
        ticker="LKOH_TQBR", at=dt, is_futures=False,
        orb_high=7050.0, orb_low=7000.0, current_price=6990.0,
        bar_red=True, volume_ratio=1.8, market_is_trend_down=False,
    ) is None

    assert len(MOEX_WAVE2_SIGNAL_TYPES) == 6


def test_live_oi_squeeze_fade_evaluator(monkeypatch) -> None:
    from tinvest_signal_engine.services import phase6_audit, shadow_evaluator

    ts_base = 1797408000
    rows = [
        {"instrument_id": "SRH7_SPBFUT", "ts": ts_base + i * 300, "px": 100.0 + (0.6 if i == 6 else 0.0), "oi": 100000.0 - (700.0 if i == 6 else 0.0)}
        for i in range(7)
    ]
    monkeypatch.setattr(phase6_audit, "_clickhouse_config", lambda: ("http://ch", "signal_engine", "u", "p"))
    monkeypatch.setattr(phase6_audit, "_ch_query", lambda _sql: rows)

    rc = _MemRedis()
    dt = datetime(2026, 12, 16, 9, 0, tzinfo=UTC)  # Wed 12:00 MSK
    emitted = shadow_evaluator._evaluate_live_oi_squeeze_fade(rc, ts=dt)
    assert len(emitted) == 1
    assert emitted[0]["signal_type"] == "oi_short_squeeze_fade_short"
    assert emitted[0]["ticker"] == "SRH7"
    # Throttled on immediate second call
    assert shadow_evaluator._evaluate_live_oi_squeeze_fade(rc, ts=dt) == []
