"""Tests for the subscriber-facing weekly channel performance dashboard."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from io import BytesIO

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.channel_performance_card import (
    render_channel_performance_caption,
    render_channel_performance_png,
)
from tinvest_signal_engine.adapters.channel_performance_sources import (
    extract_price_window_from_bars,
)
from tinvest_signal_engine.application.channel_performance import (
    DeliveredSignalCandidate,
    ForwardPriceWindow,
    GenerateChannelPerformanceReport,
)
from tinvest_signal_engine.domain.channel_performance import (
    compute_best_horizon_return_pct,
    resolve_signal_direction,
)

NOW = datetime(2026, 12, 12, 9, 0, tzinfo=UTC)


def test_resolve_signal_direction_handles_patterns_and_non_directional() -> None:
    assert resolve_signal_direction("bull_trap_short", {}, None) == "short"
    assert resolve_signal_direction("pdl_sweep_long", {}, None) == "long"
    assert resolve_signal_direction("aggressive_trade_burst", {"direction": "buy"}, None) == "long"
    assert resolve_signal_direction("aggressive_trade_burst", {"direction": "sell"}, None) == "short"
    assert resolve_signal_direction("price_jump", {}, -12.5) == "short"
    assert resolve_signal_direction("price_jump", {"signed_return_bps": 45.0}, None) == "long"
    assert resolve_signal_direction("volume_spike", {}, 5.0) is None
    assert resolve_signal_direction("spread_widening", {}, 3.0) is None


def test_compute_best_horizon_return_pct_picks_maximum_across_horizons() -> None:
    assert compute_best_horizon_return_pct(
        direction="long",
        entry_price=100.0,
        horizon_prices=(99.5, 100.8, 103.5, 101.2),
    ) == pytest.approx(3.5)
    assert compute_best_horizon_return_pct(
        direction="short",
        entry_price=100.0,
        horizon_prices=(100.4, 98.0, 99.1),
    ) == pytest.approx(2.0)


def test_extract_price_window_stays_within_moscow_session() -> None:
    sig_at = datetime(2026, 12, 8, 10, 0, tzinfo=UTC)  # 13:00 MSK
    bars = [
        (sig_at - timedelta(minutes=1), 100.0),
        (sig_at + timedelta(minutes=1), 100.5),
        (sig_at + timedelta(minutes=5), 101.2),
        (sig_at + timedelta(minutes=60), 102.0),
        (sig_at + timedelta(hours=12), 110.0),  # Next MSK day -> excluded
    ]
    window = extract_price_window_from_bars(
        bars=bars,
        signal_at=sig_at,
        horizons_seconds=(60, 300, 3600, 14400),
    )
    assert window.entry_price == 100.0
    assert window.horizon_prices == (100.5, 101.2, 102.0)


def test_generate_report_falls_back_to_30d_and_renders_png_without_horizons() -> None:
    class FakeSignals:
        def __init__(self) -> None:
            self.windows: list[int] = []

        def load_delivered_signals(self, *, since: datetime, until: datetime):
            days = (until - since).days
            self.windows.append(days)
            if days <= 7:
                return (
                    DeliveredSignalCandidate(
                        signal_id="s1",
                        ticker="SMLT",
                        instrument_id="SMLT_TQBR",
                        signal_type="price_jump",
                        detected_at=NOW - timedelta(days=2),
                        metric_value=15.0,
                        payload={"price": 1000.0},
                    ),
                )
            return (
                DeliveredSignalCandidate(
                    signal_id="s1",
                    ticker="SMLT",
                    instrument_id="SMLT_TQBR",
                    signal_type="price_jump",
                    detected_at=NOW - timedelta(days=2),
                    metric_value=15.0,
                    payload={"price": 1000.0},
                ),
                DeliveredSignalCandidate(
                    signal_id="s2",
                    ticker="GDZ6",
                    instrument_id="GDZ6_SPBFUT",
                    signal_type="bull_trap_short",
                    detected_at=NOW - timedelta(days=10),
                    metric_value=None,
                    payload={"direction": "short", "price": 2000.0},
                ),
                DeliveredSignalCandidate(
                    signal_id="s3",
                    ticker="CRZ6",
                    instrument_id="CRZ6_SPBFUT",
                    signal_type="volume_spike",
                    detected_at=NOW - timedelta(days=11),
                    metric_value=5.0,
                    payload={"price": 12.0},
                ),
            )

    class FakePrices:
        def load_price_window(self, *, instrument_id: str, signal_at, horizons_seconds, payload_price=None):
            del signal_at, horizons_seconds
            if instrument_id == "SMLT_TQBR":
                return ForwardPriceWindow(entry_price=payload_price, horizon_prices=(1010.0, 1043.6))
            return ForwardPriceWindow(entry_price=payload_price, horizon_prices=(1990.0, 1960.0))

    published = []

    class FakePublisher:
        def publish(self, report) -> None:
            published.append(report)

    signals = FakeSignals()
    report = GenerateChannelPerformanceReport(
        signal_source=signals,
        price_source=FakePrices(),
        publisher=FakePublisher(),
        min_week_signals=5,
    ).execute(as_of=NOW, lookback_days=7, fallback_days=30, send=True)

    assert signals.windows == [7, 30]
    assert report.total_evaluated == 2
    assert report.positive_count == 2
    assert report.total_return_pct == pytest.approx(6.36)
    assert report.best_signal is not None
    assert report.best_signal.ticker == "SMLT"
    assert report.median_realization_minutes == pytest.approx(5.0)
    assert len(report.by_horizon) >= 2
    assert len(published) == 1

    png = render_channel_performance_png(report)
    image = Image.open(BytesIO(png))
    assert image.width == 1080
    assert image.height > 600

    caption = render_channel_performance_caption(report)
    assert len(caption) <= 1024
    assert "мин" not in caption
    assert "SMLT" in caption


def test_stage211_domain_observation_aggregators() -> None:
    from datetime import date, datetime

    from tinvest_signal_engine.domain.channel_performance import (
        SignalOutcomeObservation,
        aggregate_observations_by_hour,
        aggregate_observations_by_ticker,
        aggregate_observations_by_type,
        aggregate_observations_by_weekday,
        build_channel_performance_report,
    )

    obs = [
        # 2026-12-16 07:30 UTC == 10:30 MSK (Wednesday, isodow=3)
        SignalOutcomeObservation("s1", "SBER", "SBER_TQBR", "price_jump", "long", datetime(2026, 12, 16, 7, 30, tzinfo=UTC), 270.0, 2.0, 300),
        # 2026-12-16 07:45 UTC == 10:45 MSK (Wednesday, isodow=3)
        SignalOutcomeObservation("s2", "SBER", "SBER_TQBR", "price_jump", "long", datetime(2026, 12, 16, 7, 45, tzinfo=UTC), 271.0, -0.5, 300),
        # 2026-12-16 21:30 UTC == 2026-12-17 00:30 MSK (Thursday, isodow=4)
        SignalOutcomeObservation("s3", "SBER", "SBER_TQBR", "ib_sweep_short", "short", datetime(2026, 12, 16, 21, 30, tzinfo=UTC), 272.0, 4.0, 600),
        # Only 1 observation for GAZP (filtered when min_signals=2)
        SignalOutcomeObservation("s4", "GAZP", "GAZP_TQBR", "price_jump", "long", datetime(2026, 12, 17, 10, 0, tzinfo=UTC), 130.0, 1.5, 300),
    ]
    rep = build_channel_performance_report(obs, period_start=date(2026, 12, 14), period_end=date(2026, 12, 19))
    assert len(rep.observations) == 4
    assert [o.signal_id for o in rep.observations] == ["s1", "s2", "s3", "s4"]

    by_hr = aggregate_observations_by_hour(rep.observations)
    assert [h for h, *_ in by_hr] == [0, 10, 13]
    assert by_hr[1][1] == 2
    assert by_hr[1][2] == pytest.approx(50.0)

    by_wd = aggregate_observations_by_weekday(rep.observations)
    assert [(d, c) for d, c, *_ in by_wd] == [(3, 2), (4, 2)]

    by_tkr = aggregate_observations_by_ticker(rep.observations, min_signals=2, limit=10)
    assert len(by_tkr) == 1
    assert by_tkr[0][0] == "SBER"
    assert by_tkr[0][1] == 3
    assert by_tkr[0][4] == pytest.approx(4.0)

    by_tp = aggregate_observations_by_type(rep.observations)
    assert by_tp[0][0] == "Снятие стопов сверху"
    assert by_tp[0][6] == "SBER"
    assert by_tp[1][0] == "Импульс цены"
    assert by_tp[1][1] == 3
    assert by_tp[1][2] == 2


def test_single_day_since_override_skips_fallback_and_formats_day_labels() -> None:
    class FakeSignals:
        def __init__(self) -> None:
            self.calls: list[tuple[datetime, datetime]] = []

        def load_delivered_signals(self, *, since: datetime, until: datetime):
            self.calls.append((since, until))
            return (
                DeliveredSignalCandidate(
                    signal_id="d1",
                    ticker="NGZ6",
                    instrument_id="NGZ6_SPBFUT",
                    signal_type="confirmed_impulse_long",
                    detected_at=datetime(2026, 12, 22, 6, 2, tzinfo=UTC),
                    metric_value=18.0,
                    payload={"direction": "long", "price": 100.0},
                ),
            )

    class FakePrices:
        def load_price_window(self, *, instrument_id: str, signal_at, horizons_seconds, payload_price=None):
            del instrument_id, signal_at, horizons_seconds
            return ForwardPriceWindow(entry_price=payload_price, horizon_prices=(100.8, 101.87))

    since_today = datetime(2026, 12, 21, 21, 0, tzinfo=UTC)  # 2026-12-22 00:00 MSK
    as_of_today = datetime(2026, 12, 22, 16, 15, tzinfo=UTC)  # 2026-12-22 19:15 MSK
    signals = FakeSignals()
    report = GenerateChannelPerformanceReport(
        signal_source=signals,
        price_source=FakePrices(),
        publisher=None,
        min_week_signals=5,
    ).execute(
        as_of=as_of_today,
        lookback_days=1,
        fallback_days=30,
        send=False,
        since_override=since_today,
    )

    assert len(signals.calls) == 1
    assert signals.calls[0] == (since_today, as_of_today)
    assert report.period_start == report.period_end
    assert report.period_start.isoformat() == "2026-12-22"

    caption = render_channel_performance_caption(report)
    assert "Статистика сигналов за день" in caption
    assert "22 дек 2026" in caption
    assert "22 дек – 22 дек" not in caption

    png = render_channel_performance_png(report)
    image = Image.open(BytesIO(png))
    assert image.width == 1080
    assert image.height > 600

    weekly_caption = render_channel_performance_caption(
        report.__class__(
            **{
                **{f: getattr(report, f) for f in report.__dataclass_fields__},
                "period_start": datetime(2026, 12, 15, 0, 0, tzinfo=UTC).date(),
            }
        )
    )
    assert "Статистика сигналов за неделю" in weekly_caption


def test_simulate_bot_scenario_trade_chronological_first_hit_and_open() -> None:
    from tinvest_signal_engine.domain.channel_performance import (
        simulate_bot_scenario_trade,
    )

    # Hard SL mode: stop hits before later rally above target -> STOP locked with fee deducted
    stop_res = simulate_bot_scenario_trade(
        direction="long",
        entry_price=100.0,
        target_price=101.0,
        stop_price=99.0,
        forward_prices=(99.5, 98.9, 102.0),
        recovery_mode=False,
    )
    assert stop_res is not None
    assert stop_res[0] == "STOP"
    assert stop_res[1] == pytest.approx(-1.08)

    # Smart Recovery mode: soft SL wick recovers to breakeven (entry + 0.08%) -> BE (0.0%)
    be_res = simulate_bot_scenario_trade(
        direction="long",
        entry_price=100.0,
        target_price=101.0,
        stop_price=99.0,
        forward_prices=(99.5, 98.9, 99.6, 100.12),
        recovery_mode=True,
    )
    assert be_res == ("BE", 0.0)

    # Smart Recovery mode: catastrophe cap (-1.5%) still stops out cleanly
    cap_res = simulate_bot_scenario_trade(
        direction="long",
        entry_price=100.0,
        target_price=101.0,
        stop_price=99.0,
        forward_prices=(98.9, 98.3, 102.0),
        recovery_mode=True,
    )
    assert cap_res is not None
    assert cap_res[0] == "STOP"
    assert cap_res[1] == pytest.approx(-1.58)

    # Target hits first -> TP locked with fee deducted
    tp_res = simulate_bot_scenario_trade(
        direction="short",
        entry_price=100.0,
        target_price=99.2,
        stop_price=100.5,
        forward_prices=(99.8, 99.1, 101.0),
    )
    assert tp_res is not None
    assert tp_res[0] == "TP"
    assert tp_res[1] == pytest.approx(0.72)

    # Neither hit while window is still open -> OPEN (no P&L penalty)
    open_res = simulate_bot_scenario_trade(
        direction="long",
        entry_price=100.0,
        target_price=101.0,
        stop_price=99.0,
        forward_prices=(100.2, 100.1),
        is_window_closed=False,
    )
    assert open_res == ("OPEN", 0.0)

    # Neither hit after window closes -> TIME exit net of fee
    time_res = simulate_bot_scenario_trade(
        direction="long",
        entry_price=100.0,
        target_price=101.0,
        stop_price=99.0,
        forward_prices=(100.2, 100.5),
        is_window_closed=True,
    )
    assert time_res is not None
    assert time_res[0] == "TIME"
    assert time_res[1] == pytest.approx(0.42)


def test_bot_scenario_report_excludes_open_and_sql_strictly_delivered() -> None:
    from tinvest_signal_engine.adapters.channel_performance_sources import (
        PostgresDeliveredSignalSource,
    )

    captured_sql: list[str] = []

    class FakeCursor:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params):
            del params
            captured_sql.append(sql)

        def fetchall(self):
            return []

    class FakeConn:
        def cursor(self, **kwargs):
            del kwargs
            return FakeCursor()

    PostgresDeliveredSignalSource(FakeConn()).load_delivered_signals(
        since=NOW - timedelta(days=1),
        until=NOW,
    )
    assert len(captured_sql) == 1
    assert "payload_json->>'delivery_status' = 'delivered'" in captured_sql[0]
    assert "FROM delivery_outbox" in captured_sql[0]
    assert "outbox.status <> 'delivered'" in captured_sql[0]
    assert "delivery_event_age_exceeded" not in captured_sql[0]
    assert "window_notional" not in captured_sql[0]

    class FakeSignals:
        def load_delivered_signals(self, *, since: datetime, until: datetime):
            del since, until
            return (
                # Closed STOP even though later horizon rallies +2%
                DeliveredSignalCandidate(
                    signal_id="b1",
                    ticker="NGZ6",
                    instrument_id="NGZ6_SPBFUT",
                    signal_type="bear_trap_long",
                    detected_at=datetime(2026, 12, 22, 6, 0, tzinfo=UTC),
                    metric_value=10.0,
                    payload={"direction": "long", "price": 100.0, "target_price": 100.5, "invalidation_price": 99.2},
                ),
                # Closed TP
                DeliveredSignalCandidate(
                    signal_id="b2",
                    ticker="SRH7",
                    instrument_id="SRH7_SPBFUT",
                    signal_type="bull_trap_short",
                    detected_at=datetime(2026, 12, 22, 7, 0, tzinfo=UTC),
                    metric_value=-10.0,
                    payload={"direction": "short", "price": 100.0, "target_price": 99.5, "invalidation_price": 100.4},
                ),
                # Still open (only 10m old) -> excluded from closed P&L, counted in open_count
                DeliveredSignalCandidate(
                    signal_id="b3",
                    ticker="SBER",
                    instrument_id="SBER_TQBR",
                    signal_type="evening_thin_dislocation_short",
                    detected_at=datetime(2026, 12, 22, 16, 5, tzinfo=UTC),
                    metric_value=-5.0,
                    payload={"direction": "short", "price": 100.0, "target_price": 99.0, "invalidation_price": 100.5},
                ),
                # No explicit levels -> included in MFE, ignored in bot_scenario
                DeliveredSignalCandidate(
                    signal_id="b4",
                    ticker="MAGN",
                    instrument_id="MAGN_TQBR",
                    signal_type="confirmed_impulse_long",
                    detected_at=datetime(2026, 12, 22, 10, 0, tzinfo=UTC),
                    metric_value=15.0,
                    payload={"direction": "long", "price": 100.0},
                ),
            )

    class FakePrices:
        def load_price_window(self, *, instrument_id: str, signal_at, horizons_seconds, payload_price=None):
            del signal_at, horizons_seconds
            if instrument_id == "NGZ6_SPBFUT":
                # Drops to -0.6% -> triggers STOP (-0.50 - 0.08 = -0.58%)
                return ForwardPriceWindow(
                    entry_price=payload_price,
                    horizon_prices=(99.4, 98.4),
                    forward_prices=(99.4, 98.4),
                )
            if instrument_id == "SRH7_SPBFUT":
                # Short rallies to +0.5% then retraces to +0.2% -> TRAIL (+0.30 - 0.08 = +0.22%)
                return ForwardPriceWindow(
                    entry_price=payload_price,
                    horizon_prices=(99.5, 99.8),
                    forward_prices=(99.5, 99.8),
                )
            if instrument_id == "SBER_TQBR":
                # Still open (only 10m old) -> OPEN
                return ForwardPriceWindow(
                    entry_price=payload_price,
                    horizon_prices=(100.1,),
                    forward_prices=(100.1,),
                )
            # Long hits +0.25% (BE armed at +0.08%) then dips to +0.05% -> BE (0.0%)
            return ForwardPriceWindow(
                entry_price=payload_price,
                horizon_prices=(100.25, 100.05),
                forward_prices=(100.25, 100.05),
            )

    since_today = datetime(2026, 12, 21, 21, 0, tzinfo=UTC)
    as_of_today = datetime(2026, 12, 22, 16, 15, tzinfo=UTC)
    report = GenerateChannelPerformanceReport(
        signal_source=FakeSignals(),
        price_source=FakePrices(),
        publisher=None,
    ).execute(as_of=as_of_today, since_override=since_today, send=False)

    assert report.total_evaluated == 4
    bs = report.bot_scenario
    assert bs is not None
    assert bs.total_count == 3
    assert bs.stop_count == 1
    assert bs.tp_count == 1
    assert bs.be_count == 1
    assert bs.time_count == 0
    assert bs.open_count == 1
    assert bs.win_count == 1
    assert bs.total_net_return_pct == pytest.approx((-0.50 - 0.08) + (0.30 - 0.08) + 0.0)

    caption = render_channel_performance_caption(report)
    assert "Потенциал импульсов (MFE):" in caption
    assert "По сценарию бота C5" in caption
    assert "в работе 1" in caption
    assert "мин" not in caption

    png = render_channel_performance_png(report)
    image = Image.open(BytesIO(png))
    assert image.width == 1080
    assert image.height > 600

