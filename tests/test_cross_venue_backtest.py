"""Pure unit tests for point-in-time cross-venue backtest engine (Commit B)."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.application.cross_venue_backtest import (
    ExternalSeriesSpec,
    HistoricalBar,
    run_cross_venue_backtest,
    summarize_backtest,
)


def _bars(start: datetime, prices: list[float], *, session: str = "") -> list[HistoricalBar]:
    return [
        HistoricalBar(available_at=start + timedelta(minutes=5 * i), close=px, session=session)
        for i, px in enumerate(prices)
    ]


def test_synthetic_rub_gold_parity_backtest_and_cooldown() -> None:
    # Tuesday 12:00 MSK = 09:00 UTC -> active weekday session
    t0 = datetime(2026, 12, 22, 9, 0, tzinfo=UTC)
    # Fair = 3670 * 84.0 / 31.1034768 = 9911.43 RUB/g
    # Drop GLH7 to 9780 (-132 bps) for 2 bars (must fire only once due to 1h cooldown), then recover to 9910
    gl_prices = [9910.0, 9780.0, 9780.0] + [9910.0] * 30
    gd_prices = [3670.0] * len(gl_prices)
    si_prices = [84000.0] * len(gl_prices)

    result = run_cross_venue_backtest(
        local_bars={
            "GLH7_SPBFUT": _bars(t0, gl_prices),
            "GDH7_SPBFUT": _bars(t0, gd_prices),
            "SIH7_SPBFUT": _bars(t0, si_prices),
        },
        external_bars={},
        external_specs={},
        start_utc=t0,
        end_utc=t0 + timedelta(minutes=150),
        cooldown_seconds=3600,
    )
    gl_triggers = [tr for tr in result.triggers if tr.signal_type == "synthetic_rub_metal_parity_long"]
    assert len(gl_triggers) == 1
    assert gl_triggers[0].ticker == "GLH7"
    assert gl_triggers[0].entry_price == 9780.0

    obs = [o for o in result.observations if o.observation.signal_type == "synthetic_rub_metal_parity_long"]
    assert {o.observation.horizon_minutes for o in obs} == {30, 60, 120}
    assert all(o.observation.gross_return_bps > 100.0 for o in obs)

    summary = summarize_backtest(result, now_utc=t0 + timedelta(minutes=150), gate_window_days=21)
    assert any(row["signal_type"] == "synthetic_rub_metal_parity_long" and row["window"] == "full" for row in summary)
    assert any(row["signal_type"] == "synthetic_rub_metal_parity_long" and row["window"] == "gate_21d" for row in summary)


def test_us_premarket_neo_lead_lag_and_zero_lookahead() -> None:
    # Previous regular close at Monday 16:00 NY (21:00 UTC), then Tuesday premarket +2% at 13:30 MSK (10:30 UTC)
    prev_reg = datetime(2026, 12, 21, 20, 55, tzinfo=UTC)
    t_eval = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)  # 13:30 MSK Tuesday

    nvda_bars = [
        HistoricalBar(available_at=prev_reg + timedelta(minutes=5), close=140.0, session="regular"),
        HistoricalBar(available_at=t_eval, close=142.8, session="pre"),  # +2.0% premarket
        HistoricalBar(available_at=t_eval + timedelta(minutes=60), close=155.0, session="pre"),  # future spike
    ]
    local_bars = {
        "NVDAPERPA_SPBDMFUT": [
            HistoricalBar(available_at=t_eval - timedelta(minutes=60), close=140.0),
            HistoricalBar(available_at=t_eval, close=140.28),  # +0.2% vs day start
            HistoricalBar(available_at=t_eval + timedelta(minutes=30), close=142.0),
            HistoricalBar(available_at=t_eval + timedelta(minutes=60), close=142.5),
            HistoricalBar(available_at=t_eval + timedelta(minutes=120), close=143.0),
        ]
    }
    specs = {
        "NVDA": ExternalSeriesSpec(
            symbol="NASDAQ:NVDA",
            venue="NASDAQ",
            asset_group="us_equity",
            label_ru="NVIDIA (US)",
            local_tickers=("NVDAperpA",),
            kind="us_equity",
            exchange_tz="America/New_York",
        )
    }

    res = run_cross_venue_backtest(
        local_bars=local_bars,
        external_bars={"NVDA": nvda_bars},
        external_specs=specs,
        start_utc=t_eval,
        end_utc=t_eval,
    )
    pm_sigs = [tr for tr in res.triggers if tr.signal_type == "us_premarket_neo_lead_lag_long"]
    assert len(pm_sigs) == 1
    assert pm_sigs[0].ticker == "NVDAPERPA"
    # No look-ahead: future 155.0 bar at t_eval+60m must NOT trigger before it exists
    res_early = run_cross_venue_backtest(
        local_bars={
            "NVDAPERPA_SPBDMFUT": [
                HistoricalBar(available_at=t_eval - timedelta(minutes=60), close=140.0),
                HistoricalBar(available_at=t_eval, close=140.0),
            ]
        },
        external_bars={
            "NVDA": [
                HistoricalBar(available_at=prev_reg + timedelta(minutes=5), close=140.0, session="regular"),
                HistoricalBar(available_at=t_eval, close=140.0, session="pre"),
                HistoricalBar(available_at=t_eval + timedelta(minutes=10), close=150.0, session="pre"),
            ]
        },
        external_specs=specs,
        start_utc=t_eval,
        end_utc=t_eval,
    )
    assert res_early.triggers == ()
