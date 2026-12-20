"""Unit tests for Stage 37 /stress MOEX portfolio shock stress-test."""

from __future__ import annotations

from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
    format_portfolio_stress_html,
)


def test_compute_portfolio_stress_long_hedged_and_empty() -> None:
    assert compute_portfolio_stress(()) is None
    assert "пока нет" in format_portfolio_stress_html(None)

    pos_long = (
        StressPositionInput("SBER", "long", 200_000.0, "Финансы"),
        StressPositionInput("YDEX", "long", 100_000.0, "IT и ритейл"),
    )
    rep = compute_portfolio_stress(pos_long, source_label="Paper")
    assert rep is not None
    assert rep.total_exposure_rub == 300_000.0
    assert rep.top_risk_ticker == "SBER"
    assert abs(rep.top_risk_share_pct - 66.666) < 0.1
    sc_m3 = next(s for s in rep.scenarios if s.shock_pct == -3.0)
    assert sc_m3.pnl_rub < -9000.0  # beta > 1.0 amplifies -3% shock
    html_out = format_portfolio_stress_html(rep)
    assert "Paper" in html_out
    assert "SBER" in html_out
    assert "-3%" in html_out

    # Hedged portfolio reduces net drawdown on -3% shock
    hedged = compute_portfolio_stress(
        (
            StressPositionInput("SBER", "long", 200_000.0, "Финансы"),
            StressPositionInput("GAZP", "short", 200_000.0, "Нефтегаз"),
        )
    )
    assert hedged is not None
    h_m3 = next(s for s in hedged.scenarios if s.shock_pct == -3.0)
    assert abs(h_m3.pnl_rub) < abs(sc_m3.pnl_rub)
