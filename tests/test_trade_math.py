"""Unit tests for Stage 41 /avg position averaging and /pnl net trade P&L calculators."""

from __future__ import annotations

from tinvest_signal_engine.domain.trade_math import (
    compute_average_entry,
    compute_trade_pnl,
    format_avg_entry_html,
    format_avg_usage_html,
    format_pnl_usage_html,
    format_trade_pnl_html,
)


def test_compute_average_entry() -> None:
    res = compute_average_entry([(270.0, 100), (264.0, 200)])
    assert res is not None
    assert res.legs_count == 2
    assert res.total_qty == 300.0
    assert abs(res.avg_price - 266.0) < 1e-6
    assert res.delta_vs_first_pct < 0
    assert res.breakeven_long > 266.0
    out = format_avg_entry_html(res)
    assert "266.00" in out
    assert "300 шт." in out

    res3 = compute_average_entry([(300.0, 50), (290.0, 50), (280.0, 100)])
    assert res3 is not None
    assert abs(res3.avg_price - 287.5) < 1e-6

    assert compute_average_entry([(300.0, 50)]) is None
    assert compute_average_entry([(0.0, 50), (290.0, 50)]) is None
    assert "/avg" in format_avg_usage_html()


def test_compute_trade_pnl_profit_and_loss() -> None:
    win = compute_trade_pnl(entry_price=270.0, exit_price=280.0, qty=100, side="long")
    assert win is not None
    assert win.gross_rub == 1000.0
    assert win.tax_rub > 0
    assert win.net_rub < win.gross_rub
    assert "ЛОНГ" in format_trade_pnl_html(win)

    loss = compute_trade_pnl(entry_price=140.0, exit_price=145.0, qty=100, side="short")
    assert loss is not None
    assert loss.side == "short"
    assert loss.gross_rub == -500.0
    assert loss.tax_rub == 0.0  # no NDFL on losing trade!
    assert loss.net_rub < -500.0
    assert "ШОРТ" in format_trade_pnl_html(loss)

    assert compute_trade_pnl(entry_price=0.0, exit_price=10.0, qty=5) is None
    assert "/pnl" in format_pnl_usage_html()
