"""Unit tests for Stage 36 /fee MOEX commission, breakeven, and NDFL 13% calculator."""

from __future__ import annotations

from tinvest_signal_engine.domain.moex_fee_calculator import (
    compute_moex_fee_breakdown,
    format_fee_breakdown_html,
    format_fee_usage_html,
)


def test_compute_moex_fee_breakdown_long_and_short() -> None:
    fb_long = compute_moex_fee_breakdown(label="SBER", entry_price=300.0, qty=100, side="long")
    assert fb_long is not None
    assert fb_long.notional_rub == 30_000.0
    assert abs(fb_long.roundtrip_fee_rub - 24.0) < 1e-6
    assert fb_long.breakeven_price > 300.0
    assert len(fb_long.scenarios) == 4
    # +1.0% on 30_000 = 300 gross, ~24.12 comm, ~275.88 pre-tax, ~35.86 tax, ~240.02 net
    s1 = fb_long.scenarios[1]
    assert abs(s1.gross_rub - 300.0) < 1e-6
    assert s1.tax_rub > 0
    assert s1.net_rub < s1.gross_rub
    out = format_fee_breakdown_html(fb_long)
    assert "SBER" in out
    assert "ЛОНГ" in out
    assert "Безубыток" in out

    fb_short = compute_moex_fee_breakdown(label="GAZP", entry_price=140.0, qty=500, side="short")
    assert fb_short is not None
    assert fb_short.side == "short"
    assert fb_short.breakeven_price < 140.0
    assert fb_short.scenarios[0].exit_price < 140.0

    assert compute_moex_fee_breakdown(label="X", entry_price=0.0, qty=10) is None
    assert compute_moex_fee_breakdown(label="X", entry_price=100.0, qty=-5) is None
    assert "/fee SBER" in format_fee_usage_html()
