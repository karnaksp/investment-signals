"""Batch 119 tests: zero-safe /pnl & /margin cards and exact 100% largest-remainder /avg shares."""

from __future__ import annotations

from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import (
    _rounded_shares_100,
    render_avg_entry_png,
    render_margin_carry_png,
    render_trade_pnl_png,
)
from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry
from tinvest_signal_engine.domain.trade_math import (
    compute_average_entry,
    compute_trade_pnl,
)

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_rounded_shares_100_hamilton_largest_remainder() -> None:
    s5 = _rounded_shares_100([3000, 5900, 5800, 8550, 5600])
    assert sum(s5) == 100
    assert s5 == [10, 21, 20, 30, 19]

    s3 = _rounded_shares_100([1, 1, 1])
    assert sum(s3) == 100
    assert s3 == [34, 33, 33]

    assert _rounded_shares_100([0.0, 0.0]) == [0, 0]
    assert _rounded_shares_100([]) == []


def test_visual_cards_guards_zero_comm_tax_and_margin_call() -> None:
    src = Path("src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert 'comm_s = f"-{_fmt_r(comm)}" if comm >= 0.5 else "0 ₽"' in src
    assert 'tax_s = f"-{_fmt_r(tax)}" if tax >= 0.5 else "0 ₽"' in src
    assert '"0.0%" if mc_drop < 0.05 else f"-{mc_drop:.1f}%"' in src


def test_pnl_margin_and_avg_smoke_renders() -> None:
    pnl_flat = compute_trade_pnl(entry_price=270.0, exit_price=270.0, qty=100, commission_pct_per_side=0.0)
    assert pnl_flat is not None
    assert render_trade_pnl_png(pnl_flat, updated_label="00:50 МСК").startswith(_PNG_MAGIC)

    margin = compute_margin_carry(notional_rub=500_000, leverage=5.0, annual_rate_pct=22.0)
    assert margin is not None
    assert margin.approx_margin_call_drop_pct == 0.0
    assert render_margin_carry_png(margin, updated_label="00:50 МСК").startswith(_PNG_MAGIC)

    avg5 = compute_average_entry([(300, 10), (295, 20), (290, 20), (285, 30), (280, 20)])
    assert avg5 is not None
    assert render_avg_entry_png(avg5, updated_label="00:50 МСК").startswith(_PNG_MAGIC)
