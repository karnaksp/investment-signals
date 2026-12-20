"""Batch 282 tests: crisp -100 header pill contrast across all 6 calculator cards."""

from __future__ import annotations

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    _side_header_pill,
    render_fee_breakdown_png,
    render_trade_pnl_png,
)
from tinvest_signal_engine.domain.moex_fee_calculator import compute_moex_fee_breakdown
from tinvest_signal_engine.domain.trade_math import compute_trade_pnl


def test_side_header_pill_contrast_and_kwonly() -> None:
    assert _side_header_pill(is_long=True)[0] == (209, 250, 229, 255)
    assert _side_header_pill(is_long=False)[0] == (254, 226, 226, 255)

    bad_args = (True,)
    with pytest.raises(TypeError):
        _side_header_pill(*bad_args)  # type: ignore[misc]


def test_fee_and_pnl_render_smoke() -> None:
    fee = compute_moex_fee_breakdown(label="SBER", entry_price=270.44, qty=100.0)
    assert fee is not None
    assert render_fee_breakdown_png(fee, updated_label="10:15 МСК").startswith(b"\x89PNG")

    pnl = compute_trade_pnl(entry_price=270.0, exit_price=285.0, qty=100.0)
    assert pnl is not None
    assert render_trade_pnl_png(pnl, updated_label="10:15 МСК").startswith(b"\x89PNG")
