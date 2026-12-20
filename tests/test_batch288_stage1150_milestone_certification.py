"""Batch 288 (Stage 1,150 Grand Milestone) — 12/12 finite calculators, -100 pills, visual helpers & arch lock."""

from __future__ import annotations

import inspect
import math
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters import visual_cards
from tinvest_signal_engine.adapters.visual_cards import (
    _PILL_BG,
    _avg_entry_leg_layout,
    _canvas_sign_pill,
    _compound_nice_ticks,
    _fmt_rub_compact_ru,
    _is_custom_lqdt_benchmark,
    _margin_carry_bar_frac,
    _pnl_net_return_pct,
    _pnl_waterfall_bar_frac,
    _side_header_pill,
)
from tinvest_signal_engine.domain.atr_stops import compute_atr_stop_plan
from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield
from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark
from tinvest_signal_engine.domain.compound_calculator import compute_compound_growth
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math
from tinvest_signal_engine.domain.kelly_calculator import compute_kelly
from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry
from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
from tinvest_signal_engine.domain.moex_fee_calculator import compute_moex_fee_breakdown
from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels
from tinvest_signal_engine.domain.risk_calculator import compute_position_size
from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward
from tinvest_signal_engine.domain.ru_tax_calculator import compute_ru_investment_tax
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    format_glossary_command_html,
    format_help_command_html,
)
from tinvest_signal_engine.domain.trade_math import (
    compute_average_entry,
    compute_trade_pnl,
)

_ROOT = Path(__file__).resolve().parents[1]


def test_stage1150_era1100_to_1150_calculators_and_visual_helpers_lock() -> None:
    # 12/12 MOEX calculators reject NaN/Inf safely.
    with pytest.raises(ValueError, match="Прибыль"):
        compute_ru_investment_tax(math.nan)
    assert compute_margin_carry(notional_rub=math.nan, leverage=2.0) is None
    assert compute_moex_fee_breakdown(label="SBER", entry_price=math.inf, qty=10.0) is None
    assert compute_compound_growth(start_rub=math.nan, monthly_pct=3.0, months=12) is None
    assert compute_dividend_math(label="SBER", price=math.nan, div_rub=35.0) is None
    assert compute_trade_pnl(entry_price=math.nan, exit_price=325.0, qty=100.0) is None
    assert compute_average_entry([(math.nan, 100.0)]) is None
    with pytest.raises(ValueError, match="Цена"):
        compute_bond_yield(math.nan, 120.0, 3.0)
    assert compute_kelly(win_rate_pct=math.nan, avg_win_pct=1.8, avg_loss_pct=0.9) is None
    assert compute_position_size(ticker="SBER", entry_price=math.nan, stop_token="265")[0] is None
    with pytest.raises(ValueError, match="Цена входа"):
        compute_risk_reward(math.nan, 265.0, 282.0)
    with pytest.raises(ValueError, match="Текущая цена"):
        compute_atr_stop_plan("SBER", math.nan, [1.5, 2.0])
    with pytest.raises(ValueError, match="PDH"):
        compute_pivot_levels("SBER", pdh=math.nan, pdl=260.0, prev_close=268.0, last_price=268.0)
    with pytest.raises(ValueError, match="Ключевая ставка"):
        compute_cbr_benchmark(math.nan)

    # Era-1100..1150 visual helper contracts.
    assert _side_header_pill(is_long=True)[0] == (209, 250, 229, 255)
    assert _side_header_pill(is_long=False)[0] == (254, 226, 226, 255)
    assert _canvas_sign_pill(5.0)[0] == (209, 250, 229, 255)
    assert _canvas_sign_pill(-5.0)[0] == (254, 226, 226, 255)
    assert _canvas_sign_pill(0.0)[0] == _PILL_BG
    assert _avg_entry_leg_layout(344, 234, 2) == (385, 76)
    assert _fmt_rub_compact_ru(500_000.0) == "500 тыс."
    assert _fmt_rub_compact_ru(3_000_000_000.0) == "3 млрд"
    assert _compound_nice_ticks(500_000.0, 770_000.0)[2] == (500_000.0, 600_000.0, 700_000.0, 800_000.0)
    assert _pnl_net_return_pct(1283.0, 31_000.0) > 4.13
    assert _pnl_waterfall_bar_frac(0.4, 1500.0) == 0.0
    assert _is_custom_lqdt_benchmark(11.74, 11.74) is False
    assert _is_custom_lqdt_benchmark(14.0, 11.74) is True
    assert _margin_carry_bar_frac(500.0, 50_000.0) > 0.09

    # UX budgets & clipped abbreviation hygiene.
    assert len(BOT_MENU_COMMANDS) == 78
    assert len(format_help_command_html("invest_signals_bot")) < 3950
    assert len(format_glossary_command_html()) < 3850
    assert len(MOEX_QUIZ_BANK) == 80
    src = inspect.getsource(visual_cards)
    assert " движ." not in src
    assert " сд." not in src


def test_stage1150_master_arch_and_ruff_green() -> None:
    arch = subprocess.run(
        [sys.executable, str(_ROOT / "scripts" / "check_architecture.py")],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert arch.returncode == 0, arch.stdout + arch.stderr

    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    res = subprocess.run(
        [ruff_bin, "check", "--exclude=src/tinvest_signal_engine/proto_gen/*"],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff failed:\n{res.stdout}\n{res.stderr}"
