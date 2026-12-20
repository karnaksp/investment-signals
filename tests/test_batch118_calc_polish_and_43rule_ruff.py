"""Batch 118 tests: /avg pluralization, /pnl & /kelly & /div neutral-zero polish, & 43-rule ruff guard."""

from __future__ import annotations

import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.dividend_calculator import _fmt_rub as _div_fmt_rub
from tinvest_signal_engine.domain.kelly_calculator import (
    compute_kelly,
    format_kelly_html,
)
from tinvest_signal_engine.domain.trade_math import (
    compute_average_entry,
    compute_trade_pnl,
    format_avg_entry_html,
    format_trade_pnl_html,
)


@pytest.mark.parametrize(
    ("legs_n", "expected_word"),
    [
        (2, "2 набора"),
        (3, "3 набора"),
        (4, "4 набора"),
        (5, "5 наборов"),
        (6, "6 наборов"),
    ],
)
def test_avg_entry_russian_pluralization(legs_n: int, expected_word: str) -> None:
    legs = [(100.0 + i, 10.0) for i in range(legs_n)]
    res = compute_average_entry(legs)
    assert res is not None
    assert expected_word in format_avg_entry_html(res)


def test_trade_pnl_russian_short_alias_and_neutral_zero() -> None:
    short_res = compute_trade_pnl(entry_price=100.0, exit_price=95.0, qty=10, side="продать")
    assert short_res is not None
    assert short_res.side == "short"

    flat_res = compute_trade_pnl(
        entry_price=100.0,
        exit_price=100.0,
        qty=10,
        commission_pct_per_side=0.0,
    )
    assert flat_res is not None
    assert abs(flat_res.net_rub) < 0.01
    html_out = format_trade_pnl_html(flat_res)
    assert "⚪" in html_out
    assert "🟢" not in html_out


def test_kelly_and_dividend_zero_safe_formatting() -> None:
    res = compute_kelly(win_rate_pct=49.99, avg_win_pct=1.0, avg_loss_pct=1.0)
    assert res is not None
    assert -0.05 < res.full_kelly_pct < 0.0
    html_out = format_kelly_html(res)
    assert "<code>0.0%</code>" in html_out
    assert "-0.0%" not in html_out

    assert _div_fmt_rub(-0.1) == "0"
    assert _div_fmt_rub(0.0) == "0"


def test_zero_ruff_43_rule_guard_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select",
            "F401,F402,F541,F601,F602,F632,F633,F811,F821,F822,F823,F841,B006,B007,B009,B010,B015,B018,B023,B026,B029,B030,B033,E711,E712,E721,E722,PLE,PIE,RUF012,RUF015,RUF016,RUF019,RUF020,RUF021,C401,C402,C403,C404,C405,C406,C416,C417",
            "src/tinvest_signal_engine",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 43-rule check failed:\n{res.stdout}\n{res.stderr}"
