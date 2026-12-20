"""Batch 117 tests: /compound long-horizon target milestone, /bond zero-safe fmt, & scripts/ 28-rule ruff guard."""

from __future__ import annotations

import shutil
import subprocess

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_bond_yield_png,
    render_compound_growth_png,
)
from tinvest_signal_engine.domain.bond_calculator import (
    _fmt_rub as _bond_fmt_rub,
)
from tinvest_signal_engine.domain.bond_calculator import (
    compute_bond_yield,
    format_bond_yield_html,
)
from tinvest_signal_engine.domain.compound_calculator import compute_compound_growth

_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


@pytest.mark.parametrize("months", [1, 6, 12, 36, 48, 60, 120])
def test_compound_growth_always_includes_target_month(months: int) -> None:
    res = compute_compound_growth(start_rub=500_000, monthly_pct=3.0, months=months)
    assert res is not None
    assert 1 <= len(res.milestones) <= 5
    assert res.milestones[-1].month == months
    assert res.milestones[-1].capital_rub == pytest.approx(res.final_rub)


def test_bond_zero_safe_formatting() -> None:
    assert _bond_fmt_rub(-0.001) == "0.00 ₽"
    assert _bond_fmt_rub(0.0) == "0.00 ₽"
    res = compute_bond_yield(100.0001, 120.0, 3.0)
    html_out = format_bond_yield_html(res)
    assert "0.00 ₽" in html_out
    assert "-0.00 ₽" not in html_out


def test_compound_60m_and_bond_par_smoke_render() -> None:
    comp = compute_compound_growth(start_rub=500_000, monthly_pct=3.0, months=60)
    assert comp is not None
    assert render_compound_growth_png(comp, updated_label="00:45 МСК").startswith(_PNG_MAGIC)

    bond = compute_bond_yield(100.0001, 140.0, 3.0)
    assert render_bond_yield_png(bond, updated_label="00:45 МСК").startswith(_PNG_MAGIC)


def test_zero_ruff_28_rule_guard_in_scripts() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select",
            "F401,F402,F541,F601,F602,F632,F633,F811,F821,F822,F823,F841,B006,B007,B009,B010,B015,B018,B023,B026,B029,B030,B033,E711,E712,E721,E722,PLE",
            "scripts",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff 28-rule check failed on scripts/:\n{res.stdout}\n{res.stderr}"
