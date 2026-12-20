"""Batch 245 checks: /sectors flat count, calculator timestamps, and adapters ARG001=0."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _format_sector_breadth_meta,
    _with_updated_label,
    render_margin_carry_png,
    render_rr_card_png,
    render_ru_tax_png,
    render_trade_pnl_png,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_format_sector_breadth_meta() -> None:
    assert _format_sector_breadth_meta(6, 6, 15) == "▲6 / =3 / ▼6 (15)"
    assert _format_sector_breadth_meta(6, 6, 12) == "▲6 / ▼6 (12)"
    assert _format_sector_breadth_meta(8, 8, 10) == "▲8 / ▼8 (10)"


def test_with_updated_label() -> None:
    assert _with_updated_label("База", "08:25 МСК") == "База · 08:25 МСК"
    assert _with_updated_label("База", "") == "База"
    assert _with_updated_label("База", "   ") == "База"


def test_calculator_cards_render_updated_label_diff() -> None:
    rr = SimpleNamespace(
        label="SBER",
        direction="long",
        entry=270.0,
        stop=264.0,
        target=285.0,
        risk_abs=6.0,
        reward_abs=15.0,
        risk_pct=2.22,
        reward_pct=5.56,
        rr_ratio=2.5,
        breakeven_win_rate_pct=28.6,
        ev_at_40_r=0.4,
        ev_at_50_r=0.75,
        ev_at_60_r=1.1,
        quality_label="Отличное",
    )
    tax = SimpleNamespace(
        gross_profit_rub=3_000_000.0,
        loss_offset_rub=0.0,
        taxable_base_rub=3_000_000.0,
        tax_13_rub=312_000.0,
        tax_15_rub=90_000.0,
        total_tax_rub=402_000.0,
        net_profit_rub=2_598_000.0,
        effective_rate_pct=13.4,
        tax_saved_by_loss_rub=0.0,
    )
    margin = SimpleNamespace(
        notional_rub=500_000.0,
        leverage=2.0,
        annual_rate_pct=22.0,
        own_capital_rub=250_000.0,
        borrowed_rub=250_000.0,
        daily_cost_rub=151.0,
        weekly_cost_rub=1_055.0,
        monthly_cost_rub=4_521.0,
        daily_drag_on_own_pct=0.06,
        approx_margin_call_drop_pct=33.3,
    )
    pnl = SimpleNamespace(
        side="long",
        entry_price=270.0,
        exit_price=280.0,
        qty=100.0,
        notional_in=27_000.0,
        move_pct=3.70,
        gross_rub=1_000.0,
        commission_rub=22.0,
        tax_rub=127.0,
        net_rub=851.0,
    )
    for fn, payload in (
        (render_rr_card_png, rr),
        (render_ru_tax_png, tax),
        (render_margin_carry_png, margin),
        (render_trade_pnl_png, pnl),
    ):
        without_ts = fn(payload, updated_label="")
        with_ts = fn(payload, updated_label="08:25 МСК")
        assert without_ts.startswith(b"\x89PNG")
        assert with_ts.startswith(b"\x89PNG")
        assert with_ts != without_ts


def test_adapters_have_zero_arg001_findings() -> None:
    result = subprocess.run(
        [shutil.which("ruff") or "/opt/homebrew/bin/ruff", "check", "--select=ARG001", "src/tinvest_signal_engine/adapters"],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"ARG001 findings:\n{result.stdout}\n{result.stderr}"
