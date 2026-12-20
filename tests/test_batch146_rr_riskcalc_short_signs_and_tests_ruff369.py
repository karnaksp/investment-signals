"""Batch 146 regression tests: /rr & /riskcalc short-side price-distance signs and 369-rule tests/ ruff guard."""

from __future__ import annotations

import inspect
from pathlib import Path
import shutil
import subprocess

import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_position_size_png,
    render_rr_card_png,
)
from tinvest_signal_engine.domain.risk_calculator import compute_position_size
from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward

_RUFF_NEW_9_RULES = "RUF059,RET507,C420,Q003,RUF046,SIM105,RUF007,UP037,FURB162"


def test_rr_and_riskcalc_short_and_long_cards_render_cleanly() -> None:
    rr_short = compute_risk_reward(270.0, 276.0, 255.0, label="SBER")
    assert rr_short.direction == "short"
    rr_short_png = render_rr_card_png(rr_short, updated_label="02:40 МСК")
    assert rr_short_png.startswith(b"\x89PNG")
    assert len(rr_short_png) > 5000

    rr_long = compute_risk_reward(270.0, 264.0, 288.0, label="SBER")
    assert rr_long.direction == "long"
    rr_long_png = render_rr_card_png(rr_long, updated_label="02:40 МСК")
    assert rr_long_png.startswith(b"\x89PNG")
    assert len(rr_long_png) > 5000

    plan_short, err_s = compute_position_size(
        ticker="SBER",
        entry_price=270.0,
        stop_token="276",
        risk_rub=10_000.0,
    )
    assert err_s == ""
    assert plan_short is not None
    assert plan_short.side == "short"
    ps_short_png = render_position_size_png(plan_short, updated_label="02:40 МСК")
    assert ps_short_png.startswith(b"\x89PNG")
    assert len(ps_short_png) > 5000

    plan_long, err_l = compute_position_size(
        ticker="SBER",
        entry_price=270.0,
        stop_token="264",
        risk_rub=10_000.0,
    )
    assert err_l == ""
    assert plan_long is not None
    assert plan_long.side == "long"
    ps_long_png = render_position_size_png(plan_long, updated_label="02:40 МСК")
    assert ps_long_png.startswith(b"\x89PNG")
    assert len(ps_long_png) > 5000

    rr_src = inspect.getsource(render_rr_card_png)
    ps_src = inspect.getsource(render_position_size_png)
    assert "stop_delta_s = _fmt_pct_2(-risk_pct if is_long else risk_pct)" in rr_src
    assert "tgt_delta_s = _fmt_pct_2(reward_pct if is_long else -reward_pct)" in rr_src
    assert 'stop_sign = "-" if is_long else "+"' in ps_src


def test_tests_ruff_369_rule_guard() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [ruff_bin, "check", f"--select={_RUFF_NEW_9_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stdout + res.stderr
