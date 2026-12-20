"""Batch 152 regression tests: /pnl Russian waterfall labels + auto-fit boxes and 424-src / 421-tests ruff lock."""

from __future__ import annotations

import inspect
import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.visual_cards import render_trade_pnl_png
from tinvest_signal_engine.domain.trade_math import compute_trade_pnl

_NEW_15_SRC_RULES = (
    "TRY400,A001,A002,A003,A004,A005,A006,RET505,RET506,RET508,"
    "FA100,FA102,FURB105,FURB116,FURB122"
)
_NEW_16_TESTS_RULES = f"{_NEW_15_SRC_RULES},TRY300"


def test_pnl_card_ru_labels_and_high_price_forts_fit() -> None:
    res_long = compute_trade_pnl(
        entry_price=112_450.0,
        exit_price=114_800.0,
        qty=5,
        side="long",
    )
    assert res_long is not None
    png_long = render_trade_pnl_png(res_long, updated_label="03:06 МСК")
    assert png_long.startswith(b"\x89PNG")
    assert len(png_long) > 5000

    res_short = compute_trade_pnl(
        entry_price=114_800.0,
        exit_price=112_450.0,
        qty=5,
        side="short",
    )
    assert res_short is not None
    png_short = render_trade_pnl_png(res_short, updated_label="03:06 МСК")
    assert png_short.startswith(b"\x89PNG")
    assert len(png_short) > 5000

    src = inspect.getsource(render_trade_pnl_png)
    assert "Результат до расходов (грязными)" in src
    assert "Чистыми на счёт (итог)" in src
    assert "(Gross)" not in src
    assert "(Net P&L)" not in src
    assert "_draw_kpi_val(d, bx + 22, by0 + 46" in src


def test_ruff_424_src_and_421_tests_guard() -> None:
    src_rules = _NEW_15_SRC_RULES.split(",")
    tests_rules = _NEW_16_TESTS_RULES.split(",")
    assert len(src_rules) == 15
    assert len(set(src_rules)) == 15
    assert len(tests_rules) == 16
    assert len(set(tests_rules)) == 16

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_15_SRC_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_NEW_16_TESTS_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"ruff failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
