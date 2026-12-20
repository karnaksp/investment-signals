"""Batch 171 (Stages 691-694): NewsHub intelligence v9 and 720/708-rule Ruff milestone."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    classify_news_item,
)

_NEW_62_RULES = (
    "AIR001,AIR002,AIR301,AIR302,AIR311,AIR312,"
    "ANN205,ANN206,COM818,COM819,"
    "D106,D200,D201,D204,D205,D206,D207,D208,D209,D210,D211,D214,D215,"
    "D300,D301,D402,D403,D404,D405,D406,D407,D408,D409,D410,D411,"
    "D412,D413,D414,D416,D417,D418,D419,"
    "DJ001,DJ003,DJ006,DJ007,DJ008,DJ012,DJ013,"
    "FIX001,FIX002,FIX003,FIX004,"
    "I002,"
    "TD001,TD002,TD003,TD004,TD005,TD006,TD007,W505"
)


def test_newshub_v9_market_slip_nationalization_and_nkhp_tagging() -> None:
    slip = classify_news_item(title="Рынок в субботу не удержался в плюсе", summary="MOEX")
    assert slip.sentiment == "NEGATIVE"

    seizure = classify_news_item(
        title='Суд обратил в доход государства акции "Уральских заводов"',
    )
    assert seizure.sentiment == "NEGATIVE"

    nkhp = classify_news_item(
        title="СД НКХП удовлетворил требование акционера Деметра-Холдинг",
    )
    assert "NKHP" in nkhp.tickers
    assert nkhp.category != NewsEventCategory.NOISE


def test_ruff_720_src_and_708_tests_milestone_guard() -> None:
    rules = _NEW_62_RULES.split(",")
    assert len(set(rules)) == 62
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]
    res = subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={_NEW_62_RULES}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, res.stdout + res.stderr
