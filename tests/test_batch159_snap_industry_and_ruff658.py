"""Batch 159 regression tests: granular Russian industry labels on /snap & 658/646 ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.domain.chart_models import (
    SECTOR_MAP,
    resolve_ticker_industry_ru,
)

_NEW_2_RULES = "TC002,EM103"


def test_resolve_ticker_industry_ru_preserves_sector_map() -> None:
    # Granular industry labels for single-ticker cards
    assert resolve_ticker_industry_ru("SMLT") == "Девелопмент"
    assert resolve_ticker_industry_ru("PIKK") == "Девелопмент"
    assert resolve_ticker_industry_ru("ETLN") == "Девелопмент"
    assert resolve_ticker_industry_ru("AFLT") == "Транспорт"
    assert resolve_ticker_industry_ru("PHOR") == "Удобрения и химия"
    assert resolve_ticker_industry_ru("MTSS") == "Телеком"
    assert resolve_ticker_industry_ru("FIXR") == "Ритейл"
    assert resolve_ticker_industry_ru("SBER") == "Финансы"
    assert resolve_ticker_industry_ru("GAZP") == "Нефтегаз"
    assert resolve_ticker_industry_ru("SIH7", "SPBFUT") == "Фьючерсы"
    # Existing 6-bucket heatmap taxonomy preserved untouched
    assert SECTOR_MAP["SMLT"] == "Энергетика и пром."


def test_ruff_658_src_and_646_tests_guard() -> None:
    rules = _NEW_2_RULES.split(",")
    assert len(rules) == 2

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts", "tests"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_2_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"
