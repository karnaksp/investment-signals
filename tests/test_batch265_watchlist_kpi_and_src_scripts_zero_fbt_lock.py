"""Batch 265 tests: /watch single-item KPI parity and 100% src/+scripts/ FBT=0 lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.visual_cards import _watchlist_kpi_cards

_ROOT = Path(__file__).resolve().parents[1]


def test_watchlist_kpi_cards_empty_single_and_multi() -> None:
    empty_l, empty_r = _watchlist_kpi_cards([], 0, 0, 0)
    assert empty_l[0] == "Лидер роста"
    assert empty_l[1] == "—"
    assert empty_r[0] == "Уровни PDH / PDL"

    one_l, one_r = _watchlist_kpi_cards([("SBER", 270.75, 0.03, 0.0, "")], 1, 0, 0)
    assert one_l[0] == "Динамика дня"
    assert one_l[1] == "SBER +0.03%"
    assert one_l[2] == "В плюсе: 1 · В минусе: 0"
    assert one_r[0] == "Уровни PDH / PDL"
    assert one_r[1] == "Пробоев: 0"
    assert one_r[0] != "Аутсайдер дня"

    mix_l, mix_r = _watchlist_kpi_cards(
        [("SBER", 270.75, 0.45, 0.0, ""), ("GAZP", 120.0, -0.35, 0.0, "")],
        1,
        1,
        0,
    )
    assert mix_l[0] == "Лидер роста"
    assert mix_r[0] == "Аутсайдер дня"

    pos_l, pos_r = _watchlist_kpi_cards(
        [("SBER", 270.75, 0.45, 0.0, ""), ("LKOH", 5400.0, 0.12, 0.0, "")],
        2,
        0,
        0,
    )
    assert pos_l[0] == "Лидер роста"
    assert pos_r[0] == "Слабее списка"


def test_ruff_zero_fbt_in_src_and_scripts() -> None:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    proc = subprocess.run(
        [
            ruff_bin,
            "check",
            "--select=FBT",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
