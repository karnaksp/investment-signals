"""Batch 239 checks: uniform futures curve decimals and 100% repo-wide zero TC001/TC002."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import _fmt_curve_price

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_fmt_curve_price_supports_uniform_decimals_and_preserves_default() -> None:
    assert _fmt_curve_price(12.87, decimals=3) == "12.870"
    assert _fmt_curve_price(12.656, decimals=3) == "12.656"
    assert _fmt_curve_price(88.4, decimals=2) == "88.40"
    assert _fmt_curve_price(85000.0) == "85 000"


def test_repo_has_zero_tc001_and_tc002_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=TC001,TC002",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TC001/TC002 findings:\n{result.stdout}\n{result.stderr}"
