"""Batch 244 checks: movers flat-count subtitle polish and repo-wide zero isort lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.adapters.visual_cards import _format_movers_breadth_subtitle

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_format_movers_breadth_subtitle() -> None:
    assert _format_movers_breadth_subtitle(22, 21, 69) == "▲ 22 / = 26 / ▼ 21 из 69 инстр."
    assert _format_movers_breadth_subtitle(22, 21, 43) == "▲ 22 / ▼ 21 из 43 инстр."
    assert _format_movers_breadth_subtitle(30, 30, 50) == "▲ 30 / ▼ 30 из 50 инстр."


def test_repo_has_zero_isort_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=I",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"I001 findings:\n{result.stdout}\n{result.stderr}"
