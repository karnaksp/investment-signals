"""Batch 250 checks: D2/D3/D4 docstring lock on tests/ & scripts/ and D3/D4 repo-wide."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_tests_and_scripts_have_zero_d2_d3_d4_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=D2,D3,D4",
            "--ignore=D203,D213",
            "tests",
            "scripts",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"D2/D3/D4 findings:\n{result.stdout}\n{result.stderr}"


def test_repo_has_zero_d3_and_d4_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=D3,D4",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"D3/D4 findings:\n{result.stdout}\n{result.stderr}"
