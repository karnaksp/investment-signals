"""Batch 251 check: 100% repo-wide zero D2/D3/D4 docstring lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_repo_has_zero_d2_d3_d4_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=D2,D3,D4",
            "--ignore=D203,D213",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"D2/D3/D4 findings:\n{result.stdout}\n{result.stderr}"
