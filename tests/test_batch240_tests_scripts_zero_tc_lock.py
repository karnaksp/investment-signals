"""Batch 240 checks: full TC (`flake8-type-checking`) lock on tests/ and scripts/."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_tests_and_scripts_have_zero_tc_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=TC",
            "tests",
            "scripts",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TC findings in tests/scripts:\n{result.stdout}\n{result.stderr}"


def test_repo_still_has_zero_tc001_and_tc002() -> None:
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
