"""Batch 205 (Stages 829-832): lock C4 (all 21 rules) & FURB157 to 0 across own codebase."""

from __future__ import annotations

from pathlib import Path
import shutil
import subprocess

import pytest


def _run_ruff_select(rules: str) -> subprocess.CompletedProcess[str]:
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    return subprocess.run(
        [
            ruff_bin,
            "check",
            f"--select={rules}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def test_100pct_own_repo_has_zero_ruff_c4_warnings() -> None:
    """Permanent guard locking all 21 flake8-comprehensions (C4) rules to 0 warnings."""
    proc = _run_ruff_select("C4")
    assert proc.returncode == 0, f"Ruff C4 warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_100pct_own_repo_has_zero_ruff_furb157_warnings() -> None:
    """Permanent guard locking FURB157 (verbose Decimal constructor) to 0 warnings."""
    proc = _run_ruff_select("FURB157")
    assert proc.returncode == 0, f"Ruff FURB157 warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_combined_modern_ruff_suite_zero_warnings_repo_wide() -> None:
    """Combined guard locking PERF, RUF007, C4, and FURB157 to 0 across own repo."""
    proc = _run_ruff_select("PERF,RUF007,C4,FURB157")
    assert proc.returncode == 0, f"Ruff modern suite failed:\n{proc.stdout}\n{proc.stderr}"
