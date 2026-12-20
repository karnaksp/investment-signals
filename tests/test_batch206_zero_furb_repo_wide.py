"""Batch 206 (Stages 833-836): lock entire FURB family to 0 across own codebase."""

from __future__ import annotations

from datetime import datetime, timezone
from pathlib import Path
import shutil
import subprocess

import pytest

from tinvest_signal_engine.signal_interpretation import _curve_leg_label
from tinvest_signal_engine.signal_locale import _time_ru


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


def test_100pct_own_repo_has_zero_ruff_furb_warnings() -> None:
    """Permanent guard locking the entire Ruff FURB (refurb) family to 0 warnings."""
    proc = _run_ruff_select("FURB")
    assert proc.returncode == 0, f"Ruff FURB warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_iso_z_parsing_equivalence_in_refactored_helpers() -> None:
    """Python 3.11+ native fromisoformat('...Z') matches '+00:00' identically."""
    ts_z = datetime.fromisoformat("2026-12-20T03:00:00Z")
    ts_off = datetime.fromisoformat("2026-12-20T03:00:00+00:00")
    assert ts_z == ts_off
    assert ts_z.tzinfo == timezone.utc

    assert _time_ru("2026-12-20T03:00:00Z") == _time_ru("2026-12-20T03:00:00+00:00") == "06:00"
    assert (
        _curve_leg_label({"ticker": "SiH7", "expiration_at": "2027-03-18T15:45:00Z"})
        == _curve_leg_label({"ticker": "SiH7", "expiration_at": "2027-03-18T15:45:00+00:00"})
        == "SiH7 (18.03.2027)"
    )


def test_combined_modern_ruff_family_lock_repo_wide() -> None:
    """Combined guard enforcing PERF, RUF007, C4, and FURB = 0 across own codebase."""
    proc = _run_ruff_select("PERF,RUF007,C4,FURB")
    assert proc.returncode == 0, f"Modern Ruff family lock failed:\n{proc.stdout}\n{proc.stderr}"
