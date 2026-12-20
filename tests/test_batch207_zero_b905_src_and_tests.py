"""Batch 207 (Stages 837-840): lock B905 in src/ + tests/ and ISC,LOG,DTZ,ASYNC in src/."""

from __future__ import annotations

import json
import shutil
import subprocess
from datetime import date
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.moex_ruble_positions import select_front_contracts


def _run_ruff(rules: str, targets: tuple[str, ...]) -> subprocess.CompletedProcess[str]:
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
            *targets,
        ],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )


def test_src_and_tests_have_zero_ruff_b905_warnings() -> None:
    """Permanent guard locking B905 (explicit zip strict=) to 0 in src/ and tests/."""
    proc = _run_ruff("B905", ("src/tinvest_signal_engine", "tests/"))
    assert proc.returncode == 0, f"Ruff B905 warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_external_moex_iss_zips_tolerate_extra_columns() -> None:
    """MOEX ISS JSON rows with extra/trailing fields must not raise under strict=False."""
    body = json.dumps(
        {
            "securities": {
                "columns": ["SECID", "ASSETCODE", "LASTTRADEDATE"],
                "data": [
                    ["SiH7", "Si", "2027-03-18", "extra-ignored-field"],
                ],
            }
        }
    ).encode("utf-8")
    selected = select_front_contracts(body, today=date(2026, 12, 20))
    assert selected.get("Si") == "SiH7"


def test_src_has_zero_isc_log_dtz_async_warnings() -> None:
    """Permanent guard locking ISC,LOG,DTZ,ASYNC to 0 warnings in src/tinvest_signal_engine."""
    proc = _run_ruff("ISC,LOG,DTZ,ASYNC", ("src/tinvest_signal_engine",))
    assert proc.returncode == 0, f"Ruff ISC,LOG,DTZ,ASYNC warnings found:\n{proc.stdout}\n{proc.stderr}"
