"""Batch 258 tests: permanent 100% repo-wide PT=0 and PT,ARG=0 locks."""

from __future__ import annotations

import subprocess


def test_ruff_repo_wide_zero_pt_lock() -> None:
    proc = subprocess.run(
        [
            "ruff",
            "check",
            "--select=PT",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr


def test_ruff_repo_wide_zero_pt_and_arg_lock() -> None:
    proc = subprocess.run(
        [
            "ruff",
            "check",
            "--select=PT,ARG",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
