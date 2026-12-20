"""Batch 209 (Stages 845-848): lock entire SIM family to 0 across own codebase."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import httpx
import pytest

from tinvest_signal_engine.adapters.moex_calendar import MoexCalendarAdapter
from tinvest_signal_engine.adapters.redis_llm_budget import RedisLlmBudgetStore
from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
    RedisSignalLifecycleStore,
)


def _run_ruff(rules: str) -> subprocess.CompletedProcess[str]:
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


def test_100pct_own_repo_has_zero_ruff_sim_warnings() -> None:
    """Permanent guard locking the entire Ruff SIM (flake8-simplify) family to 0 warnings."""
    proc = _run_ruff("SIM")
    assert proc.returncode == 0, f"Ruff SIM warnings found:\n{proc.stdout}\n{proc.stderr}"


def test_six_family_modern_ruff_lock_repo_wide() -> None:
    """Combined guard locking PERF, RUF007, C4, FURB, B905, and SIM to 0 across own repo."""
    proc = _run_ruff("PERF,RUF007,C4,FURB,B905,SIM")
    assert proc.returncode == 0, f"Six-family modern Ruff lock failed:\n{proc.stdout}\n{proc.stderr}"


def test_contextlib_suppress_close_helpers_swallow_errors_cleanly() -> None:
    """Refactored contextlib.suppress(Exception) helpers preserve fault-tolerant behavior."""

    class _BrokenClient(httpx.Client):
        def close(self) -> None:
            raise RuntimeError("close failure")

    adapter = MoexCalendarAdapter(client=_BrokenClient())
    adapter.close()  # must not raise

    class _BrokenRedis:
        def set(self, *_args, **_kwargs):
            raise RuntimeError("redis down")

        def hdel(self, *_args, **_kwargs):
            raise RuntimeError("redis down")

    budget = RedisLlmBudgetStore(_BrokenRedis())
    budget.set_cached("k", {"v": 1})  # must not raise

    lifecycle = RedisSignalLifecycleStore(_BrokenRedis())
    lifecycle.remove("sig-test-1")  # must not raise
