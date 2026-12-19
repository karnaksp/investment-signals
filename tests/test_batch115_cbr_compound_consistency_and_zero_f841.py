"""Batch 115 tests: CBR/LQDT compound daily consistency & zero ruff F841 across ALL src/."""

from __future__ import annotations

import shutil
import subprocess

import pytest

from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark


@pytest.mark.parametrize("rate", [10.0, 14.0, 18.0, 21.0])
def test_cbr_benchmark_daily_and_monthly_are_compound_consistent(rate: float) -> None:
    res = compute_cbr_benchmark(rate)
    annual_factor = 1.0 + res.mmf_net_annual_pct / 100.0
    assert (1.0 + res.daily_rub_per_1m / 1_000_000.0) ** 365 == pytest.approx(annual_factor, rel=1e-6)
    assert (1.0 + res.monthly_rub_per_1m / 1_000_000.0) ** 12 == pytest.approx(annual_factor, rel=1e-6)


def test_cbr_default_14_daily_matches_monthly_within_1pct() -> None:
    res = compute_cbr_benchmark()
    assert 300.0 <= res.daily_rub_per_1m <= 310.0
    approx_month = res.daily_rub_per_1m * 30.4375
    assert abs(approx_month - res.monthly_rub_per_1m) / res.monthly_rub_per_1m < 0.01


def test_zero_ruff_f841_unused_locals_in_src() -> None:
    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed in PATH")
    res = subprocess.run(
        [ruff_bin, "check", "--select", "F841", "src/tinvest_signal_engine"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert res.returncode == 0, f"ruff F841 check failed:\n{res.stdout}\n{res.stderr}"
