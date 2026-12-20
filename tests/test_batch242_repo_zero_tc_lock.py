"""Batch 242 checks: 100% repo-wide zero TC (`flake8-type-checking`) lock + API models."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

from tinvest_signal_engine.services.api import (
    AdminFeedbackIn,
    DeliverySimulationIn,
    HealthResponse,
    ReadyResponse,
)

_REPO_ROOT = Path(__file__).resolve().parents[1]


def test_repo_has_zero_tc_findings() -> None:
    result = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "--select=TC",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        cwd=_REPO_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert result.returncode == 0, f"TC findings:\n{result.stdout}\n{result.stderr}"


def test_services_api_imports_and_models_resolve() -> None:
    for model_cls in (HealthResponse, ReadyResponse, AdminFeedbackIn, DeliverySimulationIn):
        model_cls.model_rebuild()
        assert model_cls.model_fields
    assert HealthResponse(status="ok").status == "ok"
    assert ReadyResponse(status="ready").status == "ready"
    fb = AdminFeedbackIn(signal_id="12345678-1234-5678-1234-567812345678", label="useful")
    assert fb.label == "useful"
    sim = DeliverySimulationIn()
    assert sim.preset == "current"
