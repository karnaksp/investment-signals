"""Batch 214 tests (Stages 863-866): 100% repo-wide flake8-bugbear (B) & 30-selector Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from pathlib import Path

import pytest

from tinvest_signal_engine.application.db_hygiene import (
    DbHygienePolicy,
    DbHygieneUseCase,
)
from tinvest_signal_engine.application.hypothesis_evidence import (
    AssessEvidencePortfolio,
    EvidenceGatePolicy,
)
from tinvest_signal_engine.application.jump_activity_replay import (
    JumpReplayPolicy,
    replay_jump_activity_hypotheses,
)
from tinvest_signal_engine.application.scientific_model_shadow import (
    RunScientificModelShadowComparison,
    ShadowComparisonPolicy,
)

_ROOT = Path(__file__).resolve().parents[1]
_RUFF_30_SELECTORS = (
    "PERF,RUF007,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH"
)


def test_application_default_none_factories_produce_valid_defaults() -> None:
    hygiene_default = DbHygieneUseCase(store=object())  # type: ignore[arg-type]
    hygiene_none = DbHygieneUseCase(store=object(), policy=None)  # type: ignore[arg-type]
    assert hygiene_default._policy == DbHygienePolicy()
    assert hygiene_none._policy == DbHygienePolicy()

    assess_default = AssessEvidencePortfolio()
    assess_none = AssessEvidencePortfolio(policy=None)
    assert assess_default._policy == EvidenceGatePolicy()
    assert assess_none._policy == EvidenceGatePolicy()

    shadow_default = RunScientificModelShadowComparison(
        source=object(),  # type: ignore[arg-type]
        estimators=object(),  # type: ignore[arg-type]
        artifacts=object(),  # type: ignore[arg-type]
    )
    shadow_none = RunScientificModelShadowComparison(
        source=object(),  # type: ignore[arg-type]
        estimators=object(),  # type: ignore[arg-type]
        artifacts=object(),  # type: ignore[arg-type]
        policy=None,
    )
    assert shadow_default._policy == ShadowComparisonPolicy()
    assert shadow_none._policy == ShadowComparisonPolicy()

    assert JumpReplayPolicy() == JumpReplayPolicy()
    with pytest.raises(ValueError, match="at least one complete candle"):
        replay_jump_activity_hypotheses(
            (),
            input_fingerprint="sha256:in",
            policy_fingerprint="sha256:pol",
            run_id="b214-default",
        )
    with pytest.raises(ValueError, match="at least one complete candle"):
        replay_jump_activity_hypotheses(
            (),
            input_fingerprint="sha256:in",
            policy_fingerprint="sha256:pol",
            run_id="b214-none",
            policy=None,
            evidence_policy=None,
        )


def test_full_flake8_bugbear_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=B",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff B check failed:\n{proc.stdout}\n{proc.stderr}"


def test_all_29_complete_ruff_families_plus_ruf007_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_RUFF_30_SELECTORS}",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff 30-selector check failed:\n{proc.stdout}\n{proc.stderr}"
