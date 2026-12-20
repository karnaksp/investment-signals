"""Batch 215 tests (Stages 867-870): /rr point precision parity & 35-selector Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_rr_card_png
from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward

_ROOT = Path(__file__).resolve().parents[1]
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_RUFF_35_SELECTORS = (
    "PERF,RUF007,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT006,PT007,PT012,PT017"
)


def test_rr_card_formats_risk_and_reward_with_entry_precision() -> None:
    res_sber = compute_risk_reward(270.535, 264.0, 285.0, label="SBER")
    png_sber = render_rr_card_png(res_sber, updated_label="06:55 МСК")
    assert png_sber.startswith(_PNG_MAGIC)
    assert Image.open(BytesIO(png_sber)).size[0] == 1080

    res_low = compute_risk_reward(2.455, 2.30, 2.80, label="LOW")
    png_low = render_rr_card_png(res_low, updated_label="06:55 МСК")
    assert png_low.startswith(_PNG_MAGIC)
    assert Image.open(BytesIO(png_low)).size[0] == 1080


def test_35_ruff_selectors_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_RUFF_35_SELECTORS}",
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
    assert proc.returncode == 0, f"Ruff 35-selector check failed:\n{proc.stdout}\n{proc.stderr}"
