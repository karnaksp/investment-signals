"""Batch 216 tests (Stages 871-874): /div gap label polish & expanded PT011/RUF/UP Ruff lock."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_dividend_card_png
from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math

_ROOT = Path(__file__).resolve().parents[1]
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_EXPANDED_SELECT = (
    "PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_EXPANDED_IGNORE = "PT009,PT018,RUF001,RUF002,RUF003,RUF100,UP017,UP035,UP042"


def test_dividend_gap_card_has_no_redundant_leading_minus_label() -> None:
    src = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "− Чистый дивиденд" not in src
    res = compute_dividend_math(label="SBER", price=270.54, div_rub=34.8, qty=100)
    assert res is not None
    png = render_dividend_card_png(res, lqdt_net_benchmark_pct=11.74, updated_label="06:58 МСК")
    assert png.startswith(_PNG_MAGIC)
    assert Image.open(BytesIO(png)).size[0] == 1080


def test_expanded_ruff_gate_with_pt011_ruf_and_core_up_zero_repo_wide() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            f"--select={_EXPANDED_SELECT}",
            f"--ignore={_EXPANDED_IGNORE}",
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
    assert proc.returncode == 0, f"Expanded Ruff gate failed:\n{proc.stdout}\n{proc.stderr}"
