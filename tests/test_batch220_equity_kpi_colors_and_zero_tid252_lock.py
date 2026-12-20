"""Batch 220 tests (Stages 887-890): /whatif semantic KPI colors & zero TID252 relative imports."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_equity_curve_png
from tinvest_signal_engine.domain.chart_models import EquityCurveData

_ROOT = Path(__file__).resolve().parents[1]
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"
_EXPANDED_SELECT = (
    "W,F,E4,E7,E9,TID,PERF,C4,FURB,B,SIM,PIE,RET,RSE,T10,YTT,ICN,SLOT,FLY,ISC,LOG,DTZ,ASYNC,"
    "G,FA,A,PYI,INT,NPY,PD,AIR,DJ,ERA,PGH,TRY300,PT,RUF,UP"
)
_EXPANDED_IGNORE = "PT018,RUF001,RUF002,RUF003,RUF100"


def test_equity_curve_kpi_renders_semantic_green_and_red_pixels() -> None:
    data = EquityCurveData(
        title="What-If: 300 000 ₽ за 14 дн.",
        subtitle="Аллокация 25% на сигнал · комиссия 0.08% круг",
        labels=("01", "02", "03"),
        values=(300_000.0, 340_000.0, 368_115.0),
        unit="₽",
        summary_stats=(
            ("Итог", "368 115 ₽"),
            ("Доход", "+22.7%"),
            ("Win Rate", "64%"),
            ("Макс. просадка", "-0.3%"),
        ),
        best_line="Лучший: SMLT +6.74%",
        worst_line="Худший: WUSH -0.80%",
    )
    png = render_equity_curve_png(data)
    assert png.startswith(_PNG_MAGIC)
    img = Image.open(BytesIO(png)).convert("RGBA")

    col_w = (1080 - 130) // 4
    green_px = 0
    for x in range(66 + col_w, 66 + 2 * col_w):
        for y in range(526, 559):
            r, g, _b, _a = img.getpixel((x, y))
            if g > r + 40:
                green_px += 1
    red_px = 0
    for x in range(66 + 3 * col_w, 66 + 4 * col_w):
        for y in range(526, 559):
            r, g, _b, _a = img.getpixel((x, y))
            if r > g + 40:
                red_px += 1
    assert green_px > 20, f"Expected emerald-green pixels in positive KPI, got {green_px}"
    assert red_px > 20, f"Expected coral-red pixels in negative KPI, got {red_px}"


def test_no_src_prefixed_imports_in_production_package() -> None:
    for path in (_ROOT / "src/tinvest_signal_engine").rglob("*.py"):
        text = path.read_text(encoding="utf-8")
        assert "from src.tinvest_signal_engine" not in text, path
        assert "import src.tinvest_signal_engine" not in text, path


def test_w_f_e_tid_and_33_modern_ruff_families_zero_repo_wide() -> None:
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
