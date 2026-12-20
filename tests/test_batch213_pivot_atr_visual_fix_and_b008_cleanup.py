"""Batch 213 tests (Stages 859-862): /pivot channel polarity fix, /atr neutral zero & B008 cleanup."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_atr_plan_png,
    render_pivot_levels_png,
)
from tinvest_signal_engine.domain.atr_stops import compute_atr_stop_plan
from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels

_ROOT = Path(__file__).resolve().parents[1]
_PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_pivot_channel_bands_match_support_green_resistance_red_semantics() -> None:
    # Set last_price equal to pivot so the blue price pin stays at P and leaves band midpoints clear.
    piv = (275.0 + 269.0 + 272.0) / 3.0
    plan = compute_pivot_levels("SBER", pdh=275.0, pdl=269.0, prev_close=272.0, last_price=piv)
    png = render_pivot_levels_png(plan, updated_label="06:50 МСК")
    assert png.startswith(_PNG_MAGIC)
    img = Image.open(BytesIO(png)).convert("RGBA")

    bx0, bx1, by_mid = 76, 1004, 212
    lo, hi = min(plan.s2, plan.last_price), max(plan.r2, plan.last_price)
    span = max(1e-6, hi - lo)
    x_s2_s1 = bx0 + int(((((plan.s2 + plan.s1) / 2.0) - lo) / span) * (bx1 - bx0))
    x_r1_r2 = bx0 + int(((((plan.r1 + plan.r2) / 2.0) - lo) / span) * (bx1 - bx0))

    sr, sg, _sb, _sa = img.getpixel((x_s2_s1, by_mid))
    rr, rg, _rb, _ra = img.getpixel((x_r1_r2, by_mid))
    assert sg > sr, f"Expected S2..S1 support band to be teal/green, got rgb=({sr},{sg},{_sb})"
    assert rr > rg, f"Expected R1..R2 resistance band to be coral/red, got rgb=({rr},{rg},{_rb})"


def test_atr_plan_entry_zero_uses_neutral_slate_not_blue() -> None:
    plan = compute_atr_stop_plan("SBER", 270.54, [4.69], multiplier=1.5, source_note="по диапазону PDH–PDL")
    png = render_atr_plan_png(plan, updated_label="06:50 МСК")
    assert png.startswith(_PNG_MAGIC)
    img = Image.open(BytesIO(png)).convert("RGBA")
    assert img.size == (1080, 710)

    # Right-side delta region of the "Вход (текущая)" row in the left (LONG) card must not use blue.
    blue_pixels = 0
    for x in range(390, 507):
        for y in range(270, 309):
            r, _g, b, _a = img.getpixel((x, y))
            if b > 180 and b - r > 120:
                blue_pixels += 1
    assert blue_pixels == 0, f"Found {blue_pixels} blue pixels in neutral 0.00% entry delta region"


def test_flake8_bugbear_zero_outside_application() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=B",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine/domain",
            "src/tinvest_signal_engine/adapters",
            "src/tinvest_signal_engine/services",
            "scripts/",
            "tests/",
        ],
        cwd=_ROOT,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff B check failed:\n{proc.stdout}\n{proc.stderr}"
