"""Batch 153 regression tests: /avg neutral-zero semantic polish + auto-fit and 45-rule Bandit security lock."""

from __future__ import annotations

import inspect
import shutil
import subprocess
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _GREEN_BG,
    _GREEN_DARK,
    render_avg_entry_png,
)
from tinvest_signal_engine.domain.trade_math import compute_average_entry

_BANDIT_45_SRC_RULES = (
    "S102,S103,S106,S107,S113,S201,S202,"
    "S301,S302,S303,S304,S305,S306,S307,S308,S312,S313,S315,S316,S317,S318,S319,S321,S323,S324,"
    "S501,S502,S503,S504,S505,S506,S507,S508,S509,"
    "S601,S602,S604,S605,S606,S609,S610,S611,S612,"
    "S701,S702"
)
_BANDIT_44_TESTS_RULES = ",".join(
    r for r in _BANDIT_45_SRC_RULES.split(",") if r != "S106"
)


def test_avg_flat_zero_delta_uses_neutral_slate_and_autofits_high_prices() -> None:
    flat = compute_average_entry(((112_450.0, 2.0), (112_450.0, 3.0)))
    assert flat is not None
    assert flat.delta_vs_first_pct == 0.0
    png_flat = render_avg_entry_png(flat, updated_label="03:12 МСК")
    assert png_flat.startswith(b"\x89PNG")
    assert len(png_flat) > 5000

    img_flat = Image.open(BytesIO(png_flat)).convert("RGB")
    top_pill = [img_flat.getpixel((x, y)) for x in range(900, 1038) for y in range(34, 64)]
    mid_box = [img_flat.getpixel((x, y)) for x in range(405, 675) for y in range(145, 238)]
    assert _GREEN_BG[:3] not in top_pill
    assert _GREEN_DARK not in top_pill
    assert _GREEN_BG[:3] not in mid_box
    assert _GREEN_DARK not in mid_box

    down = compute_average_entry(((270.0, 100.0), (260.0, 100.0)))
    assert down is not None
    img_down = Image.open(BytesIO(render_avg_entry_png(down))).convert("RGB")
    mid_down = [img_down.getpixel((x, y)) for x in range(405, 675) for y in range(145, 238)]
    assert _GREEN_BG[:3] in mid_down
    assert _GREEN_DARK in mid_down

    up = compute_average_entry(((260.0, 100.0), (270.0, 100.0)))
    assert up is not None
    img_up = Image.open(BytesIO(render_avg_entry_png(up))).convert("RGB")
    mid_up = [img_up.getpixel((x, y)) for x in range(405, 675) for y in range(145, 238)]
    assert (255, 251, 235) in mid_up

    assert "_draw_kpi_val(d, bx + 20, by0 + 38" in inspect.getsource(render_avg_entry_png)


def test_ruff_469_src_and_465_tests_bandit_security_guard() -> None:
    src_rules = _BANDIT_45_SRC_RULES.split(",")
    tests_rules = _BANDIT_44_TESTS_RULES.split(",")
    assert len(src_rules) == 45
    assert len(set(src_rules)) == 45
    assert len(tests_rules) == 44
    assert len(set(tests_rules)) == 44

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_BANDIT_45_SRC_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"Bandit failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_BANDIT_44_TESTS_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"Bandit failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
