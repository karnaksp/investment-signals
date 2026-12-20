"""Batch 154 regression tests: /rating, /alert & /avg zero-state polish and 521-src / 511-tests ruff milestone."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path
from types import SimpleNamespace

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_alerts_board_png,
    render_avg_entry_png,
    render_rating_leaderboard_png,
)
from tinvest_signal_engine.domain.trade_math import compute_average_entry

_NEW_52_SRC_RULES = (
    "FAST001,FAST002,FAST003,"
    "PLC0105,PLC0131,PLC0132,PLC0205,PLC0206,PLC0208,PLC0414,PLC2401,PLC2403,PLC3002,"
    "PD002,PD003,PD004,PD007,PD008,PD009,PD010,PD011,PD012,PD013,PD015,PD101,"
    "PT001,PT002,PT003,PT006,PT007,PT008,PT009,PT010,PT011,PT012,PT013,PT014,PT015,PT016,PT017,PT019,PT020,PT021,PT022,PT023,PT024,PT025,PT026,PT027,PT028,PT030,PT031"
)
_EXCLUDED_TESTS_PT = frozenset({"PT006", "PT007", "PT009", "PT011", "PT012", "PT017"})
_NEW_46_TESTS_RULES = ",".join(
    r for r in _NEW_52_SRC_RULES.split(",") if r not in _EXCLUDED_TESTS_PT
)


def test_empty_rating_and_alerts_use_neutral_slate_and_avg_flat_bar() -> None:
    r_png = render_rating_leaderboard_png({}, updated_label="03:15 МСК")
    assert r_png.startswith(b"\x89PNG")
    assert len(r_png) > 5000
    r_img = Image.open(BytesIO(r_png)).convert("RGB")
    r_pill = [r_img.getpixel((x, y)) for x in range(900, 1038) for y in range(34, 64)]
    assert (254, 243, 199) not in r_pill

    a_png = render_alerts_board_png(
        [],
        moex_prices={},
        moex_levels={},
        updated_label="03:15 МСК",
    )
    assert a_png.startswith(b"\x89PNG")
    assert len(a_png) > 5000
    a_img = Image.open(BytesIO(a_png)).convert("RGB")
    a_pill = [a_img.getpixel((x, y)) for x in range(940, 1038) for y in range(34, 64)]
    assert (239, 246, 255) not in a_pill

    hi_alert = SimpleNamespace(
        alert_id="a1",
        ticker="RIH7",
        condition="gt",
        target_price=112450.0,
        created_at="",
    )
    a_hi_png = render_alerts_board_png(
        [hi_alert],
        moex_prices={"RIH7_SPBFUT": {"last": 111000.0}},
        moex_levels={},
        updated_label="03:15 МСК",
    )
    assert a_hi_png.startswith(b"\x89PNG")
    assert len(a_hi_png) > 5000

    flat = compute_average_entry(((112_450.0, 2.0), (112_450.0, 3.0)))
    assert flat is not None
    f_png = render_avg_entry_png(flat, updated_label="03:15 МСК")
    f_img = Image.open(BytesIO(f_png)).convert("RGB")
    bar2 = [f_img.getpixel((x, y)) for x in range(450, 760) for y in range(475, 520)]
    assert (148, 163, 184) in bar2
    assert (16, 185, 129) not in bar2


def test_ruff_521_src_and_511_tests_milestone_guard() -> None:
    src_rules = _NEW_52_SRC_RULES.split(",")
    tests_rules = _NEW_46_TESTS_RULES.split(",")
    assert len(src_rules) == 52
    assert len(set(src_rules)) == 52
    assert len(tests_rules) == 46
    assert len(set(tests_rules)) == 46

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_52_SRC_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"

    res_t = subprocess.run(
        [ruff_bin, "check", f"--select={_NEW_46_TESTS_RULES}", "tests"],
        cwd=root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert res_t.returncode == 0, f"ruff failed on tests:\n{res_t.stdout}\n{res_t.stderr}"
