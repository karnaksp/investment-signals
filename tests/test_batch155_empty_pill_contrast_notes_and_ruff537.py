"""Batch 155 regression tests: crisp _PILL_BG empty header pills, zero-state /alert+/notes KPIs & 537/527 ruff lock."""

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
    render_notes_board_png,
    render_rating_leaderboard_png,
)
from tinvest_signal_engine.domain.trade_math import compute_average_entry

_NEW_16_RULES = (
    "W191,W291,W292,W293,E101,"
    "PLR0124,PLR0133,PLR0206,PLR0402,PLR1704,PLR1711,PLR1714,PLR1722,PLR1730,PLR1733,PLR1736"
)


def _blue_text_pixels(img: Image.Image, box: tuple[int, int, int, int]) -> int:
    x0, y0, x1, y1 = box
    return sum(
        1
        for x in range(x0, x1)
        for y in range(y0, y1)
        if (px := img.getpixel((x, y)))[2] > 165 and px[2] - px[0] > 70 and px[1] < 135
    )


def _count_rgb(img: Image.Image, box: tuple[int, int, int, int], rgb: tuple[int, int, int]) -> int:
    x0, y0, x1, y1 = box
    return sum(1 for x in range(x0, x1) for y in range(y0, y1) if img.getpixel((x, y)) == rgb)


def test_empty_and_flat_header_pills_use_crisp_pill_bg() -> None:
    pill_box = (840, 32, 1040, 66)
    pill_bg = (226, 232, 240)

    flat = compute_average_entry(((112_450.0, 2.0), (112_450.0, 3.0)))
    assert flat is not None

    cards = (
        ("alerts", render_alerts_board_png([], moex_prices={}, moex_levels={}, updated_label="00:25 МСК")),
        ("rating", render_rating_leaderboard_png({}, updated_label="00:25 МСК")),
        ("notes", render_notes_board_png((), moex_prices={}, updated_label="00:25 МСК")),
        ("avg_flat", render_avg_entry_png(flat, updated_label="00:25 МСК")),
    )
    for name, png in cards:
        assert png.startswith(b"\x89PNG"), name
        img = Image.open(BytesIO(png)).convert("RGB")
        assert _count_rgb(img, pill_box, pill_bg) >= 500, f"{name} header pill missing crisp _PILL_BG contrast"
        assert _count_rgb(img, pill_box, (239, 246, 255)) == 0, f"{name} header pill unexpectedly blue"
        assert _count_rgb(img, pill_box, (254, 243, 199)) == 0, f"{name} header pill unexpectedly amber"


def test_alerts_and_notes_zero_state_kpis_neutral_and_populated_blue() -> None:
    a_empty = Image.open(
        BytesIO(render_alerts_board_png([], moex_prices={}, moex_levels={}, updated_label="00:25 МСК"))
    ).convert("RGB")
    assert _blue_text_pixels(a_empty, (550, 288, 1040, 402)) == 0

    alert = SimpleNamespace(alert_id="a1", ticker="SBER", condition="gt", target_price=280.0, created_at="")
    a_pop = Image.open(
        BytesIO(
            render_alerts_board_png(
                [alert],
                moex_prices={"SBER_TQBR": {"last": 270.0}},
                moex_levels={},
                updated_label="00:25 МСК",
            )
        )
    ).convert("RGB")
    assert _blue_text_pixels(a_pop, (550, 288, 1040, 402)) > 50

    n_empty = Image.open(
        BytesIO(render_notes_board_png((), moex_prices={}, updated_label="00:25 МСК"))
    ).convert("RGB")
    assert _blue_text_pixels(n_empty, (550, 278, 1040, 382)) == 0

    note = SimpleNamespace(note_id="n1", text="SBER тест уровня 275", created_at_msk="00:20")
    n_pop = Image.open(
        BytesIO(
            render_notes_board_png(
                [note],
                moex_prices={"SBER_TQBR": {"last": 270.0, "change_pct": 1.2}},
                updated_label="00:25 МСК",
            )
        )
    ).convert("RGB")
    assert _blue_text_pixels(n_pop, (550, 278, 1040, 382)) > 50


def test_ruff_537_src_and_527_tests_milestone_guard() -> None:
    rules = _NEW_16_RULES.split(",")
    assert len(rules) == 16
    assert len(set(rules)) == 16

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts", "tests"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_16_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"
