"""Batch 156 regression tests: 100% zero-state board card pills/KPIs & 577/567 ruff lock."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_futures_curves_overview_png,
    render_key_levels_png,
    render_metals_board_png,
    render_recent_signals_png,
    render_watchlist_board_png,
)

_NEW_40_RULES = (
    "ASYNC212,ASYNC240,ASYNC250,"
    "PLE0100,PLE0101,PLE0115,PLE0116,PLE0117,PLE0118,PLE0237,PLE0241,"
    "PLE0302,PLE0303,PLE0305,PLE0307,PLE0308,PLE0309,PLE0604,PLE0605,"
    "PLE0643,PLE0704,PLE1132,PLE1142,PLE1205,PLE1206,PLE1300,PLE1307,"
    "PLE1310,PLE1507,PLE1519,PLE1520,PLE1700,PLE2502,PLE2510,PLE2512,"
    "PLE2513,PLE2514,PLE2515,PLW0128,PLW1507"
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


def test_empty_board_cards_use_crisp_pill_bg_header_pills() -> None:
    pill_box = (840, 32, 1040, 66)
    pill_bg = (226, 232, 240)

    cards = (
        ("signals", render_recent_signals_png((), ticker_filter="SBER", updated_label="00:30 МСК")),
        ("watch", render_watchlist_board_png((), moex_prices={}, moex_levels={}, updated_label="00:30 МСК")),
        ("levels", render_key_levels_png({}, priority_tickers=(), prices_map=None, updated_label="00:30 МСК")),
        ("metals", render_metals_board_png((), updated_label="00:30 МСК")),
        ("curves", render_futures_curves_overview_png((), updated_label="00:30 МСК")),
    )
    for name, png in cards:
        assert png.startswith(b"\x89PNG"), name
        img = Image.open(BytesIO(png)).convert("RGB")
        assert _count_rgb(img, pill_box, pill_bg) >= 500, f"{name} header pill missing crisp _PILL_BG contrast"
        assert _count_rgb(img, pill_box, (239, 246, 255)) == 0, f"{name} header pill unexpectedly blue"
        assert _count_rgb(img, pill_box, (255, 251, 235)) == 0, f"{name} header pill unexpectedly amber"


def test_signals_and_curves_zero_state_kpis_neutral_and_populated_blue() -> None:
    s_empty = Image.open(
        BytesIO(render_recent_signals_png((), ticker_filter="SBER", updated_label="00:30 МСК"))
    ).convert("RGB")
    assert _blue_text_pixels(s_empty, (40, 288, 531, 402)) == 0

    sig = SimpleNamespace(
        ticker="SBER",
        direction="long",
        signal_type="price_jump",
        delivered_at_msk="00:20",
        best_return_pct=0.85,
    )
    s_pop = Image.open(
        BytesIO(render_recent_signals_png([sig], ticker_filter="", updated_label="00:30 МСК"))
    ).convert("RGB")
    assert _blue_text_pixels(s_pop, (40, 288, 531, 402)) > 50

    c_empty = Image.open(
        BytesIO(render_futures_curves_overview_png((), updated_label="00:30 МСК"))
    ).convert("RGB")
    assert _blue_text_pixels(c_empty, (550, 288, 1040, 402)) == 0

    curve = SimpleNamespace(
        root="SI",
        title_ru="Доллар / Рубль",
        structure_label_ru="Контанго",
        implied_annual_carry_pct=12.4,
        total_curve_pct=3.1,
        points=(SimpleNamespace(contract="SIH7"), SimpleNamespace(contract="SIM7")),
    )
    c_pop = Image.open(
        BytesIO(render_futures_curves_overview_png([curve], updated_label="00:30 МСК"))
    ).convert("RGB")
    assert _blue_text_pixels(c_pop, (550, 288, 1040, 402)) > 50


def test_ruff_577_src_and_567_tests_milestone_guard() -> None:
    rules = _NEW_40_RULES.split(",")
    assert len(rules) == 40
    assert len(set(rules)) == 40

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts", "tests"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_40_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"
