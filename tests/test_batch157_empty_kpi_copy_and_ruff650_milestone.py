"""Batch 157 regression tests: honest empty-state KPI copy & 650/640 ruff milestone."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path
import shutil
import subprocess
from types import SimpleNamespace

from PIL import Image, ImageChops
import pytest

from tinvest_signal_engine.adapters.visual_cards import (
    render_alerts_board_png,
    render_futures_curves_overview_png,
    render_notes_board_png,
    render_recent_signals_png,
)

_NEW_73_RULES = (
    "ARG003,B002,B003,B004,B005,B039,B911,B912,C410,C411,DTZ901,"
    "F405,F722,F842,N801,N803,N804,N805,N807,N811,N812,N813,N814,"
    "N815,N816,N817,N999,PERF203,PIE790,PIE794,PIE796,PIE800,PIE804,"
    "PIE807,PIE808,PIE810,PLC1802,PLR1716,PLR2044,PYI057,PYI059,"
    "RUF037,RUF040,RUF041,RUF043,RUF048,RUF049,RUF051,RUF053,RUF057,"
    "RUF058,RUF060,RUF061,RUF064,RUF101,RUF102,RUF103,RUF104,RUF200,"
    "S704,T203,TC004,TC005,TC006,TC007,TC010,UP001,UP003,UP005,UP009,"
    "UP013,UP049,UP050"
)


def test_honest_empty_state_kpi_copy_and_signals_distinction() -> None:
    root = Path(__file__).resolve().parents[1]
    src = (root / "src" / "tinvest_signal_engine" / "adapters" / "visual_cards.py").read_text(encoding="utf-8")
    for expected in (
        "Ожидание доставленных сигналов",
        "Котировки FORTS обновляются автоматически",
        "Добавьте первый уровень через /alert",
        "Сохраняйте уровни и идеи через /note",
    ):
        assert expected in src, f"Missing honest empty-state KPI copy: {expected}"

    s_empty_png = render_recent_signals_png((), ticker_filter="SBER", updated_label="00:30 МСК")
    unscored = SimpleNamespace(
        ticker="SBER",
        direction="long",
        signal_type="price_jump",
        delivered_at_msk="00:25",
        best_return_pct=None,
    )
    s_unscored_png = render_recent_signals_png([unscored], ticker_filter="SBER", updated_label="00:30 МСК")
    c_empty_png = render_futures_curves_overview_png((), updated_label="00:30 МСК")
    a_empty_png = render_alerts_board_png([], moex_prices={}, moex_levels={}, updated_label="00:30 МСК")
    n_empty_png = render_notes_board_png((), moex_prices={}, updated_label="00:30 МСК")

    for name, png in (
        ("signals_empty", s_empty_png),
        ("signals_unscored", s_unscored_png),
        ("curves_empty", c_empty_png),
        ("alerts_empty", a_empty_png),
        ("notes_empty", n_empty_png),
    ):
        assert png.startswith(b"\x89PNG"), name
        assert len(png) > 5000, name

    # Compare bottom-right KPI card (same size for 0 vs 1 rows: cy1=270, ky0=288, ky1=402)
    img_empty = Image.open(BytesIO(s_empty_png)).convert("RGB").crop((550, 288, 1040, 402))
    img_unscored = Image.open(BytesIO(s_unscored_png)).convert("RGB").crop((550, 288, 1040, 402))
    assert ImageChops.difference(img_empty, img_unscored).getbbox() is not None


def test_ruff_650_src_and_640_tests_milestone_guard() -> None:
    rules = _NEW_73_RULES.split(",")
    assert len(rules) == 73
    assert len(set(rules)) == 73

    ruff_bin = shutil.which("ruff")
    if not ruff_bin:
        pytest.skip("ruff not installed")
    root = Path(__file__).resolve().parents[1]

    for target in ("src/tinvest_signal_engine", "scripts", "tests"):
        res = subprocess.run(
            [
                ruff_bin,
                "check",
                f"--select={_NEW_73_RULES}",
                "--exclude=src/tinvest_signal_engine/proto_gen/*",
                target,
            ],
            cwd=root,
            capture_output=True,
            text=True,
            check=False,
        )
        assert res.returncode == 0, f"ruff failed on {target}:\n{res.stdout}\n{res.stderr}"
