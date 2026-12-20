"""Batch 257 tests: balanced 3-anchor /fx placeholders, zero-neutral /breadth, and 100% repo-wide ARG=0 lock."""

from __future__ import annotations

import shutil
import subprocess
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _fx_contour_anchor_rows,
    render_breadth_card_png,
    render_fx_contour_png,
)


def _fx_snap(
    *,
    si_usdrub: float | None = None,
    cross_usdrub_via_cny: float | None = None,
    gold_implied_usdrub: float | None = None,
) -> SimpleNamespace:
    return SimpleNamespace(
        si_contract="SIH7",
        si_usdrub=si_usdrub,
        cross_usdrub_via_cny=cross_usdrub_via_cny,
        global_usdcny=7.25 if cross_usdrub_via_cny is not None else None,
        spread_si_vs_cny_pct=0.45 if (si_usdrub and cross_usdrub_via_cny) else None,
        gl_contract="GLH7",
        gold_implied_usdrub=gold_implied_usdrub,
        spread_gold_vs_si_pct=0.65 if (si_usdrub and gold_implied_usdrub) else None,
        cr_cnyrub=11.75 if cross_usdrub_via_cny is not None else None,
        cr_contract="CRH7",
        eu_eurrub=91.17,
        eu_contract="EUH7",
        global_gold_usd_oz=3677.9,
        verdict_ru="Локальное расхождение кроссов РФ",
    )


def test_fx_contour_anchor_rows_always_returns_three_rows() -> None:
    one = _fx_contour_anchor_rows(_fx_snap(si_usdrub=85.04))
    assert len(one) == 3
    assert one[0][2] == 85.04
    assert one[1][2] is None
    assert "Ожидание" in one[1][1]
    assert one[2][2] is None
    assert "Ожидание" in one[2][1]

    three = _fx_contour_anchor_rows(
        _fx_snap(si_usdrub=85.04, cross_usdrub_via_cny=84.80, gold_implied_usdrub=85.59)
    )
    assert [row[2] for row in three] == [85.04, 84.80, 85.59]

    empty = _fx_contour_anchor_rows(_fx_snap())
    assert [row[2] for row in empty] == [None, None, None]


def test_render_fx_contour_png_weekend_and_empty_smoke() -> None:
    weekend_png = render_fx_contour_png(
        _fx_snap(si_usdrub=85.04),
        session_label="CLOSED",
        updated_label="09:00 МСК",
    )
    assert weekend_png.startswith(b"\x89PNG")
    assert len(weekend_png) > 15_000

    empty_png = render_fx_contour_png(
        _fx_snap(),
        session_label="CLOSED",
        updated_label="09:00 МСК",
    )
    assert empty_png.startswith(b"\x89PNG")
    assert len(empty_png) > 15_000


def test_render_breadth_card_png_with_zeros_smoke() -> None:
    data = SimpleNamespace(
        updated_label="09:00 МСК",
        session_label="CLOSED",
        total=62,
        regime_label_ru="Разнонаправленный баланс",
        advancing=0,
        unchanged=44,
        declining=18,
        adv_pct=0.0,
        flat_pct=71.0,
        dec_pct=29.0,
        levels_total=69,
        above_pdh=3,
        inside_range=66,
        below_pdl=0,
        median_change_pct=0.0,
        mean_change_pct=-0.12,
        strong_up_count=0,
        strong_down_count=0,
    )
    png = render_breadth_card_png(data)
    assert png.startswith(b"\x89PNG")
    assert len(png) > 15_000


def test_ruff_repo_wide_zero_arg_lock() -> None:
    proc = subprocess.run(
        [
            shutil.which("ruff") or "/opt/homebrew/bin/ruff",
            "check",
            "--select=ARG",
            "--exclude=src/tinvest_signal_engine/proto_gen/*",
            "src/tinvest_signal_engine",
            "scripts",
            "tests",
        ],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stdout + proc.stderr
