"""Batch 200 (Stages 809-812): /snap & /fx spacing polish and zero PERF warnings in domain/."""

from __future__ import annotations

import shutil
import subprocess
from io import BytesIO
from pathlib import Path

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_fx_contour_png,
    render_ticker_snapshot_png,
)
from tinvest_signal_engine.domain.compound_calculator import (
    compute_compound_growth,
    format_compound_html,
)
from tinvest_signal_engine.domain.fx_contour import FxContourSnapshot
from tinvest_signal_engine.domain.moex_fee_calculator import (
    compute_moex_fee_breakdown,
    format_fee_breakdown_html,
)
from tinvest_signal_engine.domain.personal_digest import (
    AlertDistanceItem,
    PersonalDigestData,
    format_personal_digest_html,
)
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_ticker_snapshot_html,
)


def test_snap_pivot_pin_has_clean_vertical_clearance_when_price_equals_pivot() -> None:
    """Blue current-price pin must stop flush at by1=294 so it never overlaps P label."""
    pdh, pdl, pclose = 5600.0, 5200.0, 5400.0
    pivot = (pdh + pdl + pclose) / 3.0
    data = TickerSnapshotData(
        ticker="LKOH",
        display_name="ЛУКОЙЛ",
        sector="Нефть и газ",
        last_price=pivot,
        change_pct=0.25,
        change_5m_pct=0.05,
        pdh=pdh,
        pdl=pdl,
        prev_close=pclose,
        session_label="MOEX",
    )
    png = render_ticker_snapshot_png(data, updated_label="10:00 МСК")
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == (1080, 760)
    by1 = 294
    blue_pin_pixels = 0
    for y in range(by1 + 2, by1 + 8):
        for x in range(76, 1004):
            r, _g, b = img.getpixel((x, y))
            if b - r >= 80:
                blue_pin_pixels += 1
    assert blue_pin_pixels == 0, f"Found {blue_pin_pixels} blue pin pixels protruding below bar"


def test_fx_contour_has_clean_horizontal_gap_before_bar() -> None:
    """Long anchor labels (e.g. 'Золотой курс (GLH7 / COMEX)') must keep a white corridor before bars."""
    snap = FxContourSnapshot(
        si_contract="SiH7",
        si_usdrub=84.5,
        cr_contract="CRH7",
        cr_cnyrub=11.6,
        eu_contract="EUH7",
        eu_eurrub=91.2,
        global_usdcny=7.28,
        cross_usdrub_via_cny=84.45,
        spread_si_vs_cny_pct=0.06,
        gl_contract="GLH7",
        gl_rub_per_gram=8420.0,
        global_gold_usd_oz=3050.0,
        gold_implied_usdrub=85.85,
        spread_gold_vs_si_pct=1.6,
        verdict_ru="Контур в рабочем коридоре",
    )
    png = render_fx_contour_png(snap, session_label="MOEX", updated_label="10:00 МСК")
    img = Image.open(BytesIO(png)).convert("RGB")
    assert img.size == (1080, 680)
    non_white: list[tuple[int, int, tuple[int, int, int]]] = []
    for i in range(3):
        ry_mid = 130 + 82 + i * 86
        for y in range(ry_mid - 15, ry_mid + 16):
            for x in range(408, 425):
                px = img.getpixel((x, y))
                if px != (16, 24, 43):
                    non_white.append((x, y, px))
    assert not non_white, f"Expected pure card-pane corridor x in [408, 424], found {non_white[:5]}"


def test_domain_layer_has_zero_ruff_perf_warnings() -> None:
    """Permanent guard ensuring src/tinvest_signal_engine/domain/ stays at 0 Ruff PERF warnings."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [ruff_bin, "check", "--select=PERF", "src/tinvest_signal_engine/domain/"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff PERF warnings found in domain/:\n{proc.stdout}\n{proc.stderr}"


def test_refactored_domain_formatters_smoke_preserve_output() -> None:
    """Smoke check the HTML formatters refactored to extend/comprehensions in Batch 200."""
    snap_html = format_ticker_snapshot_html(
        TickerSnapshotData(
            ticker="SBER",
            display_name="Сбербанк",
            sector="Финансы",
            last_price=300.0,
            change_pct=1.2,
            pdh=302.0,
            pdl=296.0,
            prev_close=298.0,
            in_watchlist=True,
            position_side="long",
            position_entry=295.0,
            position_pnl_pct=1.69,
            alert_summaries=("≥ 305",),
        )
    )
    assert "<b>Ваш контур:</b>" in snap_html
    assert "★ В избранном" in snap_html
    assert "Позиция: ЛОНГ" in snap_html
    assert "Алерты: ≥ 305" in snap_html

    digest_html = format_personal_digest_html(
        PersonalDigestData(
            clock_str="10:00 МСК",
            session_phase_ru="Основная сессия",
            next_event_line="18:40 аукцион",
            pulse_score=65,
            pulse_mood="Умеренный рост",
            positions_summary=("SBER +1.2%", "LKOH -0.4%"),
            watch_movers=("GAZP +2.1%",),
            nearest_alerts=(
                AlertDistanceItem(
                    ticker="SBER",
                    condition_label="≥ 305",
                    current_price=300.0,
                    distance_pct=1.67,
                    triggered=False,
                ),
            ),
        )
    )
    assert "• SBER +1.2%" in digest_html
    assert "• GAZP +2.1%" in digest_html

    comp = compute_compound_growth(start_rub=100_000.0, monthly_pct=5.0, months=12)
    assert comp is not None
    comp_html = format_compound_html(comp)
    assert "Контрольные точки:" in comp_html
    assert "12 мес.:" in comp_html

    fee = compute_moex_fee_breakdown(label="SBER", entry_price=300.0, qty=100, side="long")
    assert fee is not None
    fee_html = format_fee_breakdown_html(fee)
    assert "+0.5%" in fee_html
    assert "+3.0%" in fee_html
