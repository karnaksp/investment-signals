"""Batch 95 tests (Stages 387-390): zero-R neutral /rr card, 100% zero-safe visual_card_service captions & analytics cards."""

from __future__ import annotations

import pathlib
import re

from tinvest_signal_engine.adapters.visual_cards import (
    _fmt_bps_0,
    _fmt_num_2,
    _fmt_r_2,
    render_basis_card_png,
    render_movers_chart_png,
    render_pairs_card_png,
    render_rr_card_png,
    render_sector_bars_png,
)
from tinvest_signal_engine.domain.chart_models import (
    HeatmapTile,
    MoversChartData,
    SectorBarItem,
    SectorPerformanceData,
)
from tinvest_signal_engine.domain.moex_analytics_views import (
    BasisRow,
    PairSpreadRow,
)
from tinvest_signal_engine.domain.moex_fee_calculator import _fmt_rub as _fee_fmt_rub
from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward
from tinvest_signal_engine.services.visual_card_service import build_rr_card


def test_visual_card_service_zero_raw_signed_formats() -> None:
    """Permanent static guard: zero raw {x:+.Nf} / {x:+.NR} captions left in visual_card_service.py."""
    path = pathlib.Path("src/tinvest_signal_engine/services/visual_card_service.py")
    pat = re.compile(r"\{[^}]*:\+[^}]*[fR]\}")
    offenders: list[tuple[int, str]] = []
    for ln, line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        if pat.search(line) and "def _fmt_" not in line and "abs(" not in line:
            offenders.append((ln, line.strip()))
    assert offenders == [], f"Found raw signed format strings in visual_card_service.py: {offenders}"


def test_visual_cards_zero_safe_helpers() -> None:
    assert _fmt_bps_0(-0.1) == "0 б.п."
    assert _fmt_bps_0(0.0) == "0 б.п."
    assert _fmt_bps_0(12.4) == "+12 б.п."
    assert _fmt_bps_0(-12.4) == "-12 б.п."

    assert _fmt_num_2(-0.001) == "0.00"
    assert _fmt_num_2(0.0) == "0.00"
    assert _fmt_num_2(1.25) == "+1.25"
    assert _fmt_num_2(-1.25) == "-1.25"

    assert _fmt_r_2(-0.001) == "0.00R"
    assert _fmt_r_2(0.0) == "0.00R"
    assert _fmt_r_2(0.25) == "+0.25R"
    assert _fmt_r_2(-0.5) == "-0.50R"

    assert _fee_fmt_rub(-0.1) == "0"


def test_rr_card_neutral_zero_r() -> None:
    res = compute_risk_reward(89.0, 87.0, 92.0, label="BMF7")
    png = render_rr_card_png(res, updated_label="23:00 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000

    _, cap_150, _ = build_rr_card("89.0", 87.0, 92.0)
    assert "EV(50%) = <code>+0.25R</code>" in cap_150

    _, cap_100, _ = build_rr_card("100.0", 98.0, 102.0)
    assert "EV(50%) = <code>0.00R</code>" in cap_100
    assert "+0.00R" not in cap_100
    assert "-0.00R" not in cap_100


def test_analytics_png_cards_zero_safe_smoke() -> None:
    assert render_basis_card_png(
        [BasisRow("Brent", "BMF7", 90.0, "BMG7", 90.0, -0.1, "Нейтр.")],
        updated_label="23:00 МСК",
    ).startswith(b"\x89PNG")

    assert render_pairs_card_png(
        [PairSpreadRow("SBER/SBERP", "SBER", 300.0, "SBERP", 300.0, 1.0, 0.0, 0.0, -0.1)],
        updated_label="23:00 МСК",
    ).startswith(b"\x89PNG")

    assert render_sector_bars_png(
        SectorPerformanceData(
            bars=(SectorBarItem("Финансы", -0.001, 2, 3, 5, "SBER", -0.001),),
            total_instruments=5,
            session_label="CLOSED",
            updated_label="23:00 МСК",
        )
    ).startswith(b"\x89PNG")

    assert render_movers_chart_png(
        MoversChartData(
            gainers=(HeatmapTile("SBER", "Финансы", 300.0, -0.001),),
            losers=(HeatmapTile("GAZP", "Нефтегаз", 130.0, -0.001),),
            advancing=10,
            declining=10,
            total_instruments=20,
            session_label="CLOSED",
            updated_label="23:00 МСК",
        )
    ).startswith(b"\x89PNG")
