"""Batch 166 regression tests: unified semantic session-phase header pills across all 8 core analytics cards."""

from __future__ import annotations

from io import BytesIO
from pathlib import Path

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _PILL_BG,
    render_calendar_card_png,
    render_movers_chart_png,
    render_sector_bars_png,
)
from tinvest_signal_engine.domain.chart_models import (
    CalendarCardData,
    HeatmapTile,
    MoversChartData,
    SectorBarItem,
    SectorPerformanceData,
)


def _count_rgb(img: Image.Image, box: tuple[int, int, int, int], rgb: tuple[int, int, int]) -> int:
    x0, y0, x1, y1 = box
    return sum(1 for x in range(x0, x1) for y in range(y0, y1) if img.getpixel((x, y)) == rgb)


def test_zero_static_phase_ru_header_pills_remain() -> None:
    root = Path(__file__).resolve().parents[1]
    src = (root / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert "draw.text((px0 + 14, 44), phase_ru, font=f_pill, fill=(51, 65, 85, 255))" not in src
    assert "draw.text((px0 + 14, 46), phase_ru, font=f_pill, fill=(51, 65, 85, 255))" not in src
    assert src.count("_session_phase_pill(") >= 10


def test_core_analytics_cards_render_semantic_session_pills() -> None:
    pill_box = (740, 38, 1040, 74)
    cases = (
        ("MAIN_ACTIVE", (236, 253, 245)),
        ("EVENING_SESSION", (255, 251, 235)),
        ("CLOSED", _PILL_BG[:3]),
        ("HOLIDAY", (254, 242, 242)),
    )
    for sess, expected_rgb in cases:
        s_data = SectorPerformanceData(
            bars=(SectorBarItem("Финансы", 1.2, 5, 2, 7, "SBER", 2.1),),
            total_instruments=7,
            session_label=sess,
            updated_label="04:00 МСК",
        )
        s_img = Image.open(BytesIO(render_sector_bars_png(s_data))).convert("RGB")
        assert _count_rgb(s_img, pill_box, expected_rgb) >= 500, f"sectors {sess}"

        m_data = MoversChartData(
            gainers=(HeatmapTile("SBER", "Финансы", 275.0, 2.1),),
            losers=(HeatmapTile("GAZP", "Нефтегаз", 148.0, -1.4),),
            advancing=1,
            declining=1,
            total_instruments=2,
            session_label=sess,
            updated_label="04:00 МСК",
        )
        m_img = Image.open(BytesIO(render_movers_chart_png(m_data))).convert("RGB")
        assert _count_rgb(m_img, pill_box, expected_rgb) >= 500, f"movers {sess}"

        c_data = CalendarCardData(
            rows=(),
            session_label=sess,
            updated_label="04:00 МСК",
        )
        c_img = Image.open(BytesIO(render_calendar_card_png(c_data))).convert("RGB")
        assert _count_rgb(c_img, pill_box, expected_rgb) >= 500, f"calendar {sess}"
