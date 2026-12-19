"""Batch 142 tests: /digest semantic percentage pills & neutral-zero focus KPI."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import render_personal_digest_png


def test_digest_semantic_pills_and_neutral_zero_focus() -> None:
    from PIL import Image

    data_a = SimpleNamespace(
        clock_str="Вс, 20.12 · 02:25 МСК",
        session_phase_ru="Закрыта (до 09:50 МСК)",
        next_event_line="Выходная сессия TQBR (±3%)",
        pulse_score=28,
        pulse_mood="Осторожность",
        breadth_line="A/D 14:55 · медиана -3.31%",
        positions_summary=(),
        watch_movers=(
            "<b>PLZL</b> 830.0 (<b>+2.15%</b>)",
            "<b>SBER</b> 270.54 (<b>-2.43%</b>)",
            "<b>VTBR</b> 82.00 (0.00%)",
        ),
        nearest_alerts=(),
        top_news=(("POSITIVE", "Лицензия продлена — OFAC"),),
        anti_tilt_warning="",
    )
    png_a = render_personal_digest_png(data_a)
    assert png_a.startswith(b"\x89PNG\r\n\x1a\n")
    assert len(png_a) > 5000

    img = Image.open(BytesIO(png_a)).convert("RGB")
    assert img.height == 752
    px = img.load()
    assert px is not None
    # Row 1 (y=328..358, x=928..1012) must contain emerald green text/pill pixels
    green_hits = sum(
        1 for y in range(328, 358) for x in range(928, 1012) if px[x, y][1] > px[x, y][0] + 15
    )
    # Row 2 (y=368..398, x=928..1012) must contain red text/pill pixels
    red_hits = sum(
        1 for y in range(368, 398) for x in range(928, 1012) if px[x, y][0] > px[x, y][1] + 15
    )
    assert green_hits > 10, f"Expected emerald pill pixels on positive mover, got {green_hits}"
    assert red_hits > 10, f"Expected red pill pixels on negative mover, got {red_hits}"

    data_b = SimpleNamespace(
        clock_str="Пн, 21.12 · 10:15 МСК",
        session_phase_ru="Основная сессия",
        next_event_line="Дневной клиринг 14:00 МСК",
        pulse_score=64,
        pulse_mood="Позитив",
        breadth_line="A/D 48:20 · медиана +1.12%",
        positions_summary=("<b>SBER</b> лонг (+1.40%)",),
        watch_movers=("<b>GAZP</b> 130.5 (+0.80%)",),
        nearest_alerts=(SimpleNamespace(ticker="SBER", condition_label="> 280", distance_pct=1.25),),
        top_news=(("NEUTRAL", "Заседание СД состоится 23 декабря"),),
        anti_tilt_warning="Серия из 3 стопов подряд — сделайте паузу",
    )
    png_b = render_personal_digest_png(data_b)
    assert png_b.startswith(b"\x89PNG\r\n\x1a\n")
    assert Image.open(BytesIO(png_b)).height == 840
