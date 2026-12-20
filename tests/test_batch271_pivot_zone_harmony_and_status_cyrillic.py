"""Batch 271 tests: /pivot zone-band color harmony and Cyrillic OK in /status."""

from __future__ import annotations

from pathlib import Path
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import (
    _PILL_BG,
    _pivot_zone_pill_style,
    render_pivot_levels_png,
)

_ROOT = Path(__file__).resolve().parents[1]


def test_pivot_zone_pill_style_matches_strip_bands() -> None:
    at_pivot = _pivot_zone_pill_style(270.33, s1=269.53, pivot=270.33, r1=271.34, dist_p=0.0)
    above_r1 = _pivot_zone_pill_style(271.60, s1=269.53, pivot=270.33, r1=271.34, dist_p=0.47)
    p_to_r1 = _pivot_zone_pill_style(270.73, s1=269.53, pivot=270.33, r1=271.34, dist_p=0.15)
    s1_to_p = _pivot_zone_pill_style(270.00, s1=269.53, pivot=270.33, r1=271.34, dist_p=-0.12)
    below_s1 = _pivot_zone_pill_style(269.00, s1=269.53, pivot=270.33, r1=271.34, dist_p=-0.49)

    assert len({at_pivot, above_r1, p_to_r1, s1_to_p, below_s1}) == 5
    assert at_pivot == (_PILL_BG, (51, 65, 85, 255))
    assert p_to_r1 == ((255, 251, 235, 255), (180, 83, 9, 255))
    assert above_r1[0] == (254, 242, 242, 255)
    assert s1_to_p[0] == (236, 253, 245, 255)
    assert below_s1 == ((240, 253, 250, 255), (15, 118, 110, 255))


def test_visual_cards_no_latin_ok_badge_left() -> None:
    src = (_ROOT / "src/tinvest_signal_engine/adapters/visual_cards.py").read_text(encoding="utf-8")
    assert " OK ·" not in src


def test_pivot_levels_render_smoke() -> None:
    res = SimpleNamespace(
        ticker="SBER",
        last_price=270.73,
        pdh=271.13,
        pdl=269.32,
        prev_close=270.54,
        pivot=270.33,
        r1=271.34,
        r2=272.14,
        s1=269.53,
        s2=268.52,
        zone_label_ru="Между Pivot и R1 (выше баланса)",
        dist_to_pivot_pct=0.148,
    )
    png = render_pivot_levels_png(res, updated_label="09:44 МСК")
    assert png.startswith(b"\x89PNG")
