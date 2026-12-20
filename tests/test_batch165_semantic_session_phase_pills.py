"""Batch 165 regression tests: semantic MOEX session-phase header pills on /digest & /compass."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _GREEN_DARK,
    _MUTED,
    _PILL_BG,
    _RED_DARK,
    _session_phase_pill,
    render_market_compass_png,
    render_personal_digest_png,
)
from tinvest_signal_engine.domain.market_regime import FxContourRegime, MoexSessionPhase
from tinvest_signal_engine.domain.personal_digest import PersonalDigestData


def _count_rgb(img: Image.Image, box: tuple[int, int, int, int], rgb: tuple[int, int, int]) -> int:
    x0, y0, x1, y1 = box
    return sum(1 for x in range(x0, x1) for y in range(y0, y1) if img.getpixel((x, y)) == rgb)


def test_session_phase_pill_semantic_colors() -> None:
    assert _session_phase_pill("Биржа закрыта") == (_PILL_BG, _MUTED)
    assert _session_phase_pill("Закрыта (до 09:50 МСК)") == (_PILL_BG, _MUTED)
    assert _session_phase_pill("Основная сессия MOEX") == ((236, 253, 245, 255), (*_GREEN_DARK, 255))
    assert _session_phase_pill("Вечерняя сессия MOEX") == ((255, 251, 235, 255), (180, 83, 9, 255))
    assert _session_phase_pill("Выходная сессия MOEX (±3%)") == ((255, 251, 235, 255), (180, 83, 9, 255))
    assert _session_phase_pill("Дневной клиринг FORTS") == ((255, 251, 235, 255), (180, 83, 9, 255))
    assert _session_phase_pill("Праздник — MOEX закрыта") == ((254, 242, 242, 255), (*_RED_DARK, 255))
    assert _session_phase_pill("MOEX") == ((239, 246, 255, 255), (29, 78, 216, 255))


def test_digest_and_compass_render_semantic_session_phase_pills() -> None:
    pill_box = (780, 32, 1040, 66)

    d_closed = Image.open(
        BytesIO(
            render_personal_digest_png(
                PersonalDigestData(
                    clock_str="04:00 МСК",
                    session_phase_ru="Закрыта (до 09:50 МСК)",
                    next_event_line="Открытие 09:50 МСК",
                    pulse_score=28,
                    pulse_mood="Осторожность",
                ),
                updated_label="04:00 МСК",
            )
        )
    ).convert("RGB")
    assert _count_rgb(d_closed, pill_box, _PILL_BG[:3]) >= 500
    assert _count_rgb(d_closed, pill_box, (239, 246, 255)) == 0

    d_main = Image.open(
        BytesIO(
            render_personal_digest_png(
                PersonalDigestData(
                    clock_str="12:00 МСК",
                    session_phase_ru="Основная сессия MOEX",
                    next_event_line="Клиринг 14:00 МСК",
                    pulse_score=65,
                    pulse_mood="Позитив",
                ),
                updated_label="12:00 МСК",
            )
        )
    ).convert("RGB")
    assert _count_rgb(d_main, pill_box, (236, 253, 245)) >= 500

    snap_closed = SimpleNamespace(
        session_phase=MoexSessionPhase.CLOSED,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        equity_regime=None,
        imoex_change_pct=-0.5,
        rub_change_pct=0.2,
        breadth_advancing_ratio=0.35,
        trading_guidance_ru="Биржа закрыта — ожидайте открытия.",
        calendar_events=(),
    )
    c_closed = Image.open(
        BytesIO(render_market_compass_png(snap_closed, global_quotes=(), updated_label="04:00 МСК"))
    ).convert("RGB")
    assert _count_rgb(c_closed, pill_box, _PILL_BG[:3]) >= 500
    assert _count_rgb(c_closed, pill_box, (239, 246, 255)) == 0

    snap_main = SimpleNamespace(
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        equity_regime=None,
        imoex_change_pct=0.8,
        rub_change_pct=-0.3,
        breadth_advancing_ratio=0.65,
        trading_guidance_ru="Основная сессия — высокая ликвидность.",
        calendar_events=(),
    )
    c_main = Image.open(
        BytesIO(render_market_compass_png(snap_main, global_quotes=(), updated_label="12:00 МСК"))
    ).convert("RGB")
    assert _count_rgb(c_main, pill_box, (236, 253, 245)) >= 500
