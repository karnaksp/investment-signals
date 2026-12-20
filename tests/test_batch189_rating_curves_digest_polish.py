"""Regression tests for Batch 189 (Stages 763–766) /rating, /curve overview, and /digest card polish."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_futures_curves_overview_png,
    render_personal_digest_png,
    render_rating_leaderboard_png,
)


def _open_rgba(png: bytes) -> Image.Image:
    """Decode PNG bytes into an RGBA Pillow Image."""
    img = Image.open(BytesIO(png))
    img.load()
    return img.convert("RGBA")


def _count_bright_accent_pixels(
    img: Image.Image,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
) -> int:
    """Count saturated green, red, blue, or amber accent pixels in a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if max(r, g, b) - min(r, g, b) >= 45:
                count += 1
    return count


def _count_non_white_pixels(
    img: Image.Image,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
) -> int:
    """Count pixels darker than pure card white inside a rectangle."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if r < 235 or g < 235 or b < 235:
                count += 1
    return count


def test_rating_leaderboard_empty_and_zero_points_render_cleanly() -> None:
    """Empty /rating stays neutral everywhere and zero-point row suppresses colored stub bar."""
    empty_img = _open_rgba(render_rating_leaderboard_png({}, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 165, 880, 220) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    zero_scores = {
        "u1": {
            "name": "ИгрокБезОчковСОченьДлиннымИменемДляПроверкиКлэмпа",
            "points": 0,
            "quiz_ok": 0,
            "quiz_total": 1,
            "bet_ok": 0,
            "bet_total": 0,
            "streak": 0,
        }
    }
    zero_img = _open_rgba(render_rating_leaderboard_png(zero_scores, updated_label="05:12 МСК"))
    assert zero_img.width == 1080
    # Score track for row 1 (y ~ 155..171, x = 530..850) must have no colored stub bar when pts == 0.
    assert _count_bright_accent_pixels(zero_img, 530, 150, 850, 180) == 0


def test_futures_curves_overview_empty_and_near_zero_carry_render_cleanly() -> None:
    """Empty /curve overview stays neutral and near-zero carry KPI stays muted slate."""
    empty_img = _open_rgba(render_futures_curves_overview_png([], updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 165, 880, 220) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    flat_curve = SimpleNamespace(
        root="SI",
        title_ru="Фьючерс USD/RUB",
        points=(SimpleNamespace(contract="SiH7"), SimpleNamespace(contract="SiM7")),
        structure_label_ru="Флэт",
        implied_annual_carry_pct=0.02,
        total_curve_pct=0.01,
    )
    near_zero_img = _open_rgba(
        render_futures_curves_overview_png([flat_curve], updated_label="05:12 МСК")
    )
    assert near_zero_img.width == 1080
    # Left KPI ("Макс. кэри (годовых)") at ky0=288..ky1=402 must remain muted for abs(tc) < 0.05.
    assert _count_bright_accent_pixels(near_zero_img, 40, 288, 531, 402) == 0


def test_personal_digest_empty_and_unbroken_headline_render_cleanly() -> None:
    """Empty /digest mutes top KPIs; unbroken headline token and warning fit inside cards."""
    empty_data = SimpleNamespace(
        clock_str="",
        session_phase_ru="Выходной день",
        next_event_line="",
        pulse_score=None,
        pulse_mood="",
        breadth_line="",
        positions_summary=(),
        watch_movers=(),
        nearest_alerts=(),
        top_news=(),
        anti_tilt_warning="",
    )
    empty_img = _open_rgba(render_personal_digest_png(empty_data, updated_label=""))
    assert empty_img.size == (1080, 752)
    assert _count_bright_accent_pixels(empty_img, 40, 114, 1040, 224) == 0

    long_data = SimpleNamespace(
        clock_str="Выходной день · 2026-12-20 05:12 MSK",
        session_phase_ru="Основная сессия (MOEX TQBR дневной режим)",
        next_event_line="Очень длинная строка следующего события " * 4,
        pulse_score=50,
        pulse_mood="Нейтрально",
        breadth_line="",
        positions_summary=("SBER long 270.00 (0.00%)",),
        watch_movers=("GAZP 130.00 (+0.00%)",),
        nearest_alerts=(),
        top_news=(("NEUTRAL", "СУПЕРДЛИННОЕБЕЗПРОБЕЛОВСЛОВОДЛЯПРОВЕРКИПЕРЕПОЛНЕНИЯ" * 2),),
        anti_tilt_warning="⚠️ " + ("Высокая волатильность — снизьте объём риска и проверьте стопы! " * 3),
    )
    long_img = _open_rgba(render_personal_digest_png(long_data, updated_label="05:12 МСК"))
    assert long_img.size == (1080, 840)
    px = long_img.load()
    assert px[1028, 540][:3] == (255, 255, 255)
    # Exact 0.00% position pill stays neutral slate.
    assert _count_bright_accent_pixels(long_img, 400, 328, 503, 358) == 0


def test_rating_curves_digest_populated_and_long_badges_render_cleanly() -> None:
    """Populated /rating, /curve overview, and /digest render cleanly with long badges."""
    long_badge = "Выходной день · последний срез 2026-12-20 05:12 MSK"

    scores = {
        f"u{i}": {
            "name": f"Трейдер #{i} с длинным именем",
            "points": 100 - i * 15,
            "quiz_ok": 4,
            "quiz_total": 5,
            "bet_ok": 2,
            "bet_total": 3,
            "streak": max(0, 3 - i),
        }
        for i in range(1, 6)
    }
    assert _open_rgba(render_rating_leaderboard_png(scores, updated_label=long_badge)).width == 1080

    curves = [
        SimpleNamespace(
            root=root,
            title_ru=f"Срочная кривая {root} — длинное название инструмента",
            points=(SimpleNamespace(contract=f"{root}H7"), SimpleNamespace(contract=f"{root}U7")),
            structure_label_ru=st,
            implied_annual_carry_pct=carry,
            total_curve_pct=spread,
        )
        for root, st, carry, spread in (
            ("SI", "Контанго", 18.4, 9.2),
            ("GD", "Бэквордация", -6.5, -3.1),
            ("NG", "Флэт", 0.02, 0.01),
            ("MX", "Контанго", 14.0, 7.0),
        )
    ]
    assert _open_rgba(render_futures_curves_overview_png(curves, updated_label=long_badge)).width == 1080

    digest_data = SimpleNamespace(
        clock_str=long_badge,
        session_phase_ru="Вечерняя сессия",
        next_event_line="Открытие утренней сессии в 06:50 МСК",
        pulse_score=66,
        pulse_mood="Умеренный позитив",
        breadth_line="62% в плюсе · 38% в минусе",
        positions_summary=("SBER long 270.0 (+2.45%)", "LKOH short 6800 (-1.10%)"),
        watch_movers=("PLZL 14500 (+3.12%)", "VTBR 85.2 (+0.00%)"),
        nearest_alerts=(
            SimpleNamespace(ticker="SBER", condition_label="> 280.0", triggered=False, distance_pct=0.75),
            SimpleNamespace(ticker="GAZP", condition_label="< 125.0", triggered=True, distance_pct=0.0),
        ),
        top_news=(
            ("POSITIVE", "Сбер отчитался о росте чистой прибыли по РСБУ за ноябрь"),
            ("NEGATIVE", "Цены на нефть Brent скорректировались на фоне запасов"),
        ),
        anti_tilt_warning="Контролируйте суммарный риск портфеля перед статистикой",
    )
    assert _open_rgba(render_personal_digest_png(digest_data, updated_label=long_badge)).size == (1080, 840)
