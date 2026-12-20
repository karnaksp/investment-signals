"""Regression tests for Batch 190 (Stages 767–770) /alerts, /notes, and /news card polish."""

from __future__ import annotations

from datetime import datetime, timezone
from io import BytesIO
from types import SimpleNamespace

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    render_alerts_board_png,
    render_news_board_png,
    render_notes_board_png,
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


def test_alerts_board_empty_and_missing_quote_render_cleanly() -> None:
    """Empty /alerts stays neutral everywhere and missing-quote row uses neutral status pill."""
    empty_img = _open_rgba(
        render_alerts_board_png([], moex_prices={}, moex_levels={}, updated_label="обновл.")
    )
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 165, 880, 220) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    missing_alert = SimpleNamespace(
        alert_id="ALERTSUPERLONGID1234567890",
        ticker="SUPERLONGTICKERNAME",
        condition="gt",
        target_price=300.0,
    )
    miss_img = _open_rgba(
        render_alerts_board_png(
            [missing_alert],
            moex_prices={},
            moex_levels={},
            updated_label="05:25 МСК",
        )
    )
    assert miss_img.width == 1080
    # Right status pill ("—") stays neutral slate when quote/level are missing.
    assert _count_bright_accent_pixels(miss_img, 880, 130, 1012, 200) == 0


def test_notes_board_empty_and_zero_change_quote_render_cleanly() -> None:
    """Empty /notes stays neutral everywhere and zero-change quote pill stays muted slate."""
    empty_img = _open_rgba(render_notes_board_png([], moex_prices={}, updated_label="обновл."))
    assert empty_img.width == 1080
    assert _count_non_white_pixels(empty_img, 200, 160, 880, 215) > 120
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    zero_note = SimpleNamespace(
        note_id="VERY_LONG_NOTE_ID_99",
        created_at_msk="20.12.2026 05:25 МСК · очень длинная метка времени заметки",
        text="SBER наблюдение за уровнем 270.00 с очень длинным описанием торгового сценария " * 2,
    )
    zero_img = _open_rgba(
        render_notes_board_png(
            [zero_note],
            moex_prices={"SBER_TQBR": {"last": 270.0, "change_pct": 0.0}},
            updated_label="05:25 МСК",
        )
    )
    assert zero_img.width == 1080
    # Right quote pill for 0.00% change stays neutral slate.
    assert _count_bright_accent_pixels(zero_img, 850, 130, 1012, 200) == 0


def test_news_board_empty_and_unbroken_headline_render_cleanly() -> None:
    """Empty /news mutes sentiment pill & KPIs; unbroken headline clamps cleanly inside card."""
    empty_img = _open_rgba(
        render_news_board_png(
            [],
            ticker_filter="SBER",
            total_scanned=0,
            pos_count=0,
            neu_count=0,
            neg_count=0,
            sources_count=9,
            updated_label="05:25 МСК",
        )
    )
    assert empty_img.width == 1080
    assert _count_bright_accent_pixels(empty_img, 0, 0, empty_img.width, empty_img.height) == 0

    unbroken_cluster = SimpleNamespace(
        title="СУПЕРДЛИННЫЙНЕРАЗРЫВНЫЙТОКЕНЗАГОЛОВКА" * 3,
        sentiment="NEUTRAL",
        impact_score=50,
        category="GENERAL_MARKET",
        tickers=("SBER",),
        sources=("Interfax",),
        published_at=datetime(2026, 12, 20, 2, 20, tzinfo=timezone.utc),
    )
    unbroken_img = _open_rgba(
        render_news_board_png(
            [unbroken_cluster],
            ticker_filter="",
            total_scanned=1,
            pos_count=0,
            neu_count=1,
            neg_count=0,
            sources_count=9,
            updated_label="05:25 МСК",
        )
    )
    assert unbroken_img.width == 1080
    px = unbroken_img.load()
    assert px[1028, 165][:3] == (255, 255, 255)


def test_alerts_notes_news_populated_and_long_badges_render_cleanly() -> None:
    """Populated /alerts, /notes, and /news render cleanly with long badges."""
    long_badge = "Выходной день · последний срез 2026-12-20 05:25 MSK"

    alerts = [
        SimpleNamespace(alert_id="1", ticker="SBER", condition="gt", target_price=270.0),
        SimpleNamespace(alert_id="2", ticker="GAZP", condition="lt", target_price=129.0),
        SimpleNamespace(alert_id="3", ticker="LKOH", condition="pdh", target_price=None),
        SimpleNamespace(alert_id="4", ticker="VTBR", condition="pdl", target_price=None),
    ]
    prices = {
        "SBER_TQBR": {"last": 271.5, "change_pct": 1.25},
        "GAZP_TQBR": {"last": 130.0, "change_pct": -0.80},
        "LKOH_TQBR": {"last": 6800.0, "change_pct": 0.0},
        "VTBR_TQBR": {"last": 85.0, "change_pct": 2.4},
    }
    levels = {
        "LKOH_TQBR": {"pdh": 7100.0, "pdl": 6650.0},
        "VTBR_TQBR": {"pdh": 88.0, "pdl": 81.0},
    }
    assert (
        _open_rgba(
            render_alerts_board_png(
                alerts,
                moex_prices=prices,
                moex_levels=levels,
                updated_label=long_badge,
            )
        ).width
        == 1080
    )

    notes = [
        SimpleNamespace(note_id="1", created_at_msk="20.12 05:10", text="SBER отскок от поддержки"),
        SimpleNamespace(note_id="2", created_at_msk="20.12 05:12", text="GAZP слабая динамика"),
        SimpleNamespace(note_id="3", created_at_msk="20.12 05:15", text="LKOH тест уровня без роста"),
        SimpleNamespace(note_id="4", created_at_msk="20.12 05:20", text="Общая заметка по рынку"),
    ]
    assert (
        _open_rgba(
            render_notes_board_png(notes, moex_prices=prices, updated_label=long_badge)
        ).width
        == 1080
    )

    now_utc = datetime(2026, 12, 20, 2, 25, tzinfo=timezone.utc)
    clusters = [
        SimpleNamespace(
            title="Сбер опубликовал сильную отчётность по РСБУ // прибыль выросла",
            sentiment="POSITIVE",
            impact_score=85,
            category="EARNINGS_RSBU_IFRS",
            tickers=("SBER", "SBERP"),
            sources=("Interfax", "RBC"),
            published_at=now_utc,
        ),
        SimpleNamespace(
            title="Нефть Brent откатилась на фоне роста запасов США",
            sentiment="NEGATIVE",
            impact_score=70,
            category="OPEC_ENERGY",
            tickers=("LKOH", "ROSN", "NVTK"),
            sources=("Kommersant",),
            published_at=now_utc,
        ),
        SimpleNamespace(
            title="Смешанный фон перед заседанием по ставке ЦБ РФ",
            sentiment="MIXED",
            impact_score=65,
            category="CBR_RATE_FX",
            tickers=("IMOEX",),
            sources=("TASS",),
            published_at=now_utc,
        ),
        SimpleNamespace(
            title="Нейтральный обзор рынка облигаций и ОФЗ на неделю",
            sentiment="NEUTRAL",
            impact_score=40,
            category="UNKNOWN_CUSTOM_CAT",
            tickers=("RGBI",),
            sources=(),
            published_at=None,
        ),
    ]
    assert (
        _open_rgba(
            render_news_board_png(
                clusters,
                ticker_filter="",
                total_scanned=67,
                pos_count=12,
                neu_count=41,
                neg_count=14,
                sources_count=9,
                updated_label=long_badge,
            )
        ).width
        == 1080
    )
