"""Regression tests for Batch 193 (Stages 779–782) NewsHub precision & perf card zero-state polish."""

from __future__ import annotations

from datetime import date, datetime, timezone
from io import BytesIO

from PIL import Image
import pytest

from tinvest_signal_engine.adapters.channel_performance_card import (
    render_channel_performance_png,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    HorizonBucketSummary,
    SignalOutcomeObservation,
    SignalTypeSummary,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    classify_news_item,
)


def _count_bright_accent_pixels(
    img: Image.Image,
    x0: int,
    y0: int,
    x1: int,
    y1: int,
) -> int:
    """Count saturated green, red, or blue accent pixels (ignoring slate Lanczos ringing)."""
    px = img.load()
    count = 0
    for y in range(max(0, y0), min(img.height, y1)):
        for x in range(max(0, x0), min(img.width, x1)):
            r, g, b, _ = px[x, y]
            if (g - r >= 35) or (r - g >= 35) or (b - r >= 65):
                count += 1
    return count


@pytest.mark.parametrize(
    "title",
    [
        "Костин назвал факторы, помогающие российской экономике выдерживать санкции",
        "Костин: экономика России сбалансирована, а не переведена на военные рельсы",
        "Костин: доля валют недружественных стран в расчетах России снизилась до 10%",
        "Костин не видит угроз обвала целых отраслей из-за высокой ключевой ставки",
        "Глава ВТБ ожидает крайне медленного снижения ключевой ставки",
        "Костин ответил на слова журналистки Sky News о «выживании» российской экономики",
    ],
)
def test_vtbr_ceo_macro_interviews_do_not_tag_vtbr(title: str) -> None:
    """General macro interviews by VTB CEO must not falsely tag VTBR stock."""
    cluster = classify_news_item(title=title, source="VedomostiEco")
    assert "VTBR" not in cluster.tickers


@pytest.mark.parametrize(
    "title",
    [
        "ВТБ увеличил чистую прибыль по МСФО",
        "Костин пообещал рекордные дивиденды акционерам",
        "ВТБ разместил субординированные облигации",
        "Акции ВТБ выросли на 4%",
    ],
)
def test_vtbr_corporate_news_still_tags_vtbr(title: str) -> None:
    """Genuine VTB corporate news must continue to tag VTBR."""
    cluster = classify_news_item(title=title, source="Interfax")
    assert "VTBR" in cluster.tickers


def test_m_and_a_spo_captures_deals_genitive_and_restructuring() -> None:
    """M_AND_A_SPO catches genitive deals & restructuring; diplomacy noise is dropped."""
    mtss = classify_news_item(
        title="МТС проведёт заседание СД 23 декабря: в повестке — одобрение сделок, стоимость которых превышает 30 млрд рублей",
        source="SmartLab",
    )
    assert mtss.category == NewsEventCategory.M_AND_A_SPO
    assert "MTSS" in mtss.tickers
    assert mtss.impact_score >= 70

    smlt = classify_news_item(
        title="ЦБ считает важным учесть интересы владельцев облигаций при добанкротной санации «Самолета»",
        source="SmartLab",
    )
    assert smlt.category == NewsEventCategory.M_AND_A_SPO
    assert "SMLT" in smlt.tickers
    assert smlt.impact_score >= 70

    noise = classify_news_item(
        title="Пентагон назвал контакты с Россией зрелой дипломатией",
        source="Kommersant",
    )
    assert noise.category == NewsEventCategory.NOISE
    assert noise.impact_score == 0


def test_channel_performance_card_empty_report_stays_neutral() -> None:
    """Empty weekly performance report renders cleanly with zero bright accent pixels on KPI cards."""
    empty = ChannelPerformanceReport(
        period_start=date(2026, 12, 14),
        period_end=date(2026, 12, 20),
        total_evaluated=0,
        positive_count=0,
        negative_count=0,
        total_return_pct=0.0,
        avg_positive_return_pct=0.0,
        avg_negative_return_pct=0.0,
        median_realization_minutes=0.0,
        equity_curve=(),
        by_horizon=(),
        best_signal=None,
        top_signals=(),
        by_type=(),
        observations=(),
    )
    png = render_channel_performance_png(empty)
    img = Image.open(BytesIO(png)).convert("RGBA")
    assert img.width == 1080
    # Secondary 3 KPI cards sit at y=426..578 in the 1080-wide downscaled image.
    assert _count_bright_accent_pixels(img, 48, 426, 1032, 578) == 0


def test_channel_performance_card_populated_and_zero_row_renders_cleanly() -> None:
    """Populated report with 0.00% type row and 0.0% horizon bucket renders cleanly at 1080px."""
    obs_best = SignalOutcomeObservation(
        signal_id="s1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="ib_sweep_long",
        direction="long",
        detected_at=datetime(2026, 12, 17, 10, 15, tzinfo=timezone.utc),
        entry_price=270.0,
        best_return_pct=2.45,
        best_horizon_seconds=1800,
    )
    obs_flat = SignalOutcomeObservation(
        signal_id="s2",
        ticker="GAZP",
        instrument_id="GAZP_TQBR",
        signal_type="price_jump",
        direction="long",
        detected_at=datetime(2026, 12, 18, 12, 0, tzinfo=timezone.utc),
        entry_price=130.0,
        best_return_pct=0.0,
        best_horizon_seconds=300,
    )
    report = ChannelPerformanceReport(
        period_start=date(2026, 12, 14),
        period_end=date(2026, 12, 20),
        total_evaluated=2,
        positive_count=1,
        negative_count=1,
        total_return_pct=2.45,
        avg_positive_return_pct=2.45,
        avg_negative_return_pct=0.0,
        median_realization_minutes=17.5,
        equity_curve=(0.0, 2.45, 2.45),
        by_horizon=(
            HorizonBucketSummary(300, "5 мин", 1, 0, 0.0, 0.0),
            HorizonBucketSummary(1800, "30 мин", 1, 1, 2.45, 2.45),
        ),
        best_signal=obs_best,
        top_signals=(obs_best, obs_flat),
        by_type=(
            SignalTypeSummary("Снятие стопов снизу", 1, 1, 2.45, 2.45, "SBER"),
            SignalTypeSummary("Импульс цены", 1, 0, 0.0, 0.0, "GAZP"),
        ),
        observations=(obs_best, obs_flat),
    )
    png = render_channel_performance_png(report)
    img = Image.open(BytesIO(png)).convert("RGBA")
    assert img.width == 1080
    assert img.height > 900
