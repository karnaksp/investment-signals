"""Batch 144 regression tests: MGNT/earthquake guard, inflected MOEX/NG/IMOEX stems, rate-hike & default-cure sentiment."""

from __future__ import annotations

from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    classify_news_item,
    match_tickers,
)


def test_earthquake_magnitude_is_noise_and_not_mgnt() -> None:
    cluster = classify_news_item(
        title="Землетрясение магнитудой 5,5 произошло на востоке Турции",
        summary="Землетрясение магнитудой 5,5 балла зафиксировано в восточной части Турции",
    )
    assert cluster.category == NewsEventCategory.NOISE
    assert cluster.tickers == ()
    assert cluster.impact_score == 0
    assert match_tickers("магнитудой 5,5 магнитный поток") == ()


def test_real_magnit_still_matches_mgnt() -> None:
    c1 = classify_news_item(title="Акции «Магнита» выросли на 2% после отчета")
    assert "MGNT" in c1.tickers
    assert c1.category != NewsEventCategory.NOISE

    c2 = classify_news_item(title="Магнит отчитался по МСФО за полугодие")
    assert "MGNT" in c2.tickers
    assert c2.category != NewsEventCategory.NOISE


def test_inflected_multiword_entity_stems_moex_ng_imoex() -> None:
    c_moex = classify_news_item(
        title="Московская биржа запустила собственный MCP-коннектор для ИИ-агентов"
    )
    assert "MOEX" in c_moex.tickers

    c_ng = classify_news_item(title="Цены на природный газ в Европе выросли на 4%")
    assert "NG" in c_ng.tickers

    c_imoex = classify_news_item(title="Российские акции завершают неделю в плюсе")
    assert "IMOEX" in c_imoex.tickers


def test_ecb_rate_hike_is_negative_and_default_cures_are_positive() -> None:
    c_ecb = classify_news_item(
        title="ЕЦБ снова повысил основные процентные ставки на 25 базисных пунктов"
    )
    assert c_ecb.sentiment == "NEGATIVE"

    c_relief = classify_news_item(
        title="В России нет пиковых уровней дефолтов по облигациям, они вернулись к средним значениям, заявила глава ЦБ"
    )
    assert c_relief.sentiment == "POSITIVE"

    c_repay = classify_news_item(
        title="Реиннольц полностью погасил выпуск облигаций серии 001Р-02 после техдефолта 8 декабря"
    )
    assert c_repay.sentiment == "POSITIVE"

    c_coupon = classify_news_item(
        title="ЛКХ выплатил просроченный купон на 1,2 млн руб. по облигациям БО-02 после дефолта"
    )
    assert c_coupon.sentiment == "POSITIVE"
