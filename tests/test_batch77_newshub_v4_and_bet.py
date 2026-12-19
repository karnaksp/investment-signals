"""Unit tests for Batch 77 (Stages 315-318): NewsHub Precision v4 & front-month /bet auto-pick."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.domain.futures_expiration import filter_front_month_forts_prices
from tinvest_signal_engine.domain.news_intelligence import (
    NewsEventCategory,
    classify_news_item,
)


def test_routine_cbr_fx_fixing_is_neutral_and_demoted() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    fx_fix = classify_news_item(
        title="ЦБ повысил официальный курс доллара на 19 декабря до 83,4458 рубля",
        source="Finam",
        published_at=now,
    )
    lukoil = classify_news_item(
        title="Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года",
        summary="OFAC США продлил лицензию на сделки в рамках санкционных ограничений.",
        source="Interfax",
        published_at=now,
    )
    assert fx_fix.category == NewsEventCategory.CBR_RATE_FX
    assert fx_fix.sentiment == "NEUTRAL"
    assert fx_fix.impact_score <= 65
    assert fx_fix.impact_score < lukoil.impact_score
    assert lukoil.impact_score >= 85


def test_off_moex_crypto_sanctions_downgraded() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    crypto = classify_news_item(
        title="Binance прекратила операции с KuCoin и другими криптосервисами, попавшими под санкции",
        source="Prime",
        published_at=now,
    )
    assert crypto.category == NewsEventCategory.GENERAL_MARKET
    assert crypto.sentiment == "NEUTRAL"
    assert crypto.impact_score <= 45


def test_hawkish_cbr_forecast_is_negative() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    hawk = classify_news_item(
        title="Набиуллина предупредила, что в феврале вероятно повышение прогноза ЦБ по ставке",
        source="Interfax",
        published_at=now,
    )
    assert hawk.category == NewsEventCategory.CBR_RATE_FX
    assert hawk.sentiment == "NEGATIVE"


def test_bet_auto_pick_excludes_far_month_forts() -> None:
    prices = {
        "SIU7_SPBFUT": {"last": 87900.0, "change_pct": -3.11},
        "SIH7_SPBFUT": {"last": 85032.5, "change_pct": 0.07},
        "SGZH_TQBR": {"last": 1.25, "change_pct": -2.86},
    }
    active = filter_front_month_forts_prices(prices)
    movers = sorted(
        active.items(),
        key=lambda kv: abs(float(kv[1].get("change_pct") or 0.0)),
        reverse=True,
    )
    assert movers[0][0].split("_")[0] == "SGZH"
    assert "SIU7_SPBFUT" not in active
