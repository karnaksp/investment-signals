"""Batch 93 tests (Stages 379-382): news alias/prefix hardening, calendar rollover, and cluster direction normalization."""

from __future__ import annotations

from datetime import date, datetime, timedelta, timezone
from unittest.mock import patch

from tinvest_signal_engine.adapters.moex_calendar import (
    MoexCalendarAdapter,
    _quarterly_forts_expiration_date,
)
from tinvest_signal_engine.domain.news_intelligence import (
    build_deterministic_signal_analysis,
    is_news_relevant_deterministic,
)
from tinvest_signal_engine.domain.signal_clustering import SignalClusterTracker
from tinvest_signal_engine.domain.signal_llm import LlmSignalContext


# ---------------------------------------------------------------------------
# Stage 379: news_intelligence prefix collisions, aliases, zero-safe fallback
# ---------------------------------------------------------------------------


def test_news_relevance_no_false_prefix_collisions_and_expanded_aliases() -> None:
    silver_news = "Цены на серебро на COMEX выросли на 3% за сессию"
    eur_news = "Курс евро к рублю вырос на фоне спроса импортеров"
    usd_news = "Курс доллара USD/RUB подскочил на валютном рынке на 2%"
    brent_news = "Нефть Brent растет на 4% после решения ОПЕК+ сократить добычу"
    sibn_news = "Газпром нефть увеличила дивиденды и чистую прибыль по МСФО"
    x5_news = "X5 Group отчиталась о росте выручки по МСФО на 18%"
    hh_news = "HeadHunter объявила дивиденды за 2026 год по итогам совета директоров"
    gold_news = "Золото на COMEX обновило исторический максимум на спросе фондов"
    sber_news = "Сбербанк отчитался о рекордной чистой прибыли по РСБУ"
    mtlr_news = "Мечел сократил чистый убыток по МСФО в четвертом квартале"

    # False prefix collisions MUST be rejected
    assert is_news_relevant_deterministic("SVCB", silver_news) is False
    assert is_news_relevant_deterministic("EUTR", eur_news) is False
    assert is_news_relevant_deterministic("SIBN", usd_news) is False

    # Aliases, perpetuals, FORTS, prefs, and newly added equities MUST match
    assert is_news_relevant_deterministic("SIBN", sibn_news) is True
    assert is_news_relevant_deterministic("BMF7", brent_news) is True
    assert is_news_relevant_deterministic("FIVE", x5_news) is True
    assert is_news_relevant_deterministic("HHRU", hh_news) is True
    assert is_news_relevant_deterministic("GLDRUBF", gold_news) is True
    assert is_news_relevant_deterministic("SBERP", sber_news) is True
    assert is_news_relevant_deterministic("MTLR", mtlr_news) is True
    assert is_news_relevant_deterministic("MTLRP", mtlr_news) is True


def test_deterministic_fallback_zero_safe_formatting() -> None:
    ctx = LlmSignalContext(
        ticker="SBER",
        signal_type="liquidity_sweep_low",
        headline_ru="Снятие стопов",
        trade_direction="long",
        price_change_pct=-0.001,
        volume_ratio=2.1,
        signed_delta_lots=-0.1,
        orderbook_imbalance=-0.001,
        news_items=(),
    )
    res = build_deterministic_signal_analysis(ctx)
    assert res.orderflow_interpretation is not None
    assert "-0.00%" not in res.orderflow_interpretation
    assert "импульс 0.00%" in res.orderflow_interpretation
    assert "дельта 0" in res.orderflow_interpretation
    assert "дельта -0" not in res.orderflow_interpretation
    assert "OBI 0.00" in res.orderflow_interpretation
    assert "OBI -0.00" not in res.orderflow_interpretation


# ---------------------------------------------------------------------------
# Stage 380: moex_calendar midnight rollover & holiday-safe quarterly expiry
# ---------------------------------------------------------------------------


def test_moex_calendar_cache_invalidates_at_msk_midnight() -> None:
    adapter = MoexCalendarAdapter(cache_ttl_seconds=21_600.0)
    try:
        # 2026-12-27 23:55 MSK = 2026-12-27 20:55 UTC
        before_mid = datetime(2026, 12, 27, 20, 55, tzinfo=timezone.utc)
        ev1 = adapter.fetch_events(at=before_mid)
        assert any(e.event_date == "2026-12-28" for e in ev1)
        assert adapter._cached_day == date(2026, 12, 27)

        # 2026-12-28 00:05 MSK = 2026-12-27 21:05 UTC (only 10m later, inside 6h TTL!)
        after_mid = datetime(2026, 12, 27, 21, 5, tzinfo=timezone.utc)
        ev2 = adapter.fetch_events(at=after_mid)
        assert adapter._cached_day == date(2026, 12, 28)
        assert all(e.event_date >= "2026-12-28" for e in ev2)
    finally:
        adapter.close()


def test_moex_calendar_new_year_2026_2027_and_holiday_expiration_shift() -> None:
    adapter = MoexCalendarAdapter(cache_ttl_seconds=0.0)
    try:
        at = datetime(2026, 12, 25, 9, 0, tzinfo=timezone.utc)
        evs = adapter.fetch_events(at=at)
        by_date = {(e.event_date, e.category): e for e in evs}
        assert ("2026-12-28", "TAX") in by_date
        assert ("2027-01-01", "HOLIDAY") in by_date
        assert ("2027-01-02", "HOLIDAY") in by_date
        assert ("2027-01-07", "HOLIDAY") in by_date
        assert ("2027-01-04", "EXPIRATION") in by_date or ("2027-01-05", "EXPIRATION") in by_date
        # No OFZ/Rosstat on New Year holidays
        assert not any(
            e.event_date in {"2027-01-01", "2027-01-02", "2027-01-07"}
            and e.category in {"MACRO", "ROSSTAT"}
            for e in evs
        )
    finally:
        adapter.close()

    # If 3rd Thursday of Dec 2026 (2026-12-17) were a MOEX holiday, shift to Fri 2026-12-18
    with patch(
        "tinvest_signal_engine.adapters.moex_calendar.MOEX_HOLIDAY_DATES",
        {date(2026, 12, 17): "Test holiday"},
    ):
        assert _quarterly_forts_expiration_date(2026, 12) == date(2026, 12, 18)


# ---------------------------------------------------------------------------
# Stage 381: SignalClusterTracker direction normalization
# ---------------------------------------------------------------------------


def test_signal_cluster_tracker_normalizes_directions() -> None:
    tracker = SignalClusterTracker(window_seconds=60.0)
    t0 = datetime(2026, 12, 19, 10, 0, tzinfo=timezone.utc)

    assert tracker.observe(ticker="GDH7", direction="вверх", at=t0) is None
    ann_long = tracker.observe(ticker="PLZL", direction="liquidity_sweep_low", at=t0 + timedelta(seconds=15))
    assert ann_long is not None
    assert ann_long.leader_ticker == "GDH7"
    assert ann_long.group_label_ru == "драгметаллы"

    # Opposite direction does NOT cluster with long
    assert tracker.observe(ticker="SVZ6", direction="short", at=t0 + timedelta(seconds=20)) is None

    # Short variants cluster together under oil_gas
    assert tracker.observe(ticker="BMF7", direction="price_impulse_short", at=t0) is None
    ann_short = tracker.observe(ticker="ROSN", direction="down", at=t0 + timedelta(seconds=25))
    assert ann_short is not None
    assert ann_short.leader_ticker == "BMF7"
    assert ann_short.group_label_ru == "нефтегаз"
