"""Tests for Phase 3: specialized intraday checkpoints, calendar guard, and Tier-1/2 news hygiene."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.application.breaking_news_alerts import (
    select_breaking_news_alerts,
)
from tinvest_signal_engine.domain.calendar_guard import evaluate_calendar_guard
from tinvest_signal_engine.domain.intraday_checkpoints import (
    evaluate_post_open_checkpoint,
    evaluate_pre_us_checkpoint,
)
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    has_tier1_source,
    is_digest_or_reprint,
    merge_news_clusters,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile


def _snap(
    *,
    imoex_chg: float | None = 0.1,
    rub_chg: float | None = 0.1,
    flags: tuple[str, ...] = (),
) -> MarketRegimeSnapshot:
    return MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 20, 7, 15, tzinfo=UTC),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.RANGE,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=imoex_chg,
        rub_change_pct=rub_chg,
        calendar_flags=flags,
        trading_guidance_ru="тест",
    )


def test_post_open_and_pre_us_checkpoints_silent_when_quiet() -> None:
    q_snap = _snap(imoex_chg=0.2, rub_chg=0.1, flags=())
    assert evaluate_post_open_checkpoint(q_snap, global_quotes=(), moex_prices={}) is None
    assert evaluate_pre_us_checkpoint(q_snap, global_quotes=(), calendar_events=(), today_date_iso="2026-12-20") is None

    # Strong opening gap with narrow breadth -> GAP_FILL_RISK
    gap_snap = _snap(imoex_chg=1.1, rub_chg=0.1)
    prices_narrow = {f"EQ{i}_TQBR": {"change_pct": 0.4 if i < 3 else -0.3} for i in range(10)}
    cp_gap = evaluate_post_open_checkpoint(gap_snap, moex_prices=prices_narrow)
    assert cp_gap is not None
    assert cp_gap.classification == "GAP_FILL_RISK"

    # Strong opening gap with broad participation -> TREND_DAY_OPEN
    prices_broad = {f"EQ{i}_TQBR": {"change_pct": 0.8 if i < 8 else -0.2} for i in range(10)}
    cp_trend = evaluate_post_open_checkpoint(gap_snap, moex_prices=prices_broad)
    assert cp_trend is not None
    assert cp_trend.classification == "TREND_DAY_OPEN"

    # Pre-US macro event triggers PRE_US_MACRO
    evs = (
        CalendarEvent(
            event_date="2026-12-23",
            time_msk="19:00",
            category="ROSSTAT",
            title_ru="Недельная инфляция (Росстат)",
            importance="HIGH",
        ),
    )
    q = (GlobalQuote(symbol="BZ=F", label_ru="Brent", price=75.0, change_pct=2.1, source="test"),)
    cp_us = evaluate_pre_us_checkpoint(q_snap, global_quotes=q, calendar_events=evs, today_date_iso="2026-12-23")
    assert cp_us is not None
    assert cp_us.classification == "PRE_US_MACRO"


def test_calendar_guard_windows_and_corporate_events() -> None:
    # Wednesday 18:55 MSK == 15:55 UTC
    wed_utc = datetime(2026, 12, 23, 15, 55, tzinfo=UTC)
    g_ros = evaluate_calendar_guard(ticker="SBER", now_utc=wed_utc, calendar_flags=("ROSSTAT_INFLATION_WED",))
    assert g_ros.is_guarded is True
    assert g_ros.notional_multiplier == 1.5
    assert "ROSSTAT_WINDOW" in g_ros.flags

    # CBR decision 13:25 MSK == 10:25 UTC
    cbr_utc = datetime(2026, 12, 25, 10, 25, tzinfo=UTC)
    g_cbr = evaluate_calendar_guard(ticker="MXH7", now_utc=cbr_utc, calendar_flags=("CBR_RATE_DAY",))
    assert g_cbr.is_guarded is True
    assert g_cbr.notional_multiplier == 1.5
    assert "CBR_WINDOW" in g_cbr.flags

    # Dividend cutoff event for SBER
    ev = CalendarEvent(
        event_date="2026-12-25",
        time_msk="",
        category="DIVIDEND",
        title_ru="SBER: закрытие реестра под дивиденды",
        importance="HIGH",
    )
    g_div = evaluate_calendar_guard(ticker="SBER", now_utc=datetime(2026, 12, 25, 8, 0, tzinfo=UTC), events=(ev,))
    assert g_div.is_guarded is True
    assert "DIVIDEND_CUTOFF" in g_div.flags


def test_news_tier_gate_and_origin_timestamp_preservation() -> None:
    now = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    older = now - timedelta(hours=5)
    assert has_tier1_source(("Interfax",)) is True
    assert has_tier1_source(("Finam", "SmartLab")) is False
    assert is_digest_or_reprint("ЦБ повысил прогноз", "Напомним, ранее сообщалось о решении.") is True

    # Merge preserves earliest origin_published_at so reprints never reset freshness
    c_old = NewsCluster("c1", "Новость", "", older, NewsEventCategory.SANCTIONS_GEO, "NEGATIVE", 88, ("SBER",), ("Interfax",))
    c_new = NewsCluster("c1", "Новость (подробнее)", "", now, NewsEventCategory.SANCTIONS_GEO, "NEGATIVE", 88, ("SBER",), ("Finam",))
    merged = merge_news_clusters(c_old, c_new)
    assert merged.published_at == older

    # First-source policy: Tier-2 solo with high impact & fresh move is admitted to the binary LLM gate
    t2_solo = NewsCluster("t2", "Экстренная новость по Сберу", "", now - timedelta(minutes=10), NewsEventCategory.EARNINGS_RSBU_IFRS, "POSITIVE", 90, ("SBER",), ("Finam",))
    res_t2 = select_breaking_news_alerts(
        [t2_solo],
        moex_prices={"SBER_TQBR": {"change_5m_pct": 1.2}},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
        flow_anomalies=[{"ticker": "SBER", "kind": "SILENT_MOVE", "move_pct": 1.1, "detected_at": now.isoformat()}],
    )
    assert len(res_t2) == 1
    assert "Аномальный ход SBER" in res_t2[0].flow_note

    # Hashtag-only stub, 3-word stub, clickbait blog, and retrospective recaps are rejected at 0-token prefilter
    stub = NewsCluster("t_stub", "🛢 🇪🇺 #газ #европа", "", now - timedelta(minutes=5), NewsEventCategory.OPEC_ENERGY, "NEUTRAL", 80, ("GAZP",), ("TG_MarketTwits",))
    stub3 = NewsCluster("t_stub3", "🔎Аэрофлот Отчет МСФО", "", now - timedelta(minutes=5), NewsEventCategory.EARNINGS_RSBU_IFRS, "NEUTRAL", 85, ("AFLT",), ("TG_NewSmartLab",))
    clickbait = NewsCluster("t_cb", "Should You Buy Ether While It's Down 70%? The Answer Might Surprise You.", "", now - timedelta(minutes=5), NewsEventCategory.CRYPTO, "NEUTRAL", 80, ("ETH",), ("Yahoo_US_Equities",), url="https://www.fool.com/investing/2026/12/24/should-you-buy-ether/")
    retro = NewsCluster("t_retro", "Новый лидер Ирана: итоги марта 2026-го", "Чем запомнился март 2026", now - timedelta(minutes=5), NewsEventCategory.OPEC_ENERGY, "NEUTRAL", 85, ("BR",), ("RBC",), url="https://www.rbc.ru/radio/24/12/2026/123")
    res_noise = select_breaking_news_alerts(
        [stub, stub3, clickbait, retro],
        moex_prices={},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
    )
    assert res_noise == ()

    # Tier-1 fresh corroborated passes cleanly
    t1_ok = NewsCluster("t1", "ЦБ обновил прогноз по инфляции и ставке", "", now - timedelta(minutes=10), NewsEventCategory.CBR_RATE_FX, "NEGATIVE", 90, ("IMOEX",), ("CBR", "Interfax"))
    res_t1 = select_breaking_news_alerts(
        [t1_ok],
        moex_prices={},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
    )
    assert len(res_t1) == 1

    # Cross-source 6h dedup catches spaced numbers ("48 000" vs "48 тысяч") and unicode dot ("Mt․Gox" vs "Mt. Gox")
    from tinvest_signal_engine.application.breaking_news_alerts import (
        is_duplicate_of_recent_breaking,
    )

    btc_first = {
        "cluster_id": "btc1",
        "title": "⬇️ ✴️ #BTC < $48 000",
        "headline_ru": "Биткоин упал ниже $48 000",
        "tickers": ["BTC"],
        "category": str(NewsEventCategory.CRYPTO),
        "ts": (now - timedelta(minutes=85)).timestamp(),
    }
    btc_second = NewsCluster(
        "btc2",
        "Стоимость биткоина опустилась ниже 48 тысяч долларов",
        "",
        now - timedelta(minutes=2),
        NewsEventCategory.CRYPTO,
        "NEGATIVE",
        85,
        ("BTC",),
        ("Prime", "RIA"),
    )
    assert is_duplicate_of_recent_breaking(btc_second, [btc_first], now=now) is True

    mtgox_first = {
        "cluster_id": "mg1",
        "title": "✅ С кошельков обанкротившейся биржи Mt\u2024Gox впервые за полгода перевели 34,358 BTC",
        "tickers": ["BTC", "CRYPTO"],
        "category": str(NewsEventCategory.CRYPTO),
        "ts": (now - timedelta(minutes=130)).timestamp(),
    }
    mtgox_second = NewsCluster(
        "mg2",
        "Mt. Gox перевела биткоины на $1,66 млрд после полугода бездействия",
        "",
        now - timedelta(minutes=2),
        NewsEventCategory.CRYPTO,
        "NEGATIVE",
        82,
        ("BTC",),
        ("ForkLog",),
    )
    assert is_duplicate_of_recent_breaking(mtgox_second, [mtgox_first], now=now) is True
