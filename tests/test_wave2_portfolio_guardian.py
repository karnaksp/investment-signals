"""Unit tests for Wave 2: Portfolio RiskMap, FIFO Broker Trade Audit, and Guardian DMs."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta

from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerAccountInfo,
    BrokerPortfolioSnapshot,
    BrokerPosition,
)
from tinvest_signal_engine.domain.broker_trade_audit import (
    BrokerExecutedFill,
    build_weekly_broker_audit,
    format_broker_trade_audit_html,
    reconstruct_closed_trades_fifo,
)
from tinvest_signal_engine.domain.market_regime import CalendarEvent, GlobalQuote
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.portfolio_guardian import (
    build_personal_morning_briefing_html,
    build_personal_news_dm_html,
    build_personal_signal_dm_html,
    find_portfolio_upcoming_events,
    position_matches_ticker,
)
from tinvest_signal_engine.domain.portfolio_riskmap import (
    compute_portfolio_riskmap,
    format_portfolio_riskmap_html,
)


def _sample_snapshot() -> BrokerPortfolioSnapshot:
    return BrokerPortfolioSnapshot(
        user_id="123",
        accounts=(BrokerAccountInfo("acc1", "Main", "BROKER", "ACCOUNT_STATUS_OPEN", "ACCOUNT_ACCESS_LEVEL_READ_ONLY"),),
        positions=(
            BrokerPosition("acc1", "Main", "f1", "u1", "LKOH", "Лукойл", "share", "long", 10, 6800.0, 7000.0, 2000.0, 2.94, 70000.0),
            BrokerPosition("acc1", "Main", "f2", "u2", "ROSN", "Роснефть", "share", "long", 100, 500.0, 510.0, 1000.0, 2.0, 51000.0),
            BrokerPosition("acc1", "Main", "f3", "u3", "SBER", "Сбербанк", "share", "long", 100, 270.0, 272.0, 200.0, 0.74, 27200.0),
        ),
        total_value_rub=100_000.0,
        cash_rub=0.0,
        expected_yield_rub=3200.0,
        synced_at="2026-12-20T12:00:00+00:00",
    )


def test_portfolio_riskmap_detects_hidden_oil_fx_concentration_and_leverage() -> None:
    snap = _sample_snapshot()
    rm = compute_portfolio_riskmap(snap)
    assert rm is not None
    assert rm.leverage_ratio > 1.4
    assert rm.estimated_overnight_carry_rub > 0
    assert rm.factors[0].label == "Нефть и слабый рубль"
    assert rm.factors[0].share_pct > 75.0
    assert "концентрация" in rm.warning_ru.lower()
    html_out = format_portfolio_riskmap_html(rm)
    assert "Нефть и слабый рубль" in html_out
    assert "Укрепление рубля +2%" in html_out


def test_fifo_broker_trade_audit_and_signal_alignment() -> None:
    t0 = datetime(2026, 12, 18, 7, 30, tzinfo=UTC)  # 10:30 MSK
    fills = (
        BrokerExecutedFill("SBER", "buy", 10, 270.0, 1.0, t0),
        BrokerExecutedFill("SBER", "sell", 10, 275.0, 1.0, t0 + timedelta(minutes=30)),
        BrokerExecutedFill("GAZP", "sell", 10, 130.0, 1.0, t0 + timedelta(hours=10)),  # 20:30 MSK
        BrokerExecutedFill("GAZP", "buy", 10, 132.0, 1.0, t0 + timedelta(hours=11)),
    )
    sigs = (
        {"ticker": "SBER", "direction": "long", "opened_at": t0 - timedelta(minutes=10)},
        {"ticker": "GAZP", "direction": "long", "opened_at": t0 + timedelta(hours=9, minutes=50)},
    )
    trades = reconstruct_closed_trades_fifo(fills, recent_signals=sigs)
    assert len(trades) == 2
    assert trades[0].ticker == "SBER"
    assert trades[0].net_pnl_rub == 48.0
    assert trades[0].signal_alignment == "WITH_SIGNAL"
    assert trades[0].msk_hour == 10
    assert trades[1].ticker == "GAZP"
    assert trades[1].net_pnl_rub == -22.0
    assert trades[1].signal_alignment == "AGAINST_SIGNAL"
    audit = build_weekly_broker_audit(trades, days=7)
    assert audit.with_signal.count == 1
    assert audit.against_signal.count == 1
    html_out = format_broker_trade_audit_html(audit)
    assert "По сигналам" in html_out
    assert "Против сигналов" in html_out


def test_portfolio_guardian_matching_events_and_briefing() -> None:
    assert position_matches_ticker("LKOH", "LKZ6") is True
    assert position_matches_ticker("SBER", "SBERP") is True
    assert position_matches_ticker("SBER", "GAZP") is False

    snap = _sample_snapshot()
    sig_dm = build_personal_signal_dm_html(
        position=snap.positions[0],
        signal_ticker="LKOH",
        signal_headline_ru="Снятие стопов сверху",
        signal_direction="short",
        current_price=7000.0,
    )
    assert "ПРОТИВ вашей лонг-позиции" in sig_dm

    news = NewsCluster(
        cluster_id="n1",
        title="Лукойл объявил промежуточные дивиденды",
        summary="",
        published_at=datetime(2026, 12, 20, 6, 0, tzinfo=UTC),
        category=NewsEventCategory.DIVIDENDS,
        sentiment="POSITIVE",
        impact_score=85,
        tickers=("LKOH",),
        sources=("Interfax",),
    )
    assert "Лукойл" in build_personal_news_dm_html(position=snap.positions[0], cluster=news)

    events = (
        CalendarEvent(event_date="2026-12-22", time_msk="", category="DIVIDEND", ticker="LKOH", title_ru="Дивотсечка LKOH", importance="HIGH"),
    )
    upcoming = find_portfolio_upcoming_events(snap.positions, events, today_msk=date(2026, 12, 20), horizon_days=3)
    assert len(upcoming) == 1
    assert "LKOH" in upcoming[0]

    brief = build_personal_morning_briefing_html(
        user_name="Dmitry",
        snapshot=snap,
        global_quotes=(GlobalQuote("BZ=F", "Brent", 85.0, 1.4, "USD", "yahoo", datetime.now(tz=UTC)),),
        overnight_news=(news,),
        upcoming_events=upcoming,
        trading_date_str="2026-12-20",
    )
    assert "Brent +1.40%" in brief
    assert "Дивотсечка LKOH" in brief
    assert "Лукойл объявил промежуточные дивиденды" in brief
