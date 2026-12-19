"""Unit tests for Stage 3 trader profile and Stage 4 key levels / parity / breaking news."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.application.breaking_news_alerts import select_breaking_news_alerts
from tinvest_signal_engine.domain.key_levels import (
    compute_global_moex_parity,
    format_key_levels_html,
    format_metals_parity_html,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.news_intelligence import NewsCluster, NewsEventCategory
from tinvest_signal_engine.domain.trader_profile import (
    ManualPosition,
    TraderProfile,
    apply_pos_command,
    apply_risk_command,
    apply_watch_command,
    format_portfolio_context_for_copilot,
    match_trader_context_badge,
)


def test_trader_profile_watch_risk_pos_and_risk_ping() -> None:
    prof = TraderProfile()
    prof, msg = apply_watch_command(prof, "sber plzl gd")
    assert prof.watchlist == ("SBER", "PLZL", "GD")
    assert "SBER" in msg

    prof, msg_r = apply_risk_command(prof, "10000")
    assert prof.risk_rub == 10000.0
    assert "10 000" in msg_r

    prices = {"PLZL_TQBR": {"last": 14800.0, "change_pct": 2.0}}
    prof, _ = apply_pos_command(prof, "long PLZL 14500", moex_prices=prices)
    assert len(prof.positions) == 1
    _, pnl_html = apply_pos_command(prof, "", moex_prices=prices)
    assert "+2.07%" in pnl_html

    warn = match_trader_context_badge(prof, ticker="PLZL", signal_direction="bull_trap_short")
    assert "ПРОТИВ ПОЗИЦИИ" in warn
    ctx = format_portfolio_context_for_copilot(prof, moex_prices=prices)
    assert "PLZL LONG" in ctx


def test_global_moex_parity_and_key_levels() -> None:
    quotes = (GlobalQuote(symbol="GC=F", label_ru="Золото", price=3670.0, change_pct=1.2),)
    moex = {"GDH7_SPBFUT": {"last": 3700.0, "change_pct": 0.4}}
    rows = compute_global_moex_parity(quotes, moex)
    assert len(rows) == 1
    assert rows[0].lag_bps == 80.0
    html_m = format_metals_parity_html(quotes, moex)
    assert "+80 б.п." in html_m

    levels = {"SBER_TQBR": {"pdh": 305.0, "pdl": 299.0, "prev_close": 302.0, "last": 306.0}}
    html_l = format_key_levels_html(levels, priority_tickers=("SBER",))
    assert "выше PDH" in html_l


def test_breaking_news_gatekeeper_respects_precision_and_rate_limit() -> None:
    now = datetime.now(tz=timezone.utc)
    cbr = NewsCluster("c1", "ЦБ РФ сохранил ставку 18%", "", now, NewsEventCategory.CBR_RATE_FX, "NEUTRAL", 92, ("IMOEX",), ("CBR",))
    low = NewsCluster("c2", "Новость без импульса", "", now, NewsEventCategory.GENERAL_MARKET, "NEUTRAL", 50, ("SBER",), ("Prime",))
    pos_hit = NewsCluster("c3", "Санкции против золотодобычи", "", now, NewsEventCategory.SANCTIONS_GEO, "NEGATIVE", 78, ("PLZL",), ("Interfax",))
    prof = TraderProfile(positions=(ManualPosition("PLZL", "long", 14500.0, now.isoformat()),))

    selected = select_breaking_news_alerts(
        [cbr, low, pos_hit],
        moex_prices={},
        trader_profile=prof,
        already_sent_ids=set(),
        hourly_sent_count=0,
    )
    ids = [s.cluster.cluster_id for s in selected]
    assert "c1" in ids
    assert "c3" in ids
    assert "c2" not in ids
    assert "PLZL" in next(s for s in selected if s.cluster.cluster_id == "c3").position_warning


def test_tqbr_5m_patterns_stay_shadow_only_by_default(monkeypatch) -> None:
    from tinvest_signal_engine.config import RuntimeSettings
    from tinvest_signal_engine.delivery_policy import DeliveryPolicy
    from tinvest_signal_engine.models import TriggerSignal

    monkeypatch.delenv("TQBR_FIVE_MINUTE_LIVE_DELIVERY_ENABLED", raising=False)
    policy = DeliveryPolicy(RuntimeSettings.from_env())
    sig = TriggerSignal(
        signal_id="tqbr-5m-test",
        detected_at=datetime(2026, 12, 18, 10, 0, tzinfo=timezone.utc),
        instrument_id="SBER_TQBR",
        ticker="SBER",
        class_code="TQBR",
        alias="sber_tqbr",
        source_event_type="trade",
        signal_type="bull_trap_short",
        severity=2,
        metric_value=30.0,
        baseline_value=10.0,
        z_score=4.5,
        window_seconds=300,
        summary="test",
        payload={"quality_score": 95, "window_notional": 50_000_000.0},
    )
    decision = policy.decide(sig)
    assert not decision.should_send
    assert decision.reason == "tqbr_5m_shadow_only"
    assert decision.channel == "admin_only"
