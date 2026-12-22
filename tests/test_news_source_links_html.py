"""Unit tests for clickable direct source links across all Telegram news formatters."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch

from tinvest_signal_engine.application.breaking_news_alerts import (
    select_breaking_news_alerts,
)
from tinvest_signal_engine.domain.broker_portfolio import (
    BrokerAccountInfo,
    BrokerPortfolioSnapshot,
    BrokerPosition,
)
from tinvest_signal_engine.domain.news_flow_anomaly import (
    NewsFlowAnomaly,
    detect_priced_in_news,
    format_news_flow_anomalies_html,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    classify_news_item,
    format_news_sources_html,
    is_safe_http_url,
    merge_news_clusters,
)
from tinvest_signal_engine.domain.personal_digest import (
    PersonalDigestData,
    format_personal_digest_html,
)
from tinvest_signal_engine.domain.portfolio_guardian import (
    build_personal_morning_briefing_html,
    build_personal_news_dm_html,
)
from tinvest_signal_engine.domain.signal_llm import (
    LlmAnalysisResult,
    NewsArticle,
    PreMarketBriefingContext,
    format_llm_analysis_html,
)
from tinvest_signal_engine.domain.telegram_commands import format_news_command_html
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_ticker_snapshot_html,
)
from tinvest_signal_engine.domain.trader_copilot import (
    InternetNewsItem,
    TraderCopilotResponse,
    format_trader_response_html,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile
from tinvest_signal_engine.services import (
    evening_recap_worker,
    premarket_briefing_worker,
)


def test_source_url_safety_and_html_escaping() -> None:
    assert is_safe_http_url("https://www.interfax.ru/business/123") is True
    assert is_safe_http_url("http://example.com/a?x=1&y=2") is True
    assert is_safe_http_url("javascript:alert(1)") is False
    assert is_safe_http_url("ftp://example.com/file") is False
    assert is_safe_http_url("") is False

    bad = format_news_sources_html(
        ("Interfax", "Prime"),
        url="javascript:alert(1)",
        source_urls={"Prime": "ftp://bad.example/1"},
    )
    assert "<a href=" not in bad
    assert "Interfax, Prime" in bad

    escaped = format_news_sources_html(
        ("R&B",),
        url='https://example.com/news?a=1&b="2"',
    )
    assert escaped == '<a href="https://example.com/news?a=1&amp;b=&quot;2&quot;">R&amp;B</a>'


def test_news_cluster_merge_and_legacy_roundtrip_preserves_source_urls() -> None:
    now = datetime(2026, 12, 21, 8, 0, tzinfo=UTC)
    c1 = classify_news_item(
        title="Сбербанк повысил прогноз чистой прибыли на год",
        summary="",
        source="Interfax",
        url="https://www.interfax.ru/business/101",
        published_at=now,
    )
    c2 = classify_news_item(
        title="Сбербанк повысил прогноз чистой прибыли на год",
        summary="",
        source="Prime",
        url="https://1prime.ru/20261221/202.html",
        published_at=now + timedelta(minutes=2),
    )
    merged = merge_news_clusters(c1, c2)
    assert dict(merged.source_urls) == {
        "Interfax": "https://www.interfax.ru/business/101",
        "Prime": "https://1prime.ru/20261221/202.html",
    }

    restored = NewsCluster.from_dict(merged.to_dict())
    assert dict(restored.source_urls) == dict(merged.source_urls)

    legacy_dict = merged.to_dict()
    legacy_dict.pop("source_urls", None)
    legacy_restored = NewsCluster.from_dict(legacy_dict)
    assert dict(legacy_restored.source_urls) == {
        "Interfax": "https://www.interfax.ru/business/101"
    }


def test_breaking_news_and_guardian_render_direct_source_links() -> None:
    now = datetime(2026, 12, 21, 8, 0, tzinfo=UTC)
    cluster = NewsCluster(
        cluster_id="bn-1",
        title="ЦБ РФ сохранил ключевую ставку на уровне 18%",
        summary="",
        published_at=now,
        category=NewsEventCategory.CBR_RATE_FX,
        sentiment="NEUTRAL",
        impact_score=92,
        tickers=("SBER", "IMOEX"),
        sources=("Interfax", "Prime"),
        url="https://www.interfax.ru/business/111",
        source_urls=(
            ("Interfax", "https://www.interfax.ru/business/111"),
            ("Prime", "https://1prime.ru/20261221/222.html"),
        ),
    )
    alerts = select_breaking_news_alerts(
        [cluster],
        moex_prices={},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
    )
    assert len(alerts) == 1
    msg = alerts[0].message_html
    assert msg.startswith("<b>ЦБ РФ сохранил ключевую ставку на уровне 18%</b>\n")
    assert "Срочная новость" not in msg
    assert 'Источники: <a href="https://www.interfax.ru/business/111">Interfax</a>, <a href="https://1prime.ru/20261221/222.html">Prime</a>' in msg

    pos = BrokerPosition(
        account_id="acc1",
        account_name="Main",
        figi="BBG004730N88",
        instrument_uid="uid-sber",
        ticker="SBER",
        name="Сбербанк",
        instrument_type="share",
        side="long",
        quantity=10.0,
        average_price=270.0,
        current_price=272.0,
        expected_yield_rub=20.0,
        pnl_pct=0.74,
        market_value_rub=2720.0,
    )
    dm = build_personal_news_dm_html(position=pos, cluster=cluster)
    assert '• Источники: <a href="https://www.interfax.ru/business/111">Interfax</a>, <a href="https://1prime.ru/20261221/222.html">Prime</a>' in dm

    snap = BrokerPortfolioSnapshot(
        user_id="123",
        accounts=(
            BrokerAccountInfo(
                account_id="acc1",
                name="Main",
                account_type="ACCOUNT_TYPE_TINKOFF",
                status="ACCOUNT_STATUS_OPEN",
                access_level="ACCOUNT_ACCESS_LEVEL_READ_ONLY",
            ),
        ),
        positions=(pos,),
        total_value_rub=100_000.0,
        cash_rub=97_280.0,
        expected_yield_rub=20.0,
        synced_at=now.isoformat(),
    )
    brief = build_personal_morning_briefing_html(
        user_name="Test",
        snapshot=snap,
        global_quotes=(),
        overnight_news=(cluster,),
        upcoming_events=(),
        trading_date_str="2026-12-21",
    )
    assert '<i>(<a href="https://www.interfax.ru/business/111">Interfax</a>, <a href="https://1prime.ru/20261221/222.html">Prime</a>)</i>' in brief


def test_news_command_snap_digest_recap_anomalies_source_links() -> None:
    now = datetime(2026, 12, 21, 8, 30, tzinfo=UTC)
    cluster = NewsCluster(
        cluster_id="cl-1",
        title="Сбербанк утвердил дивидендную политику",
        summary="",
        published_at=now - timedelta(minutes=20),
        category=NewsEventCategory.DIVIDENDS,
        sentiment="POSITIVE",
        impact_score=84,
        tickers=("SBER",),
        sources=("Interfax", "TASS"),
        url="https://www.interfax.ru/business/301",
        source_urls=(
            ("Interfax", "https://www.interfax.ru/business/301"),
            ("TASS", "https://tass.ru/ekonomika/302"),
        ),
    )

    news_html = format_news_command_html((cluster,))
    assert '<a href="https://www.interfax.ru/business/301">Interfax</a>' in news_html
    assert '<a href="https://tass.ru/ekonomika/302">TASS</a>' in news_html

    snap_html = format_ticker_snapshot_html(
        TickerSnapshotData(
            ticker="SBER",
            display_name="Сбербанк",
            sector="Финансы",
            last_price=275.0,
            change_pct=1.0,
            recent_news=(("POSITIVE", cluster.title),),
            recent_news_sources_html=('<a href="https://www.interfax.ru/business/301">Interfax</a>',),
        )
    )
    assert '<i>(<a href="https://www.interfax.ru/business/301">Interfax</a>)</i>' in snap_html

    digest_html = format_personal_digest_html(
        PersonalDigestData(
            clock_str="Пн, 21.12 · 11:30 МСК",
            session_phase_ru="Основная сессия",
            next_event_line="Клиринг",
            pulse_score=55,
            pulse_mood="Баланс",
            top_news=(("POSITIVE", cluster.title),),
            top_news_sources_html=('<a href="https://tass.ru/ekonomika/302">TASS</a>',),
        )
    )
    assert '<i>(<a href="https://tass.ru/ekonomika/302">TASS</a>)</i>' in digest_html

    _png, recap_cap = evening_recap_worker.build_evening_recap_payload(
        prices={"SBER_TQBR": {"last": 275.0, "change_pct": 1.0}},
        levels={"SBER_TQBR": {"pdh": 278.0, "pdl": 270.0}},
        news_titles=[cluster.title],
        news_sources_html=['<a href="https://www.interfax.ru/business/301">Interfax</a>'],
        delivered_today=4,
        date_label="21.12.2026",
    )
    assert '<i>(<a href="https://www.interfax.ru/business/301">Interfax</a>)</i>' in recap_cap

    anoms = detect_priced_in_news(
        [cluster],
        {"SBER_TQBR": {"change_5m_pct": -0.1, "change_pct": -0.2}},
        now=now,
    )
    assert len(anoms) == 1
    restored = NewsFlowAnomaly.from_dict(anoms[0].to_dict())
    anom_html = format_news_flow_anomalies_html([restored])
    assert '<a href="https://www.interfax.ru/business/301">Interfax</a>' in anom_html
    assert '<a href="https://tass.ru/ekonomika/302">TASS</a>' in anom_html


def test_premarket_llm_analysis_and_copilot_render_source_links() -> None:
    article = NewsArticle(
        title="Сбербанк повысил прогноз чистой прибыли",
        summary="",
        published_at="2026-12-21T05:00:00+00:00",
        source="Interfax, Prime",
        url="https://www.interfax.ru/business/401",
        source_urls=(
            ("Interfax", "https://www.interfax.ru/business/401"),
            ("Prime", "https://1prime.ru/20261221/402.html"),
        ),
    )

    llm_html = format_llm_analysis_html(
        LlmAnalysisResult(
            has_catalyst=True,
            catalyst_summary="Прогноз прибыли повышен",
            reaction_type="FUNDAMENTAL",
            trade_bias="LONG",
            suggested_action="BUY",
            risk_factor="Волатильность",
        ),
        news_items=(article,),
    )
    assert '<a href="https://www.interfax.ru/business/401">Interfax</a>' in llm_html
    assert '<a href="https://1prime.ru/20261221/402.html">Prime</a>' in llm_html

    ctx = PreMarketBriefingContext(
        trading_date="2026-12-21",
        brent_price=74.0,
        brent_change_pct=0.5,
        gold_price=2680.0,
        gold_change_pct=0.2,
        asia_sentiment="Нейтрально",
        us_futures_sentiment="Нейтрально",
        overnight_news=(article,),
    )
    with (
        patch.object(premarket_briefing_worker, "build_premarket_context", return_value=ctx),
        patch.object(premarket_briefing_worker, "get_global_llm_service", return_value=None),
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=None),
    ):
        det_brief = premarket_briefing_worker.run_premarket_briefing(
            preview=False,
            send=False,
            ignore_holiday=True,
        )
    assert det_brief is not None
    assert '<a href="https://www.interfax.ru/business/401">Interfax</a>' in det_brief
    assert '<a href="https://1prime.ru/20261221/402.html">Prime</a>' in det_brief

    fake_llm_res = SimpleNamespace()
    with (
        patch.object(premarket_briefing_worker, "build_premarket_context", return_value=ctx),
        patch.object(
            premarket_briefing_worker,
            "get_global_llm_service",
            return_value=SimpleNamespace(generate_premarket_briefing=lambda _: fake_llm_res),
        ),
        patch.object(
            premarket_briefing_worker,
            "format_premarket_briefing_html",
            return_value="<b>Утренний обзор сессии</b>",
        ),
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=None),
    ):
        llm_brief = premarket_briefing_worker.run_premarket_briefing(
            preview=False,
            send=False,
            ignore_holiday=True,
        )
    assert llm_brief is not None
    assert "Первоисточники:" in llm_brief
    assert '<a href="https://www.interfax.ru/business/401">Interfax</a>' in llm_brief

    copilot_html = format_trader_response_html(
        TraderCopilotResponse(
            ticker="SBER",
            market_stance="BULLISH",
            thesis_title="Тезис",
            microstructure_analysis="",
            news_drivers_analysis="",
            direct_answer="Ответ",
            news_catalysts=("Сбербанк повысил прогноз чистой прибыли",),
            news_items=(
                InternetNewsItem(
                    title="Сбербанк повысил прогноз чистой прибыли",
                    source="Interfax, Prime",
                    url="https://www.interfax.ru/business/401",
                    source_urls=(
                        ("Interfax", "https://www.interfax.ru/business/401"),
                        ("Prime", "https://1prime.ru/20261221/402.html"),
                    ),
                ),
            ),
        )
    )
    assert "<b>Источники:</b>" in copilot_html
    assert '(<a href="https://www.interfax.ru/business/401">Interfax</a>, <a href="https://1prime.ru/20261221/402.html">Prime</a>)' in copilot_html
