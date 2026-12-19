"""Unit tests for Batch 78 (Stages 319-322): canonical calculator aliases, impact-weighted /news focus & zero-safe %."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.adapters.visual_cards import (
    render_metals_board_png,
    render_news_board_png,
    render_parity_chart_png,
)
from tinvest_signal_engine.domain.chart_models import ParityBarItem, ParityChartData
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.news_intelligence import NewsCluster, NewsEventCategory
from tinvest_signal_engine.services.visual_card_service import _resolve_canonical_ticker_price


def test_resolve_canonical_ticker_price_maps_aliases() -> None:
    prices = {
        "BMF7_SPBFUT": {"last": 90.52},
        "GDH7_SPBFUT": {"last": 3747.15},
        "SIH7_SPBFUT": {"last": 85032.5},
        "NGZ6_SPBFUT": {"last": 3.571},
        "YDEX_TQBR": {"last": 3171.25},
    }
    assert _resolve_canonical_ticker_price("BR", prices) == ("BMF7", 90.52)
    assert _resolve_canonical_ticker_price("GOLD", prices) == ("GDH7", 3747.15)
    assert _resolve_canonical_ticker_price("Si", prices) == ("SIH7", 85032.5)
    assert _resolve_canonical_ticker_price("NG", prices) == ("NGZ6", 3.571)
    assert _resolve_canonical_ticker_price("YNDX", prices) == ("YDEX", 3171.25)
    assert _resolve_canonical_ticker_price("MISSING", prices) is None


def test_news_board_png_with_impact_weighted_focus_tickers() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    clusters = (
        NewsCluster(
            cluster_id="c1",
            title="Лицензия OFAC для Лукойла продлена",
            summary="",
            published_at=now,
            category=NewsEventCategory.SANCTIONS_GEO,
            sentiment="POSITIVE",
            impact_score=94,
            tickers=("LKOH",),
            sources=("Interfax",),
            url="",
        ),
        NewsCluster(
            cluster_id="c2",
            title="Комментарий по девелоперам 1",
            summary="",
            published_at=now,
            category=NewsEventCategory.GENERAL_MARKET,
            sentiment="NEUTRAL",
            impact_score=32,
            tickers=("SMLT",),
            sources=("RSS",),
            url="",
        ),
        NewsCluster(
            cluster_id="c3",
            title="Комментарий по девелоперам 2",
            summary="",
            published_at=now,
            category=NewsEventCategory.GENERAL_MARKET,
            sentiment="NEUTRAL",
            impact_score=32,
            tickers=("SMLT",),
            sources=("RSS",),
            url="",
        ),
    )
    png = render_news_board_png(
        clusters,
        total_scanned=len(clusters),
        updated_label="21:50 МСК",
    )
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 10_000


def test_metals_and_parity_png_render_cleanly_with_flat_values() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    quotes = (
        GlobalQuote(symbol="GC=F", label_ru="Золото", price=2650.0, change_pct=-0.001, captured_at=now),
        GlobalQuote(symbol="SI=F", label_ru="Серебро", price=30.5, change_pct=0.0, captured_at=now),
        GlobalQuote(symbol="BZ=F", label_ru="Brent", price=90.5, change_pct=-0.5, captured_at=now),
    )
    m_png = render_metals_board_png(quotes, brent_rub=7695.0, updated_label="21:50 МСК")
    assert m_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(m_png) > 10_000

    p_data = ParityChartData(
        items=(
            ParityBarItem("Золото", "GC=F", "GDH7", -0.001, 0.0, 0.001),
            ParityBarItem("Brent", "BZ=F", "BMF7", -1.2, 0.15, -1.35),
        ),
        session_label="CLOSED",
        updated_label="21:50 МСК",
    )
    p_png = render_parity_chart_png(p_data)
    assert p_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(p_png) > 10_000
