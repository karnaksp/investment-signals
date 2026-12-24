"""Regression tests: strict 2h breaking news / 45m impulse causality, digests & origin timestamp."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

from tinvest_signal_engine.application.breaking_news_alerts import (
    select_breaking_news_alerts,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    merge_news_clusters,
)
from tinvest_signal_engine.domain.trader_profile import TraderProfile


def test_stale_canada_and_samolet_articles_never_fire_even_with_active_5m_moves() -> None:
    now = datetime(2026, 12, 20, 8, 50, tzinfo=UTC)  # 11:50 MSK
    canada = NewsCluster(
        cluster_id="finam-canada",
        title="Канада ввела пошлину в 25% на ряд товаров, содержащих российскую сталь и алюминий",
        summary="",
        published_at=datetime(2026, 12, 19, 6, 42, tzinfo=UTC),  # ~26h old
        category=NewsEventCategory.SANCTIONS_GEO,
        sentiment="NEGATIVE",
        impact_score=84,
        tickers=("CHMF", "NLMK", "MAGN", "RUAL"),
        sources=("Finam",),
    )
    samolet = NewsCluster(
        cluster_id="finam-samolet",
        title="ЦБ считает важным учесть интересы владельцев облигаций при добанкротной санации «Самолета»",
        summary="",
        published_at=datetime(2026, 12, 18, 14, 34, tzinfo=UTC),  # ~42h old
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact_score=73,
        tickers=("SMLT",),
        sources=("Finam",),
    )
    selected = select_breaking_news_alerts(
        [canada, samolet],
        moex_prices={
            "CHMF_TQBR": {"change_5m_pct": -1.32},
            "SMLT_TQBR": {"change_5m_pct": -0.65},
        },
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
    )
    assert selected == ()


def test_45m_impulse_causality_gate_and_fresh_timestamp_display() -> None:
    now = datetime(2026, 12, 20, 8, 50, tzinfo=UTC)
    mid_age_move = NewsCluster(
        cluster_id="mid-90m",
        title="Новость по Самолету полтора часа назад",
        summary="",
        published_at=now - timedelta(minutes=90),
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact_score=75,
        tickers=("SMLT",),
        sources=("Finam",),
    )
    mid_age_cbr = NewsCluster(
        cluster_id="cbr-90m",
        title="ЦБ РФ дал сигнал по ключевой ставке",
        summary="",
        published_at=now - timedelta(minutes=90),
        category=NewsEventCategory.CBR_RATE_FX,
        sentiment="NEGATIVE",
        impact_score=92,
        tickers=("SMLT",),
        sources=("CBR",),
    )
    fresh_move = NewsCluster(
        cluster_id="fresh-15m",
        title="Срочное решение по реструктуризации Самолета",
        summary="",
        published_at=now - timedelta(minutes=15),
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact_score=73,
        tickers=("SMLT",),
        sources=("Interfax",),
    )

    selected = select_breaking_news_alerts(
        [mid_age_move, mid_age_cbr, fresh_move],
        moex_prices={"SMLT_TQBR": {"change_5m_pct": -0.8}},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
        max_age_minutes=120,
        impulse_max_age_minutes=45,
    )
    by_id = {c.cluster.cluster_id: c for c in selected}
    assert by_id["mid-90m"].linked_move_note == ""
    assert "cbr-90m" in by_id
    assert by_id["cbr-90m"].linked_move_note == ""
    assert "Опубликовано: 20.12 10:20 МСК" in by_id["cbr-90m"].message_html
    assert "fresh-15m" in by_id
    assert by_id["fresh-15m"].linked_move_note == "SMLT -0.80% за 5 мин"
    assert "Опубликовано: 20.12 11:35 МСК" in by_id["fresh-15m"].message_html


def test_digest_recap_headlines_rejected_even_when_fresh() -> None:
    now = datetime(2026, 12, 20, 8, 50, tzinfo=UTC)
    digests = [
        NewsCluster(
            cluster_id="d1",
            title="Итоги недели: что произошло с акциями Самолета",
            summary="",
            published_at=now - timedelta(minutes=5),
            category=NewsEventCategory.M_AND_A_SPO,
            sentiment="NEUTRAL",
            impact_score=90,
            tickers=("SMLT",),
            sources=("CBR", "Finam"),
        ),
        NewsCluster(
            cluster_id="d2",
            title="Недельный обзор рынка РФ",
            summary="",
            published_at=now - timedelta(minutes=5),
            category=NewsEventCategory.GENERAL_MARKET,
            sentiment="NEUTRAL",
            impact_score=90,
            tickers=("IMOEX",),
            sources=("Interfax", "Prime"),
        ),
    ]
    selected = select_breaking_news_alerts(
        digests,
        moex_prices={"SMLT_TQBR": {"change_5m_pct": -1.0}},
        trader_profile=TraderProfile(),
        already_sent_ids=set(),
        hourly_sent_count=0,
        now=now,
    )
    assert selected == ()


def test_merge_news_clusters_preserves_earliest_origin_timestamp() -> None:
    origin_ts = datetime(2026, 12, 18, 14, 34, tzinfo=UTC)
    reprint_ts = datetime(2026, 12, 20, 7, 30, tzinfo=UTC)
    older = NewsCluster(
        cluster_id="c1",
        title="ЦБ прокомментировал санацию «Самолета»",
        summary="",
        published_at=origin_ts,
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact_score=73,
        tickers=("SMLT",),
        sources=("Interfax",),
    )
    newer = NewsCluster(
        cluster_id="c1",
        title="ЦБ прокомментировал санацию «Самолета»",
        summary="",
        published_at=reprint_ts,
        category=NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact_score=73,
        tickers=("SMLT",),
        sources=("Finam",),
    )
    merged = merge_news_clusters(older, newer)
    assert merged.published_at == origin_ts
    assert len(merged.sources) == 2
