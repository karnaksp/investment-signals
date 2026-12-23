"""Regression tests for Batch 199 (Stages 805–808) canonical clean_news_headline & /snap /check ranking."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

from tinvest_signal_engine.adapters.visual_cards import _clean_news_headline
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
    clean_news_headline,
)
from tinvest_signal_engine.domain.telegram_commands import format_news_command_html
from tinvest_signal_engine.services import evening_recap_worker
from tinvest_signal_engine.services import visual_card_service as vcs


def _mk_cluster(
    cid: str,
    title: str,
    category: NewsEventCategory,
    *,
    sentiment: str = "POSITIVE",
    impact: int = 80,
    tickers: tuple[str, ...] = (),
    sources: tuple[str, ...] = ("Interfax",),
    offset_min: int = 0,
) -> NewsCluster:
    ts = datetime(2026, 12, 20, 2, 0, tzinfo=UTC) - timedelta(minutes=offset_min)
    return NewsCluster(
        cluster_id=cid,
        title=title,
        summary="",
        published_at=ts,
        category=category,
        sentiment=sentiment,
        impact_score=impact,
        tickers=tickers,
        sources=sources,
    )


def test_clean_news_headline_handles_kommersant_double_titles_and_short_left() -> None:
    """Long left keeps left; short left (<25 chars) keeps right; adapter wrapper matches."""
    long_left = "ЦБ сохранил ставку, но ужесточил сигнал // Ключевой индикатор оставлен на уровне 14%"
    assert clean_news_headline(long_left) == "ЦБ сохранил ставку, но ужесточил сигнал"
    assert _clean_news_headline(long_left) == clean_news_headline(long_left)

    short_left = "Ставку разминают // ЦБ ужесточил сигнал о своих будущих действиях"
    assert clean_news_headline(short_left) == "ЦБ ужесточил сигнал о своих будущих действиях"
    assert _clean_news_headline(short_left) == clean_news_headline(short_left)

    assert clean_news_headline("  Обычный   заголовок  ") == "Обычный заголовок"


def test_format_news_command_html_strips_kommersant_double_titles() -> None:
    """HTML /news strips redundant '//' sub-headline just like the PNG card."""
    cluster = _mk_cluster(
        "k1",
        "ЦБ сохранил ставку, но ужесточил сигнал // Подробности решения",
        NewsEventCategory.CBR_RATE_FX,
        sentiment="NEGATIVE",
        impact=94,
        sources=("Kommersant",),
    )
    out = format_news_command_html((cluster,))
    assert "ЦБ сохранил ставку, но ужесточил сигнал" in out
    assert " // " not in out


def test_snap_ticker_news_ranks_by_relevance_and_cleans_titles(monkeypatch) -> None:
    """_assemble_ticker_snapshot_data puts highest-relevance clean LKOH headline first."""
    low_recent = _mk_cluster(
        "l1",
        "Небольшое упоминание Лукойла в обзоре",
        NewsEventCategory.GENERAL_MARKET,
        sentiment="NEUTRAL",
        impact=35,
        tickers=("LKOH",),
        sources=("TASS",),
        offset_min=0,
    )
    high_older = _mk_cluster(
        "l2",
        "Лицензия для продажи зарубежных активов Лукойла продлена // OFAC обновило срок",
        NewsEventCategory.SANCTIONS_GEO,
        sentiment="POSITIVE",
        impact=94,
        tickers=("LKOH",),
        sources=("SmartLab", "Finam"),
        offset_min=60,
    )

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 100, min_impact: int = 30):
            del limit, min_impact
            return (low_recent, high_older)

    class _FakeRegime:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return None

    class _FakeProfile:
        def __init__(self, _rc) -> None:
            pass

        def load(self):
            return SimpleNamespace(positions=(), watchlist=(), risk_rub=10000.0)

    class _FakeAlerts:
        def __init__(self, _rc) -> None:
            pass

        def load(self):
            return ()

    def _fake_load_dict(_rc, key: str):
        if key == "market:moex:prices":
            return {"LKOH_TQBR": {"last": 5400.0, "change_pct": 1.1, "change_5m_pct": 0.2}}
        return {"LKOH_TQBR": {"pdh": 5450.0, "pdl": 5300.0, "prev_close": 5340.0}}

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(vcs, "_load_dict", _fake_load_dict)
    monkeypatch.setattr(vcs, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(vcs, "RedisMarketRegimeStore", _FakeRegime)
    monkeypatch.setattr(vcs, "RedisTraderProfileStore", _FakeProfile)
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore", _FakeAlerts)
    monkeypatch.setattr(vcs, "fetch_recent_delivered_signals", lambda **_kw: ())

    snap, resolved = vcs._assemble_ticker_snapshot_data("LKOH")
    assert resolved == "LKOH"
    assert snap is not None
    assert snap.recent_news[0] == (
        "POSITIVE",
        "Лицензия для продажи зарубежных активов Лукойла продлена",
    )
    assert all(" // " not in title for _, title in snap.recent_news)


def test_check_ticker_news_ranks_by_relevance_and_cleans_titles(monkeypatch) -> None:
    """_evaluate_pretrade_checklist puts highest-relevance clean SMLT headline first."""
    low_recent = _mk_cluster(
        "sm1",
        "Самолет упомянут в обзоре сектора",
        NewsEventCategory.GENERAL_MARKET,
        sentiment="NEUTRAL",
        impact=42,
        tickers=("SMLT",),
        sources=("TASS",),
        offset_min=0,
    )
    high_older = _mk_cluster(
        "sm2",
        "ЦБ оценил интересы облигаций при санации «Самолета» // Подробности",
        NewsEventCategory.M_AND_A_SPO,
        sentiment="NEGATIVE",
        impact=80,
        tickers=("SMLT",),
        sources=("SmartLab",),
        offset_min=45,
    )

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 100, min_impact: int = 40):
            del limit, min_impact
            return (low_recent, high_older)

    class _FakeProfile:
        def __init__(self, _rc) -> None:
            pass

        def load(self):
            return SimpleNamespace(positions=(), watchlist=(), risk_rub=10000.0)

    class _FakeJournal:
        def __init__(self, _rc) -> None:
            pass

        def load(self):
            return ()

    def _fake_load_dict(_rc, key: str):
        if key == "market:moex:prices":
            return {"SMLT_TQBR": {"last": 1200.0, "change_pct": -1.5}}
        return {"SMLT_TQBR": {"pdh": 1250.0, "pdl": 1180.0}}

    captured: dict[str, object] = {}
    orig_eval = __import__(
        "tinvest_signal_engine.domain.pretrade_checklist",
        fromlist=["evaluate_pretrade_checklist"],
    ).evaluate_pretrade_checklist

    def _spy_eval(**kwargs):
        captured["recent_news"] = kwargs["recent_news"]
        return orig_eval(**kwargs)

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(vcs, "_load_dict", _fake_load_dict)
    monkeypatch.setattr(vcs, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(vcs, "RedisTraderProfileStore", _FakeProfile)
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_trade_journal.RedisTradeJournalStore", _FakeJournal)
    monkeypatch.setattr("tinvest_signal_engine.domain.pretrade_checklist.evaluate_pretrade_checklist", _spy_eval)

    res, resolved, err, _ = vcs._evaluate_pretrade_checklist("SMLT", "long")
    assert err is None
    assert res is not None
    assert resolved == "SMLT"
    recent_news = captured["recent_news"]
    assert recent_news[0] == (  # type: ignore[index]
        "NEGATIVE",
        "ЦБ оценил интересы облигаций при санации «Самолета»",
    )


def test_evening_recap_worker_cleans_kommersant_double_titles(monkeypatch) -> None:
    """run_evening_recap strips '//' sub-headline from news_titles."""
    sample = (
        _mk_cluster(
            "e1",
            "ЦБ сохранил ставку, но ужесточил сигнал // Ключевой индикатор на уровне 14%",
            NewsEventCategory.CBR_RATE_FX,
            impact=94,
            sources=("Kommersant", "VedomostiEco"),
        ),
    )

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(
            self,
            *,
            limit: int = 30,
            min_impact: int = 55,
            max_age_hours: float = 18.0,
        ):
            del limit, min_impact, max_age_hours
            return sample

    class _FakePaper:
        def __init__(self, _rc) -> None:
            pass

        def load_all(self):
            return {}

    captured: dict[str, object] = {}

    def _fake_payload(**kwargs):
        captured.update(kwargs)
        return None, "ok"

    monkeypatch.setattr(evening_recap_worker, "build_redis_client", object)
    monkeypatch.setattr(evening_recap_worker, "_load_dict", lambda _rc, _k: {})
    monkeypatch.setattr(evening_recap_worker, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(evening_recap_worker, "RedisPaperTradingStore", _FakePaper, raising=False)
    monkeypatch.setattr(evening_recap_worker, "_fetch_today_signal_count", lambda: 0)
    monkeypatch.setattr(evening_recap_worker, "build_evening_recap_payload", _fake_payload)

    assert evening_recap_worker.run_evening_recap(send=False) == "ok"
    assert captured["news_titles"] == ["ЦБ сохранил ставку, но ужесточил сигнал"]
