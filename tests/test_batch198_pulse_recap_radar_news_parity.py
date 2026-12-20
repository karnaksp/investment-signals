"""Regression tests for Batch 198 (Stages 801–804) /pulse, /recap & /admin/api/radar news parity."""

from __future__ import annotations

import ast
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace

from fastapi.testclient import TestClient

from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.services import api as api_module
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


def test_market_pulse_picks_highest_relevance_clean_headline(monkeypatch) -> None:
    """build_market_pulse_card picks higher-relevance headline and strips '//' sub-title."""
    low_tass = _mk_cluster(
        "t1",
        "Общая новость ТАСС без тикера",
        NewsEventCategory.GENERAL_MARKET,
        sentiment="NEUTRAL",
        impact=60,
        sources=("TASS",),
    )
    high_cbr = _mk_cluster(
        "c1",
        "ЦБ сохранил ставку, но ужесточил сигнал // Третий раз подряд на уровне 14%",
        NewsEventCategory.CBR_RATE_FX,
        sentiment="NEGATIVE",
        impact=58,
        sources=("Kommersant", "VedomostiEco"),
    )

    class _FakeRegime:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return None

        def load_global_quotes(self):
            return ()

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 25, min_impact: int = 50):
            del limit, min_impact
            return (low_tass, high_cbr)

    captured: dict[str, object] = {}

    def _fake_render(pulse):
        captured["top_headline"] = pulse.top_headline
        return b"\x89PNG\r\n\x1a\n"

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(vcs, "RedisMarketRegimeStore", _FakeRegime)
    monkeypatch.setattr(vcs, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr(vcs, "render_market_pulse_png", _fake_render)

    res = vcs.build_market_pulse_card()
    assert res is not None
    assert captured["top_headline"] == "ЦБ сохранил ставку, но ужесточил сигнал"
    assert " // " not in str(captured["top_headline"])


def test_recap_card_diversifies_top2_news_and_skips_idle_paper_leader(monkeypatch) -> None:
    """build_recap_card diversifies top-2 news & hides idle untouched paper accounts."""
    sample = (
        _mk_cluster("s1", "Иран предложил снять санкции // Подробности", NewsEventCategory.SANCTIONS_GEO, impact=100, tickers=("BR",), sources=("Prime", "Interfax")),
        _mk_cluster("s2", "OFAC продлила лицензию для Лукойла", NewsEventCategory.SANCTIONS_GEO, impact=94, tickers=("LKOH",), sources=("SmartLab", "Finam")),
        _mk_cluster("c1", "ЦБ сохранил ключевую ставку на уровне 14%", NewsEventCategory.CBR_RATE_FX, impact=92, sources=("Kommersant", "VedomostiEco")),
    )

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 30, min_impact: int = 55):
            del limit, min_impact
            return sample

    idle_acct = SimpleNamespace(
        user_name="IdleUser",
        trades_closed=0,
        positions=(),
        equity_rub=lambda _prices: 1_000_000.0,
    )

    class _FakePaper:
        def __init__(self, _rc) -> None:
            pass

        def load_all(self):
            return {"u1": idle_acct}

    captured: dict[str, object] = {}

    def _fake_payload(**kwargs):
        captured.update(kwargs)
        return b"\x89PNG\r\n\x1a\n", "cap"

    monkeypatch.setattr(vcs, "build_redis_client", object)
    monkeypatch.setattr(vcs, "_load_dict", lambda _rc, _k: {"SBER_TQBR": {"last": 270.0}})
    monkeypatch.setattr(vcs, "RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_paper_trading.RedisPaperTradingStore", _FakePaper)
    monkeypatch.setattr("tinvest_signal_engine.services.evening_recap_worker._fetch_today_signal_count", lambda: 5)
    monkeypatch.setattr("tinvest_signal_engine.services.evening_recap_worker.build_evening_recap_payload", _fake_payload)

    res = vcs.build_recap_card()
    assert res is not None
    assert captured["paper_leader"] == ""
    assert captured["news_titles"] == [
        "Иран предложил снять санкции",
        "ЦБ сохранил ключевую ставку на уровне 14%",
    ]


def test_admin_radar_diversifies_and_ranks_news_clusters(monkeypatch) -> None:
    """/admin/api/radar surfaces DIVIDENDS and OPEC_ENERGY alongside CBR clusters."""
    sample = [
        _mk_cluster(
            f"cbr{i}",
            f"Набиуллина раскрыла деталь #{i} политики ставки",
            NewsEventCategory.CBR_RATE_FX,
            impact=95,
            sources=("Kommersant", "VedomostiEco"),
        )
        for i in range(6)
    ] + [
        _mk_cluster("div1", "Фикс Прайс выплатит дивиденды", NewsEventCategory.DIVIDENDS, impact=82, tickers=("FIXR",), sources=("Finam",)),
        _mk_cluster("oil1", "Запасы нефти Brent снизились", NewsEventCategory.OPEC_ENERGY, impact=78, tickers=("BR",), sources=("Prime",)),
    ]

    class _FakeRegime:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return None

        def load_global_quotes(self):
            return ()

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 60, min_impact: int = 0):
            del limit, min_impact
            return tuple(sample)

        def load_feed_health(self):
            return {"CBR": "ok"}

    class _FakeBudget:
        def __init__(self, _rc) -> None:
            pass

        def snapshot(self):
            return SimpleNamespace(to_dict=lambda: {"used": 0, "limit": 150000})

    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", object)
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_market_regime.RedisMarketRegimeStore", _FakeRegime)
    monkeypatch.setattr("tinvest_signal_engine.adapters.news_hub.RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_llm_budget.RedisLlmBudgetStore", _FakeBudget)

    app = api_module.create_app()
    app.dependency_overrides[api_module.require_admin] = lambda: "test-admin"
    client = TestClient(app)
    resp = client.get("/admin/api/radar")
    assert resp.status_code == 200
    body = resp.json()
    top3_ids = {item["cluster_id"] for item in body["news"][:3]}
    assert "div1" in top3_ids
    assert "oil1" in top3_ids
    assert len(body["news"]) == 8


def test_visual_card_service_and_api_keep_pil_lazy() -> None:
    """Service layer modules touched by Batch 198 must never import PIL at top level."""
    root = Path(__file__).resolve().parents[1]
    for rel in (
        "src/tinvest_signal_engine/services/visual_card_service.py",
        "src/tinvest_signal_engine/services/api.py",
    ):
        tree = ast.parse((root / rel).read_text(encoding="utf-8"), filename=rel)
        for node in tree.body:
            if isinstance(node, ast.Import):
                assert not any(a.name == "PIL" or a.name.startswith("PIL.") for a in node.names)
            if isinstance(node, ast.ImportFrom) and node.module:
                assert node.module != "PIL"
                assert not node.module.startswith("PIL.")
