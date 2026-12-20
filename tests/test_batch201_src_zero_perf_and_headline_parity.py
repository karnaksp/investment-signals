"""Batch 201 (Stages 813-816): zero Ruff PERF warnings across src/ and headline tail parity."""

from __future__ import annotations

import shutil
import subprocess
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest
from fastapi.testclient import TestClient

from tinvest_signal_engine.adapters.moex_calendar import (
    CBR_KEY_RATE_DATES,
    MoexCalendarAdapter,
)
from tinvest_signal_engine.domain.news_intelligence import (
    NewsCluster,
    NewsEventCategory,
)
from tinvest_signal_engine.services import api as api_module
from tinvest_signal_engine.services import premarket_briefing_worker as pbw


def _mk_cluster(cid: str, title: str, category: NewsEventCategory) -> NewsCluster:
    return NewsCluster(
        cluster_id=cid,
        title=title,
        summary="",
        published_at=datetime(2026, 12, 20, 2, 0, tzinfo=UTC),
        category=category,
        sentiment="POSITIVE",
        impact_score=88,
        tickers=("SBER",),
        sources=("Interfax",),
    )


def test_entire_src_tree_has_zero_ruff_perf_warnings() -> None:
    """Permanent guard locking the entire production src/ tree to 0 Ruff PERF warnings."""
    ruff_bin = shutil.which("ruff") or "/opt/homebrew/bin/ruff"
    if not Path(ruff_bin).exists():
        pytest.skip("ruff binary not installed in environment")
    repo_root = Path(__file__).resolve().parent.parent
    proc = subprocess.run(
        [ruff_bin, "check", "--select=PERF", "--exclude=src/tinvest_signal_engine/proto_gen/*", "src/"],
        cwd=repo_root,
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, f"Ruff PERF warnings found in src/:\n{proc.stdout}\n{proc.stderr}"


def test_premarket_briefing_strips_agency_tails_from_overnight_news(monkeypatch: pytest.MonkeyPatch) -> None:
    """Premarket overnight news & zero-token fallback strip ' // ' agency suffixes."""
    sample = (
        _mk_cluster(
            "c1",
            "ЦБ РФ сохранил ключевую ставку на уровне 14% // Комментарий регулятора",
            NewsEventCategory.CBR_RATE_FX,
        ),
    )

    class _FakeHub:
        def __init__(self, _rc) -> None:
            pass

        def recent_clusters(self, *, limit: int = 80, min_impact: int = 0):
            del limit, min_impact
            return sample

    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", object)
    monkeypatch.setattr("tinvest_signal_engine.adapters.news_hub.RedisNewsHubStore", _FakeHub)

    items = pbw._load_overnight_news()
    assert len(items) == 1
    assert items[0].title == "ЦБ РФ сохранил ключевую ставку на уровне 14%"

    # Verify deterministic fallback inside run_premarket_briefing strips tails even if NewsArticle has ' // '.
    raw_ctx = pbw.PreMarketBriefingContext(
        trading_date="2026-12-20",
        brent_price=74.2,
        brent_change_pct=0.5,
        gold_price=2680.0,
        gold_change_pct=0.2,
        asia_sentiment="Нейтрально",
        us_futures_sentiment="Нейтрально",
        overnight_news=(
            pbw.NewsArticle(
                title="Минфин РФ обновил параметры бюджетного правила // Комментарий ведомства",
                summary="",
                source="Prime",
                published_at="2026-12-20T02:00:00+00:00",
            ),
        ),
        corporate_events=("2026-12-21: Отсечка LKOH",),
        macro_events=("2026-12-25 — Инфляция РФ",),
    )
    monkeypatch.setattr(pbw, "build_premarket_context", lambda: raw_ctx)
    monkeypatch.setattr(pbw, "get_global_llm_service", lambda: None)
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: None)

    html_out = pbw.run_premarket_briefing(preview=True, send=False, ignore_holiday=True)
    assert html_out is not None
    assert "Минфин РФ обновил параметры бюджетного правила" in html_out
    assert " // " not in html_out
    assert "• 2026-12-21: Отсечка LKOH" in html_out
    assert "• 2026-12-25 — Инфляция РФ" in html_out


def test_admin_radar_strips_agency_tails_from_news_titles(monkeypatch: pytest.MonkeyPatch) -> None:
    """/admin/api/radar serializes cleaned cluster titles without ' // ' agency suffixes."""
    sample = (
        _mk_cluster(
            "oil1",
            "Нефть марки Brent выросла выше уровня $75 // Подробности торгов",
            NewsEventCategory.OPEC_ENERGY,
        ),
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

        def recent_clusters(self, *, limit: int = 60, min_impact: int = 0):
            del limit, min_impact
            return sample

        def load_feed_health(self):
            return {"Prime": "ok"}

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
    assert len(body["news"]) == 1
    assert body["news"][0]["title"] == "Нефть марки Brent выросла выше уровня $75"


def test_accuracy_rows_and_moex_calendar_refactored_behavior_preserved() -> None:
    """Refactored PERF401 sites in api._accuracy_rows and MoexCalendarAdapter preserve behavior."""
    flat = api_module._accuracy_rows({"by_type": [{"type": "a"}, "skip"]}, "by_type")
    assert flat == [{"type": "a"}]

    nested = api_module._accuracy_rows(
        {"by_horizon": {"300": {"by_type": [{"type": "b", "n": 3}, 123]}}},
        "by_type",
    )
    assert nested == [{"horizon": "300", "type": "b", "n": 3}]

    cbr_day = min(CBR_KEY_RATE_DATES)
    as_of = datetime(cbr_day.year, cbr_day.month, cbr_day.day, 6, 0, tzinfo=UTC)
    client = httpx.Client(transport=httpx.MockTransport(lambda _r: httpx.Response(500)))
    adapter = MoexCalendarAdapter(client=client)
    try:
        events = adapter.fetch_events(at=as_of)
    finally:
        adapter.close()
    assert any(ev.category == "CBR" and ev.event_date == cbr_day.isoformat() for ev in events)
