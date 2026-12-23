"""Unit tests for H-005 delivery telemetry, LLM budget contract, Decrypt feed, and Cockpit UX."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from email.utils import format_datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi.testclient import TestClient

from tinvest_signal_engine.adapters.news_article_fetcher import _ALLOWED_PROXY_DOMAINS
from tinvest_signal_engine.adapters.news_hub import (
    DEFAULT_NEWS_FEEDS,
    MultiSourceNewsPoller,
    RedisNewsHubStore,
)
from tinvest_signal_engine.adapters.redis_llm_budget import (
    InMemoryLlmBudgetStore,
    RedisLlmBudgetStore,
)
from tinvest_signal_engine.domain.llm_budget import (
    DEFAULT_DAILY_TOKEN_BUDGET,
    LlmBudgetPolicy,
    LlmBudgetSnapshot,
    resolve_daily_token_budget,
)
from tinvest_signal_engine.domain.news_intelligence import (
    TIER2_NEWS_SOURCES,
    NewsEventCategory,
)
from tinvest_signal_engine.domain.news_speed import (
    NewsSourceSpeedStat,
    format_news_speed_html,
)
from tinvest_signal_engine.domain.reliable_processing import (
    classify_delivery_outbox_outcome,
    is_policy_suppressed_delivery_reason,
    summarize_delivery_outbox_counts,
)
from tinvest_signal_engine.services import api as api_module


class _FakeRedisHashClient:
    def __init__(self, initial: dict[bytes | str, bytes | str] | None = None) -> None:
        self._data: dict[bytes | str, bytes | str] = dict(initial or {})

    def hgetall(self, _key: str) -> dict[bytes | str, bytes | str]:
        return dict(self._data)


@pytest.mark.parametrize(
    ("reason", "expected"),
    [
        ("pre_entry_outside_main_session", True),
        ("pre_entry_counter_trend_60m", True),
        ("pre_entry_counter_session_vwap", True),
        ("PRE_ENTRY_CUSTOM_GUARD", True),
        ("session_boundary_outside_minute", True),
        ("delivery_event_age_exceeded", True),
        ("delivery_event_crossed_session", True),
        ("detector_muted_in_cockpit", True),
        ("notional_below_delivery_threshold", True),
        ("thin_session_structural_blocked", True),
        ("pattern_dampened_below_threshold", True),
        ("asset_report_stale_or_invalid", True),
        ("delivery_timeout", False),
        ("delivery_network_error", False),
        ("delivery_http_401", False),
        ("delivery_http_502", False),
        ("", False),
        (None, False),
    ],
)
def test_is_policy_suppressed_delivery_reason(reason: str | None, expected: bool) -> None:
    assert is_policy_suppressed_delivery_reason(reason) is expected


def test_classify_and_summarize_delivery_outbox_counts_matches_prod_breakdown() -> None:
    assert classify_delivery_outbox_outcome("delivered", None) == "delivered"
    assert classify_delivery_outbox_outcome("pending", None) == "in_flight"
    assert classify_delivery_outbox_outcome("delivering", None) == "in_flight"
    assert classify_delivery_outbox_outcome("dead_letter", "pre_entry_outside_main_session") == "policy_suppressed"
    assert classify_delivery_outbox_outcome("dead_letter", "delivery_timeout") == "failed_transport"
    assert classify_delivery_outbox_outcome("dead_letter", None) == "failed_transport"
    assert classify_delivery_outbox_outcome("failed", "delivery_network_error") == "failed_transport"
    assert classify_delivery_outbox_outcome("expired", None) == "failed_transport"
    assert classify_delivery_outbox_outcome("unknown_state", None) == "other"

    rows_24h = [
        ("delivered", None, 130),
        ("dead_letter", "pre_entry_outside_main_session", 14),
        ("dead_letter", "pre_entry_counter_trend_60m", 9),
        ("dead_letter", "pre_entry_counter_session_vwap", 1),
        ("dead_letter", "delivery_event_age_exceeded", 1),
        ("failed", "delivery_timeout", 0),
        ("pending", None, -3),
    ]
    summary_24h = summarize_delivery_outbox_counts(rows_24h)
    assert summary_24h == {
        "delivered_24h": 130,
        "failed_24h": 0,
        "failed_transport_24h": 0,
        "policy_suppressed_24h": 25,
        "dead_letter_24h": 25,
        "in_flight_24h": 0,
        "total_24h": 155,
    }

    rows_7d = [
        ("delivered", None, 557),
        ("dead_letter", "session_boundary_outside_minute", 21),
        ("dead_letter", "pre_entry_outside_main_session", 14),
        ("dead_letter", "pre_entry_counter_trend_60m", 9),
        ("dead_letter", "delivery_event_age_exceeded", 1),
        ("dead_letter", "pre_entry_counter_session_vwap", 1),
        ("dead_letter", "delivery_timeout", 2),
    ]
    summary_7d = summarize_delivery_outbox_counts(rows_7d)
    assert summary_7d["delivered_24h"] == 557
    assert summary_7d["policy_suppressed_24h"] == 46
    assert summary_7d["failed_transport_24h"] == 2
    assert summary_7d["failed_24h"] == 2
    assert summary_7d["dead_letter_24h"] == 48
    assert summary_7d["total_24h"] == 605


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        (None, DEFAULT_DAILY_TOKEN_BUDGET),
        ("", DEFAULT_DAILY_TOKEN_BUDGET),
        ("   ", DEFAULT_DAILY_TOKEN_BUDGET),
        ("not-a-number", DEFAULT_DAILY_TOKEN_BUDGET),
        ("-500", DEFAULT_DAILY_TOKEN_BUDGET),
        (True, DEFAULT_DAILY_TOKEN_BUDGET),
        ("0", 0),
        ("200000", 200_000),
        (180_000, 180_000),
    ],
)
def test_resolve_daily_token_budget(raw: str | int | None, expected: int) -> None:
    assert resolve_daily_token_budget(raw) == expected


def test_llm_budget_snapshot_and_store_env_limit(monkeypatch: pytest.MonkeyPatch) -> None:
    snap = LlmBudgetSnapshot(
        day_utc="2026-12-23",
        daily_limit=150_000,
        total_used=87_468,
        by_feature={"signal_enrichment": 75_212, "breaking_news": 12_256},
    )
    assert snap.to_dict() == {
        "day_utc": "2026-12-23",
        "daily_limit": 150_000,
        "total_used": 87_468,
        "remaining": 62_532,
        "utilization_pct": 58.3,
        "by_feature": {"signal_enrichment": 75_212, "breaking_news": 12_256},
    }

    zero_limit = LlmBudgetSnapshot("2026-12-23", 0, 10, {})
    assert zero_limit.remaining == 0
    assert zero_limit.utilization_pct == 100.0

    overrun = LlmBudgetSnapshot("2026-12-23", 100_000, 120_000, {})
    assert overrun.remaining == 0
    assert overrun.utilization_pct == 100.0

    monkeypatch.setenv("LLM_DAILY_TOKEN_BUDGET", "200000")
    redis_client = _FakeRedisHashClient(
        {
            b"__total__": b"90000",
            b"signal_enrichment": b"80000",
            b"breaking_news": b"10000",
            b"bad": b"oops",
        }
    )
    store = RedisLlmBudgetStore(redis_client, clock=lambda: datetime(2026, 12, 23, 18, 0, tzinfo=UTC))
    payload = store.snapshot().to_dict()
    assert payload["daily_limit"] == 200_000
    assert payload["total_used"] == 90_000
    assert payload["remaining"] == 110_000
    assert payload["utilization_pct"] == 45.0
    assert payload["by_feature"] == {"signal_enrichment": 80_000, "breaking_news": 10_000}

    explicit = RedisLlmBudgetStore(
        redis_client,
        policy=LlmBudgetPolicy(daily_total_tokens=100_000),
        clock=lambda: datetime(2026, 12, 23, 18, 0, tzinfo=UTC),
    )
    assert explicit.snapshot().daily_limit == 100_000
    assert explicit.snapshot().utilization_pct == 90.0


def test_admin_radar_exposes_split_delivery_counts_and_llm_budget_fields(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    class _FakeRegime:
        def __init__(self, _rc: Any) -> None:
            pass

        def load_regime(self) -> None:
            return None

        def load_global_quotes(self) -> tuple[Any, ...]:
            return ()

    class _FakeHub:
        def __init__(self, _rc: Any) -> None:
            pass

        def recent_clusters(self, *, limit: int = 60, min_impact: int = 0) -> tuple[Any, ...]:
            del limit, min_impact
            return ()

        def load_feed_health(self) -> dict[str, str]:
            return {"Decrypt": "ok:5"}

    class _FakeCursor:
        def __init__(self) -> None:
            self._calls = 0

        def __enter__(self) -> _FakeCursor:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def execute(self, _sql: str) -> None:
            self._calls += 1

        def fetchone(self) -> tuple[int, float, float]:
            return (130, 3.91, 16.14)

        def fetchall(self) -> list[tuple[str, str | None, int]]:
            return [
                ("delivered", None, 130),
                ("dead_letter", "pre_entry_outside_main_session", 14),
                ("dead_letter", "pre_entry_counter_trend_60m", 9),
                ("dead_letter", "delivery_event_age_exceeded", 1),
                ("dead_letter", "delivery_timeout", 2),
            ]

    class _FakeConn:
        def __enter__(self) -> _FakeConn:
            return self

        def __exit__(self, *_args: Any) -> None:
            return None

        def cursor(self) -> _FakeCursor:
            return _FakeCursor()

    monkeypatch.setenv("LLM_DAILY_TOKEN_BUDGET", "150000")
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: _FakeRedisHashClient({b"__total__": b"87468", b"signal_enrichment": b"75212", b"breaking_news": b"12256"}))
    monkeypatch.setattr("tinvest_signal_engine.adapters.redis_market_regime.RedisMarketRegimeStore", _FakeRegime)
    monkeypatch.setattr("tinvest_signal_engine.adapters.news_hub.RedisNewsHubStore", _FakeHub)
    monkeypatch.setattr("psycopg.connect", lambda **_kwargs: _FakeConn())

    app = api_module.create_app()
    app.dependency_overrides[api_module.require_admin] = lambda: "test-admin"
    client = TestClient(app)
    resp = client.get("/admin/api/radar")
    assert resp.status_code == 200
    body = resp.json()

    lat = body["delivery_latency_24h"]
    assert lat["count"] == 130
    assert lat["p50_s"] == 3.91
    assert lat["p95_s"] == 16.14
    assert lat["delivered_24h"] == 130
    assert lat["policy_suppressed_24h"] == 24
    assert lat["failed_transport_24h"] == 2
    assert lat["failed_24h"] == 2
    assert lat["dead_letter_24h"] == 26
    assert lat["total_24h"] == 156

    budget = body["llm_budget"]
    assert budget["daily_limit"] == 150_000
    assert budget["total_used"] == 87_468
    assert budget["utilization_pct"] == 58.3
    assert budget["remaining"] == 62_532


def test_cryptoslate_replaced_by_decrypt_and_parses_rss() -> None:
    names = {f.name for f in DEFAULT_NEWS_FEEDS}
    assert len(DEFAULT_NEWS_FEEDS) == 40
    assert "CryptoSlate" not in names
    assert "Decrypt" in names
    decrypt = next(f for f in DEFAULT_NEWS_FEEDS if f.name == "Decrypt")
    assert decrypt.url == "https://decrypt.co/feed"
    assert decrypt.use_proxy is True
    assert decrypt.kind == "rss"
    assert "decrypt" in TIER2_NEWS_SOURCES
    assert "cryptoslate" in TIER2_NEWS_SOURCES
    assert "decrypt.co" in _ALLOWED_PROXY_DOMAINS

    now = datetime.now(tz=UTC)
    pub = format_datetime(now - timedelta(minutes=15))
    rss_xml = (
        '<?xml version="1.0" encoding="utf-8"?>'
        '<rss version="2.0"><channel><item>'
        "<title>Bitcoin surges as spot ETF inflows accelerate</title>"
        "<link>https://decrypt.co/123456/bitcoin-surges</link>"
        f"<pubDate>{pub}</pubDate>"
        "<description>Crypto markets rally on fresh ETF demand.</description>"
        "</item></channel></rss>"
    ).encode()

    class _DummyHub(RedisNewsHubStore):
        def __init__(self) -> None:
            pass

    poller = MultiSourceNewsPoller(store=_DummyHub())
    try:
        items = poller._parse_feed("Decrypt", rss_xml, now=now)
    finally:
        poller.close()
    assert len(items) == 1
    assert items[0].category == NewsEventCategory.CRYPTO
    assert items[0].sources == ("Decrypt",)


def test_news_speed_html_clarifies_top_cap() -> None:
    stats = [
        NewsSourceSpeedStat(source=f"Src{i}", wins=20 - i, losses=i, solo_first=1, avg_lag_sec=10.0, win_rate_pct=float(100 - i * 4))
        for i in range(20)
    ]
    out = format_news_speed_html(stats)
    assert "(топ-15 из 20)" in out


def test_admin_app_js_wraps_tables_formats_decimals_and_shows_loading() -> None:
    js_path = Path(__file__).resolve().parents[1] / "src" / "tinvest_signal_engine" / "static" / "admin_app.js"
    text = js_path.read_text(encoding="utf-8")
    assert "function fmtSignedFixed(" in text
    assert "function fmtFixed(" in text
    assert "function wrapTable(" in text
    assert "function showLoading(" in text
    assert 'fmtSignedFixed(r.imoex_change_pct, 2, "%")' in text
    assert 'fmtFixed(r.avg_spread_bps, 2, " б.п.")' in text
    assert "Рейтинг скорости источников (топ-" in text
    assert 'showLoading("Компас рынка")' in text
    assert 'showLoading("Shadow Lab")' in text
    assert 'showLoading("Аудитория TG")' in text
    # Ensure raw panel-body tables on /radar, /shadow, /pulse, /audience are wrapped in .table-wrap.
    assert '<div class="panel-body"><table>' not in text


def test_in_memory_llm_budget_store_uses_env_default(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("LLM_DAILY_TOKEN_BUDGET", "123456")
    store = InMemoryLlmBudgetStore(clock=lambda: datetime(2026, 12, 23, 12, 0, tzinfo=UTC))
    assert store.snapshot().daily_limit == 123_456
