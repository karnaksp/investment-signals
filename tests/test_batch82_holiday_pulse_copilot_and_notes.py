"""Batch 82 tests: holiday-proof market pulse & charts, copilot live context, notes/journal polish."""

from __future__ import annotations

from datetime import date, datetime, timezone
import json
from types import SimpleNamespace
from unittest.mock import patch

import pytest

from tinvest_signal_engine.domain.trade_journal import ClosedTrade, format_journal_html
from tinvest_signal_engine.domain.trader_notes import (
    TraderNote,
    apply_note_command,
    format_notes_list_html,
)
from tinvest_signal_engine.services.market_pulse import (
    ClickHouseMoexStatsAdapter,
    _last_moex_trading_day,
)
from tinvest_signal_engine.services import trader_copilot_service as tcs


@pytest.mark.parametrize(
    ("day", "expected"),
    [
        (date(2027, 1, 1), date(2026, 12, 31)),  # Holiday Fri -> Thu
        (date(2027, 1, 2), date(2026, 12, 31)),  # Holiday Sat -> Thu
        (date(2026, 12, 19), date(2026, 12, 18)),  # Sat -> Fri
        (date(2026, 12, 21), date(2026, 12, 21)),  # Mon -> Mon
    ],
)
def test_last_moex_trading_day_skips_weekends_and_holidays(day: date, expected: date) -> None:
    assert _last_moex_trading_day(day) == expected


def test_fetch_stats_walks_past_holiday_weekend() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://ch:8123", password="x")
    seen_sql: list[str] = []

    def _fake_query(sql: str):
        seen_sql.append(sql)
        if "2026-12-31" in sql:
            return [
                {"instrument_id": "SBER_TQBR", "first_mid": 300.0, "last_mid": 303.0, "avg_spread": 2.0},
            ]
        return []

    with patch.object(adapter, "_query_json", side_effect=_fake_query):
        stats = adapter.fetch_stats(at=datetime(2027, 1, 2, 12, 0, tzinfo=timezone.utc))

    assert seen_sql and "2026-12-31" in seen_sql[0]
    assert stats["imoex_change_pct"] == pytest.approx(1.0)
    adapter.close()


def test_fetch_intraday_series_expands_lookback_on_holiday_and_post_holiday_preopen() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://ch:8123", password="x")
    queries: list[str] = []

    def _capture(sql: str):
        queries.append(sql)
        return []

    with patch.object(adapter, "_query_json", side_effect=_capture):
        # Holiday Friday 2027-01-01 12:00 UTC (15:00 MSK) -> 144h lookback (2026-12-26)
        adapter.fetch_intraday_series("SBER", hours=8, at=datetime(2027, 1, 1, 12, 0, tzinfo=timezone.utc))
        # Monday 2026-12-21 05:00 UTC (08:00 MSK, prev day Sunday) -> 144h lookback
        adapter.fetch_intraday_series("SBER", hours=8, at=datetime(2026, 12, 21, 5, 0, tzinfo=timezone.utc))
        # Regular Tuesday 2026-12-22 10:00 UTC (13:00 MSK) -> 8h lookback
        adapter.fetch_intraday_series("SBER", hours=8, at=datetime(2026, 12, 22, 10, 0, tzinfo=timezone.utc))

    assert "2026-12-26" in queries[0]
    assert "2026-12-15" in queries[1]
    assert "2026-12-22 02:00:00" in queries[2]
    adapter.close()


def test_append_desk_live_context_enriches_and_degrades_gracefully() -> None:
    class _FakeRedis:
        def get(self, key: str):
            if key == "market:moex:prices":
                return json.dumps({"SBER_TQBR": {"last": 300.0}}).encode()
            return None

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return SimpleNamespace(compact_badge_ru="Закрыта · Флэт")

    class _FakeProfileStore:
        def __init__(self, _rc) -> None:
            pass

        def load(self):
            from tinvest_signal_engine.domain.trader_profile import TraderProfile
            return TraderProfile(watchlist=("SBER",))

    with (
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=_FakeRedis()),
        patch("tinvest_signal_engine.adapters.redis_market_regime.RedisMarketRegimeStore", _FakeRegimeStore),
        patch("tinvest_signal_engine.adapters.redis_trader_profile.RedisTraderProfileStore", _FakeProfileStore),
    ):
        enriched = tcs._append_desk_live_context("Вопрос по SBER")

    assert enriched is not None
    assert "Вопрос по SBER" in enriched
    assert "Режим MOEX: Закрыта · Флэт" in enriched

    # Redis down -> returns base_text untouched
    with patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=None):
        assert tcs._append_desk_live_context("Без изменений") == "Без изменений"


def test_trader_notes_duplicate_guard_and_zero_safe_pct() -> None:
    notes, msg1 = apply_note_command((), "SBER тест 300")
    assert len(notes) == 1
    assert "сохранена" in msg1

    notes_dup, dup_msg = apply_note_command(notes, "  sber тест 300  ")
    assert len(notes_dup) == 1
    assert "уже есть" in dup_msg

    rendered = format_notes_list_html(
        (TraderNote(note_id="abc", text="SBER тест", created_at_msk="19.12 10:00"),),
        moex_prices={"SBER_TQBR": {"last": 300.0, "change_pct": -0.001}},
    )
    assert "-0.00%" not in rendered
    assert "0.00%" in rendered


def test_trade_journal_zero_safe_pct() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    trade = ClosedTrade(
        ticker="SBER",
        side="long",
        entry_price=300.0,
        exit_price=299.997,
        pnl_pct=-0.001,
        opened_at=now.isoformat(),
        closed_at=now.isoformat(),
    )
    html_out = format_journal_html((trade,), days=30, now=now)
    assert "-0.00%" not in html_out
    assert "0.00%" in html_out
