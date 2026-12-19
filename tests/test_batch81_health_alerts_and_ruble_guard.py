"""Batch 81 tests: /health watchdog & cache telemetry, /alert & /watch aliases, ruble holiday guard."""

from __future__ import annotations

from datetime import datetime, timezone
from types import SimpleNamespace
from unittest.mock import patch

from dagster import build_op_context
import pytest

from tinvest_signal_engine import futures_orchestration_defs as fod
from tinvest_signal_engine.adapters.visual_cards import render_system_health_png
from tinvest_signal_engine.domain.price_alerts import apply_alert_command
from tinvest_signal_engine.domain.trader_profile import TraderProfile, apply_watch_command


def test_render_system_health_png_three_kpis_warm_and_cold() -> None:
    warm_data = {
        "session_phase": "CLOSED",
        "llm_used": 22555,
        "llm_limit": 150000,
        "feed_health": {"Prime": "ok:3", "Interfax": "ok:1", "CBR": "ok:3"},
        "news_count": 71,
        "prices_count": 90,
        "active_prices_count": 69,
        "levels_count": 90,
        "alerts_count": 2,
        "notes_count": 3,
        "positions_count": 1,
        "shadow_candidates": 6,
        "shadow_detectors": 18,
        "stats_cache_30d_ttl": 82800,
        "watchdog_checked_at": "2026-12-19T19:02:31.876621+00:00",
    }
    png_warm = render_system_health_png(warm_data, updated_label="22:02 МСК")
    assert png_warm.startswith(b"\x89PNG")

    cold_data = {
        "session_phase": "MAIN",
        "llm_used": 0,
        "llm_limit": 150000,
        "feed_health": {},
        "news_count": 0,
        "prices_count": 50,
        "levels_count": 50,
    }
    png_cold = render_system_health_png(cold_data)
    assert png_cold.startswith(b"\x89PNG")


def test_apply_alert_command_canonicalizes_aliases_and_blocks_duplicates() -> None:
    prices = {
        "BMF7_SPBFUT": {"last": 90.5},
        "YDEX_TQBR": {"last": 4050.0},
        "GDH7_SPBFUT": {"last": 2880.0},
    }
    alerts, msg1 = apply_alert_command((), "BR > 92", chat_id="1", moex_prices=prices)
    assert len(alerts) == 1
    assert alerts[0].ticker == "BMF7"
    assert "BMF7" in msg1

    # Duplicate via canonical ticker is blocked
    alerts_dup, dup_msg = apply_alert_command(alerts, "BMF7 > 92", chat_id="1", moex_prices=prices)
    assert len(alerts_dup) == 1
    assert "уже активен" in dup_msg

    # Equity rename alias YNDX -> YDEX
    alerts, msg2 = apply_alert_command(alerts, "YNDX pdh", chat_id="1", moex_prices=prices)
    assert len(alerts) == 2
    assert alerts[1].ticker == "YDEX"
    assert "YDEX" in msg2

    # Gold alias GOLD -> GDH7
    alerts, msg3 = apply_alert_command(alerts, "GOLD < 2850", chat_id="1", moex_prices=prices)
    assert len(alerts) == 3
    assert alerts[2].ticker == "GDH7"
    assert "GDH7" in msg3

    # Backwards-compatible call without moex_prices
    alerts_raw, _ = apply_alert_command((), "SBER > 300", chat_id="1")
    assert alerts_raw[0].ticker == "SBER"


def test_apply_watch_command_renames_equities_and_keeps_forts_roots() -> None:
    prof, msg = apply_watch_command(TraderProfile(), "YNDX FIVE HHRU TCSG BR GD")
    assert prof.watchlist == ("YDEX", "X5", "HEAD", "T", "BR", "GD")
    assert "YDEX" in msg and "BR" in msg

    prof2, _ = apply_watch_command(TraderProfile(), "YNDX YDEX BR BMF7")
    assert prof2.watchlist == ("YDEX", "BR")


@pytest.mark.parametrize(
    ("dt_utc", "expected"),
    [
        (datetime(2026, 12, 19, 6, 30, tzinfo=timezone.utc), True),   # Sat MSK
        (datetime(2026, 12, 20, 6, 30, tzinfo=timezone.utc), True),   # Sun MSK
        (datetime(2027, 1, 1, 6, 30, tzinfo=timezone.utc), True),     # New Year holiday
        (datetime(2026, 12, 21, 6, 30, tzinfo=timezone.utc), False),  # Mon MSK
    ],
)
def test_is_moex_non_trading_day(dt_utc: datetime, expected: bool) -> None:
    assert fod._is_moex_non_trading_day(dt_utc) is expected


def test_collect_ruble_daily_positions_op_skips_retry_on_non_trading_day() -> None:
    fake_receipt = SimpleNamespace(status="unavailable", pairs=(), unavailable_pairs=("usd_rub",))
    ctx = build_op_context()
    with (
        patch.object(fod, "collect_ruble_positions", return_value=fake_receipt),
        patch.object(fod, "_is_moex_non_trading_day", return_value=True),
    ):
        assert fod.collect_ruble_daily_positions_op(ctx) is None

    with (
        patch.object(fod, "collect_ruble_positions", return_value=fake_receipt),
        patch.object(fod, "_is_moex_non_trading_day", return_value=False),
    ):
        with pytest.raises(RuntimeError, match="unavailable"):
            fod.collect_ruble_daily_positions_op(ctx)
