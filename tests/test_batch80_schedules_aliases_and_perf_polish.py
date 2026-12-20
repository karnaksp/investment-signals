"""Batch 80 tests: Dagster schedule parity, alias canonicalization, and channel perf polish."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import patch

import pytest
from dagster import DefaultScheduleStatus, in_process_executor

from tinvest_signal_engine import futures_orchestration_defs, orchestration_defs
from tinvest_signal_engine.adapters.channel_performance_card import (
    _fmt_pct,
    render_channel_performance_caption,
    render_channel_performance_png,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
    HorizonBucketSummary,
    SignalOutcomeObservation,
    SignalTypeSummary,
)
from tinvest_signal_engine.domain.futures_expiration import (
    tickers_refer_to_same_instrument,
)
from tinvest_signal_engine.domain.paper_trading import (
    PaperAccount,
    PaperPosition,
    close_paper_position,
    open_paper_position,
)
from tinvest_signal_engine.domain.trader_profile import (
    ManualPosition,
    TraderProfile,
    apply_pos_command,
    match_trader_context_badge,
)


def test_orchestration_defs_registers_all_futures_jobs_and_schedules() -> None:
    main_jobs = {j.name: j for j in orchestration_defs.defs.jobs}
    main_scheds = {s.name: s for s in orchestration_defs.defs.schedules}

    for job_def in futures_orchestration_defs.defs.jobs:
        assert job_def.name in main_jobs, f"Missing job in orchestration_defs: {job_def.name}"
        assert main_jobs[job_def.name].executor_def is in_process_executor

    for sched_def in futures_orchestration_defs.defs.schedules:
        assert sched_def.name in main_scheds, f"Missing schedule in orchestration_defs: {sched_def.name}"

    for name in ("evening_recap", "post_open_check", "pre_us_check", "stack_health_watchdog"):
        sched = main_scheds[name]
        assert sched.default_status is DefaultScheduleStatus.RUNNING
        assert sched.execution_timezone == "Europe/Moscow"


def test_stack_health_watchdog_records_enriched_snapshot() -> None:
    from tinvest_signal_engine.services import phase6_audit

    stored: dict[str, tuple[str, int | None]] = {}

    class _FakeRedis:
        def get(self, key: str) -> None:
            del key

        def zcard(self, key: str) -> int:
            del key
            return 42

        def ttl(self, key: str) -> int:
            return 81234 if key == "stats:channel_perf:obs:30d" else -2

        def exists(self, key: str) -> int:
            return 1 if key == "shadow:audit:latest" else 0

        def set(self, key: str, value: str, ex: int | None = None) -> None:
            stored[key] = (value, ex)

    class _FakeRegimeStore:
        def __init__(self, _rc) -> None:
            pass

        def load_regime(self):
            return object()

    class _FakeBudgetStore:
        def __init__(self, _rc) -> None:
            pass

        def snapshot(self):
            return SimpleNamespace(total_used=1200, daily_limit=150000)

    class _FakeNewsStore:
        def __init__(self, _rc) -> None:
            pass

        def load_feed_health(self):
            return {"Prime": "ok:3", "TASS": "ok:1", "CBR": "err:timeout"}

    with (
        patch.object(phase6_audit, "build_redis_client", return_value=_FakeRedis()),
        patch.object(phase6_audit, "RedisMarketRegimeStore", _FakeRegimeStore),
        patch.object(phase6_audit, "RedisLlmBudgetStore", _FakeBudgetStore),
        patch.object(phase6_audit, "RedisNewsHubStore", _FakeNewsStore),
    ):
        snap = phase6_audit.run_stack_health_watchdog()

    assert snap["redis"] == "ok"
    assert snap["regime_fresh"] is True
    assert snap["news_clusters"] == 42
    assert snap["feeds_ok"] == 2
    assert snap["feeds_total"] == 3
    assert snap["stats_cache_30d_ttl"] == 81234
    assert snap["shadow_audit_fresh"] is True
    assert isinstance(snap["checked_at"], str)
    assert snap["checked_at"].endswith("+00:00")
    assert "stack:watchdog:latest" in stored
    saved_payload, ttl = stored["stack:watchdog:latest"]
    assert ttl == 7200
    assert json.loads(saved_payload)["stats_cache_30d_ttl"] == 81234


@pytest.mark.parametrize(
    ("a", "b", "expected"),
    [
        ("BR", "BMF7", True),
        ("BMF7", "BR", True),
        ("YNDX", "YDEX", True),
        ("GOLD", "GDH7", True),
        ("SI", "SIH7", True),
        ("NG", "NGZ6", True),
        ("FIVE", "X5", True),
        ("HHRU", "HEAD", True),
        ("SBER", "SBER_TQBR", True),
        ("SBER", "SBERP", False),
        ("SBER", "GAZP", False),
        ("BR", "NGZ6", False),
        ("BMF7", "BMG7", False),
        ("", "SBER", False),
    ],
)
def test_tickers_refer_to_same_instrument(a: str, b: str, *, expected: bool) -> None:
    assert tickers_refer_to_same_instrument(a, b) is expected


def test_paper_trading_canonicalizes_aliases_and_guards_duplicates() -> None:
    prices = {
        "BMF7_SPBFUT": {"last": 90.0},
        "YDEX_TQBR": {"last": 4000.0},
        "SBER_TQBR": {"last": 300.0},
    }
    acc = PaperAccount(user_id="u1", user_name="Tester")

    acc, msg = open_paper_position(acc, ticker="BR", side="long", moex_prices=prices, notional_rub=100_000.0)
    assert len(acc.positions) == 1
    assert acc.positions[0].ticker == "BMF7"
    assert "BMF7" in msg

    # Duplicate guard across canonical/alias
    acc2, dup_msg = open_paper_position(acc, ticker="BMF7", side="short", moex_prices=prices, notional_rub=100_000.0)
    assert len(acc2.positions) == 1
    assert "уже открыта" in dup_msg

    # Open YNDX -> stored as YDEX
    acc, y_msg = open_paper_position(acc, ticker="YNDX", side="long", moex_prices=prices, notional_rub=100_000.0)
    assert any(p.ticker == "YDEX" for p in acc.positions)
    assert "YDEX" in y_msg

    # Cross-alias close: close BR closes BMF7
    acc, c_msg = close_paper_position(acc, ticker="BR", moex_prices={"BMF7_SPBFUT": {"last": 92.0}, "YDEX_TQBR": {"last": 4000.0}})
    assert all(p.ticker != "BMF7" for p in acc.positions)
    assert "BMF7" in c_msg

    # Reverse cross-alias close: close BMF7 closes legacy BR position
    legacy = PaperAccount(
        user_id="u2",
        user_name="Legacy",
        positions=(PaperPosition(ticker="BR", side="long", entry_price=88.0, notional_rub=100_000.0, opened_at="2026-12-01T00:00:00+00:00"),),
    )
    legacy_closed, lc_msg = close_paper_position(legacy, ticker="BMF7", moex_prices={"BMF7_SPBFUT": {"last": 90.0}})
    assert legacy_closed.positions == ()
    assert "BR" in lc_msg


def test_trader_profile_canonicalizes_pos_and_matches_badges_across_aliases() -> None:
    prices = {
        "GDH7_SPBFUT": {"last": 2900.0},
        "BMF7_SPBFUT": {"last": 90.5},
        "YDEX_TQBR": {"last": 4050.0},
    }
    profile = TraderProfile(watchlist=("BR", "YNDX", "FIVE"))
    assert match_trader_context_badge(profile, ticker="BMF7_SPBFUT", signal_direction="long") == "★ В избранном"
    assert match_trader_context_badge(profile, ticker="YDEX_TQBR", signal_direction="long") == "★ В избранном"
    assert match_trader_context_badge(profile, ticker="X5_TQBR", signal_direction="long") == "★ В избранном"

    profile, open_msg = apply_pos_command(profile, "long GOLD 2880", moex_prices=prices)
    assert len(profile.positions) == 1
    assert profile.positions[0].ticker == "GDH7"
    assert "GDH7" in open_msg

    # Cross-alias badge for open position
    badge = match_trader_context_badge(profile, ticker="GDH7_SPBFUT", signal_direction="short")
    assert "ПРОТИВ ПОЗИЦИИ LONG GDH7" in badge

    # Replace via alias deduplicates instead of creating a second entry
    profile, rep_msg = apply_pos_command(profile, "short GD 2910", moex_prices=prices)
    assert len(profile.positions) == 1
    assert profile.positions[0].ticker == "GDH7"
    assert profile.positions[0].side == "short"
    assert "GDH7" in rep_msg

    # Close via alias
    profile, close_msg = apply_pos_command(profile, "close GOLD", moex_prices=prices)
    assert profile.positions == ()
    assert "GDH7" in close_msg

    # Legacy stored BR position closed via BMF7
    legacy_profile = TraderProfile(
        positions=(ManualPosition(ticker="BR", side="long", entry_price=89.0, opened_at="2026-12-01T00:00:00+00:00"),)
    )
    legacy_profile, l_msg = apply_pos_command(legacy_profile, "close BMF7", moex_prices=prices)
    assert legacy_profile.positions == ()
    assert "BR" in l_msg


def test_channel_performance_zero_safe_pct_and_readonly_fallback(tmp_path: Path) -> None:
    assert _fmt_pct(-0.001, decimals=2) == "0.00%"
    assert _fmt_pct(-0.02, decimals=1) == "0.0%"
    assert _fmt_pct(0.0, decimals=2) == "0.00%"
    assert _fmt_pct(1.25, decimals=2) == "+1.25%"
    assert _fmt_pct(-1.25, decimals=2) == "-1.25%"

    sig = SignalOutcomeObservation(
        signal_id="s1",
        ticker="BMF7",
        instrument_id="BMF7_SPBFUT",
        signal_type="price_jump",
        direction="long",
        detected_at=datetime(2026, 12, 18, 12, 0, tzinfo=UTC),
        entry_price=90.0,
        best_return_pct=-0.001,
        best_horizon_seconds=60,
    )
    report = ChannelPerformanceReport(
        period_start=date(2026, 12, 12),
        period_end=date(2026, 12, 19),
        total_evaluated=1,
        positive_count=0,
        negative_count=1,
        total_return_pct=-0.001,
        avg_positive_return_pct=0.0,
        avg_negative_return_pct=-0.001,
        median_realization_minutes=1.0,
        equity_curve=(0.0, -0.001),
        by_horizon=(
            HorizonBucketSummary(horizon_seconds=60, label="1м", total_count=1, positive_count=0, total_return_pct=-0.02, avg_return_pct=-0.02),
            HorizonBucketSummary(horizon_seconds=300, label="5м", total_count=1, positive_count=1, total_return_pct=0.5, avg_return_pct=0.5),
        ),
        best_signal=sig,
        top_signals=(sig,),
        by_type=(
            SignalTypeSummary(
                label="Импульс цены",
                total_count=1,
                positive_count=0,
                total_return_pct=-0.001,
                best_return_pct=-0.001,
                best_ticker="BMF7",
            ),
        ),
        observations=(sig,),
    )
    caption = render_channel_performance_caption(report)
    assert "-0.00%" not in caption
    assert "0.00%" in caption
    png = render_channel_performance_png(report)
    assert png.startswith(b"\x89PNG")

    # Verify dry_run fallback to tempdir when var/ is read-only
    from tinvest_signal_engine.services import channel_performance as cp_svc

    class _FakeStore:
        _connection = object()
        connection = _connection

        def close(self) -> None:
            pass

    class _FakePriceSource:
        def __init__(self, **_kwargs) -> None:
            pass

        def close(self) -> None:
            pass

    class _FakeUseCase:
        def __init__(self, **_kwargs) -> None:
            pass

        def execute(self, **_kwargs):
            return report

    fake_settings = SimpleNamespace(
        clickhouse_http_url="http://ch:8123",
        clickhouse_http_username="u",
        clickhouse_http_password="p",
        telegram_bot_token=None,
        telegram_chat_id=None,
        telegram_message_thread_id=None,
    )
    fallback_file = tmp_path / "channel-performance-dashboard.png"
    orig_mkdir = Path.mkdir

    def _ro_mkdir(self, *args, **kwargs):
        if str(self).startswith("var/channel-performance"):
            raise OSError(30, "Read-only file system")
        return orig_mkdir(self, *args, **kwargs)

    with (
        patch.object(cp_svc, "connect_reliable_processing_store", return_value=_FakeStore()),
        patch.object(cp_svc, "ClickHouseForwardPriceSource", _FakePriceSource),
        patch.object(cp_svc, "GenerateChannelPerformanceReport", _FakeUseCase),
        patch.object(cp_svc.tempfile, "gettempdir", return_value=str(tmp_path)),
        patch.object(Path, "mkdir", _ro_mkdir),
    ):
        cp_svc.run_once(settings=fake_settings, dry_run=True)

    assert fallback_file.exists()
    assert fallback_file.read_bytes().startswith(b"\x89PNG")
