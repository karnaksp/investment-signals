"""Batch 90 tests (Stages 367-370): /snap & /check cross-alias matching, sector accuracy, zero-safe formatting."""

from __future__ import annotations

from datetime import datetime, timedelta, timezone
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.adapters.visual_cards import render_ticker_snapshot_png
from tinvest_signal_engine.domain.chart_models import SECTOR_MAP
from tinvest_signal_engine.domain.moex_schedule import (
    MoexSessionClock,
    compute_moex_session_clock,
)
from tinvest_signal_engine.domain.portfolio_radar import format_portfolio_radar_html
from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
    format_portfolio_stress_html,
)
from tinvest_signal_engine.domain.pretrade_checklist import (
    _classify_position_sector,
    evaluate_pretrade_checklist,
)
from tinvest_signal_engine.domain.price_alerts import PriceAlert
from tinvest_signal_engine.domain.recent_signals_view import (
    RecentDeliveredSignal,
    format_recent_signals_html,
)
from tinvest_signal_engine.domain.signal_stats_view import (
    SignalTypeStatRow,
    format_signal_stats_html,
)
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_ticker_snapshot_html,
)
from tinvest_signal_engine.domain.trader_profile import (
    ManualPosition,
    TraderProfile,
    apply_pos_command,
    format_portfolio_context_for_copilot,
    format_watchlist_live_html,
)


def _sample_clock() -> MoexSessionClock:
    return compute_moex_session_clock(
        datetime(2026, 12, 16, 12, 0, tzinfo=timezone(timedelta(hours=3))).astimezone(timezone.utc)
    )


# ---------------------------------------------------------------------------
# Stage 367: /snap cross-alias matching & visual card text
# ---------------------------------------------------------------------------


def test_snap_html_zero_safe_and_two_decimal_brent_pivots() -> None:
    snap = TickerSnapshotData(
        ticker="BMF7",
        display_name="Мини-Brent",
        sector="Фьючерсы",
        last_price=89.0,
        change_pct=-0.001,
        change_5m_pct=-0.002,
        pdh=90.0,
        pdl=88.0,
        prev_close=89.0,
        in_watchlist=True,
        position_side="long",
        position_entry=89.0,
        position_pnl_pct=-0.001,
    )
    out = format_ticker_snapshot_html(snap)
    assert "-0.00%" not in out
    assert "0.00%" in out
    assert "P 89.00" in out
    assert "S1 88.00" in out
    assert "R1 90.00" in out


def test_snap_html_above_pdh_below_pdl_zero_safe() -> None:
    snap = TickerSnapshotData(
        ticker="BMF7",
        display_name="Мини-Brent",
        sector="Фьючерсы",
        last_price=90.0001,
        change_pct=0.0,
        pdh=90.0,
        pdl=88.0,
        prev_close=89.0,
    )
    out = format_ticker_snapshot_html(snap)
    assert "-0.00%" not in out
    assert "выше PDH (0.00%)" in out


def test_snap_png_without_levels_renders_cleanly() -> None:
    snap = TickerSnapshotData(
        ticker="BMF7",
        display_name="Мини-Brent",
        sector="Фьючерсы",
        last_price=89.0,
        change_pct=0.0,
    )
    png = render_ticker_snapshot_png(snap, updated_label="12:30 МСК")
    assert png.startswith(b"\x89PNG")
    assert len(png) > 10_000


def test_snap_service_matches_aliases_and_forts_roots() -> None:
    from tinvest_signal_engine.services import visual_card_service as vcs

    prices = {
        "BMF7_SPBFUT": {"last": 89.5, "change_pct": 0.4, "change_5m_pct": 0.1},
        "YDEX_TQBR": {"last": 4200.0, "change_pct": 1.2, "change_5m_pct": 0.0},
    }
    profile = TraderProfile(
        watchlist=("BR", "YNDX"),
        positions=(
            ManualPosition(ticker="BR", side="long", entry_price=88.0, opened_at="2026-12-19T00:00:00+00:00"),
        ),
    )
    alerts = [
        PriceAlert(alert_id="a1", ticker="YNDX", condition="gt", target_price=4300.0, chat_id="1", thread_id=None, created_at="2026-12-19T00:00:00+00:00"),
        PriceAlert(alert_id="a2", ticker="BR", condition="lt", target_price=87.0, chat_id="1", thread_id=None, created_at="2026-12-19T00:00:00+00:00"),
    ]

    def _fake_load(_rc: object, key: str) -> dict[str, dict[str, float]]:
        if key == "market:moex:prices":
            return prices
        return {}

    fake_regime = SimpleNamespace(session_phase=SimpleNamespace(value="MAIN_SESSION"))
    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(vcs, "_load_dict", side_effect=_fake_load),
        patch.object(vcs, "RedisMarketRegimeStore") as m_reg,
        patch.object(vcs, "RedisTraderProfileStore") as m_prof,
        patch("tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore") as m_al,
        patch.object(vcs, "RedisNewsHubStore") as m_news,
        patch.object(vcs, "fetch_recent_delivered_signals", return_value=[]),
    ):
        m_reg.return_value.load_regime.return_value = fake_regime
        m_prof.return_value.load.return_value = profile
        m_al.return_value.load.return_value = alerts
        m_news.return_value.recent_clusters.return_value = []

        snap_br, res_br = vcs._assemble_ticker_snapshot_data("BMF7")
        assert snap_br is not None
        assert res_br == "BMF7"
        assert snap_br.in_watchlist is True
        assert snap_br.position_side == "long"
        assert snap_br.position_entry == 88.0
        assert snap_br.alert_summaries == ("≤87",)

        snap_ydex, res_ydex = vcs._assemble_ticker_snapshot_data("YDEX")
        assert snap_ydex is not None
        assert res_ydex == "YDEX"
        assert snap_ydex.in_watchlist is True
        assert snap_ydex.alert_summaries == ("≥4300",)


# ---------------------------------------------------------------------------
# Stage 368: /check cross-alias news & position risk gates
# ---------------------------------------------------------------------------


def test_check_sector_classifier() -> None:
    assert _classify_position_sector("BR") == "Фьючерсы"
    assert _classify_position_sector("BMF7") == "Фьючерсы"
    assert _classify_position_sector("W4F7") == "Фьючерсы"
    assert _classify_position_sector("NGZ6") == "Фьючерсы"
    assert _classify_position_sector("IMOEXF") == "Фьючерсы"
    assert _classify_position_sector("USDRUBF") == "Фьючерсы"
    assert _classify_position_sector("YNDX") == "IT и ритейл"
    assert _classify_position_sector("HHRU") == "IT и ритейл"
    assert _classify_position_sector("SBER") == "Финансы"
    assert _classify_position_sector("PLZL") == "Металлы"


def test_check_detects_opposite_position_across_aliases_and_forts() -> None:
    res_brent = evaluate_pretrade_checklist(
        ticker="BMF7",
        side="long",
        last_price=89.0,
        pdh=None,
        pdl=None,
        clock=_sample_clock(),
        risk_rub=10_000,
        open_positions=[ManualPosition(ticker="BR", side="short", entry_price=90.0, opened_at="")],
        sector="Фьючерсы",
        anti_tilt_warning=None,
        recent_news=(),
    )
    conc = next(g for g in res_brent.gates if g.title == "Концентрация")
    assert conc.status == "fail"
    lvl = next(g for g in res_brent.gates if g.title == "Уровни PDH/PDL")
    assert "пред. сессии" in lvl.detail
    assert "прошлого дня" not in lvl.detail

    res_ydex = evaluate_pretrade_checklist(
        ticker="YDEX",
        side="long",
        last_price=4200.0,
        pdh=4300.0,
        pdl=4100.0,
        clock=_sample_clock(),
        risk_rub=10_000,
        open_positions=[ManualPosition(ticker="YNDX", side="short", entry_price=4250.0, opened_at="")],
        sector="IT и ритейл",
        anti_tilt_warning=None,
        recent_news=(),
    )
    conc_y = next(g for g in res_ydex.gates if g.title == "Концентрация")
    assert conc_y.status == "fail"


def test_check_service_matches_news_via_cluster_matches_ticker() -> None:
    from tinvest_signal_engine.services import visual_card_service as vcs

    prices = {"BMF7_SPBFUT": {"last": 89.0, "change_pct": 0.2}}
    cluster = SimpleNamespace(
        tickers=("BR",),
        sentiment="NEGATIVE",
        title="Нефть Brent падает на новостях ОПЕК+",
    )
    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(vcs, "_load_dict", side_effect=lambda _rc, k: prices if k == "market:moex:prices" else {}),
        patch.object(vcs, "RedisTraderProfileStore") as m_prof,
        patch("tinvest_signal_engine.adapters.redis_trade_journal.RedisTradeJournalStore") as m_j,
        patch.object(vcs, "RedisNewsHubStore") as m_news,
    ):
        m_prof.return_value.load.return_value = TraderProfile(risk_rub=10_000)
        m_j.return_value.load.return_value = []
        m_news.return_value.recent_clusters.return_value = [cluster]

        res, resolved, err, _px = vcs._evaluate_pretrade_checklist("BMF7", "long")
        assert err is None
        assert resolved == "BMF7"
        assert res is not None
        news_gate = next(g for g in res.gates if g.title == "Новостной фон")
        assert news_gate.status == "warn"
        assert "Brent" in news_gate.detail


# ---------------------------------------------------------------------------
# Stage 369: /portfolio & /stress sector aliases & zero-safe formatting
# ---------------------------------------------------------------------------


def test_sector_map_contains_yndx_and_hhru() -> None:
    assert SECTOR_MAP["YNDX"] == "IT и ритейл"
    assert SECTOR_MAP["HHRU"] == "IT и ритейл"


def test_portfolio_radar_and_stress_zero_safe_formatting() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    profile = TraderProfile(
        positions=(
            ManualPosition(ticker="YNDX", side="long", entry_price=4000.0, opened_at=now.isoformat()),
            ManualPosition(ticker="HHRU", side="long", entry_price=3500.0, opened_at=now.isoformat()),
        ),
    )
    prices = {
        "YDEX_TQBR": {"last": 3999.98},
        "HEAD_TQBR": {"last": 3500.0},
    }
    radar = format_portfolio_radar_html(
        profile=profile,
        alerts=[],
        journal=[],
        moex_prices=prices,
        now=now,
    )
    assert "-0.00%" not in radar
    assert "0.00%" in radar
    assert "IT и ритейл" in radar

    # Hedged portfolio produces exact 0 ₽ / 0.00% without negative zero
    rep = compute_portfolio_stress(
        [
            StressPositionInput(ticker="SBER", side="long", notional_rub=100_000, sector="Финансы"),
            StressPositionInput(ticker="SBERP", side="short", notional_rub=100_000.01, sector="Финансы"),
        ]
    )
    stress_html = format_portfolio_stress_html(rep)
    assert "-0 ₽" not in stress_html
    assert "-0.00%" not in stress_html
    assert "0 ₽" in stress_html
    assert "0.00%" in stress_html


# ---------------------------------------------------------------------------
# Stage 370: /stats, /signals, /watch, /pos zero-safe & level fallback
# ---------------------------------------------------------------------------


def test_stats_and_recent_signals_zero_safe() -> None:
    stats_html = format_signal_stats_html(
        [
            SignalTypeStatRow(
                signal_type="liquidity_sweep_high",
                count=2,
                positive_count=1,
                win_rate_pct=50.0,
                avg_return_pct=-0.001,
                best_return_pct=-0.002,
                best_ticker="SBER",
            )
        ],
        days=7,
    )
    assert "-0.00%" not in stats_html
    assert "0.00%" in stats_html

    rec_html = format_recent_signals_html(
        [
            RecentDeliveredSignal(
                ticker="SBER",
                signal_type="liquidity_sweep_high",
                direction="long",
                delivered_at_msk="19.12 12:00",
                best_return_pct=-0.001,
            )
        ]
    )
    assert "-0.00%" not in rec_html
    assert "<b>0.00%</b>" in rec_html


def test_watchlist_level_fallback_and_pos_zero_safe() -> None:
    profile = TraderProfile(
        watchlist=("BR",),
        positions=(ManualPosition(ticker="SBER", side="long", entry_price=300.0, opened_at=""),),
    )
    prices = {
        "BMF7_SPBFUT": {"last": 91.0, "change_pct": -0.001, "change_5m_pct": 0.0},
        "SBER_TQBR": {"last": 299.995},
    }
    # Level stored under alias key BR_SPBFUT instead of BMF7_SPBFUT
    levels = {
        "BR_SPBFUT": {"pdh": 90.0, "pdl": 88.0},
    }
    wl = format_watchlist_live_html(profile, prices, levels)
    assert "-0.00%" not in wl
    assert "0.00%" in wl
    assert "[выше PDH]" in wl

    _, pos_html = apply_pos_command(profile, "", moex_prices=prices)
    assert "-0.00%" not in pos_html
    assert "0.00%" in pos_html

    ctx = format_portfolio_context_for_copilot(profile, moex_prices=prices)
    assert "-0.00%" not in ctx
    assert "PnL 0.00%" in ctx
