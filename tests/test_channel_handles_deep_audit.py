"""Offline regression suite verifying Waves 1-5 deep audit of all 40 channel tool handles."""

from __future__ import annotations

from datetime import UTC, date, datetime, timedelta, timezone
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.domain.breakout_radar import scan_pdh_pdl_breakouts
from tinvest_signal_engine.domain.chart_models import (
    WeekdayStatBucket,
    build_breadth_summary_data,
    build_weekday_stats_data,
    format_pulse_basis,
)
from tinvest_signal_engine.domain.divergence_radar import scan_market_divergences
from tinvest_signal_engine.domain.futures_expiration import (
    normalize_user_ticker_query,
    upcoming_all_expirations,
)
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.news_flow_anomaly import (
    NewsFlowAnomaly,
    format_news_flow_anomalies_html,
)
from tinvest_signal_engine.domain.price_alerts import apply_alert_command
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    ZERO_TOKEN_COMMANDS,
)
from tinvest_signal_engine.domain.trader_profile import (
    TraderProfile,
    apply_watch_command,
)
from tinvest_signal_engine.domain.volatility_scanner import scan_moex_volatility
from tinvest_signal_engine.services.market_pulse import ClickHouseMoexStatsAdapter


def test_bot_menu_71_and_zero_token_subset_preserved() -> None:
    assert len(BOT_MENU_COMMANDS) >= 71
    menu_names = {cmd for cmd, _ in BOT_MENU_COMMANDS}
    assert {c.lstrip("/") for c in ZERO_TOKEN_COMMANDS} <= menu_names


def test_normalize_user_ticker_query_supports_russian_and_aliases() -> None:
    assert normalize_user_ticker_query("сбер") == "SBER"
    assert normalize_user_ticker_query("Сбербанк") == "SBER"
    assert normalize_user_ticker_query("золото") == "GD"
    assert normalize_user_ticker_query("нефть") == "BM"
    assert normalize_user_ticker_query("газ") == "NG"
    assert normalize_user_ticker_query("юань") == "CR"
    assert normalize_user_ticker_query("сишка") == "SI"
    assert normalize_user_ticker_query("биткоин") == "BTCUSDPERPA"
    assert normalize_user_ticker_query("самолёт") == "SMLT"
    assert normalize_user_ticker_query("$sber") == "SBER"


def test_format_pulse_basis_flags_weekday_night() -> None:
    msk = timezone(timedelta(hours=3))
    is_closed, note = format_pulse_basis(datetime(2026, 12, 24, 3, 10, tzinfo=msk))
    assert is_closed is True
    assert "среды, 23 дек" in note
    assert "ночной перерыв" in note


def test_market_pulse_fallback_scopes_per_instrument_latest_day() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://localhost:8123", password="x")
    queries: list[str] = []

    def fake_query(sql: str, **_kw: object) -> list[dict[str, object]]:
        queries.append(sql)
        return []

    adapter._query_json = fake_query  # type: ignore[method-assign]
    adapter.fetch_latest_prices(at=datetime(2026, 12, 24, 0, 10, tzinfo=UTC))
    assert len(queries) == 2
    assert "GROUP BY instrument_id, d" in queries[1]
    assert "argMax(d_last_px, d)" in queries[1]


def test_fetch_prev_day_levels_avoids_two_day_shift_off_hours() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://localhost:8123", password="x")

    def fake_query(_sql: str, **_kw: object) -> list[dict[str, object]]:
        return [
            {"instrument_id": "SBER_TQBR", "d": "2026-12-22", "hi": 268.0, "lo": 262.0, "cl": 266.0, "op": 263.0, "main_cl": 265.5},
            {"instrument_id": "SBER_TQBR", "d": "2026-12-23", "hi": 274.5, "lo": 267.0, "cl": 273.8, "op": 267.5, "main_cl": 273.5},
        ]

    adapter._query_json = fake_query  # type: ignore[method-assign]
    # Thursday 03:10 MSK (before open: today has no ticks yet -> 2026-12-23 IS PDH/PDL)
    levels = adapter.fetch_prev_day_levels(at=datetime(2026, 12, 24, 0, 10, tzinfo=UTC))
    assert levels["SBER_TQBR"]["pdh"] == 274.5
    assert levels["SBER_TQBR"]["pdl"] == 267.0


def test_fetch_intraday_series_expands_weekday_morning_lookback() -> None:
    adapter = ClickHouseMoexStatsAdapter(base_url="http://localhost:8123", password="x")
    captured: list[str] = []

    def fake_query(sql: str) -> list[dict[str, object]]:
        captured.append(sql)
        return []

    adapter._query_json = fake_query  # type: ignore[method-assign]
    # Thursday 03:10 MSK (00:10 UTC) -> must look back >= 36h (to Wednesday session), not just 8h
    adapter.fetch_intraday_series("SBER", hours=8, at=datetime(2026, 12, 24, 0, 10, tzinfo=UTC))
    assert captured
    assert "2026-12-22 12:10:00" in captured[0]


def test_breadth_breakouts_and_volatility_share_identical_pdh_pdl_counts() -> None:
    prices = {
        "SBER_TQBR": {"last": 275.0, "change_pct": 1.2},
        "GAZP_TQBR": {"last": 120.0, "change_pct": -1.0},
        "BTCUSDPERPA_SPBDMFUT": {"last": 48000.0, "change_pct": 5.0},
        "ANTPERPA_SPBDMFUT": {"last": 100.0, "change_pct": 4.0},
    }
    levels = {
        "SBER_TQBR": {"pdh": 272.0, "pdl": 266.0, "prev_close": 271.0, "last": 275.0},
        "GAZP_TQBR": {"pdh": 125.0, "pdl": 121.0, "prev_close": 122.0, "last": 120.0},
        "BTCUSDPERPA_SPBDMFUT": {"pdh": 46000.0, "pdl": 44000.0, "prev_close": 45500.0, "last": 48000.0},
        "ANTPERPA_SPBDMFUT": {"pdh": 95.0, "pdl": 90.0, "prev_close": 94.0, "last": 100.0},
    }
    breadth = build_breadth_summary_data(prices, levels)
    brk = scan_pdh_pdl_breakouts(prices, levels)
    vol = scan_moex_volatility(prices, levels, today=date(2026, 12, 24))
    assert breadth is not None
    assert breadth.above_pdh == brk.total_above_pdh == vol.total_breakouts_up == 1
    assert breadth.below_pdl == brk.total_below_pdl == vol.total_breakouts_down == 1


def test_upcoming_all_expirations_includes_monthly_and_skips_holidays() -> None:
    items = upcoming_all_expirations(date(2026, 12, 24), count=6)
    assert items[0].quarter_code == "NGZ6"
    assert items[0].expiration_date == date(2026, 12, 28)
    assert items[0].is_rollover_window is True
    assert items[1].quarter_code == "BMF7"
    # Jan 1-3, 2027 are MOEX holidays/weekend -> first trading day is Jan 4
    assert items[1].expiration_date == date(2027, 1, 4)
    assert any(it.quarter_code == "H7" for it in items)


def test_weekday_stats_prefers_moex_weekdays_for_best_day() -> None:
    buckets = [
        WeekdayStatBucket(1, "Пн", "Понедельник", 15, 62.0, 0.2),
        WeekdayStatBucket(2, "Вт", "Вторник", 12, 55.0, 0.1),
        WeekdayStatBucket(6, "Сб", "Суббота", 5, 100.0, 0.5),
    ]
    data = build_weekday_stats_data(buckets, days=14)
    assert data is not None
    assert data.best_day is not None
    assert data.best_day.label_ru == "Пн"


def test_anomalies_filters_neo_and_crypto_silent_moves() -> None:
    now = datetime(2026, 12, 24, 0, 10, tzinfo=UTC)
    anoms = (
        NewsFlowAnomaly("SILENT_MOVE", "ANTPERPA", "", "тихо", now, -3.5, 0),
        NewsFlowAnomaly("SILENT_MOVE", "SBER", "", "тихо", now, 2.1, 0),
    )
    out = format_news_flow_anomalies_html(anoms)
    assert "ANTPERPA" not in out
    assert "SBER" in out


def test_divergence_radar_rejects_nan_and_prefers_active_contracts() -> None:
    quotes = (
        GlobalQuote("GC=F", "Gold", 3600.0, float("nan")),
        GlobalQuote("BZ=F", "Brent", 90.0, 2.0),
    )
    prices = {
        "GDZ6_SPBFUT": {"last": 3600.0, "change_pct": 0.0},
        "BMF7_SPBFUT": {"last": 90.0, "change_pct": 0.1},
    }
    snap = scan_market_divergences(quotes, prices)
    assert all("GDZ6" not in x.pair_label for x in snap.global_moex)
    assert any("BMF7" in x.pair_label for x in snap.global_moex)


def test_zero_token_command_has_zero_unknown_command_fallbacks() -> None:
    from tinvest_signal_engine.services import trader_copilot_service as copilot

    fake_rc = MagicMock()
    fake_rc.get.return_value = None
    fake_rc.zcard.return_value = 0
    fake_rc.hgetall.return_value = {}
    fake_catalog = MagicMock()
    fake_catalog.get_active_catalog.return_value = ()
    with (
        patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=fake_rc),
        patch.object(copilot, "_get_shared_signal_catalog_provider", return_value=fake_catalog),
        patch("tinvest_signal_engine.services.preopen_gap_service.render_preopen_gaps_html", return_value="<b>Гэпы</b>"),
        patch("tinvest_signal_engine.services.visual_card_service.fetch_recent_delivered_signals", return_value=[]),
        patch("tinvest_signal_engine.services.visual_card_service.fetch_signal_type_stats", return_value=[]),
        patch("tinvest_signal_engine.services.global_venues_service.load_global_venues_view", return_value=((), None)),
    ):
        for cmd in (*sorted(ZERO_TOKEN_COMMANDS), "/swing"):
            out = copilot._render_zero_token_command(cmd, cmd)
            assert "Неизвестная команда." not in out, f"{cmd} returned unknown command"


def test_watch_and_alert_accept_russian_tickers() -> None:
    prof, msg_w = apply_watch_command(TraderProfile(), "сбер золото")
    assert prof.watchlist == ("SBER", "GD")
    assert "SBER" in msg_w
    alerts, msg_a = apply_alert_command((), "сбер > 280,5", chat_id="1")
    assert len(alerts) == 1
    assert alerts[0].ticker == "SBER"
    assert alerts[0].target_price == 280.5
    assert "SBER" in msg_a


def test_alert_repeat_callback_is_handled() -> None:
    from tinvest_signal_engine.services import trader_copilot_service as copilot

    fake_rc = MagicMock()
    fake_rc.get.return_value = None
    mock_answer = MagicMock()
    with patch("tinvest_signal_engine.services.market_pulse.build_redis_client", return_value=fake_rc):
        copilot._handle_callback_query(
            client=MagicMock(),
            token="tok",
            cb_query={
                "id": "cb-rep",
                "from": {"id": 1, "first_name": "U"},
                "data": "alert:repeat:abc123",
                "message": {"message_id": 10, "chat": {"id": 1, "type": "private"}},
            },
            use_case=None,
            answer_callback_query=mock_answer,
            edit_message_text=MagicMock(),
            send_command_reply=MagicMock(),
        )
    mock_answer.assert_called_once()
    assert mock_answer.call_args.kwargs.get("show_alert") is True
