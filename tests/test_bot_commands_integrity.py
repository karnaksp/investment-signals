"""Integrity checks for Telegram bot commands, menu metadata, HTML tag balance, and callbacks."""

from __future__ import annotations

import re
from datetime import UTC, datetime

from tinvest_signal_engine.domain.atr_stops import (
    compute_atr_stop_plan,
    format_atr_plan_html,
    format_atr_usage_html,
)
from tinvest_signal_engine.domain.bond_calculator import (
    compute_bond_yield,
    format_bond_usage_html,
    format_bond_yield_html,
)
from tinvest_signal_engine.domain.breakout_radar import (
    format_breakout_radar_html,
    scan_pdh_pdl_breakouts,
)
from tinvest_signal_engine.domain.cbr_benchmark import (
    compute_cbr_benchmark,
    format_cbr_benchmark_html,
    format_cbr_usage_html,
)
from tinvest_signal_engine.domain.compound_calculator import (
    compute_compound_growth,
    format_compound_html,
    format_compound_usage_html,
    format_drawdown_recovery_html,
)
from tinvest_signal_engine.domain.divergence_radar import (
    format_divergence_radar_html,
    scan_market_divergences,
)
from tinvest_signal_engine.domain.dividend_calculator import (
    compute_dividend_math,
    format_div_usage_html,
    format_dividend_math_html,
)
from tinvest_signal_engine.domain.futures_curve_view import (
    build_futures_curves,
    format_futures_curves_overview_html,
)
from tinvest_signal_engine.domain.futures_expiration import (
    format_futures_expiration_html,
)
from tinvest_signal_engine.domain.fx_contour import (
    compute_fx_contour_snapshot,
    format_fx_contour_html,
)
from tinvest_signal_engine.domain.kelly_calculator import (
    compute_kelly,
    format_kelly_html,
    format_kelly_usage_html,
)
from tinvest_signal_engine.domain.llm_budget import LlmBudgetSnapshot
from tinvest_signal_engine.domain.margin_calculator import (
    compute_margin_carry,
    format_margin_carry_html,
    format_margin_usage_html,
)
from tinvest_signal_engine.domain.market_regime import CalendarEvent, GlobalQuote
from tinvest_signal_engine.domain.moex_fee_calculator import (
    compute_moex_fee_breakdown,
    format_fee_breakdown_html,
    format_fee_usage_html,
)
from tinvest_signal_engine.domain.moex_schedule import (
    compute_moex_session_clock,
    format_moex_session_html,
)
from tinvest_signal_engine.domain.personal_digest import (
    PersonalDigestData,
    format_personal_digest_html,
)
from tinvest_signal_engine.domain.pivot_levels import (
    compute_pivot_levels,
    format_pivot_levels_html,
    format_pivot_usage_html,
)
from tinvest_signal_engine.domain.portfolio_stress import (
    StressPositionInput,
    compute_portfolio_stress,
    format_portfolio_stress_html,
)
from tinvest_signal_engine.domain.pretrade_checklist import (
    evaluate_pretrade_checklist,
    format_check_usage_html,
    format_pretrade_checklist_html,
)
from tinvest_signal_engine.domain.price_alerts import PriceAlert, format_alert_list_html
from tinvest_signal_engine.domain.recent_signals_view import (
    RecentDeliveredSignal,
    format_recent_signals_html,
)
from tinvest_signal_engine.domain.risk_calculator import (
    compute_position_size,
    format_position_size_html,
    format_riskcalc_usage_html,
)
from tinvest_signal_engine.domain.rr_calculator import (
    compute_risk_reward,
    format_rr_html,
    format_rr_usage_html,
)
from tinvest_signal_engine.domain.ru_tax_calculator import (
    compute_ru_investment_tax,
    format_ru_tax_html,
    format_ru_tax_usage_html,
)
from tinvest_signal_engine.domain.signal_stats_view import (
    SignalTypeStatRow,
    format_signal_stats_html,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_alert_list_keyboard,
    build_chart_action_keyboard,
    build_compare_action_keyboard,
    build_compass_nav_keyboard,
    build_curve_roots_keyboard,
    build_heatmap_sector_keyboard,
    build_main_menu_keyboard,
    build_notes_list_keyboard,
    build_pairs_spread_keyboard,
    build_secondary_menu_keyboard,
    build_signal_action_keyboard,
    build_signals_quick_keyboard,
    build_spread_action_keyboard,
    build_stats_window_keyboard,
    build_visual_cross_nav_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    ZERO_TOKEN_COMMANDS,
    format_calendar_command_html,
    format_glossary_command_html,
    format_health_command_html,
    format_help_command_html,
    format_metals_command_html,
    format_news_command_html,
    format_rub_command_html,
    format_shadow_command_html,
)
from tinvest_signal_engine.domain.ticker_snapshot import (
    TickerSnapshotData,
    format_snap_usage_html,
    format_ticker_snapshot_html,
)
from tinvest_signal_engine.domain.top_tickers_view import (
    TickerSignalStatRow,
    format_top_tickers_html,
)
from tinvest_signal_engine.domain.trade_math import (
    compute_average_entry,
    compute_trade_pnl,
    format_avg_entry_html,
    format_avg_usage_html,
    format_pnl_usage_html,
    format_trade_pnl_html,
)
from tinvest_signal_engine.domain.trader_notes import (
    TraderNote,
    format_notes_list_html,
)
from tinvest_signal_engine.domain.trader_profile import (
    TraderProfile,
    format_watchlist_live_html,
)
from tinvest_signal_engine.domain.volatility_scanner import (
    format_volatility_scan_html,
    scan_moex_volatility,
)

_TAG_RE = re.compile(r"<(/?)(b|i|code|u|s|pre)(?:\s[^>]*)?>", re.IGNORECASE)
_CMD_RE = re.compile(r"^[a-z0-9_]{1,32}$")


def _assert_balanced_telegram_html(text: str, label: str) -> None:
    stack: list[str] = []
    for m in _TAG_RE.finditer(text):
        closing = m.group(1) == "/"
        tag = m.group(2).lower()
        if not closing:
            stack.append(tag)
        else:
            assert stack, f"Unbalanced HTML tag </{tag}> in {label}: {stack}"
            assert stack[-1] == tag, f"Unbalanced HTML tag </{tag}> in {label}: {stack}"
            stack.pop()
    assert not stack, f"Unclosed HTML tags in {label}: {stack}"


def test_bot_menu_commands_constraints_and_sync() -> None:
    assert len(BOT_MENU_COMMANDS) <= 100
    seen: set[str] = set()
    for cmd, desc in BOT_MENU_COMMANDS:
        assert _CMD_RE.match(cmd), f"Invalid Telegram command name: {cmd!r}"
        assert 3 <= len(desc) <= 256, f"Invalid description length for {cmd!r}: {len(desc)}"
        assert cmd not in seen, f"Duplicate menu command: {cmd!r}"
        seen.add(cmd)

    missing_in_menu = {c.lstrip("/") for c in ZERO_TOKEN_COMMANDS} - seen
    assert not missing_in_menu, f"ZERO_TOKEN_COMMANDS missing from BOT_MENU_COMMANDS: {sorted(missing_in_menu)}"

    help_html = format_help_command_html("ost_ap_bot")
    assert len(help_html) < 3950, f"/help too long for Telegram: {len(help_html)}"
    missing_in_help = [c for c in sorted(ZERO_TOKEN_COMMANDS) if c not in help_html]
    assert not missing_in_help, f"ZERO_TOKEN_COMMANDS missing from /help: {missing_in_help}"


def test_zero_token_html_formatters_are_balanced() -> None:
    quotes = (
        GlobalQuote(symbol="GC=F", label_ru="Золото", price=2780.5, change_pct=0.8),
        GlobalQuote(symbol="CNY=X", label_ru="USD/CNY", price=7.2512, change_pct=-0.12),
    )
    events = (CalendarEvent(event_date="2026-12-20", category="CBR", title_ru="Заседание ЦБ", time_msk="13:30"),)
    budget = LlmBudgetSnapshot(
        day_utc="2026-12-19",
        daily_limit=150_000,
        total_used=12_500,
        by_feature={"copilot": 12_500},
    )
    sample_alerts = (
        PriceAlert("a1b2c3", "SBER", "gt", 305.0, "1", None, "2026-12-19T12:00:00Z"),
        PriceAlert("d4e5f6", "MXH7", "pdh", None, "1", None, "2026-12-19T12:00:00Z"),
    )
    plan, _ = compute_position_size(ticker="SBER", entry_price=300.0, stop_token="1.5%", risk_rub=10000.0)
    assert plan is not None

    samples = {
        "help": format_help_command_html("ost_ap_bot"),
        "metals_empty": format_metals_command_html(()),
        "metals_full": format_metals_command_html(quotes),
        "rub_empty": format_rub_command_html(None, ()),
        "rub_full": format_rub_command_html(None, quotes),
        "calendar_empty": format_calendar_command_html(()),
        "calendar_full": format_calendar_command_html(events),
        "shadow_empty": format_shadow_command_html(()),
        "shadow_full": format_shadow_command_html(
            [{"signal_type": "x_sig", "n": 10, "positive_rate_pct": 60, "avg_return_bps": 12.5, "gate_status": "SHADOW"}]
        ),
        "health": format_health_command_html(budget=budget, feed_health={"rbc": "ok"}, news_count=12, regime=None),
        "news_empty": format_news_command_html(()),
        "alert_empty": format_alert_list_html(()),
        "alert_full": format_alert_list_html(sample_alerts),
        "riskcalc_usage": format_riskcalc_usage_html(),
        "riskcalc_plan": format_position_size_html(plan),
        "signals_empty": format_recent_signals_html(()),
        "signals_full": format_recent_signals_html(
            (RecentDeliveredSignal("SBER", "stop_sweep_above", "short", "18.12 14:00 МСК", 1.25),)
        ),
        "vol_empty": format_volatility_scan_html(scan_moex_volatility({}, {})),
        "vol_full": format_volatility_scan_html(
            scan_moex_volatility(
                {"SBER_TQBR": {"last": 310.0, "change_pct": 1.5}},
                {"SBER_TQBR": {"pdh": 305.0, "pdl": 295.0, "prev_close": 300.0}},
            )
        ),
        "snap_usage": format_snap_usage_html(),
        "snap_full": format_ticker_snapshot_html(
            TickerSnapshotData("SBER", "Сбербанк", "Финансы", 300.0, 1.2, 0.1, 305.0, 295.0, 298.0, in_watchlist=True)
        ),
        "session": format_moex_session_html(
            compute_moex_session_clock(datetime(2026, 12, 19, 12, 30, tzinfo=UTC))
        ),
        "stats_empty": format_signal_stats_html(()),
        "stats_full": format_signal_stats_html((SignalTypeStatRow("volume_spike", 5, 4, 80.0, 0.5, 1.8, "SBER"),)),
        "check_usage": format_check_usage_html(),
        "check_full": format_pretrade_checklist_html(
            evaluate_pretrade_checklist(
                ticker="SBER", side="long", last_price=300.0, pdh=305.0, pdl=295.0,
                clock=compute_moex_session_clock(datetime(2026, 12, 16, 9, 0, tzinfo=UTC)),
                risk_rub=10000.0, open_positions=(), sector="Финансы", anti_tilt_warning=None, recent_news=(),
            )
        ),
        "watch_live": format_watchlist_live_html(
            TraderProfile(watchlist=("SBER", "GAZP")),
            {"SBER_TQBR": {"last": 300.0, "change_pct": 1.2, "change_5m_pct": 0.1}},
            {"SBER_TQBR": {"pdh": 299.0, "pdl": 290.0}},
        ),
        "divergence": format_divergence_radar_html(scan_market_divergences((), {})),
        "digest": format_personal_digest_html(
            PersonalDigestData("Сб 19.12 · 15:45 МСК", "Выходная", "Закрытие 19:00", 48, "Баланс")
        ),
        "fee_usage": format_fee_usage_html(),
        "fee_full": format_fee_breakdown_html(compute_moex_fee_breakdown(label="SBER", entry_price=300.0, qty=100)),  # type: ignore[arg-type]
        "stress_empty": format_portfolio_stress_html(None),
        "stress_full": format_portfolio_stress_html(
            compute_portfolio_stress((StressPositionInput("SBER", "long", 100000.0, "Финансы"),))
        ),
        "avg_usage": format_avg_usage_html(),
        "avg_full": format_avg_entry_html(compute_average_entry([(270.0, 100), (265.0, 200)])),  # type: ignore[arg-type]
        "pnl_usage": format_pnl_usage_html(),
        "pnl_full": format_trade_pnl_html(compute_trade_pnl(entry_price=270.0, exit_price=280.0, qty=100)),  # type: ignore[arg-type]
        "div_usage": format_div_usage_html(),
        "div_full": format_dividend_math_html(compute_dividend_math(label="SBER", price=270.0, div_rub=34.8, qty=100)),  # type: ignore[arg-type]
        "margin_usage": format_margin_usage_html(),
        "margin_full": format_margin_carry_html(compute_margin_carry(notional_rub=500000.0, leverage=2.0)),  # type: ignore[arg-type]
        "notes_empty": format_notes_list_html(()),
        "notes_full": format_notes_list_html((TraderNote("ab123", "SBER тест 275", "19.12 15:55"),)),
        "kelly_usage": format_kelly_usage_html(),
        "kelly_full": format_kelly_html(compute_kelly(win_rate_pct=55.0, avg_win_pct=2.0, avg_loss_pct=1.0)),  # type: ignore[arg-type]
        "compound_usage": format_compound_usage_html(),
        "compound_full": format_compound_html(compute_compound_growth(start_rub=500000.0, monthly_pct=5.0, months=12)),  # type: ignore[arg-type]
        "dd_recovery": format_drawdown_recovery_html(-20.0, 25.0),
        "rr_usage": format_rr_usage_html(),
        "rr_full": format_rr_html(compute_risk_reward(270.0, 264.0, 288.0, label="SBER")),
        "exp": format_futures_expiration_html(),
        "toptickers": format_top_tickers_html([TickerSignalStatRow("SiH7", 6, 83.0, 0.12, 0.45)], days=14),
        "tax_usage": format_ru_tax_usage_html(),
        "tax_full": format_ru_tax_html(compute_ru_investment_tax(3_400_000.0, loss_offset_rub=500_000.0)),
        "bond_usage": format_bond_usage_html(),
        "bond_full": format_bond_yield_html(compute_bond_yield(72.5, 75.0, 5.0)),
        "atr_usage": format_atr_usage_html(),
        "atr_full": format_atr_plan_html(compute_atr_stop_plan("SBER", 270.0, [5.0], multiplier=1.5)),
        "pivot_usage": format_pivot_usage_html(),
        "pivot_full": format_pivot_levels_html(compute_pivot_levels("SBER", pdh=280.0, pdl=260.0, prev_close=270.0, last_price=272.0)),
        "cbr_usage": format_cbr_usage_html(),
        "cbr_full": format_cbr_benchmark_html(compute_cbr_benchmark(16.0, target_yield_pct=24.0)),
        "breakouts_empty": format_breakout_radar_html(scan_pdh_pdl_breakouts({}, {})),
        "curves_empty": format_futures_curves_overview_html(build_futures_curves({})),
        "fx_empty": format_fx_contour_html(compute_fx_contour_snapshot({}, [])),
        "glossary": format_glossary_command_html(),
    }
    for name, body in samples.items():
        _assert_balanced_telegram_html(body, name)


def test_all_inline_keyboards_round_trip_valid_callbacks() -> None:
    alerts = (
        PriceAlert("a1b2c3", "SBER", "gt", 305.0, "1", None, "2026-12-19T12:00:00Z"),
        PriceAlert("d4e5f6", "GDH7", "pdl", None, "1", None, "2026-12-19T12:00:00Z"),
    )
    keyboards = [
        build_main_menu_keyboard(),
        build_secondary_menu_keyboard(),
        build_compass_nav_keyboard("market"),
        build_signal_action_keyboard("SBER", "long"),
        build_signal_action_keyboard("SBER", "long", include_feedback=True),
        build_chart_action_keyboard("SBER", active_tf="1d"),
        build_compare_action_keyboard("SBER", "GAZP", active_tf="3d"),
        build_heatmap_sector_keyboard(),
        build_alert_list_keyboard(alerts),
        build_signals_quick_keyboard(["SBER", "GAZP", "LKOH"]),
        build_spread_action_keyboard("SBER", "SBERP", active_tf="3d"),
        build_notes_list_keyboard((TraderNote("ab123", "SBER", "19.12 15:55"),)),
        build_curve_roots_keyboard(["CR", "SI", "MX", "BM"], active_root="CR"),
        build_stats_window_keyboard("hr", active_days=14),
        build_stats_window_keyboard("wd", active_days=30),
        build_stats_window_keyboard("tp", active_days=7),
        build_visual_cross_nav_keyboard([("📈 Кривые", "nav:curve"), ("💵 FX РФ", "nav:fx")]),
        build_pairs_spread_keyboard([("SNGS", "SNGSP"), ("SBER", "SBERP")]),
    ]
    for kb in keyboards:
        assert kb is not None
        for row in kb["inline_keyboard"]:
            for btn in row:
                raw_cb = str(btn["callback_data"])
                assert len(raw_cb.encode("utf-8")) <= 64, f"callback_data >64B: {raw_cb!r}"
                assert parse_callback_data(raw_cb) is not None, f"Unparseable callback_data: {raw_cb!r}"


def test_news_command_ranks_financial_news_above_generic_tass() -> None:
    from types import SimpleNamespace

    clusters = [
        SimpleNamespace(title="Общая новость ТАСС", sources=("TASS",), tickers=(), sentiment="NEUTRAL", impact_score=40),
        SimpleNamespace(title="Пошлина на сталь RUAL", sources=("Finam",), tickers=("RUAL",), sentiment="NEGATIVE", impact_score=45),
        SimpleNamespace(title="Танкеры в Ормузском проливе", sources=("Interfax",), tickers=("BR",), sentiment="NEUTRAL", impact_score=42),
    ]
    out = format_news_command_html(clusters)
    assert "Фон ленты:" in out
    assert out.index("Пошлина на сталь RUAL") < out.index("Общая новость ТАСС")
    assert out.index("Танкеры в Ормузском проливе") < out.index("Общая новость ТАСС")


def test_stage256_news_relevance_monotonic_multi_source() -> None:
    from types import SimpleNamespace

    from tinvest_signal_engine.domain.telegram_commands import _news_relevance_score

    multi_macro = SimpleNamespace(
        title="Набиуллина назвала условие для дальнейшего снижения ключевой ставки",
        sources=("Kommersant", "VedomostiEco"),
        tickers=(),
        sentiment="POSITIVE",
        impact_score=94,
    )
    single_ticker = SimpleNamespace(
        title="Канада ввела пошлину на сталь",
        sources=("Finam",),
        tickers=("CHMF", "NLMK", "MAGN"),
        sentiment="NEGATIVE",
        impact_score=84,
    )
    assert _news_relevance_score(multi_macro) > _news_relevance_score(single_ticker)
