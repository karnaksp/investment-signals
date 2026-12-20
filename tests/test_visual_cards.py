"""Unit tests for Stage 3 mobile PNG visual card renderers and domain models."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta, timezone

from tinvest_signal_engine.adapters.visual_cards import (
    render_alerts_board_png,
    render_atr_plan_png,
    render_avg_entry_png,
    render_basis_card_png,
    render_bond_yield_png,
    render_breadth_card_png,
    render_breakout_radar_png,
    render_calendar_card_png,
    render_cbr_benchmark_png,
    render_compare_chart_png,
    render_compound_growth_png,
    render_correlation_matrix_png,
    render_divergence_card_png,
    render_dividend_card_png,
    render_equity_curve_png,
    render_fee_breakdown_png,
    render_futures_curve_png,
    render_futures_curves_overview_png,
    render_futures_expiration_png,
    render_fx_contour_png,
    render_hourly_stats_png,
    render_kelly_card_png,
    render_key_levels_png,
    render_margin_carry_png,
    render_market_compass_png,
    render_market_pulse_png,
    render_metals_board_png,
    render_moex_heatmap_png,
    render_moex_session_png,
    render_movers_chart_png,
    render_news_board_png,
    render_notes_board_png,
    render_pairs_card_png,
    render_paper_portfolio_png,
    render_parity_chart_png,
    render_personal_digest_png,
    render_pivot_levels_png,
    render_portfolio_radar_png,
    render_portfolio_stress_png,
    render_position_size_png,
    render_pretrade_checklist_png,
    render_rating_leaderboard_png,
    render_recent_signals_png,
    render_rr_card_png,
    render_ru_tax_png,
    render_sector_bars_png,
    render_shadow_lab_png,
    render_signal_stats_png,
    render_signal_types_png,
    render_spread_chart_png,
    render_system_health_png,
    render_ticker_chart_png,
    render_ticker_snapshot_png,
    render_top_spreads_png,
    render_top_tickers_png,
    render_trade_journal_png,
    render_trade_pnl_png,
    render_volatility_card_png,
    render_watchlist_board_png,
    render_weekday_stats_png,
)
from tinvest_signal_engine.domain.chart_models import (
    EquityCurveData,
    HourlyStatBucket,
    IntradayChartSeries,
    IntradayPoint,
    SignalTypeBarItem,
    WeekdayStatBucket,
    build_breadth_summary_data,
    build_calendar_card_data,
    build_compare_chart_data,
    build_correlation_matrix,
    build_hourly_stats_data,
    build_movers_chart_data,
    build_parity_chart_data,
    build_sector_heatmap,
    build_sector_performance,
    build_signal_types_chart_data,
    build_spread_chart_data,
    build_top_spreads_data,
    build_weekday_stats_data,
    compute_market_pulse_data,
    format_pulse_basis,
    format_session_phase_ru,
    resolve_ticker_name_ru,
)

PNG_MAGIC = b"\x89PNG\r\n\x1a\n"


def test_render_ticker_chart_png_with_data_and_empty_fallback() -> None:
    pts = tuple(
        IntradayPoint(label=f"10:{i*5:02d}", price=300.0 + i * 0.4, vwap=300.0 + i * 0.2)
        for i in range(12)
    )
    series = IntradayChartSeries(
        ticker="SBER",
        instrument_id="SBER_TQBR",
        points=pts,
        last_price=304.4,
        change_pct=1.47,
        pdh=305.0,
        pdl=298.5,
        spread_bps=2.1,
        session_label="MAIN",
        position_side="long",
        position_entry=301.0,
        position_pnl_pct=1.13,
    )
    png = render_ticker_chart_png(series)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    empty_png = render_ticker_chart_png(
        IntradayChartSeries(ticker="GAZP", instrument_id="GAZP_TQBR", points=(), last_price=135.0)
    )
    assert empty_png.startswith(PNG_MAGIC)


def test_build_and_render_moex_heatmap_and_pulse_and_equity() -> None:
    prices = {
        "SBER_TQBR": {"last": 302.0, "change_pct": 1.6},
        "VTBR_TQBR": {"last": 82.0, "change_pct": -0.9},
        "GAZP_TQBR": {"last": 135.0, "change_pct": 0.4},
        "LKOH_TQBR": {"last": 6950.0, "change_pct": -1.8},
        "PLZL_TQBR": {"last": 14600.0, "change_pct": 2.4},
        "GDH7_SPBFUT": {"last": 2780.0, "change_pct": 1.2},
    }
    hm = build_sector_heatmap(prices, session_label="MAIN")
    assert hm.total_instruments == 6
    assert hm.advancing == 4
    assert hm.declining == 2
    assert render_moex_heatmap_png(hm).startswith(PNG_MAGIC)

    pulse = compute_market_pulse_data(
        session_label="WEEKEND_THIN_SESSION",
        imoex_change_pct=-2.1,
        breadth_ratio=0.12,
        brent_change_pct=-1.5,
        gold_change_pct=0.8,
        news_sentiments=("NEGATIVE", "NEGATIVE", "POSITIVE"),
        top_headline="Тестовый заголовок",
        updated_label="14:00 МСК",
        is_weekend=True,
    )
    assert 0 <= pulse.score <= 35
    assert render_market_pulse_png(pulse).startswith(PNG_MAGIC)

    eq = EquityCurveData(
        title="What-If: 300 000 ₽",
        subtitle="14 дней",
        labels=("1", "2", "3", "4"),
        values=(300000, 305000, 302000, 314000),
        summary_stats=(("Итог", "314 000 ₽"), ("Доход", "+4.7%")),
        best_line="Лучший: NG +6.0%",
    )
    assert render_equity_curve_png(eq).startswith(PNG_MAGIC)


def test_russian_session_phase_and_ticker_names() -> None:
    assert format_session_phase_ru("WEEKEND_THIN_SESSION") == "Выходная сессия MOEX (±3%)"
    assert format_session_phase_ru("EVENING_SESSION") == "Вечерняя сессия MOEX"
    assert resolve_ticker_name_ru("SBER") == "Сбербанк"
    assert resolve_ticker_name_ru("GDH7_SPBFUT") == "Фьючерс на золото"


def test_pulse_basis_weekday_vs_weekend() -> None:
    msk = timezone(timedelta(hours=3))
    is_wk_wed, note_wed = format_pulse_basis(datetime(2026, 12, 16, 12, 30, tzinfo=msk))
    assert is_wk_wed is False
    assert "Текущий день" in note_wed
    assert "16 дек" in note_wed

    is_wk_sat, note_sat = format_pulse_basis(datetime(2026, 12, 19, 15, 0, tzinfo=msk))
    assert is_wk_sat is True
    assert "пятницы, 18 дек" in note_sat

    is_wk_sun, note_sun = format_pulse_basis(datetime(2026, 12, 20, 11, 0, tzinfo=msk))
    assert is_wk_sun is True
    assert "пятницы, 18 дек" in note_sun

    pulse_wk = compute_market_pulse_data(
        session_label="WEEKEND_THIN_SESSION",
        imoex_change_pct=-1.2,
        breadth_ratio=0.35,
        is_weekend=is_wk_sat,
        data_basis_note=note_sat,
    )
    assert pulse_wk.is_weekend_basis is True
    assert render_market_pulse_png(pulse_wk).startswith(PNG_MAGIC)


def test_build_and_render_compare_chart_png() -> None:
    pts_a = [(f"10:{i*5:02d}", 300.0 + i * 0.6) for i in range(10)]
    pts_b = [(f"10:{i*5:02d}", 135.0 + i * 0.15) for i in range(10)]
    data = build_compare_chart_data(
        "SBER", pts_a, "GAZP", pts_b, session_label="MAIN_SESSION", period_label="18.12, 10:00–10:45 МСК"
    )
    assert data is not None
    assert data.ticker_a == "SBER"
    assert data.ticker_b == "GAZP"
    assert abs(data.pct_a[0]) < 1e-9
    assert abs(data.pct_b[0]) < 1e-9
    assert data.spread_pct > 0
    assert data.correlation is not None
    assert data.correlation > 0.9
    png = render_compare_chart_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    # Non-overlapping series still render gracefully via proportional resample
    pts_c = [(f"11:{i*5:02d}", 2800.0 - i * 3.0) for i in range(6)]
    data_res = build_compare_chart_data("SBER", pts_a, "GDH7", pts_c)
    assert data_res is not None
    assert data_res.correlation is None
    assert render_compare_chart_png(data_res).startswith(PNG_MAGIC)

    # Guard on too-short series
    assert build_compare_chart_data("SBER", [("10:00", 300.0)], "GAZP", pts_b) is None

    # Multi-day timestamps with repeated HH:MM must stay unique (no collision/duplication)
    pts_md_a = [
        ("18.12 10:00", 300.0), ("18.12 14:00", 302.0),
        ("19.12 10:00", 305.0), ("19.12 14:00", 303.0),
    ]
    pts_md_b = [
        ("18.12 10:00", 130.0), ("18.12 14:00", 131.0),
        ("19.12 10:00", 133.0), ("19.12 14:00", 132.0),
    ]
    data_md = build_compare_chart_data("SBER", pts_md_a, "GAZP", pts_md_b)
    assert data_md is not None
    assert len(data_md.labels) == len(set(data_md.labels)) == 4


def test_build_and_render_correlation_matrix_png() -> None:
    keys = [f"18.12 {10+i:02d}:00" for i in range(8)]
    sber = [(k, 300.0 + i * 1.5 + (0.6 if i % 2 else -0.4)) for i, k in enumerate(keys)]
    gazp = [(k, 130.0 + i * 0.6 + (0.3 if i % 2 else -0.2)) for i, k in enumerate(keys)]
    plzl = [(k, 14500.0 - i * 40.0 + (-30.0 if i % 2 else 20.0)) for i, k in enumerate(keys)]
    mat = build_correlation_matrix(
        {"SBER": sber, "GAZP": gazp, "PLZL": plzl},
        period_label="18.12–19.12",
        session_label="MAIN_SESSION",
    )
    assert mat is not None
    assert mat.tickers == ("SBER", "GAZP", "PLZL")
    assert mat.strongest_pair is not None
    assert mat.strongest_pair[2] > 0.7
    assert mat.weakest_pair is not None
    assert mat.weakest_pair[2] < 0.0
    png = render_correlation_matrix_png(mat)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    assert build_correlation_matrix({"SBER": sber[:2]}) is None


def test_build_and_render_sector_bars_png() -> None:
    prices_mixed = {
        "SBER_TQBR": {"last": 302.0, "change_pct": 1.6},
        "VTBR_TQBR": {"last": 82.0, "change_pct": 0.8},
        "GAZP_TQBR": {"last": 135.0, "change_pct": -0.9},
        "LKOH_TQBR": {"last": 6950.0, "change_pct": -1.4},
        "PLZL_TQBR": {"last": 14600.0, "change_pct": 2.4},
        "GDH7_SPBFUT": {"last": 2780.0, "change_pct": -0.3},
    }
    data_mixed = build_sector_performance(prices_mixed, session_label="MAIN_SESSION", updated_label="15:30 МСК")
    assert data_mixed is not None
    assert len(data_mixed.bars) >= 3
    assert data_mixed.bars[0].avg_change_pct >= data_mixed.bars[-1].avg_change_pct
    assert render_sector_bars_png(data_mixed).startswith(PNG_MAGIC)

    # All-negative and all-positive cases must render cleanly without axis errors
    all_neg = build_sector_performance(
        {"SBER_TQBR": {"last": 300.0, "change_pct": -1.2}, "GAZP_TQBR": {"last": 130.0, "change_pct": -2.1}}
    )
    assert all_neg is not None
    assert render_sector_bars_png(all_neg).startswith(PNG_MAGIC)
    all_pos = build_sector_performance(
        {"SBER_TQBR": {"last": 300.0, "change_pct": 1.2}, "GAZP_TQBR": {"last": 130.0, "change_pct": 2.1}}
    )
    assert all_pos is not None
    assert render_sector_bars_png(all_pos).startswith(PNG_MAGIC)
    assert build_sector_performance({}) is None


def test_build_and_render_movers_chart_png() -> None:
    prices = {
        "SBER_TQBR": {"last": 305.0, "change_pct": 2.4},
        "PLZL_TQBR": {"last": 14800.0, "change_pct": 1.9},
        "T_TQBR": {"last": 3100.0, "change_pct": 1.1},
        "GAZP_TQBR": {"last": 129.0, "change_pct": -1.8},
        "ALRS_TQBR": {"last": 52.0, "change_pct": -2.5},
        "GDH7_SPBFUT": {"last": 2790.0, "change_pct": -0.7},
    }
    data = build_movers_chart_data(prices, top_n=5, session_label="MAIN_SESSION", updated_label="15:40 МСК")
    assert data is not None
    assert data.total_instruments == 6
    assert data.gainers[0].ticker == "SBER"
    assert data.losers[0].ticker == "ALRS"
    png = render_movers_chart_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_movers_chart_data({}) is None


def test_build_and_render_parity_chart_png() -> None:
    from tinvest_signal_engine.domain.market_regime import GlobalQuote

    quotes = (
        GlobalQuote(symbol="GC=F", label_ru="Золото", price=2800.0, change_pct=1.4),
        GlobalQuote(symbol="SI=F", label_ru="Серебро", price=33.0, change_pct=-0.8),
        GlobalQuote(symbol="BZ=F", label_ru="Brent", price=74.0, change_pct=0.5),
    )
    prices = {
        "GDH7_SPBFUT": {"last": 2780.0, "change_pct": 0.6},
        "SVH7_SPBFUT": {"last": 32.5, "change_pct": -0.2},
        "BRH7_SPBFUT": {"last": 74.2, "change_pct": 0.9},
    }
    data = build_parity_chart_data(quotes, prices, session_label="MAIN_SESSION", updated_label="15:45 МСК")
    assert data is not None
    assert len(data.items) == 3
    png = render_parity_chart_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_parity_chart_data((), {}) is None


def test_build_and_render_calendar_card_png() -> None:
    from tinvest_signal_engine.domain.market_regime import CalendarEvent

    events = (
        CalendarEvent("2026-12-20", "CBR", "Заседание ЦБ РФ по ключевой ставке", "13:30"),
        CalendarEvent("2026-12-22", "MACRO", "Данные Росстата по недельной инфляции", "19:00"),
        CalendarEvent("2026-12-25", "TAX", "Налоговый период: пик продаж валюты", ""),
    )
    data = build_calendar_card_data(events, session_label="MAIN_SESSION", updated_label="15:50 МСК")
    assert len(data.rows) == 3
    png = render_calendar_card_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    empty_data = build_calendar_card_data(())
    assert render_calendar_card_png(empty_data).startswith(PNG_MAGIC)


def test_build_and_render_spread_chart_png() -> None:
    keys = [f"18.12 {10+i:02d}:00" for i in range(8)]
    sber = [(k, 300.0 + i * 1.2) for i, k in enumerate(keys)]
    sberp = [(k, 295.0 + i * 0.4) for i, k in enumerate(keys)]
    sp = build_spread_chart_data("SBER", sber, "SBERP", sberp, period_label="18.12", session_label="MAIN_SESSION")
    assert sp is not None
    assert sp.z_score > 1.0
    png = render_spread_chart_png(sp)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    # Zero-variance constant ratio must not divide by zero
    flat = build_spread_chart_data("SBER", [(k, 200.0) for k in keys], "SBERP", [(k, 100.0) for k in keys])
    assert flat is not None
    assert flat.z_score == 0.0
    assert render_spread_chart_png(flat).startswith(PNG_MAGIC)
    assert build_spread_chart_data("SBER", sber[:2], "SBERP", sberp[:2]) is None


def test_build_and_render_top_spreads_png() -> None:
    keys = [f"18.12 {10+i:02d}:00" for i in range(8)]
    sber = [(k, 300.0 + i * 1.2) for i, k in enumerate(keys)]
    sberp = [(k, 295.0 + i * 0.4) for i, k in enumerate(keys)]
    gazp = [(k, 130.0 + (0.2 if i % 2 else -0.2)) for i, k in enumerate(keys)]
    lkoh = [(k, 7000.0 + i * 10.0) for i, k in enumerate(keys)]
    ts = build_top_spreads_data(
        [("SBER", sber, "SBERP", sberp), ("GAZP", gazp, "LKOH", lkoh)],
        session_label="MAIN_SESSION",
        updated_label="15:55 МСК",
    )
    assert ts is not None
    assert len(ts.items) == 2
    assert abs(ts.items[0].z_score) >= abs(ts.items[1].z_score)
    png = render_top_spreads_png(ts)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_top_spreads_data([]) is None


def test_build_and_render_hourly_stats_png() -> None:
    buckets = [
        HourlyStatBucket(hr, 10 + (hr % 7) * 5, 10.0 + (hr % 6) * 11.0, -0.15 + (hr % 5) * 0.07)
        for hr in range(7, 23)
    ]
    data = build_hourly_stats_data(buckets, days=14, session_label="MAIN_SESSION", updated_label="16:00 МСК")
    assert data is not None
    assert len(data.buckets) == 16
    assert data.best_hour is not None
    assert data.noisiest_hour is not None
    assert data.best_hour.win_rate_pct >= data.noisiest_hour.win_rate_pct
    png = render_hourly_stats_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_hourly_stats_data([]) is None


def test_build_and_render_weekday_stats_png() -> None:
    buckets = [
        WeekdayStatBucket(1, "Пн", "Понедельник", 16, 56.0, 0.02),
        WeekdayStatBucket(2, "Вт", "Вторник", 35, 46.0, 0.27),
        WeekdayStatBucket(3, "Ср", "Среда", 20, 60.0, 0.05),
        WeekdayStatBucket(4, "Чт", "Четверг", 28, 32.0, -0.08),
        WeekdayStatBucket(6, "Сб", "Суббота", 284, 30.0, -0.09),
        WeekdayStatBucket(7, "Вс", "Воскресенье", 6, 17.0, -0.18),
    ]
    data = build_weekday_stats_data(buckets, days=14, session_label="MAIN_SESSION", updated_label="16:05 МСК")
    assert data is not None
    assert len(data.buckets) == 7
    assert data.buckets[4].isodow == 5
    assert data.buckets[4].count == 0
    assert data.best_day is not None
    assert data.best_day.label_ru == "Ср"
    assert data.weakest_day is not None
    assert data.weakest_day.label_ru == "Вс"
    png = render_weekday_stats_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_weekday_stats_data([]) is None


def test_build_and_render_signal_types_png() -> None:
    items = [
        SignalTypeBarItem("aggressive_trade_burst", "Всплеск агрессивных сделок", 21, 57.1, 0.178),
        SignalTypeBarItem("price_jump", "Импульс цены", 126, 39.7, 0.039),
        SignalTypeBarItem("orderbook_imbalance", "Перекос стакана", 65, 35.4, -0.095),
        SignalTypeBarItem("obi_dynamics", "Динамика перекоса стакана", 188, 28.2, -0.124),
    ]
    data = build_signal_types_chart_data(items, days=14, session_label="MAIN_SESSION", updated_label="16:10 МСК")
    assert data is not None
    assert len(data.items) == 4
    assert data.total_signals == 400
    assert data.best_item is not None
    assert data.best_item.signal_type == "aggressive_trade_burst"
    png = render_signal_types_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_signal_types_chart_data([]) is None


def test_build_and_render_breadth_card_png() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.0, "change_pct": 1.25},
        "GAZP_TQBR": {"last": 130.0, "change_pct": -0.4},
        "LKOH_TQBR": {"last": 7000.0, "change_pct": 0.02},
        "VTBR_TQBR": {"last": 80.0, "change_pct": -1.5},
        "YDEX_TQBR": {"last": 4000.0, "change_pct": 2.1},
    }
    levels = {
        "SBER_TQBR": {"pdh": 268.0, "pdl": 262.0, "last": 270.0},
        "GAZP_TQBR": {"pdh": 132.0, "pdl": 128.0, "last": 130.0},
        "VTBR_TQBR": {"pdh": 84.0, "pdl": 81.0, "last": 80.0},
    }
    data = build_breadth_summary_data(prices, levels, session_label="MAIN_SESSION", updated_label="16:15 МСК")
    assert data is not None
    assert data.total == 5
    assert data.advancing == 2
    assert data.declining == 2
    assert data.unchanged == 1
    assert data.above_pdh == 1
    assert data.inside_range == 1
    assert data.below_pdl == 1
    png = render_breadth_card_png(data)
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert build_breadth_summary_data({}, {}) is None


def test_render_futures_curve_png() -> None:
    from datetime import date

    from tinvest_signal_engine.domain.futures_curve_view import build_futures_curves

    curves = build_futures_curves(
        {
            "CRH7_SPBFUT": {"last": 12.66},
            "CRM7_SPBFUT": {"last": 12.87},
            "CRU7_SPBFUT": {"last": 13.08},
            "BMF7_SPBFUT": {"last": 90.53},
            "BMG7_SPBFUT": {"last": 88.38},
            "BMH7_SPBFUT": {"last": 86.36},
        },
        today=date(2026, 12, 19),
        session_label="MAIN_SESSION",
        updated_label="16:20 МСК",
    )
    assert len(curves) == 2
    for c in curves:
        png = render_futures_curve_png(c)
        assert png.startswith(PNG_MAGIC)
        assert len(png) > 5000


def test_render_fx_contour_png() -> None:
    from tinvest_signal_engine.domain.fx_contour import compute_fx_contour_snapshot

    snap = compute_fx_contour_snapshot(
        {
            "SIH7_SPBFUT": {"last": 84994.5},
            "CRH7_SPBFUT": {"last": 12.6585},
            "EUH7_SPBFUT": {"last": 91093.0},
            "GLH7_SPBFUT": {"last": 10204.4},
        },
        [
            {"symbol": "CNY=X", "price": 6.7034},
            {"symbol": "GC=F", "price": 3677.9},
        ],
    )
    png = render_fx_contour_png(snap, session_label="MAIN_SESSION", updated_label="16:25 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_basis_card_png() -> None:
    from tinvest_signal_engine.domain.moex_analytics_views import BasisRow

    rows = [
        BasisRow("Сбер (фьюч vs акция)", "SRH7", 27500.0, "SBER", 270.0, 185.0, "контанго"),
        BasisRow("Газпром (фьюч vs акция)", "GZH7", 12800.0, "GAZP", 130.0, -154.0, "бэквордация"),
        BasisRow("Валютный спред Si vs CR (Δ%)", "SIH7", 84995.0, "CRH7", 12.66, -2.6, "Si +0.03% / CR +0.06%"),
    ]
    png = render_basis_card_png(rows, session_label="MAIN_SESSION", updated_label="16:25 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_pairs_card_png() -> None:
    from tinvest_signal_engine.domain.moex_analytics_views import PairSpreadRow

    rows = [
        PairSpreadRow("Сургутнефтегаз", "SNGS", 14.82, "SNGSP", 42.45, 0.3490, -0.80, -0.08, -72.0),
        PairSpreadRow("Сбербанк", "SBER", 270.40, "SBERP", 271.22, 0.9970, 0.14, -0.17, 31.0),
        PairSpreadRow("Татнефть", "TATN", 547.90, "TATNP", 544.60, 1.0061, -0.07, -0.06, -1.0),
    ]
    png = render_pairs_card_png(rows, session_label="MAIN_SESSION", updated_label="16:30 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_volatility_card_png() -> None:
    from tinvest_signal_engine.domain.volatility_scanner import (
        BreakoutItem,
        RangeItem,
        VolatilityScanSnapshot,
    )

    snap = VolatilityScanSnapshot(
        breakouts_up=(BreakoutItem("SBER", 275.0, "up", "PDH", 272.0, 1.1),),
        breakouts_down=(BreakoutItem("GAZP", 125.0, "down", "PDL", 128.0, -2.3),),
        widest_range=(
            RangeItem("VKCO", 320.0, 4.8, 2.1),
            RangeItem("POSI", 1450.0, 3.6, -1.2),
        ),
        tightest_coil=(
            RangeItem("HYDR", 0.47, 0.42, 0.1),
            RangeItem("IRAO", 3.12, 0.55, -0.05),
        ),
        total_scanned=109,
    )
    png = render_volatility_card_png(snap, session_label="MAIN_SESSION", updated_label="16:35 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_shadow_lab_png() -> None:
    payload = {
        "window_days": 14,
        "instruments_scanned": 109,
        "detectors": [
            {"signal_type": "evening_thin_dislocation_short", "n": 462, "positive_rate_pct": 49.4, "avg_return_bps": 25.9, "gate_status": "CANDIDATE"},
            {"signal_type": "evening_thin_dislocation_long", "n": 642, "positive_rate_pct": 50.0, "avg_return_bps": 11.9, "gate_status": "CANDIDATE"},
            {"signal_type": "dual_class_spread_dislocation_long_common", "n": 133, "positive_rate_pct": 53.4, "avg_return_bps": 2.4, "gate_status": "SHADOW"},
            {"signal_type": "clearing_trap_rebound_long", "n": 49, "positive_rate_pct": 24.5, "avg_return_bps": -21.7, "gate_status": "SHADOW"},
        ],
    }
    png = render_shadow_lab_png(payload, session_label="MAIN_SESSION", updated_label="16:35 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_system_health_png() -> None:
    data = {
        "session_phase": "WEEKEND_SESSION",
        "llm_used": 22555,
        "llm_limit": 150000,
        "feed_health": {"Prime": "ok:6", "Interfax": "ok:1", "TASS": "ok:3", "Kommersant": "ok:18", "Finam": "ok:18", "CBR": "ok:9"},
        "news_count": 60,
        "prices_count": 96,
        "levels_count": 109,
        "alerts_count": 2,
        "notes_count": 1,
        "positions_count": 1,
        "shadow_candidates": 2,
        "shadow_detectors": 8,
    }
    png = render_system_health_png(data, updated_label="16:35 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_shadow_lab_png_unsorted_candidates() -> None:
    payload = {
        "window_days": 14,
        "instruments_scanned": 109,
        "detectors": [
            {"signal_type": "evening_thin_dislocation_long", "n": 642, "positive_rate_pct": 50.0, "avg_return_bps": 11.9, "gate_status": "CANDIDATE"},
            {"signal_type": "evening_thin_dislocation_short", "n": 462, "positive_rate_pct": 49.4, "avg_return_bps": 25.9, "gate_status": "CANDIDATE"},
        ],
    }
    png = render_shadow_lab_png(payload, session_label="MAIN_SESSION", updated_label="16:40 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000


def test_render_divergence_card_png() -> None:
    from tinvest_signal_engine.domain.divergence_radar import (
        DivergenceItem,
        DivergenceRadarSnapshot,
    )

    snap = DivergenceRadarSnapshot(
        global_moex=(
            DivergenceItem("global_moex", "Brent vs LKOH", -2.07, -0.40, -1.67, "MOEX впереди мира"),
            DivergenceItem("global_moex", "Золото vs GDH7", 1.52, 0.12, 1.40, "потенциал догона вверх"),
        ),
        fx_exporters=(
            DivergenceItem("fx_exporter", "SI vs ROSN", 0.90, 0.15, 0.75, "отстаёт от ослабления рубля"),
        ),
        ord_pref=(
            DivergenceItem("ord_pref", "SNGS vs SNGSP", -0.84, -0.17, -0.67, "SNGS отстаёт"),
        ),
    )
    png = render_divergence_card_png(snap, session_label="WEEKEND_SESSION", updated_label="16:40 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    empty_snap = DivergenceRadarSnapshot(global_moex=(), fx_exporters=(), ord_pref=())
    png_empty = render_divergence_card_png(empty_snap, session_label="WEEKEND_SESSION", updated_label="16:40 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 3000


def test_render_breakout_radar_png() -> None:
    from tinvest_signal_engine.domain.breakout_radar import (
        BreakoutItem,
        BreakoutRadarScan,
    )

    scan = BreakoutRadarScan(
        above_pdh=(
            BreakoutItem("NAM7", 28108.5, "PDH", 27922.5, 0.67, 0.92),
            BreakoutItem("SBER", 275.4, "PDH", 274.1, 0.47, 0.80),
        ),
        below_pdl=(
            BreakoutItem("GZZ6", 9150.0, "PDL", 9264.0, -1.23, None),
            BreakoutItem("SRZ6", 27348.0, "PDL", 27651.0, -1.10, None),
        ),
        near_levels=(
            BreakoutItem("LKOH", 6980.0, "PDH", 7000.0, -0.29, 0.4),
            BreakoutItem("ROSN", 521.0, "PDL", 520.0, 0.19, -0.3),
            BreakoutItem("GMKN", 121.0, "PDH", 121.2, -0.17, 0.2),
            BreakoutItem("VTBR", 89.2, "PDL", 89.0, 0.22, -0.5),
            BreakoutItem("PLZL", 14210.0, "PDH", 14240.0, -0.21, 0.6),
        ),
        scanned_count=109,
    )
    png = render_breakout_radar_png(scan, session_label="WEEKEND_SESSION", updated_label="16:40 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    empty_scan = BreakoutRadarScan(above_pdh=(), below_pdl=(), near_levels=(), scanned_count=109)
    png_empty = render_breakout_radar_png(empty_scan, session_label="WEEKEND_SESSION", updated_label="16:40 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 3000


def test_render_top_tickers_png() -> None:
    from tinvest_signal_engine.domain.top_tickers_view import TickerSignalStatRow

    rows = [
        TickerSignalStatRow("NAH7", 6, 100.0, 0.018, 0.05),
        TickerSignalStatRow("SiH7", 6, 83.3, 0.009, 0.021),
        TickerSignalStatRow("GZH7", 3, 66.7, 0.09, 0.247),
        TickerSignalStatRow("RIH7", 8, 37.5, -0.006, 0.024),
        TickerSignalStatRow("NGZ6", 5, 20.0, -0.034, 0.112),
    ]
    png = render_top_tickers_png(rows, days=14, updated_label="16:45 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    png_empty = render_top_tickers_png([], days=7, updated_label="16:45 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 3000


def test_render_futures_expiration_png() -> None:
    from datetime import date

    from tinvest_signal_engine.domain.futures_expiration import (
        upcoming_quarterly_expirations,
    )

    normal = upcoming_quarterly_expirations(date(2026, 12, 19), count=4)
    png = render_futures_expiration_png(normal, updated_label="16:45 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    rollover = upcoming_quarterly_expirations(date(2027, 3, 14), count=4)
    assert rollover[0].is_rollover_window is True
    png_roll = render_futures_expiration_png(rollover, updated_label="10:00 МСК")
    assert png_roll.startswith(PNG_MAGIC)
    assert len(png_roll) > 5000


def test_render_moex_session_png() -> None:
    from datetime import datetime

    from tinvest_signal_engine.domain.moex_schedule import compute_moex_session_clock

    wknd = compute_moex_session_clock(datetime(2026, 12, 19, 13, 45, tzinfo=UTC))
    png_wknd = render_moex_session_png(wknd, current_minute_msk=16 * 60 + 45)
    assert png_wknd.startswith(PNG_MAGIC)
    assert len(png_wknd) > 5000

    wkdy = compute_moex_session_clock(datetime(2026, 12, 21, 9, 30, tzinfo=UTC))
    png_wkdy = render_moex_session_png(wkdy, current_minute_msk=12 * 60 + 30)
    assert png_wkdy.startswith(PNG_MAGIC)
    assert len(png_wkdy) > 5000


def test_render_signal_stats_png() -> None:
    from tinvest_signal_engine.domain.signal_stats_view import SignalTypeStatRow

    rows = [
        SignalTypeStatRow("aggressive_trade_burst", 2, 2, 100.0, 0.199, 0.342, "OZON"),
        SignalTypeStatRow("obi_dynamics", 2, 2, 100.0, 0.018, 0.025, "NAH7"),
        SignalTypeStatRow("microstructure_combo_long", 1, 1, 100.0, 0.009, 0.009, "NAH7"),
    ]
    png = render_signal_stats_png(rows, days=14, updated_label="16:50 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000

    png_empty = render_signal_stats_png([], days=7, updated_label="16:50 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 3000


def test_render_cbr_benchmark_png() -> None:
    from tinvest_signal_engine.domain.cbr_benchmark import compute_cbr_benchmark

    base = compute_cbr_benchmark(16.0)
    png_base = render_cbr_benchmark_png(base, updated_label="16:50 МСК")
    assert png_base.startswith(PNG_MAGIC)
    assert len(png_base) > 5000

    pos = compute_cbr_benchmark(16.0, target_yield_pct=24.0)
    png_pos = render_cbr_benchmark_png(pos, updated_label="16:50 МСК")
    assert png_pos.startswith(PNG_MAGIC)
    assert len(png_pos) > 5000

    neg = compute_cbr_benchmark(16.0, target_yield_pct=10.0)
    png_neg = render_cbr_benchmark_png(neg, updated_label="16:50 МСК")
    assert png_neg.startswith(PNG_MAGIC)
    assert len(png_neg) > 5000


def test_render_pivot_levels_png() -> None:
    from tinvest_signal_engine.domain.pivot_levels import compute_pivot_levels

    below = compute_pivot_levels("SBER", pdh=274.0, pdl=269.3, prev_close=271.6, last_price=270.26)
    png_below = render_pivot_levels_png(below, updated_label="16:55 МСК")
    assert png_below.startswith(PNG_MAGIC)
    assert len(png_below) > 5000

    above = compute_pivot_levels("GDH7", pdh=2750.0, pdl=2710.0, prev_close=2735.0, last_price=2762.0)
    png_above = render_pivot_levels_png(above, updated_label="16:55 МСК")
    assert png_above.startswith(PNG_MAGIC)
    assert len(png_above) > 5000


def test_render_atr_plan_png() -> None:
    from tinvest_signal_engine.domain.atr_stops import compute_atr_stop_plan

    stock = compute_atr_stop_plan("SBER", 270.26, [4.69], multiplier=1.5, source_note="по диапазону PDH–PDL вчера")
    png_stock = render_atr_plan_png(stock, updated_label="16:55 МСК")
    assert png_stock.startswith(PNG_MAGIC)
    assert len(png_stock) > 5000

    fut = compute_atr_stop_plan("GDH7", 2762.0, [40.0], multiplier=2.0, source_note="по диапазону PDH–PDL вчера")
    png_fut = render_atr_plan_png(fut, updated_label="16:55 МСК")
    assert png_fut.startswith(PNG_MAGIC)
    assert len(png_fut) > 5000


def test_render_rr_card_png() -> None:
    from tinvest_signal_engine.domain.rr_calculator import compute_risk_reward

    lng = compute_risk_reward(270.0, 264.0, 288.0, label="SBER")
    png_l = render_rr_card_png(lng, updated_label="17:05 МСК")
    assert png_l.startswith(PNG_MAGIC)
    assert len(png_l) > 5000

    sht = compute_risk_reward(125.0, 129.0, 115.0, label="GAZP")
    png_s = render_rr_card_png(sht, updated_label="17:05 МСК")
    assert png_s.startswith(PNG_MAGIC)
    assert len(png_s) > 5000


def test_render_bond_yield_png() -> None:
    from tinvest_signal_engine.domain.bond_calculator import compute_bond_yield

    disc = compute_bond_yield(72.5, 75.0, 5.0)
    png_d = render_bond_yield_png(disc, lqdt_net_benchmark_pct=13.485, updated_label="17:05 МСК")
    assert png_d.startswith(PNG_MAGIC)
    assert len(png_d) > 5000

    prem = compute_bond_yield(103.5, 160.0, 3.0, coupons_per_year=4)
    png_p = render_bond_yield_png(prem, lqdt_net_benchmark_pct=13.485, updated_label="17:05 МСК")
    assert png_p.startswith(PNG_MAGIC)
    assert len(png_p) > 5000


def test_render_ru_tax_png() -> None:
    from tinvest_signal_engine.domain.ru_tax_calculator import compute_ru_investment_tax

    with_off = compute_ru_investment_tax(3_400_000.0, loss_offset_rub=500_000.0)
    png_1 = render_ru_tax_png(with_off, updated_label="17:10 МСК")
    assert png_1.startswith(PNG_MAGIC)
    assert len(png_1) > 5000

    simple = compute_ru_investment_tax(1_000_000.0)
    png_2 = render_ru_tax_png(simple, updated_label="17:10 МСК")
    assert png_2.startswith(PNG_MAGIC)
    assert len(png_2) > 5000


def test_render_compound_growth_png() -> None:
    from tinvest_signal_engine.domain.compound_calculator import compute_compound_growth

    r12 = compute_compound_growth(start_rub=500_000.0, monthly_pct=5.0, months=12)
    assert r12 is not None
    assert render_compound_growth_png(r12, updated_label="17:10 МСК").startswith(PNG_MAGIC)

    r36 = compute_compound_growth(start_rub=500_000.0, monthly_pct=4.0, months=36)
    assert r36 is not None
    assert render_compound_growth_png(r36, updated_label="17:10 МСК").startswith(PNG_MAGIC)


def test_render_ticker_snapshot_png() -> None:
    from tinvest_signal_engine.domain.recent_signals_view import RecentDeliveredSignal
    from tinvest_signal_engine.domain.ticker_snapshot import TickerSnapshotData

    full = TickerSnapshotData(
        ticker="SBER",
        display_name="Сбербанк",
        sector="Финансы",
        last_price=270.30,
        change_pct=0.10,
        change_5m_pct=0.02,
        pdh=274.69,
        pdl=270.00,
        prev_close=270.16,
        in_watchlist=True,
        position_side="long",
        position_entry=266.50,
        position_pnl_pct=1.43,
        alert_summaries=("≥275", "≤268"),
        recent_news=(("POSITIVE", "Сбер отчитался по РСБУ за ноябрь лучше ожиданий рынка"),),
        recent_signals=(RecentDeliveredSignal("SBER", "aggressive_trade_burst", "long", "16:20", 0.34),),
        session_label="Основная сессия MOEX",
    )
    png_full = render_ticker_snapshot_png(full, updated_label="17:10 МСК")
    assert png_full.startswith(PNG_MAGIC)
    assert len(png_full) > 5000

    minimal = TickerSnapshotData(
        ticker="GAZP",
        display_name="Газпром",
        sector="Нефтегаз",
        last_price=125.40,
        change_pct=-0.85,
    )
    png_min = render_ticker_snapshot_png(minimal, updated_label="17:10 МСК")
    assert png_min.startswith(PNG_MAGIC)
    assert len(png_min) > 3000


def test_render_dividend_card_png() -> None:
    from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math

    r_qty = compute_dividend_math(label="SBER", price=270.3, div_rub=34.8, qty=100)
    assert r_qty is not None
    assert render_dividend_card_png(r_qty, lqdt_net_benchmark_pct=13.485, updated_label="17:15 МСК").startswith(PNG_MAGIC)

    r_noqty = compute_dividend_math(label="LKOH", price=6950.0, div_rub=514.0)
    assert r_noqty is not None
    assert render_dividend_card_png(r_noqty, lqdt_net_benchmark_pct=13.485, updated_label="17:15 МСК").startswith(PNG_MAGIC)


def test_render_margin_carry_png() -> None:
    from tinvest_signal_engine.domain.margin_calculator import compute_margin_carry

    m2 = compute_margin_carry(notional_rub=500_000.0, leverage=2.0, annual_rate_pct=22.0)
    assert m2 is not None
    assert render_margin_carry_png(m2, updated_label="17:15 МСК").startswith(PNG_MAGIC)

    m4 = compute_margin_carry(notional_rub=500_000.0, leverage=4.0, annual_rate_pct=24.0)
    assert m4 is not None
    assert render_margin_carry_png(m4, updated_label="17:15 МСК").startswith(PNG_MAGIC)


def test_render_kelly_card_png() -> None:
    from tinvest_signal_engine.domain.kelly_calculator import compute_kelly

    pos = compute_kelly(win_rate_pct=55.0, avg_win_pct=2.0, avg_loss_pct=1.0, source_label="Ручной ввод")
    assert pos is not None
    assert render_kelly_card_png(pos, updated_label="17:15 МСК").startswith(PNG_MAGIC)

    neg = compute_kelly(win_rate_pct=30.0, avg_win_pct=1.2, avg_loss_pct=1.5, source_label="Тест")
    assert neg is not None
    assert render_kelly_card_png(neg, updated_label="17:15 МСК").startswith(PNG_MAGIC)


def test_render_position_size_png() -> None:
    from tinvest_signal_engine.domain.risk_calculator import compute_position_size

    lng, _ = compute_position_size(ticker="SBER", entry_price=270.3, stop_token="264", risk_rub=10_000.0)
    assert lng is not None
    assert render_position_size_png(lng, updated_label="17:20 МСК").startswith(PNG_MAGIC)

    sht, _ = compute_position_size(ticker="GAZP", entry_price=125.0, stop_token="+2%", risk_rub=8_000.0)
    assert sht is not None
    assert render_position_size_png(sht, updated_label="17:20 МСК").startswith(PNG_MAGIC)


def test_render_fee_breakdown_png() -> None:
    from tinvest_signal_engine.domain.moex_fee_calculator import (
        compute_moex_fee_breakdown,
    )

    lng = compute_moex_fee_breakdown(label="SBER", entry_price=270.3, qty=1000, side="long")
    assert lng is not None
    assert render_fee_breakdown_png(lng, updated_label="17:20 МСК").startswith(PNG_MAGIC)

    sht = compute_moex_fee_breakdown(label="GAZP", entry_price=125.0, qty=500, side="short")
    assert sht is not None
    assert render_fee_breakdown_png(sht, updated_label="17:20 МСК").startswith(PNG_MAGIC)


def test_render_trade_pnl_png() -> None:
    from tinvest_signal_engine.domain.trade_math import compute_trade_pnl

    win = compute_trade_pnl(entry_price=270.0, exit_price=284.0, qty=500, side="long")
    assert win is not None
    assert render_trade_pnl_png(win, updated_label="17:20 МСК").startswith(PNG_MAGIC)

    loss = compute_trade_pnl(entry_price=270.0, exit_price=262.0, qty=500, side="long")
    assert loss is not None
    assert render_trade_pnl_png(loss, updated_label="17:20 МСК").startswith(PNG_MAGIC)


def test_render_avg_entry_png_and_builder() -> None:
    from dataclasses import replace

    from tinvest_signal_engine.domain.trade_math import compute_average_entry
    from tinvest_signal_engine.services.visual_card_service import build_avg_entry_card

    res = compute_average_entry([(270.0, 100.0), (262.0, 150.0), (255.0, 200.0)])
    assert res is not None
    assert len(res.legs) == 3
    png = render_avg_entry_png(res, updated_label="17:25 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000

    empty_legs = replace(res, legs=())
    png_empty = render_avg_entry_png(empty_legs, updated_label="17:25 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 8_000

    card = build_avg_entry_card([(270.0, 100.0), (262.0, 150.0)])
    assert card is not None
    c_png, c_cap, c_kb = card
    assert c_png.startswith(PNG_MAGIC)
    assert "Средняя входа" in c_cap
    assert c_kb is not None
    assert build_avg_entry_card([(270.0, 100.0)]) is None


def test_render_pretrade_checklist_png_all_verdicts() -> None:
    from tinvest_signal_engine.domain.pretrade_checklist import (
        ChecklistGate,
        PretradeChecklistResult,
    )

    ok_res = PretradeChecklistResult(
        ticker="SBER",
        side="long",
        score=6,
        max_score=6,
        verdict="✅ Условия благоприятные — можно работать по плану",
        gates=tuple(ChecklistGate("pass", f"Фильтр {i}", f"Проверка #{i} пройдена") for i in range(1, 7)),
    )
    warn_res = PretradeChecklistResult(
        ticker="YDEX",
        side="long",
        score=4,
        max_score=6,
        verdict="⚠️ Осторожный вход — снизьте объём и держите жёсткий стоп",
        gates=(
            ChecklistGate("pass", "Сессия MOEX", "Основная сессия"),
            ChecklistGate("warn", "Лимит риска", "Не задан лимит"),
            ChecklistGate("pass", "Анти-тильт", "Ок"),
            ChecklistGate("warn", "Концентрация", "Уже 2 поз. в секторе"),
            ChecklistGate("pass", "Уровни PDH/PDL", "Запас +1.4%"),
            ChecklistGate("pass", "Новостной фон", "Чисто"),
        ),
    )
    fail_res = PretradeChecklistResult(
        ticker="GDH7",
        side="short",
        score=3,
        max_score=6,
        verdict="⛔ Высокий риск ошибки — лучше пропустить или дождаться лучшей фазы",
        gates=(
            ChecklistGate("fail", "Сессия MOEX", "Торги закрыты"),
            ChecklistGate("pass", "Лимит риска", "10 000 ₽"),
            ChecklistGate("fail", "Анти-тильт", "Серия убытков в /journal"),
            ChecklistGate("pass", "Концентрация", "Ок"),
            ChecklistGate("warn", "Уровни PDH/PDL", "Впритык к PDL"),
            ChecklistGate("pass", "Новостной фон", "Чисто"),
        ),
    )
    for r in (ok_res, warn_res, fail_res):
        png = render_pretrade_checklist_png(r, last_price=275.4, updated_label="17:25 МСК")
        assert png.startswith(PNG_MAGIC)
        assert len(png) > 8_000


def test_render_portfolio_stress_png() -> None:
    from tinvest_signal_engine.domain.portfolio_stress import (
        StressPositionInput,
        compute_portfolio_stress,
    )

    rep = compute_portfolio_stress(
        [
            StressPositionInput("SBER", "long", 300_000.0, "Финансы"),
            StressPositionInput("YDEX", "long", 200_000.0, "IT и ритейл"),
            StressPositionInput("GAZP", "short", 120_000.0, "Нефтегаз"),
        ],
        source_label="Paper-портфель",
    )
    assert rep is not None
    png = render_portfolio_stress_png(rep, updated_label="17:25 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000


def test_render_recent_signals_png() -> None:
    from tinvest_signal_engine.domain.recent_signals_view import RecentDeliveredSignal

    items = [
        RecentDeliveredSignal("SBER", "pdh_sweep_long", "long", "19.12 16:45", 1.42, "Пробой"),
        RecentDeliveredSignal("GAZP", "bull_trap_short", "short", "19.12 16:20", -0.35, "Ловушка"),
        RecentDeliveredSignal("GDH7", "stop_sweep_above", "short", "19.12 15:50", None, "Снятие"),
        RecentDeliveredSignal("IMOEX", "market_session_open", "", "19.12 10:00", None, "Сессия"),
    ]
    png = render_recent_signals_png(items, updated_label="17:30 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000

    png_flt = render_recent_signals_png(items[:1], ticker_filter="SBER", updated_label="17:30 МСК")
    assert png_flt.startswith(PNG_MAGIC)
    assert len(png_flt) > 8_000

    png_empty = render_recent_signals_png([], updated_label="17:30 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 8_000


def test_render_trade_journal_png() -> None:
    from datetime import datetime, timedelta

    from tinvest_signal_engine.domain.trade_journal import build_closed_trade

    now = datetime.now(tz=UTC)
    trades_win = [
        build_closed_trade(ticker="SBER", side="long", entry_price=270.0, exit_price=276.0, opened_at="", closed_at=now - timedelta(days=5)),
        build_closed_trade(ticker="GAZP", side="short", entry_price=130.0, exit_price=127.0, opened_at="", closed_at=now - timedelta(days=4)),
        build_closed_trade(ticker="YDEX", side="long", entry_price=4000.0, exit_price=3940.0, opened_at="", closed_at=now - timedelta(days=3)),
        build_closed_trade(ticker="GDH7", side="long", entry_price=2650.0, exit_price=2710.0, opened_at="", closed_at=now - timedelta(days=1)),
    ]
    png_win = render_trade_journal_png(trades_win, days=30, updated_label="17:30 МСК")
    assert png_win.startswith(PNG_MAGIC)
    assert len(png_win) > 8_000

    trades_loss = [
        build_closed_trade(ticker="SBER", side="long", entry_price=270.0, exit_price=264.0, opened_at="", closed_at=now - timedelta(hours=5)),
        build_closed_trade(ticker="LKOH", side="long", entry_price=7000.0, exit_price=6890.0, opened_at="", closed_at=now - timedelta(hours=3)),
        build_closed_trade(ticker="YDEX", side="short", entry_price=4000.0, exit_price=4070.0, opened_at="", closed_at=now - timedelta(hours=1)),
    ]
    png_loss = render_trade_journal_png(
        trades_loss,
        days=30,
        anti_tilt_warning="🧘 Анти-тильт: 3 убыточных закрытия подряд — сделайте паузу или снизьте риск.",
        updated_label="17:30 МСК",
    )
    assert png_loss.startswith(PNG_MAGIC)
    assert len(png_loss) > 8_000


def test_render_paper_portfolio_png() -> None:
    from tinvest_signal_engine.domain.paper_trading import PaperAccount, PaperPosition

    prices = {
        "SBER_TQBR": {"last": 276.5},
        "GAZP_TQBR": {"last": 128.0},
        "YDEX_TQBR": {"last": 3950.0},
    }
    acc = PaperAccount(
        user_id="u1",
        user_name="Дмитрий",
        cash_rub=550_000.0,
        realized_pnl_rub=14_200.0,
        trades_closed=5,
        wins=4,
        positions=(
            PaperPosition("SBER", "long", 270.0, 200_000.0, ""),
            PaperPosition("GAZP", "short", 131.0, 150_000.0, ""),
            PaperPosition("YDEX", "long", 4000.0, 100_000.0, ""),
        ),
    )
    peer = PaperAccount(user_id="u2", user_name="Алексей", cash_rub=1_024_000.0, realized_pnl_rub=24_000.0, trades_closed=3, wins=2)
    png = render_paper_portfolio_png(acc, moex_prices=prices, all_accounts={"u1": acc, "u2": peer}, updated_label="17:35 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000

    empty_acc = PaperAccount(user_id="u3", user_name="Новый")
    png_empty = render_paper_portfolio_png(empty_acc, moex_prices=prices, updated_label="17:35 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 8_000


def test_render_watchlist_board_png() -> None:
    prices = {
        "SBER_TQBR": {"last": 276.5, "change_pct": 1.85, "change_5m_pct": 0.25},
        "GAZP_TQBR": {"last": 128.0, "change_pct": -1.20, "change_5m_pct": -0.18},
        "YDEX_TQBR": {"last": 4012.0, "change_pct": 0.02, "change_5m_pct": 0.0},
    }
    levels = {
        "SBER_TQBR": {"pdh": 274.0, "pdl": 269.0},
        "GAZP_TQBR": {"pdh": 132.0, "pdl": 129.0},
    }
    png = render_watchlist_board_png(["SBER", "GAZP", "YDEX", "MISSING"], moex_prices=prices, moex_levels=levels, updated_label="17:35 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000

    png_empty = render_watchlist_board_png([], moex_prices=prices, moex_levels=levels, updated_label="17:35 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 8_000


def test_render_key_levels_png() -> None:
    levels = {
        "SBER_TQBR": {"last": 276.0, "pdl": 269.0, "pdh": 274.5},
        "GAZP_TQBR": {"last": 127.0, "pdl": 129.0, "pdh": 132.5},
        "MXH7_SPBFUT": {"last": 2810.0, "pdl": 2780.0, "pdh": 2840.0},
    }
    png = render_key_levels_png(levels, priority_tickers=["SBER"], updated_label="17:40 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    assert render_key_levels_png({}, updated_label="17:40 МСК").startswith(PNG_MAGIC)


def test_render_metals_board_png() -> None:
    from types import SimpleNamespace

    quotes = [
        SimpleNamespace(symbol="GC=F", label_ru="Золото (Gold)", price=2650.4, change_pct=1.15),
        SimpleNamespace(symbol="SI=F", label_ru="Серебро (Silver)", price=30.8, change_pct=-0.65),
        SimpleNamespace(symbol="PL=F", label_ru="Платина", price=985.0, change_pct=0.25),
        SimpleNamespace(symbol="PA=F", label_ru="Палладий", price=1012.0, change_pct=-1.4),
        SimpleNamespace(symbol="HG=F", label_ru="Медь", price=4.15, change_pct=0.0),
        SimpleNamespace(symbol="BZ=F", label_ru="Нефть Brent", price=73.2, change_pct=0.85),
        SimpleNamespace(symbol="NG=F", label_ru="Газ Henry Hub", price=3.42, change_pct=-2.1),
    ]
    png = render_metals_board_png(quotes, brent_rub=7420.0, updated_label="17:40 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    assert render_metals_board_png([], updated_label="17:40 МСК").startswith(PNG_MAGIC)


def test_render_portfolio_radar_png() -> None:
    from datetime import datetime

    from tinvest_signal_engine.domain.price_alerts import PriceAlert
    from tinvest_signal_engine.domain.trade_journal import build_closed_trade
    from tinvest_signal_engine.domain.trader_profile import (
        ManualPosition,
        TraderProfile,
    )

    prof = TraderProfile(
        watchlist=("SBER", "GDH7"),
        risk_rub=15_000.0,
        positions=(
            ManualPosition("SBER", "long", 266.0, ""),
            ManualPosition("VTBR", "long", 84.0, ""),
            ManualPosition("YDEX", "short", 3200.0, ""),
        ),
    )
    alerts = [PriceAlert("a1", "SBER", "above", 280.0, "c", None, "")]
    journal = [build_closed_trade(ticker="SBER", side="long", entry_price=260.0, exit_price=268.0, opened_at="", closed_at=datetime.now(tz=UTC))]
    prices = {"SBER_TQBR": {"last": 270.3}, "VTBR_TQBR": {"last": 82.5}, "YDEX_TQBR": {"last": 3173.5}}
    png = render_portfolio_radar_png(profile=prof, alerts=alerts, journal=journal, moex_prices=prices, updated_label="17:40 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    png_empty = render_portfolio_radar_png(profile=TraderProfile(), alerts=(), journal=(), moex_prices=prices, updated_label="17:40 МСК")
    assert png_empty.startswith(PNG_MAGIC)
    assert len(png_empty) > 8_000


def test_render_market_compass_png() -> None:
    from datetime import datetime
    from types import SimpleNamespace

    from tinvest_signal_engine.domain.market_regime import (
        CalendarEvent,
        EquityRegime,
        FxContourRegime,
        MarketRegimeSnapshot,
        MoexSessionPhase,
    )

    snap = MarketRegimeSnapshot(
        captured_at=datetime.now(tz=UTC),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.TREND_UP,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=1.24,
        rub_change_pct=-0.35,
        breadth_advancing_ratio=0.68,
        calendar_events=(
            CalendarEvent("2026-12-20", "13:30", "cbr_rate", "Заседание ЦБ РФ по ключевой ставке", "HIGH"),
            CalendarEvent("2026-12-22", "19:00", "macro", "Недельная инфляция Росстата", "MEDIUM"),
        ),
        trading_guidance_ru="Повышенная ширина рынка поддерживает пробои вверх по ликвидным акциям. Держите стоп за уровнем открытия.",
    )
    quotes = [
        SimpleNamespace(symbol="GC=F", label_ru="Золото (COMEX)", price=3677.9, change_pct=-1.52),
        SimpleNamespace(symbol="BZ=F", label_ru="Brent (ICE)", price=87.8, change_pct=-2.07),
        SimpleNamespace(symbol="SI=F", label_ru="Серебро (COMEX)", price=43.1, change_pct=-0.42),
        SimpleNamespace(symbol="NG=F", label_ru="Газ Henry Hub", price=3.57, change_pct=-1.00),
    ]
    png = render_market_compass_png(snap, global_quotes=quotes, updated_label="17:45 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000

    minimal = MarketRegimeSnapshot(
        captured_at=datetime.now(tz=UTC),
        session_phase=MoexSessionPhase.CLOSED,
        equity_regime=EquityRegime.RANGE,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
    )
    assert render_market_compass_png(minimal, updated_label="17:45 МСК").startswith(PNG_MAGIC)


def test_render_rating_leaderboard_png() -> None:
    scores = {
        "u1": {"name": "Дмитрий", "points": 145, "quiz_ok": 12, "quiz_total": 14, "bet_ok": 5, "bet_total": 6, "streak": 4},
        "u2": {"name": "Алексей", "points": 110, "quiz_ok": 9, "quiz_total": 12, "bet_ok": 4, "bet_total": 6, "streak": 2},
        "u3": {"name": "Мария", "points": 82, "quiz_ok": 7, "quiz_total": 10, "bet_ok": 2, "bet_total": 4, "streak": 1},
        "u4": {"name": "Игорь", "points": 45, "quiz_ok": 4, "quiz_total": 8, "bet_ok": 1, "bet_total": 3, "streak": 0},
    }
    png = render_rating_leaderboard_png(scores, updated_label="17:45 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    assert render_rating_leaderboard_png({}, updated_label="17:45 МСК").startswith(PNG_MAGIC)


def test_render_futures_curves_overview_png() -> None:
    from types import SimpleNamespace

    curves = [
        SimpleNamespace(
            root="Si",
            title_ru="Доллар / рубль (Si)",
            points=(SimpleNamespace(contract="SiH7"), SimpleNamespace(contract="SiZ7")),
            structure_label_ru="Контанго",
            implied_annual_carry_pct=17.4,
            total_curve_pct=12.8,
        ),
        SimpleNamespace(
            root="BR",
            title_ru="Нефть Brent (BR)",
            points=(SimpleNamespace(contract="BRF7"), SimpleNamespace(contract="BRK7")),
            structure_label_ru="Бэквордация",
            implied_annual_carry_pct=-6.2,
            total_curve_pct=-2.1,
        ),
    ]
    png = render_futures_curves_overview_png(curves, updated_label="17:50 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    assert render_futures_curves_overview_png([], updated_label="17:50 МСК").startswith(PNG_MAGIC)


def test_render_personal_digest_png() -> None:
    from tinvest_signal_engine.domain.personal_digest import (
        AlertDistanceItem,
        PersonalDigestData,
    )

    data = PersonalDigestData(
        clock_str="17:50 МСК",
        session_phase_ru="Основная сессия MOEX",
        next_event_line="Вечерний клиринг (через 55 мин)",
        pulse_score=64,
        pulse_mood="Умеренный риск-он",
        positions_summary=("<b>SBER</b> ЛОНГ (+1.52%)", "<b>YDEX</b> ШОРТ (+0.79%)"),
        watch_movers=("<b>PLZL</b> 821.5 (-0.68%)", "<b>GDH7</b> 3746 (+0.11%)"),
        nearest_alerts=(AlertDistanceItem("SBER", "≥ 274.5", 270.26, 1.57),),
        top_news=(("POSITIVE", "ЦБ РФ сохранил мягкий сигнал на следующий квартал по инфляции"),),
        anti_tilt_warning="⚠️ 3 убыточных закрытия подряд — сделайте паузу",
        breadth_line="A/D 42:18 · медиана +0.45% · Широкий рост",
    )
    png = render_personal_digest_png(data, updated_label="17:50 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000

    empty_data = PersonalDigestData(
        clock_str="17:50 МСК",
        session_phase_ru="Выходная сессия",
        next_event_line="Открытие понедельника",
        pulse_score=None,
        pulse_mood="",
    )
    assert render_personal_digest_png(empty_data, updated_label="17:50 МСК").startswith(PNG_MAGIC)


def test_render_alerts_board_png() -> None:
    from tinvest_signal_engine.domain.price_alerts import PriceAlert

    alerts = (
        PriceAlert("a1", "SBER", "gt", 272.0, "c", None, ""),
        PriceAlert("a2", "GAZP", "lt", 90.0, "c", None, ""),  # triggered
        PriceAlert("a3", "GDH7", "pdh", None, "c", None, ""),
        PriceAlert("a4", "PLZL", "pdl", None, "c", None, ""),
        PriceAlert("a5", "MISS", "gt", 100.0, "c", None, ""),
    )
    prices = {
        "SBER_TQBR": {"last": 270.3},
        "GAZP_TQBR": {"last": 89.8},
        "GDH7_SPBFUT": {"last": 3746.0},
        "PLZL_TQBR": {"last": 821.5},
    }
    levels = {
        "GDH7_SPBFUT": {"pdh": 3775.0, "pdl": 3719.0},
        "PLZL_TQBR": {"pdh": 840.0, "pdl": 815.0},
    }
    png = render_alerts_board_png(alerts, moex_prices=prices, moex_levels=levels, updated_label="17:55 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    assert render_alerts_board_png((), moex_prices=prices, moex_levels=levels, updated_label="17:55 МСК").startswith(PNG_MAGIC)


def test_render_notes_board_png() -> None:
    from tinvest_signal_engine.domain.trader_notes import TraderNote

    notes = (
        TraderNote("a1b2c", "SBER следить за пробоем PDH 274.7", "19.12 16:40"),
        TraderNote("d3e4f", "GDH7 реакция на запасы и COMEX", "19.12 17:10"),
        TraderNote("g5h6i", "Не торговать первые 5 минут открытия", "19.12 17:35"),
    )
    prices = {
        "SBER_TQBR": {"last": 270.3, "change_pct": 0.12},
        "GDH7_SPBFUT": {"last": 3747.5, "change_pct": -0.25},
    }
    png = render_notes_board_png(notes, moex_prices=prices, updated_label="18:00 МСК")
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 8_000
    assert render_notes_board_png((), moex_prices=prices, updated_label="18:00 МСК").startswith(PNG_MAGIC)


def test_render_news_board_png() -> None:
    from datetime import datetime

    from tinvest_signal_engine.domain.news_intelligence import (
        NewsCluster,
        NewsEventCategory,
    )

    now = datetime(2026, 12, 19, 15, 0, tzinfo=UTC)
    clusters = (
        NewsCluster("n1", "Банк России сохранил ключевую ставку на уровне 14%", "", now, NewsEventCategory.CBR_RATE_FX, "NEUTRAL", 94, (), ("Kommersant", "VedomostiFin")),
        NewsCluster("n2", "Лицензия для продажи зарубежных активов Лукойла продлена до 23 января 2027 года", "", now, NewsEventCategory.SANCTIONS_GEO, "POSITIVE", 84, ("LKOH",), ("SmartLab",)),
        NewsCluster("n3", "Канада ввела пошлину 25% на товары со сталью и алюминием из РФ", "", now, NewsEventCategory.SANCTIONS_GEO, "NEGATIVE", 84, ("RUAL", "CHMF"), ("Finam",)),
    )
    png = render_news_board_png(
        clusters,
        total_scanned=70,
        pos_count=9,
        neu_count=47,
        neg_count=14,
        sources_count=9,
        updated_label="18:10 МСК",
    )
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 12_000
    empty_png = render_news_board_png((), ticker_filter="OZON", updated_label="18:10 МСК")
    assert empty_png.startswith(PNG_MAGIC)
    assert len(empty_png) > 6_000


def test_stage175_health_9_feeds_and_shadow_12_detectors() -> None:
    health_data = {
        "session_phase": "WEEKEND_SESSION",
        "llm_used": 22555,
        "llm_limit": 150000,
        "feed_health": {
            "Prime": "ok:2",
            "Interfax": "ok_304",
            "TASS": "ok:0",
            "Kommersant": "ok_304",
            "Finam": "ok:17",
            "CBR": "ok:3",
            "VedomostiEco": "ok:12",
            "VedomostiFin": "ok:11",
            "SmartLab": "ok:12",
        },
        "news_count": 75,
        "prices_count": 96,
        "levels_count": 109,
        "alerts_count": 0,
        "notes_count": 0,
        "positions_count": 0,
        "shadow_candidates": 3,
        "shadow_detectors": 12,
    }
    h_png = render_system_health_png(health_data, updated_label="18:45 МСК")
    assert h_png.startswith(PNG_MAGIC)
    assert len(h_png) > 8_000

    names = (
        "evening_thin_dislocation_long", "evening_thin_dislocation_short",
        "dual_class_spread_dislocation_long_common", "dual_class_spread_dislocation_long_pref",
        "clearing_trap_rebound_long", "clearing_trap_rebound_short",
        "clearing_momentum_long", "clearing_momentum_short",
        "morning_open_gap_play_long", "morning_open_gap_play_short",
        "morning_gap_continuation_long", "morning_gap_continuation_short",
    )
    payload = {
        "window_days": 14,
        "instruments_scanned": 109,
        "detectors": [
            {"signal_type": nm, "n": 50 + i * 10, "positive_rate_pct": 40.0 + i, "avg_return_bps": -5.0 + i * 2.5, "gate_status": "CANDIDATE" if i >= 9 else "SHADOW"}
            for i, nm in enumerate(names)
        ],
    }
    s_png = render_shadow_lab_png(payload, updated_label="18:45 МСК")
    assert s_png.startswith(PNG_MAGIC)
    assert len(s_png) > 12_000


def test_stage179_mini_brent_bm_priority_in_parity_and_divergence() -> None:
    from types import SimpleNamespace

    from tinvest_signal_engine.domain.chart_models import build_parity_chart_data
    from tinvest_signal_engine.domain.divergence_radar import scan_market_divergences

    quotes = (SimpleNamespace(symbol="BZ=F", change_pct=-2.0),)
    prices = {
        "BMF7_SPBFUT": {"last": 71.5, "change_pct": -0.5},
        "LKOH_TQBR": {"last": 7000.0, "change_pct": -0.3},
    }
    parity = build_parity_chart_data(quotes, prices)
    assert parity is not None
    assert parity.items[0].moex_ticker == "BMF7"

    div = scan_market_divergences(quotes, prices)
    assert div.global_moex
    assert "BMF7" in div.global_moex[0].pair_label


def test_stage191_sector_taxonomy_and_ticker_names() -> None:
    from tinvest_signal_engine.domain.chart_models import (
        build_sector_heatmap,
        resolve_ticker_name_ru,
    )

    prices = {
        "SBER_TQBR": {"last": 270.0, "change_pct": 0.4},
        "LKOH_TQBR": {"last": 7000.0, "change_pct": -0.3},
        "PLZL_TQBR": {"last": 14000.0, "change_pct": 1.1},
        "YDEX_TQBR": {"last": 4000.0, "change_pct": 0.8},
        "OZON_TQBR": {"last": 3500.0, "change_pct": -0.5},
        "X5_TQBR": {"last": 3100.0, "change_pct": 0.6},
        "POSI_TQBR": {"last": 2200.0, "change_pct": -0.7},
        "FEES_TQBR": {"last": 0.09, "change_pct": 0.9},
        "AKRN_TQBR": {"last": 16000.0, "change_pct": -1.8},
        "SGZH_TQBR": {"last": 2.1, "change_pct": -2.5},
        "ETLN_TQBR": {"last": 60.0, "change_pct": -1.4},
        "BMF7_SPBFUT": {"last": 71.5, "change_pct": 0.2},
    }
    hm = build_sector_heatmap(prices)
    by_sec = {name: {t.ticker for t in tiles} for name, tiles in hm.sectors}
    assert {"YDEX", "OZON", "X5", "POSI"} == by_sec["IT и ритейл"]
    assert {"FEES", "AKRN", "SGZH", "ETLN"} == by_sec["Энергетика и пром."]
    assert len(hm.sectors) == 6
    assert resolve_ticker_name_ru("BMF7") == "Мини-Brent"
    assert resolve_ticker_name_ru("GLH7") == "Золото (₽)"
    assert resolve_ticker_name_ru("X5") == "ИКС 5"
    assert render_moex_heatmap_png(hm).startswith(PNG_MAGIC)


def test_stage192_premarket_overnight_news_ranking(monkeypatch) -> None:
    from datetime import datetime

    from tinvest_signal_engine.domain.news_intelligence import (
        NewsCluster,
        NewsEventCategory,
    )
    from tinvest_signal_engine.services import premarket_briefing_worker as pbw

    now = datetime(2026, 12, 19, 15, 0, tzinfo=UTC)
    fake_clusters = (
        NewsCluster("low", "Обычная заметка", "", now, NewsEventCategory.GENERAL_MARKET, "NEUTRAL", 32, (), ("TASS",)),
        NewsCluster("high", "Банк России сохранил ключевую ставку на уровне 14%", "", now, NewsEventCategory.CBR_RATE_FX, "POSITIVE", 94, (), ("VedomostiFin",)),
    )

    class _FakeHub:
        def __init__(self, _rc): pass
        def recent_clusters(self, limit=80, min_impact=0):
            del limit, min_impact
            return fake_clusters

    import tinvest_signal_engine.adapters.news_hub as nh
    import tinvest_signal_engine.services.market_pulse as mp
    monkeypatch.setattr(mp, "build_redis_client", object)
    monkeypatch.setattr(nh, "RedisNewsHubStore", _FakeHub)

    arts = pbw._load_overnight_news()
    assert arts[0].title.startswith("Банк России")


def test_stage195_196_full_equity_coverage_6sec_kb_and_76_quiz() -> None:
    from tinvest_signal_engine.domain.chart_models import (
        SECTOR_MAP,
        resolve_ticker_name_ru,
    )
    from tinvest_signal_engine.domain.market_games import MOEX_QUIZ_BANK
    from tinvest_signal_engine.domain.telegram_callbacks import (
        build_heatmap_sector_keyboard,
    )

    for tkr in ("BELU", "DATA", "DIAS", "MVID"):
        assert SECTOR_MAP[tkr] == "IT и ритейл"
    assert resolve_ticker_name_ru("DIAS") == "Диасофт"
    assert resolve_ticker_name_ru("BELU") == "НоваБев Групп"

    kb = build_heatmap_sector_keyboard()
    cbs = [b["callback_data"] for row in kb["inline_keyboard"] for b in row]
    assert cbs == ["sec:fin", "sec:oil", "sec:met", "sec:it", "sec:ind", "sec:fut"]

    assert len(MOEX_QUIZ_BANK) == 80
    qids = [q.qid for q in MOEX_QUIZ_BANK]
    assert len(set(qids)) == 80
    for q in MOEX_QUIZ_BANK:
        assert len(q.options) == 4
        assert 0 <= q.correct_idx <= 3
        assert q.question.strip()
        assert q.explanation.strip()


def test_stage204_spread_and_top_spreads_overflow_and_extreme_z() -> None:
    from PIL import Image, ImageDraw

    from tinvest_signal_engine.adapters.visual_cards import (
        _clip_text_px,
        _load_font,
        render_spread_chart_png,
        render_top_spreads_png,
    )
    from tinvest_signal_engine.domain.chart_models import (
        PairZScoreItem,
        SpreadChartData,
        TopSpreadsData,
    )

    img = Image.new("RGBA", (400, 100), (255, 255, 255, 255))
    d = ImageDraw.Draw(img)
    f = _load_font(18)
    clipped = _clip_text_px(d, "Очень длинная строка для проверки обрезки по ширине карточки", f, 160)
    assert clipped.endswith("...")
    assert d.textlength(clipped, font=f) <= 160

    sp = SpreadChartData(
        ticker_a="SBER",
        ticker_b="VTBR",
        labels=("18.12 10:00", "18.12 12:00", "18.12 14:00", "18.12 16:00"),
        ratios=(5.12, 5.15, 5.18, 5.25),
        last_ratio=5.25,
        mean_ratio=5.175,
        std_ratio=0.04,
        z_score=2.45,
        dev_from_mean_pct=1.45,
        verdict_ru="Сильное растяжение (потенциал возврата)",
        period_label="18.12 10:00–16:00 МСК",
        session_label="closed",
    )
    sp_png = render_spread_chart_png(sp)
    assert sp_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(sp_png) > 5000

    ts = TopSpreadsData(
        items=(
            PairZScoreItem("SBER", "SBERP", 0.994, -3.83, -0.31),
            PairZScoreItem("GAZP", "LKOH", 0.0166, 6.50, 2.40),
            PairZScoreItem("TATN", "TATNP", 1.0061, -0.27, -0.09),
        ),
        session_label="closed",
        updated_label="19:30 МСК",
    )
    ts_png = render_top_spreads_png(ts)
    assert ts_png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(ts_png) > 5000


def test_stage207_208_channel_perf_best_ticker_ru_labels_and_stats_kpi() -> None:
    from datetime import date, datetime

    from tinvest_signal_engine.adapters.visual_cards import render_signal_stats_png
    from tinvest_signal_engine.domain.channel_performance import (
        SignalOutcomeObservation,
        build_channel_performance_report,
    )
    from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
    from tinvest_signal_engine.domain.signal_stats_view import SignalTypeStatRow

    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    obs = [
        SignalOutcomeObservation("s1", "SBER", "SBER_TQBR", "price_jump", "long", now, 270.0, 2.5, 300),
        SignalOutcomeObservation("s2", "GAZP", "GAZP_TQBR", "price_jump", "long", now, 130.0, 5.6, 900),
        SignalOutcomeObservation("s3", "NGZ6", "NGZ6_SPBFUT", "ib_sweep_short", "short", now, 3.5, 6.0, 1800),
        SignalOutcomeObservation("s4", "SMLT", "SMLT_TQBR", "bull_trap_short", "short", now, 1100.0, 1.1, 600),
        SignalOutcomeObservation("s5", "LKOH", "LKOH_TQBR", "bear_trap_long", "long", now, 7000.0, 0.8, 300),
        SignalOutcomeObservation("s6", "OZON", "OZON_TQBR", "aggressive_trade_burst", "long", now, 4000.0, 0.4, 300),
    ]
    rep_default = build_channel_performance_report(obs, period_start=date(2026, 12, 12), period_end=date(2026, 12, 19))
    assert len(rep_default.by_type) == 4
    assert rep_default.by_type[0].best_ticker == "GAZP"

    rep_all = build_channel_performance_report(obs, period_start=date(2026, 12, 12), period_end=date(2026, 12, 19), type_limit=50)
    assert len(rep_all.by_type) == 5

    assert signal_type_label_ru("Ложный вынос на открытии США") == "Ложный вынос на открытии США"
    assert signal_type_label_ru("Скачок OBI") == "Скачок OBI"

    stats_rows = [
        SignalTypeStatRow("Импульс цены", 74, 61, 82.4, 0.53, 5.61, "GAZP"),
        SignalTypeStatRow("Снятие стопов сверху", 1, 1, 100.0, 6.04, 6.04, "NGZ6"),
    ]
    png = render_signal_stats_png(stats_rows, days=7, updated_label="19:35 МСК")
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 5000


def test_stage215_216_types_ordering_hours_margin_and_14d_calendar() -> None:
    from datetime import date, datetime

    from tinvest_signal_engine.adapters.moex_calendar import (
        MoexCalendarAdapter,
        _first_business_day,
        _month_tax_peak_date,
    )
    from tinvest_signal_engine.adapters.visual_cards import render_hourly_stats_png
    from tinvest_signal_engine.domain.chart_models import (
        HourlyStatBucket,
        build_hourly_stats_data,
    )

    items = [
        SignalTypeBarItem("s1", "Singleton 1", 1, 100.0, 6.0),
        SignalTypeBarItem("s2", "Singleton 2", 2, 100.0, 3.0),
        SignalTypeBarItem("m1", "Импульс цены", 97, 81.4, 0.62),
        SignalTypeBarItem("m2", "Ловушка продавцов", 3, 100.0, 0.23),
        SignalTypeBarItem("m3", "Ложный пробой вверх", 5, 80.0, 0.12),
    ]
    data = build_signal_types_chart_data(items, days=14)
    assert data is not None
    assert data.total_signals == 108  # sums ALL items including singletons!
    assert [x.signal_type for x in data.items[:3]] == ["m2", "m1", "m3"]

    hb = [HourlyStatBucket(7, 3, 100.0, 0.5), HourlyStatBucket(15, 11, 90.9, 1.77)]
    hdata = build_hourly_stats_data(hb, days=14, session_label="closed", updated_label="19:45 МСК")
    assert hdata is not None
    hpng = render_hourly_stats_png(hdata)
    assert hpng.startswith(PNG_MAGIC)
    assert len(hpng) > 5000

    assert _month_tax_peak_date(2026, 3) == date(2026, 3, 30)  # 28th is Saturday -> Monday
    assert _month_tax_peak_date(2026, 12) == date(2026, 12, 28)
    assert _first_business_day(2027, 1) == date(2027, 1, 4)

    cal = MoexCalendarAdapter(tracked_tickers=())
    try:
        evs = cal.fetch_events(at=datetime(2026, 12, 19, 12, 0, tzinfo=UTC))
    finally:
        cal.close()
    titles = {(e.event_date, e.title_ru) for e in evs}
    assert ("2026-12-23", "Аукционы ОФЗ Минфина РФ") in titles
    assert ("2026-12-23", "Недельная инфляция (Росстат)") in titles
    assert ("2026-12-28", "Пик налогового периода (продажи валюты экспортёрами)") in titles
    assert ("2026-12-30", "Аукционы ОФЗ Минфина РФ") in titles
    assert ("2027-01-01", "Новый год — биржа MOEX закрыта") in titles
    assert ("2027-01-01", "Экспирация месячного фьючерса Brent (BR / BM)") not in titles


def test_stage223_atr_and_dividend_ruble_decimals() -> None:
    from tinvest_signal_engine.adapters.visual_cards import (
        render_atr_plan_png,
        render_dividend_card_png,
    )
    from tinvest_signal_engine.domain.atr_stops import compute_atr_stop_plan
    from tinvest_signal_engine.domain.dividend_calculator import compute_dividend_math

    plan = compute_atr_stop_plan("SBER", 270.33, [4.69], multiplier=1.5, source_note="test")
    assert plan is not None
    atr_png = render_atr_plan_png(plan, updated_label="19:57 МСК")
    assert atr_png.startswith(PNG_MAGIC)
    assert len(atr_png) > 5000

    div = compute_dividend_math(price=270.33, div_rub=33.3, qty=100, label="SBER")
    assert div is not None
    div_png = render_dividend_card_png(div, updated_label="19:57 МСК")
    assert div_png.startswith(PNG_MAGIC)
    assert len(div_png) > 5000


def test_stage227_228_whatif_uses_shared_channel_perf_observations(monkeypatch) -> None:
    from datetime import datetime

    from tinvest_signal_engine.domain.channel_performance import (
        SignalOutcomeObservation,
    )
    from tinvest_signal_engine.services import visual_card_service as vcs

    now = datetime(2026, 12, 19, 12, 0, tzinfo=UTC)
    fake_obs = [
        SignalOutcomeObservation(f"s{i}", "SBER", "SBER_TQBR", "price_jump", "long", now, 270.0, 0.8 if i % 4 else -0.2, 300)
        for i in range(16)
    ]
    monkeypatch.setattr(vcs, "_load_channel_perf_observations", lambda **_kwargs: fake_obs)
    res = vcs.build_whatif_card(amount_rub=300_000.0, days=14)
    assert res is not None
    png, cap, kb = res
    assert png.startswith(PNG_MAGIC)
    assert len(png) > 5000
    assert "16 сигналов" in cap
    assert kb is not None


def test_stage231_obs_swr_cache_behavior(monkeypatch) -> None:
    import json
    import time

    from tinvest_signal_engine.services import visual_card_service as vcs

    sample_obs = [{
        "signal_id": "s1",
        "ticker": "SBER",
        "instrument_id": "SBER_TQBR",
        "signal_type": "price_jump",
        "direction": "long",
        "detected_at": "2026-12-19T12:00:00+00:00",
        "entry_price": 270.0,
        "best_return_pct": 1.2,
        "best_horizon_seconds": 300,
    }]

    class _FakeRedis:
        def __init__(self, payload):
            self._payload = payload
        def get(self, _k):
            return json.dumps(self._payload)

    scheduled: list[int] = []
    monkeypatch.setattr(vcs, "_schedule_obs_swr_refresh", scheduled.append)

    # Fresh envelope -> returns immediately, NO background refresh
    monkeypatch.setattr(vcs, "build_redis_client", lambda: _FakeRedis({"ts": time.time() - 10, "obs": sample_obs}))
    out_fresh = vcs._load_channel_perf_observations(days=14)
    assert len(out_fresh) == 1
    assert out_fresh[0].ticker == "SBER"
    assert scheduled == []

    # Stale envelope -> STILL returns immediately, triggers background refresh
    monkeypatch.setattr(vcs, "build_redis_client", lambda: _FakeRedis({"ts": time.time() - 700, "obs": sample_obs}))
    out_stale = vcs._load_channel_perf_observations(days=14)
    assert len(out_stale) == 1
    assert out_stale[0].ticker == "SBER"
    assert scheduled == [14]


def test_stage235_moex_calendar_circuit_breaker_stops_after_first_timeout() -> None:
    from datetime import datetime

    import httpx

    from tinvest_signal_engine.adapters.moex_calendar import MoexCalendarAdapter

    calls = 0

    def _timeout(_req):
        nonlocal calls
        calls += 1
        raise httpx.ConnectTimeout("timed out")

    client = httpx.Client(transport=httpx.MockTransport(_timeout))
    cal = MoexCalendarAdapter(tracked_tickers=("SBER", "GAZP", "LKOH", "ROSN"), client=client)
    try:
        evs = cal.fetch_events(at=datetime(2026, 12, 19, 12, 0, tzinfo=UTC))
    finally:
        cal.close()
        client.close()
    assert calls == 1
    assert len(evs) >= 4


def test_stage255_key_levels_brent_bm_chronological_and_live_price() -> None:
    from datetime import date

    from tinvest_signal_engine.adapters.visual_cards import (
        _select_key_level_keys,
        render_key_levels_png,
    )

    levels_map = {
        "MXH7_SPBFUT": {"pdh": 226800.0, "pdl": 222875.0, "last": 223138.0},
        "SiH7_SPBFUT": {"pdh": 85233.0, "pdl": 84381.0, "last": 85032.0},
        "CRH7_SPBFUT": {"pdh": 12.75, "pdl": 12.55, "last": 12.66},
        "GDH7_SPBFUT": {"pdh": 3775.0, "pdl": 3719.0, "last": 3747.0},
        "SVH7_SPBFUT": {"pdh": 44.5, "pdl": 43.8, "last": 44.05},
        "BMF7_SPBFUT": {"pdh": 91.2, "pdl": 89.5, "last": 90.0},
        "BMG7_SPBFUT": {"pdh": 89.0, "pdl": 87.5, "last": 88.3},
        "NGF7_SPBFUT": {"pdh": 3.25, "pdl": 3.05, "last": 3.14},
        "NGZ6_SPBFUT": {"pdh": 3.65, "pdl": 3.45, "last": 3.55},
        "SBER_TQBR": {"pdh": 274.69, "pdl": 270.0, "last": 270.5},
    }
    selected = _select_key_level_keys(levels_map, today=date(2026, 12, 19))
    assert "BMF7_SPBFUT" in selected
    assert "NGZ6_SPBFUT" in selected
    assert "NGF7_SPBFUT" not in selected
    assert len(selected) == 8

    prices_map = {"SBER_TQBR": {"last": 272.1}, "BMF7_SPBFUT": {"last": 90.52}}
    png = render_key_levels_png(levels_map, prices_map=prices_map, updated_label="20:45 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")


def test_stage259_260_curves_overview_priority_and_clean_headline() -> None:
    from types import SimpleNamespace

    from tinvest_signal_engine.adapters.visual_cards import (
        _clean_news_headline,
        render_futures_curves_overview_png,
    )

    assert (
        _clean_news_headline(
            "Набиуллина объяснила сохранение ключевой ставки на уровне 14% // Набиуллина: ЦБ решил сохранить"
        )
        == "Набиуллина объяснила сохранение ключевой ставки на уровне 14%"
    )
    assert (
        _clean_news_headline("Короткий тег // ЦБ сохранил ключевую ставку на уровне 14% и ужесточил сигнал")
        == "ЦБ сохранил ключевую ставку на уровне 14% и ужесточил сигнал"
    )

    roots = ("BM", "CR", "EU", "GD", "GL", "GZ", "MX", "NA", "NG", "PD", "PT", "RI", "SI", "SR", "SV")
    curves = [
        SimpleNamespace(
            root=r,
            title_ru=f"Фьючерс {r}",
            points=(SimpleNamespace(contract=f"{r}H7"), SimpleNamespace(contract=f"{r}M7")),
            structure_label_ru="Бэквордация" if r in ("BM", "NG") else "Контанго",
            implied_annual_carry_pct=-142.3 if r == "NG" else (-27.9 if r == "BM" else 8.2),
            total_curve_pct=-33.5 if r == "NG" else (-4.5 if r == "BM" else 3.5),
        )
        for r in roots
    ]
    png = render_futures_curves_overview_png(curves, updated_label="20:50 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")


def test_stage263_market_compass_weekend_and_guidance_png() -> None:
    from datetime import datetime

    from tinvest_signal_engine.adapters.visual_cards import render_market_compass_png
    from tinvest_signal_engine.domain.market_regime import (
        CalendarEvent,
        GlobalQuote,
        build_market_regime_snapshot,
    )

    events = (
        CalendarEvent("2026-12-23", "12:00", "CBR", "Аукционы ОФЗ Минфина РФ", "MEDIUM"),
        CalendarEvent("2026-12-23", "19:00", "ROSSTAT", "Недельная инфляция (Росстат)", "HIGH"),
        CalendarEvent("2026-12-28", "", "TAX", "Пик налогового периода (продажи валюты экспортёрами)", "MEDIUM"),
    )
    snap = build_market_regime_snapshot(
        at=datetime(2026, 12, 19, 19, 0, tzinfo=UTC),
        imoex_change_pct=-1.01,
        rub_change_pct=-0.26,
        breadth_advancing_ratio=0.17,
        calendar_events=events,
    )
    quotes = (GlobalQuote("BZ=F", "Brent (ICE)", 87.80, -2.07),)
    png = render_market_compass_png(snap, global_quotes=quotes, updated_label="20:50 МСК")
    assert png.startswith(b"\x89PNG\r\n\x1a\n")


def test_stage271_272_mdp_candidates_and_find_moex_entry_aliases() -> None:
    from tinvest_signal_engine.adapters.market_data_provider import (
        _instrument_id_sql_candidates,
    )
    from tinvest_signal_engine.services.visual_card_service import _find_moex_entry

    assert _instrument_id_sql_candidates("SIH7_SPBFUT") == ("SIH7_SPBFUT", "SiH7_SPBFUT")
    assert _instrument_id_sql_candidates("EUH7_SPBFUT") == ("EUH7_SPBFUT", "EuH7_SPBFUT")
    assert _instrument_id_sql_candidates("SBER_TQBR") == ("SBER_TQBR",)

    sample = {
        "BMF7_SPBFUT": {"last": 90.52},
        "GDH7_SPBFUT": {"last": 3747.15},
        "SIH7_SPBFUT": {"last": 85032.5},
        "EUH7_SPBFUT": {"last": 91188.5},
        "YDEX_TQBR": {"last": 3170.0},
    }
    assert _find_moex_entry(sample, "BR")[0] == "BMF7"
    assert _find_moex_entry(sample, "GOLD")[0] == "GDH7"
    assert _find_moex_entry(sample, "Si")[0] == "SIH7"
    assert _find_moex_entry(sample, "Eu")[0] == "EUH7"
    assert _find_moex_entry(sample, "YNDX")[0] == "YDEX"


def test_stage275_intraday_ticker_variants() -> None:
    from tinvest_signal_engine.services.market_pulse import _intraday_ticker_variants

    assert _intraday_ticker_variants("SIH7") == ("SIH7", "SiH7")
    assert _intraday_ticker_variants("EUH7") == ("EUH7", "EuH7")
    assert _intraday_ticker_variants("SI") == ("SI", "Si")
    assert _intraday_ticker_variants("SBER") == ("SBER",)
