"""Tests for Global Spot (OANDA/TVC) -> MOEX parity, splicing, callbacks, and chart rendering."""

from __future__ import annotations

import io

from PIL import Image

from tinvest_signal_engine.adapters.global_commodity_bars import _parse_yahoo_chart_bars
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TV_GLOBAL_META,
    _parse_tv_scan_rows,
)
from tinvest_signal_engine.adapters.visual_cards import render_ticker_chart_png
from tinvest_signal_engine.domain.chart_models import (
    IntradayChartSeries,
    IntradayPoint,
)
from tinvest_signal_engine.domain.global_commodity_parity import (
    compute_global_parity_snapshot,
    format_global_parity_short_ru,
    has_global_commodity_mode,
    resolve_global_commodity_spec,
    splice_and_translate_global_bars,
)
from tinvest_signal_engine.domain.global_venues import (
    BasisHistoryStats,
    ExternalVenueQuote,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_chart_action_keyboard,
    parse_callback_data,
)


def test_resolve_global_commodity_spec_and_mode() -> None:
    assert resolve_global_commodity_spec("GD").spot_symbol == "OANDA:XAUUSD"
    assert resolve_global_commodity_spec("GDH7").root == "GD"
    assert resolve_global_commodity_spec("GDH7_SPBFUT").root == "GD"
    assert resolve_global_commodity_spec("SVH7").spot_symbol == "OANDA:XAGUSD"
    assert resolve_global_commodity_spec("PTH7").spot_symbol == "TVC:PLATINUM"
    assert resolve_global_commodity_spec("PDH7").spot_symbol == "TVC:PALLADIUM"
    assert resolve_global_commodity_spec("BRK7").spot_symbol == "TVC:UKOIL"
    assert resolve_global_commodity_spec("BMJ7").root == "BR"
    assert resolve_global_commodity_spec("NGG7").spot_symbol == "OANDA:NATGASUSD"
    assert resolve_global_commodity_spec("GOLD").root == "GD"
    assert resolve_global_commodity_spec("SILVER").root == "SV"
    assert has_global_commodity_mode("GDH7") is True

    # Non-commodity instruments must not get Global Commodity toggle
    for non_comm in ("SBER", "PLZL", "NVTK", "LKOH", "ROSN", "GMKN", "SiH7", "BTCUSDperpA", ""):
        assert resolve_global_commodity_spec(non_comm) is None
        assert has_global_commodity_mode(non_comm) is False


def test_compute_global_parity_snapshot_and_scale_guard() -> None:
    quotes = [
        ExternalVenueQuote(
            venue="OANDA",
            symbol="OANDA:XAUUSD",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото спот (OANDA)",
            price=3650.0,
            vwap=3640.0,
            change_pct=0.5,
            captured_at="2026-12-24T10:00:00+00:00",
        ),
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:GC1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото (COMEX)",
            price=3668.0,
            captured_at="2026-12-24T10:00:00+00:00",
        ),
    ]
    stats = {
        "GDH7": BasisHistoryStats(
            local_ticker="GDH7",
            sample_count=100,
            median_bps=40.0,
            mad_bps=10.0,
            std_bps=12.0,
            p10_bps=25.0,
            p90_bps=55.0,
        )
    }
    snap = compute_global_parity_snapshot("GDH7", quotes, local_price=3668.25, basis_stats=stats)
    assert snap is not None
    assert snap.spot_venue == "OANDA"
    assert snap.spot_symbol == "OANDA:XAUUSD"
    assert round(snap.premium_abs, 2) == 18.25
    assert round(snap.premium_bps, 1) == 50.0
    assert snap.spot_vwap_moex_eq is not None
    assert round(snap.spot_vwap_moex_eq, 2) == round(3640.0 * (3668.25 / 3650.0), 2)
    assert snap.basis_zscore is not None
    short = format_global_parity_short_ru(snap)
    assert "OANDA" in short
    assert "Премия" in short
    assert "б.п." in short

    # Scale guard rejects RUB/g style prices vs USD/oz spot
    assert compute_global_parity_snapshot("GDH7", quotes, local_price=10500.0) is None
    assert compute_global_parity_snapshot("GDH7", quotes, local_price=500.0) is None


def test_splice_and_translate_global_bars_seamless_and_no_fake_delta() -> None:
    base_ts = 1_766_550_000  # epoch aligned roughly to a recent day
    base_ts -= base_ts % 300
    # Yahoo historical futures (~3660) ending 4 bars ago
    yh_bars = [
        (base_ts + i * 300, 3660.0 + i, 3662.0 + i, 3659.0 + i, 3661.0 + i, 100.0 + i)
        for i in range(16)
    ]
    # Live ClickHouse OANDA spot (~3640, ~0.6% lower than futures) overlapping the last bar and extending 3 bars
    overlap_ts = yh_bars[-1][0]
    lv_bars = [
        (overlap_ts, 3640.0, 3641.0, 3639.0, 3640.5, 0.0),
        (overlap_ts + 300, 3640.5, 3642.5, 3640.0, 3642.0, 0.0),
        (overlap_ts + 600, 3642.0, 3643.0, 3641.0, 3642.8, 0.0),
        (overlap_ts + 900, 3642.8, 3644.0, 3642.5, 3643.5, 0.0),
    ]
    factor = 3665.0 / 3644.0
    pts, eff_bm, badge = splice_and_translate_global_bars(
        yh_bars,
        lv_bars,
        live_quote_price=3644.0,
        live_quote_ts_sec=overlap_ts + 950,
        parity_factor=factor,
        timeframe="1d",
        base_bucket_minutes=5,
    )
    assert eff_bm == 5
    assert "Сегодня" in badge
    assert len(pts) == 19
    # Final point matches MOEX-equivalent live quote
    assert abs(pts[-1].price - 3665.0) < 0.05
    # Verify NO artificial step at the splice boundary (bar 15 -> bar 16)
    assert abs(pts[16].price - pts[15].price) < 5.0
    # Spot bars MUST NOT invent buy/sell exchange delta
    assert all(p.buy_volume == 0.0 and p.sell_volume == 0.0 and p.open_interest is None for p in pts)


def test_parse_yahoo_commodity_bars_filters_nulls() -> None:
    payload = {
        "chart": {
            "result": [
                {
                    "timestamp": [1000, 1300, 1600],
                    "indicators": {
                        "quote": [
                            {
                                "open": [100.0, None, 102.0],
                                "high": [101.0, None, 104.0],
                                "low": [99.0, None, 101.5],
                                "close": [100.5, None, 103.0],
                                "volume": [50, None, 75],
                            }
                        ]
                    },
                }
            ]
        }
    }
    bars = _parse_yahoo_chart_bars(payload)
    assert len(bars) == 2
    assert bars[0] == (1000, 100.0, 101.0, 99.0, 100.5, 50.0)
    assert bars[1][4] == 103.0


def test_tv_global_meta_parses_all_six_spot_feeds() -> None:
    spot_syms = (
        "OANDA:XAUUSD",
        "OANDA:XAGUSD",
        "TVC:PLATINUM",
        "TVC:PALLADIUM",
        "OANDA:XCUUSD",
        "OANDA:NATGASUSD",
    )
    payload = {
        "data": [
            {"s": sym, "d": [100.0 + i, 0.25, 1000.0, 99.5, 52.0, 0.01, 0.05]}
            for i, sym in enumerate(spot_syms)
        ]
    }
    quotes = _parse_tv_scan_rows(
        payload,
        meta_map=TV_GLOBAL_META,
        include_ext_hours=False,
        captured_at="2026-12-24T10:00:00+00:00",
    )
    assert {q.symbol for q in quotes} == set(spot_syms)
    by_s = {q.symbol: q for q in quotes}
    assert by_s["OANDA:XAUUSD"].venue == "OANDA"
    assert by_s["TVC:PLATINUM"].venue == "TVC"
    assert by_s["OANDA:NATGASUSD"].local_tickers == ("NG", "NVTK")


def test_chart_global_callbacks_and_keyboard() -> None:
    act = parse_callback_data("sig:gtf:3d:GDH7")
    assert act is not None
    assert (act.kind, act.action, act.arg1, act.arg2) == ("sig", "gtf", "3d", "GDH7")

    assert parse_callback_data("sig:gtf:4h:GDH7") is None

    kb_comm_global = build_chart_action_keyboard("GDH7", active_tf="3d", mode="global", supports_global=True)
    assert kb_comm_global is not None
    rows = kb_comm_global["inline_keyboard"]
    assert len(rows) == 3
    assert rows[0][1]["callback_data"] == "sig:gtf:3d:GDH7"
    assert rows[1][0]["callback_data"] == "sig:tf:3d:GDH7"
    assert rows[1][1]["callback_data"] == "sig:gtf:3d:GDH7"
    assert rows[1][1]["text"].startswith("• ")
    assert rows[2][0]["callback_data"] == "sig:gtf:3d:GDH7"

    kb_stock = build_chart_action_keyboard("SBER", active_tf="1d", mode="global", supports_global=False)
    assert kb_stock is not None
    assert len(kb_stock["inline_keyboard"]) == 2
    assert kb_stock["inline_keyboard"][0][0]["callback_data"] == "sig:tf:1d:SBER"


def test_render_chart_png_global_and_moex_parity_variants() -> None:
    pts_global = tuple(
        IntradayPoint(
            label=f"{10 + i // 4:02d}:{(i % 4) * 15:02d}",
            price=3650.0 + i * 1.2,
            vwap=3648.0 + i * 0.8,
            high=3652.0 + i * 1.2,
            low=3648.5 + i * 1.2,
            open_price=3649.5 + i * 1.2,
            activity=120 + i * 5,
            date_label="24.12",
        )
        for i in range(16)
    )
    series_global = IntradayChartSeries(
        ticker="GDH7",
        instrument_id="GDH7_SPBFUT",
        points=pts_global,
        last_price=pts_global[-1].price,
        change_pct=0.62,
        prev_close=3645.0,
        session_label="OANDA (0 задержки) → MOEX",
        period_label="24.12, 10:00–13:45 МСК",
        display_name="Золото",
        timeframe_label="Сегодня · 15м",
        bar_label="15м",
        source_badge="Глобал → MOEX",
        global_parity_note="Спот 3 654.9 (OANDA) · Премия +13.1 (+36 б.п.)",
    )
    png_g = render_ticker_chart_png(series_global)
    img_g = Image.open(io.BytesIO(png_g))
    assert img_g.size == (1080, 760)

    pts_pro = tuple(
        IntradayPoint(
            label=p.label,
            price=p.price,
            vwap=p.vwap,
            high=p.high,
            low=p.low,
            open_price=p.open_price,
            activity=p.activity,
            date_label=p.date_label,
            buy_volume=80.0 + i * 4,
            sell_volume=60.0 + i * 2,
            open_interest=50000.0 + i * 50,
        )
        for i, p in enumerate(pts_global)
    )
    series_pro = IntradayChartSeries(
        ticker="GDH7",
        instrument_id="GDH7_SPBFUT",
        points=pts_pro,
        last_price=pts_pro[-1].price,
        change_pct=0.62,
        prev_close=3645.0,
        session_label="Основная сессия",
        period_label="24.12, 10:00–13:45 МСК",
        display_name="Золото",
        timeframe_label="Сегодня · 15м",
        bar_label="15м",
        global_parity_note="Спот 3 654.9 (OANDA) · Премия +13.1 (+36 б.п.)",
    )
    png_p = render_ticker_chart_png(series_pro)
    img_p = Image.open(io.BytesIO(png_p))
    assert img_p.size == (1080, 940)
