"""Tests for Variant D dual-pane ticker chart, Сегодня/3 дня/7 дней buttons, and adaptive bar scaling."""

from __future__ import annotations

from io import BytesIO
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import (
    _DARK_CHART_BG,
    render_ticker_chart_png,
)
from tinvest_signal_engine.domain.chart_models import (
    IntradayChartSeries,
    IntradayPoint,
    compute_ema_series,
    compute_rsi_series,
    format_bar_interval_ru,
    resample_intraday_points,
    scale_chart_points_for_timeframe,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_chart_action_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.services import visual_card_service as vcs


def test_chart_keyboard_buttons_and_legacy_4h_callback() -> None:
    kb = build_chart_action_keyboard("SBER", active_tf="3d")
    assert kb is not None
    rows = kb["inline_keyboard"]
    assert isinstance(rows, list)
    tf_row = rows[0]
    assert [b["text"] for b in tf_row] == ["Сегодня", "• 3 дня", "7 дней"]
    assert [b["callback_data"] for b in tf_row] == [
        "sig:tf:1d:SBER",
        "sig:tf:3d:SBER",
        "sig:tf:7d:SBER",
    ]
    for row in rows:
        for btn in row:
            parsed = parse_callback_data(btn["callback_data"])
            assert parsed is not None
            assert len(btn["callback_data"].encode("utf-8")) <= 64

    # Default highlights Сегодня
    kb_def = build_chart_action_keyboard("GAZP")
    assert kb_def is not None
    assert kb_def["inline_keyboard"][0][0]["text"] == "• Сегодня"  # type: ignore[index]

    # Legacy buttons posted before this update must still parse cleanly
    legacy = parse_callback_data("sig:tf:4h:SBER")
    assert legacy is not None
    assert legacy.action == "tf"
    assert legacy.arg1 == "4h"
    assert legacy.arg2 == "SBER"
    assert vcs.normalize_ticker_chart_timeframe("4h") == "1d"
    assert vcs.normalize_ticker_chart_timeframe("4ч") == "1d"
    assert vcs.normalize_ticker_chart_timeframe("сегодня") == "1d"
    assert vcs.normalize_ticker_chart_timeframe("3д") == "3d"
    assert vcs.normalize_ticker_chart_timeframe("7д") == "7d"
    assert vcs.normalize_ticker_chart_timeframe("неделя") == "7d"


def test_format_ema_and_rsi_helpers() -> None:
    assert format_bar_interval_ru(5) == "5м"
    assert format_bar_interval_ru(15) == "15м"
    assert format_bar_interval_ru(30) == "30м"
    assert format_bar_interval_ru(60) == "1ч"
    assert format_bar_interval_ru(120) == "2ч"

    assert compute_ema_series(()) == ()
    ema = compute_ema_series([100.0, 102.0, 104.0, 106.0], period=3)
    assert len(ema) == 4
    assert ema[0] == 100.0
    assert ema[-1] > ema[0]

    assert compute_rsi_series(()) == ()
    assert compute_rsi_series([100.0]) == ()
    short_rsi = compute_rsi_series([100.0, 101.0, 102.0, 101.5, 103.0], period=14)
    assert len(short_rsi) == 5
    assert all(0.0 <= v <= 100.0 for v in short_rsi)

    up_rsi = compute_rsi_series([100.0 + i for i in range(25)], period=14)
    assert len(up_rsi) == 25
    assert up_rsi[-1] == 100.0


def test_resample_and_adaptive_timeframe_scaling() -> None:
    pts_short = [
        IntradayPoint(
            label=f"10:{(i * 5) % 60:02d}",
            price=280.0 + i * 0.1,
            open_price=279.9 + i * 0.1,
            high=280.2 + i * 0.1,
            low=279.8 + i * 0.1,
            vwap=280.0 + i * 0.1,
            activity=10 + i,
            date_label="23.12",
        )
        for i in range(40)
    ]
    agg = resample_intraday_points(pts_short[:4], 2)
    assert len(agg) == 2
    assert agg[0].open_price == pts_short[0].open_price
    assert agg[0].price == pts_short[1].price
    assert agg[0].high == max(pts_short[0].high, pts_short[1].high)
    assert agg[0].low == min(pts_short[0].low, pts_short[1].low)
    assert agg[0].activity == pts_short[0].activity + pts_short[1].activity

    # 1d short (40 bars at 5m) stays 5m
    s1, bm1, lbl1 = scale_chart_points_for_timeframe(pts_short, timeframe="1d", base_bucket_minutes=5)
    assert bm1 == 5
    assert len(s1) == 40
    assert lbl1 == "Сегодня · 5м"

    # 1d full day (90 bars at 5m) scales x3 -> 15m
    pts_full_day = [
        IntradayPoint(
            label=f"{10 + (i * 5) // 60:02d}:{(i * 5) % 60:02d}",
            price=280.0 + i * 0.05,
            open_price=280.0 + i * 0.05,
            high=280.2 + i * 0.05,
            low=279.8 + i * 0.05,
            activity=20,
            date_label="23.12",
        )
        for i in range(90)
    ]
    s_full, bm_full, lbl_full = scale_chart_points_for_timeframe(pts_full_day, timeframe="1d", base_bucket_minutes=5)
    assert bm_full == 15
    assert len(s_full) == 30
    assert lbl_full == "Сегодня · 15м"

    # 3d dense (96 bars at 30m) scales x2 -> 1ч
    pts_3d = [
        IntradayPoint(
            label=f"{i % 24:02d}:00",
            price=280.0 + i * 0.03,
            activity=15,
            date_label=f"{21 + (i // 32):02d}.12",
        )
        for i in range(96)
    ]
    s3, bm3, lbl3 = scale_chart_points_for_timeframe(pts_3d, timeframe="3d", base_bucket_minutes=30)
    assert bm3 == 60
    assert len(s3) == 48
    assert lbl3 == "3 дня · 1ч"

    # 7d dense (112 bars at 60m) scales x2 -> 2ч
    pts_7d = [
        IntradayPoint(
            label=f"{i % 24:02d}:00",
            price=275.0 + i * 0.08,
            activity=30,
            date_label=f"{17 + (i // 16):02d}.12",
        )
        for i in range(112)
    ]
    s7, bm7, lbl7 = scale_chart_points_for_timeframe(pts_7d, timeframe="7d", base_bucket_minutes=60)
    assert bm7 == 120
    assert len(s7) == 56
    assert lbl7 == "7 дней · 2ч"


def test_render_dualpane_ticker_chart_variants() -> None:
    # 1d / 3d / 7d multi-day OHLCV series + OBI
    for tf_lbl, bar_lbl, n_days, per_day in (
        ("Сегодня · 5м", "5м", 1, 48),
        ("3 дня · 30м", "30м", 3, 24),
        ("7 дней · 1ч", "1ч", 7, 14),
    ):
        pts = tuple(
            IntradayPoint(
                label=f"{10 + (j % 12):02d}:{(j * 5) % 60:02d}",
                open_price=280.0 + (d * 1.2) + j * 0.05,
                high=280.4 + (d * 1.2) + j * 0.05,
                low=279.7 + (d * 1.2) + j * 0.05,
                price=280.2 + (d * 1.2) + j * 0.05 + (0.15 if j % 2 == 0 else -0.1),
                vwap=280.1 + (d * 1.1) + j * 0.03,
                activity=100 + (j * 17) % 120,
                date_label=f"{17 + d:02d}.12",
            )
            for d in range(n_days)
            for j in range(per_day)
        )
        series = IntradayChartSeries(
            ticker="SBER",
            instrument_id="SBER_TQBR",
            display_name="Сбербанк",
            points=pts,
            last_price=pts[-1].price,
            change_pct=1.28,
            pdh=pts[-1].high + 0.3,
            pdl=pts[0].low - 0.5,
            prev_close=pts[0].open_price,
            spread_bps=1.8,
            session_label="Основная сессия MOEX",
            period_label=f"{pts[0].date_label} {pts[0].label}–{pts[-1].date_label} {pts[-1].label} МСК",
            timeframe_label=tf_lbl,
            bar_label=bar_lbl,
            obi=0.18,
        )
        png = render_ticker_chart_png(series)
        assert png.startswith(b"\x89PNG\r\n\x1a\n")
        img = Image.open(BytesIO(png)).convert("RGB")
        assert img.size == (1080, 760)
        assert img.getpixel((4, 4)) == _DARK_CHART_BG[:3]


def test_build_ticker_chart_card_wiring_1d_vs_3d() -> None:
    prices = {"SBER_TQBR": {"last": 284.8, "change_pct": 1.28}}
    levels = {"SBER_TQBR": {"prev_close": 281.2, "pdh": 285.4, "pdl": 279.1}}
    rows = [
        {
            "bucket_utc": f"2026-12-{21 + d:02d}T{7 + h:02d}:00:00Z",
            "open_px": 278.0 + d * 2.0 + h * 0.2,
            "close_px": 278.3 + d * 2.0 + h * 0.2,
            "high_px": 278.6 + d * 2.0 + h * 0.2,
            "low_px": 277.8 + d * 2.0 + h * 0.2,
            "avg_px": 278.2 + d * 2.0 + h * 0.2,
            "trade_count": 50 + h * 10,
            "tick_count": 120,
            "spread_bps": 1.9,
            "obi": 0.22,
        }
        for d in range(3)
        for h in range(8)
    ]

    captured: list[IntradayChartSeries] = []

    def _capture(s: IntradayChartSeries) -> bytes:
        captured.append(s)
        return b"\x89PNG\r\n\x1a\n"

    fake_adapter = MagicMock()
    fake_adapter.fetch_intraday_series.return_value = ("SBER_TQBR", rows)

    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(
            vcs,
            "_load_dict",
            side_effect=lambda _rc, k: prices if k == "market:moex:prices" else levels,
        ),
        patch.object(vcs, "RedisMarketRegimeStore") as m_reg,
        patch.object(vcs, "RedisTraderProfileStore") as m_prof,
        patch("tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore") as m_al,
        patch.object(vcs, "_build_ch_adapter", return_value=fake_adapter),
        patch.object(vcs, "render_ticker_chart_png", side_effect=_capture),
    ):
        m_reg.return_value.load_regime.return_value = SimpleNamespace(
            session_phase=SimpleNamespace(value="MAIN_SESSION")
        )
        m_prof.return_value.load.return_value = SimpleNamespace(positions=())
        m_al.return_value.load.return_value = ()

        res_1d = vcs.build_ticker_chart_card("SBER", timeframe="1d")
        assert res_1d is not None
        _, cap_1d, kb_1d = res_1d
        assert "Сегодня · 5м" in cap_1d
        assert kb_1d is not None
        assert kb_1d["inline_keyboard"][0][0]["text"] == "• Сегодня"  # type: ignore[index]
        s_1d = captured[-1]
        assert s_1d.obi == 0.22
        assert abs(s_1d.change_pct - ((s_1d.last_price - 281.2) / 281.2 * 100.0)) < 0.01

        res_3d = vcs.build_ticker_chart_card("SBER", timeframe="3d")
        assert res_3d is not None
        _, cap_3d, kb_3d = res_3d
        assert "3 дня · 30м" in cap_3d
        assert kb_3d is not None
        assert kb_3d["inline_keyboard"][0][1]["text"] == "• 3 дня"  # type: ignore[index]
        s_3d = captured[-1]
        expected_3d = ((s_3d.last_price - s_3d.points[0].open_price) / s_3d.points[0].open_price) * 100.0
        assert abs(s_3d.change_pct - expected_3d) < 0.01
