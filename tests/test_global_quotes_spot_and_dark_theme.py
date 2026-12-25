"""Tests for closed-market global quote handling, spot overlay, and unified Dark Pro Cockpit theme."""

from __future__ import annotations

import io
from datetime import UTC, datetime
from types import SimpleNamespace

import httpx
from PIL import Image

from tinvest_signal_engine.adapters.asset_position_cards import render_asset_positions_png
from tinvest_signal_engine.adapters.channel_performance_card import (
    render_channel_performance_png,
)
from tinvest_signal_engine.adapters.global_quotes import YahooGlobalQuotesAdapter
from tinvest_signal_engine.adapters.visual_cards import (
    render_divergence_card_png,
    render_fx_contour_png,
    render_market_compass_png,
    render_market_pulse_png,
    render_metals_board_png,
    render_parity_chart_png,
    render_personal_digest_png,
)
from tinvest_signal_engine.domain.channel_performance import (
    ChannelPerformanceReport,
)
from tinvest_signal_engine.domain.chart_models import (
    ParityChartData,
    build_parity_chart_data,
    compute_market_pulse_data,
)
from tinvest_signal_engine.domain.divergence_radar import scan_market_divergences
from tinvest_signal_engine.domain.fx_contour import FxContourSnapshot
from tinvest_signal_engine.domain.key_levels import (
    compute_global_moex_parity,
    format_metals_parity_html,
)
from tinvest_signal_engine.domain.market_regime import (
    CalendarEvent,
    EquityRegime,
    FxContourRegime,
    GlobalQuote,
    MarketRegimeSnapshot,
    MoexSessionPhase,
    apply_commodity_spot_overlay,
    format_market_compass_html,
    is_global_quote_market_closed,
)

_DARK_BG_RGB = (10, 15, 30)


def _corner_rgb(png: bytes) -> tuple[int, int, int]:
    img = Image.open(io.BytesIO(png)).convert("RGB")
    return img.getpixel((4, 4))


def test_is_global_quote_market_closed_cases() -> None:
    xmas = datetime(2026, 12, 25, 8, 41, tzinfo=UTC)
    eve_close = datetime(2026, 12, 24, 18, 44, tzinfo=UTC)
    # 23h global futures & FX stopped > 2.5h -> closed
    assert is_global_quote_market_closed("NG=F", eve_close, xmas) is True
    assert is_global_quote_market_closed("BZ=F", eve_close, xmas) is True
    assert is_global_quote_market_closed("GC=F", eve_close, xmas) is True
    # Live 1h Globex maintenance break -> NOT closed
    assert is_global_quote_market_closed("GC=F", datetime(2026, 12, 28, 22, 0, tzinfo=UTC), datetime(2026, 12, 28, 23, 0, tzinfo=UTC)) is False
    # Live FX tick on Dec 25 -> NOT closed
    assert is_global_quote_market_closed("CNYRUB=X", datetime(2026, 12, 25, 8, 38, tzinfo=UTC), xmas) is False
    # 24/7 crypto live -> NOT closed; stale > 6h -> closed
    assert is_global_quote_market_closed("BTC-USD", datetime(2026, 12, 25, 8, 35, tzinfo=UTC), xmas) is False
    assert is_global_quote_market_closed("BTC-USD", datetime(2026, 12, 25, 1, 0, tzinfo=UTC), xmas) is True
    # Regional index ^HSI: Dec 24 HKT vs Dec 25 HKT -> closed; same HKT day -> open
    assert is_global_quote_market_closed("^HSI", datetime(2026, 12, 24, 4, 9, tzinfo=UTC), xmas, exchange_tz="Asia/Hong_Kong") is True
    assert is_global_quote_market_closed(
        "^HSI",
        datetime(2026, 12, 28, 8, 9, tzinfo=UTC),
        datetime(2026, 12, 28, 12, 0, tzinfo=UTC),
        exchange_tz="Asia/Hong_Kong",
    ) is False
    # US equity closed on Christmas
    assert is_global_quote_market_closed("NVDA", datetime(2026, 12, 24, 18, 0, tzinfo=UTC), xmas, exchange_tz="America/New_York") is True
    # Missing timestamp stays open (fail-open for legacy inputs)
    assert is_global_quote_market_closed("GC=F", None, xmas) is False


def test_global_quote_roundtrip_backward_compatible() -> None:
    legacy = {"symbol": "GC=F", "label_ru": "Золото", "price": 3646.7, "change_pct": 0.78}
    q_legacy = GlobalQuote.from_dict(legacy)
    assert q_legacy.market_closed is False
    assert q_legacy.market_time is None
    assert q_legacy.change_pct == 0.78

    closed_raw = {
        "symbol": "NG=F",
        "label_ru": "Газ Henry Hub",
        "price": 3.415,
        "change_pct": -11.8,
        "market_time": "2026-12-24T18:44:59+00:00",
        "market_closed": True,
    }
    q_closed = GlobalQuote.from_dict(closed_raw)
    assert q_closed.market_closed is True
    assert q_closed.change_pct is None
    d = q_closed.to_dict()
    assert d["market_closed"] is True
    assert d["change_pct"] is None
    assert d["market_time"] == "2026-12-24T18:44:59+00:00"


def test_yahoo_adapter_marks_christmas_futures_closed() -> None:
    xmas_eve_ts = int(datetime(2026, 12, 24, 18, 44, 59, tzinfo=UTC).timestamp())
    payload = {
        "chart": {
            "result": [
                {
                    "meta": {
                        "regularMarketPrice": 3.125,
                        "chartPreviousClose": 3.543,
                        "regularMarketTime": xmas_eve_ts,
                        "exchangeTimezoneName": "America/New_York",
                    },
                    "indicators": {"quote": [{"close": [3.543, 3.125]}]},
                }
            ]
        }
    }

    def handler(request: httpx.Request) -> httpx.Response:
        del request
        return httpx.Response(200, json=payload)

    client = httpx.Client(transport=httpx.MockTransport(handler))
    adapter = YahooGlobalQuotesAdapter(symbols=(("NG=F", "Газ Henry Hub", "USD"),), client=client)
    now = datetime(2026, 12, 25, 8, 41, tzinfo=UTC)
    q = adapter._fetch_one("NG=F", "Газ Henry Hub", "USD", now)
    assert q is not None
    assert q.price == 3.125
    assert q.market_closed is True
    assert q.change_pct is None
    assert q.market_time == datetime.fromtimestamp(xmas_eve_ts, tz=UTC)


def test_apply_commodity_spot_overlay_preserves_closed_and_fixes_rollover() -> None:
    now = datetime(2026, 12, 25, 8, 41, tzinfo=UTC)
    closed_time = datetime(2026, 12, 24, 18, 44, tzinfo=UTC)
    quotes = (
        GlobalQuote("NG=F", "Газ Henry Hub", 3.125, change_pct=-11.80, market_time=closed_time, market_closed=True),
        GlobalQuote("BZ=F", "Brent (ICE)", 88.22, change_pct=-2.68, market_time=closed_time, market_closed=True),
        GlobalQuote("GC=F", "Золото (COMEX)", 3646.70, change_pct=0.78, market_time=datetime(2026, 12, 25, 8, 40, tzinfo=UTC), market_closed=False),
        GlobalQuote("ES=F", "S&P 500 fut", 7494.25, change_pct=0.71, market_time=closed_time, market_closed=True),
    )
    venues = (
        SimpleNamespace(symbol="OANDA:NATGASUSD", price=3.415, change_pct=-1.19),
        SimpleNamespace(symbol="TVC:UKOIL", price=88.01, change_pct=-0.27),
        SimpleNamespace(symbol="OANDA:XAUUSD", price=3637.04, change_pct=0.31),
    )
    out = {q.symbol: q for q in apply_commodity_spot_overlay(quotes, venues, now=now)}

    assert out["NG=F"].price == 3.415
    assert out["NG=F"].label_ru == "Газ Henry Hub (спот)"
    assert out["NG=F"].source == "spot"
    assert out["NG=F"].market_closed is True
    assert out["NG=F"].change_pct is None

    assert out["BZ=F"].price == 88.01
    assert out["BZ=F"].market_closed is True
    assert out["BZ=F"].change_pct is None

    # Open market uses spot change_pct
    assert out["GC=F"].price == 3637.04
    assert out["GC=F"].change_pct == 0.31
    assert out["GC=F"].market_closed is False

    # Non-commodity keeps price and drops stale % when closed
    assert out["ES=F"].price == 7494.25
    assert out["ES=F"].market_closed is True
    assert out["ES=F"].change_pct is None


def test_parity_divergence_and_html_skip_closed_quotes() -> None:
    quotes = (
        GlobalQuote("NG=F", "Газ Henry Hub (спот)", 3.415, change_pct=-11.80, source="spot", market_closed=True),
        GlobalQuote("BZ=F", "Brent (спот)", 88.01, change_pct=None, source="spot", market_closed=True),
    )
    moex_prices = {
        "NGZ6_SPBFUT": {"last": 3.43, "change_pct": 0.4},
        "BMF7_SPBFUT": {"last": 88.1, "change_pct": 0.1},
    }
    assert build_parity_chart_data(quotes, moex_prices) is None
    div = scan_market_divergences(quotes, moex_prices)
    assert div.global_moex == ()
    parity_rows = compute_global_moex_parity(quotes, moex_prices)
    assert all(r.global_change_pct is None and r.lag_bps is None for r in parity_rows)
    metals_html = format_metals_parity_html(quotes, moex_prices)
    assert "закрыт" in metals_html
    assert "-11.80%" not in metals_html

    snap = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 25, 8, 41, tzinfo=UTC),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.RANGE,
        fx_contour_regime=FxContourRegime.RUB_STRENGTHENING,
    )
    compass_html = format_market_compass_html(snap, global_quotes=quotes)
    assert "закрыт" in compass_html
    assert "-11.80%" not in compass_html


def test_all_global_and_companion_cards_use_dark_pro_cockpit_bg() -> None:
    now = datetime(2026, 12, 25, 8, 41, tzinfo=UTC)
    quotes = (
        GlobalQuote("GC=F", "Золото (спот)", 3637.04, change_pct=None, source="spot", market_closed=True),
        GlobalQuote("SI=F", "Серебро (спот)", 42.62, change_pct=None, source="spot", market_closed=True),
        GlobalQuote("BZ=F", "Brent (спот)", 88.01, change_pct=None, source="spot", market_closed=True),
        GlobalQuote("NG=F", "Газ Henry Hub (спот)", 3.415, change_pct=None, source="spot", market_closed=True),
        GlobalQuote("ES=F", "S&P 500 fut", 7494.25, change_pct=None, market_closed=True),
    )
    snap = MarketRegimeSnapshot(
        captured_at=now,
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.RANGE,
        fx_contour_regime=FxContourRegime.RUB_STRENGTHENING,
        imoex_change_pct=0.72,
        rub_change_pct=-0.50,
        breadth_advancing_ratio=0.94,
        calendar_events=(CalendarEvent("2026-12-28", "", "TAX", "Пик налогового периода"),),
        trading_guidance_ru="Рынок в диапазоне.",
    )
    assert _corner_rgb(render_market_compass_png(snap, global_quotes=quotes, updated_label="11:41 МСК")) == _DARK_BG_RGB
    assert _corner_rgb(render_metals_board_png(quotes, brent_rub=7400.0, updated_label="11:41 МСК")) == _DARK_BG_RGB
    assert _corner_rgb(render_parity_chart_png(ParityChartData(items=(), session_label="MAIN_ACTIVE", updated_label="11:41 МСК"))) == _DARK_BG_RGB
    div = scan_market_divergences(quotes, {})
    assert _corner_rgb(render_divergence_card_png(div, session_label="MAIN_ACTIVE", updated_label="11:41 МСК")) == _DARK_BG_RGB
    pulse = compute_market_pulse_data(session_label="MAIN_ACTIVE", imoex_change_pct=0.72, breadth_ratio=0.94, updated_label="11:41 МСК")
    assert _corner_rgb(render_market_pulse_png(pulse)) == _DARK_BG_RGB
    fx = FxContourSnapshot(
        si_contract="SiH7",
        si_usdrub=84.2,
        cr_contract="CRH7",
        cr_cnyrub=12.1,
        eu_contract="EuH7",
        eu_eurrub=91.5,
        global_usdcny=7.25,
        cross_usdrub_via_cny=87.7,
        spread_si_vs_cny_pct=-4.0,
        gl_contract="GLH7",
        gl_rub_per_gram=9800.0,
        global_gold_usd_oz=3637.0,
        gold_implied_usdrub=83.8,
        spread_gold_vs_si_pct=-0.5,
        verdict_ru="Премия кросса",
    )
    assert _corner_rgb(render_fx_contour_png(fx, session_label="MAIN_ACTIVE", updated_label="11:41 МСК")) == _DARK_BG_RGB
    digest = SimpleNamespace(
        clock_str="11:41 МСК",
        session_phase_ru="Основная сессия",
        next_event_line="Клиринг 14:00",
        pulse_score=62,
        pulse_mood="Оптимизм",
        breadth_line="▲ 50 / ▼ 10",
        positions_summary=(),
        watch_movers=(),
        nearest_alerts=(),
        top_news=(),
        anti_tilt_warning="",
    )
    assert _corner_rgb(render_personal_digest_png(digest, updated_label="11:41 МСК")) == _DARK_BG_RGB

    report = ChannelPerformanceReport(
        period_start=now.date(),
        period_end=now.date(),
        total_evaluated=0,
        positive_count=0,
        negative_count=0,
        total_return_pct=0.0,
        avg_positive_return_pct=0.0,
        avg_negative_return_pct=0.0,
        median_realization_minutes=0.0,
        equity_curve=(),
        by_horizon=(),
        best_signal=None,
        top_signals=(),
        by_type=(),
    )
    assert _corner_rgb(render_channel_performance_png(report)) == _DARK_BG_RGB

    payload = {
        "commodity": "gold",
        "source_exchange": "CFTC",
        "unavailable_sources": [],
        "sections": [
            {
                "source": "CFTC",
                "period": "weekly",
                "market_id": "GOLD",
                "trading_day": "2026-12-22",
                "previous_day": "2026-12-15",
                "groups": [
                    {"category": "managed_money", "longs": 200000, "shorts": 50000, "previous_longs": 190000, "previous_shorts": 55000},
                    {"category": "producers_merchants", "longs": 80000, "shorts": 180000, "previous_longs": 82000, "previous_shorts": 175000},
                ],
            }
        ],
    }
    assert _corner_rgb(render_asset_positions_png(payload)) == _DARK_BG_RGB
