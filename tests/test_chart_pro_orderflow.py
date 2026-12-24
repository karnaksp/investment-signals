"""Unit tests for the Variant 2 + 3 hybrid 3-pane Pro Cockpit ticker chart."""

from __future__ import annotations

import io
from datetime import UTC, datetime

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_ticker_chart_png
from tinvest_signal_engine.domain.chart_models import (
    IntradayChartSeries,
    IntradayPoint,
    compute_orderflow_chart_metrics,
    scale_chart_points_for_timeframe,
)
from tinvest_signal_engine.services import visual_card_service


def _sample_points(*, with_oi: bool = True) -> tuple[IntradayPoint, ...]:
    raw = [
        ("09:00", 3714.0, 3720.0, 3712.5, 3719.1, 2510, 931, 591876.0),
        ("09:10", 3719.3, 3722.1, 3719.0, 3722.0, 1152, 664, 592212.0),
        ("09:20", 3721.9, 3727.4, 3720.8, 3721.0, 1191, 1676, 591310.0),
        ("09:30", 3721.0, 3726.1, 3720.1, 3723.6, 2625, 997, 590394.0),
        ("09:40", 3723.7, 3725.5, 3721.5, 3725.5, 701, 298, 590466.0),
        ("09:50", 3725.6, 3725.9, 3719.0, 3719.7, 1052, 1813, 589350.0),
        ("10:00", 3720.3, 3722.9, 3715.4, 3715.7, 517, 1391, 589126.0),
        ("10:10", 3715.7, 3718.3, 3713.3, 3716.7, 1546, 1905, 587892.0),
        ("10:20", 3716.8, 3720.6, 3716.5, 3716.6, 506, 955, 587404.0),
        ("10:30", 3716.6, 3719.7, 3716.1, 3717.1, 541, 310, 587000.0),
        ("10:40", 3717.1, 3721.1, 3716.9, 3720.6, 370, 408, 586790.0),
        ("10:50", 3720.8, 3722.3, 3719.8, 3722.3, 336, 465, 586802.0),
    ]
    return tuple(
        IntradayPoint(
            label=lbl,
            open_price=op,
            high=hi,
            low=lo,
            price=cl,
            vwap=(hi + lo + cl) / 3.0,
            activity=int(bq + sq),
            date_label="24.12",
            buy_volume=float(bq),
            sell_volume=float(sq),
            open_interest=oi if with_oi else None,
        )
        for lbl, op, hi, lo, cl, bq, sq, oi in raw
    )


def test_compute_orderflow_chart_metrics_exact_values_and_absorption() -> None:
    pts = _sample_points(with_oi=True)
    m = compute_orderflow_chart_metrics(pts)
    assert m is not None
    assert m.has_oi is True
    assert len(m.deltas) == len(pts)
    assert len(m.cvd) == len(pts)
    assert m.cvd[-1] == pytest.approx(m.total_buy - m.total_sell)
    assert m.delta_oi[0] == 0.0
    assert m.delta_oi[1] == pytest.approx(592212.0 - 591876.0)
    assert m.val_price <= m.poc_price <= m.vah_price
    assert all(sd >= 0.0 for sd in m.vwap_sd1)
    assert any(kind == "buy_abs" and idx == 7 for idx, kind, _ in m.absorption_markers)

    # Without volumes -> returns None
    legacy_pts = tuple(
        IntradayPoint(label=p.label, price=p.price, open_price=p.open_price, high=p.high, low=p.low)
        for p in pts
    )
    assert compute_orderflow_chart_metrics(legacy_pts) is None


def test_scale_chart_points_preserves_orderflow_aggregation() -> None:
    pts = _sample_points(with_oi=True)
    # Build > 72 points so 1d aggregation triggers factor=3
    many = tuple(
        IntradayPoint(
            label=f"{i // 6:02d}:{(i % 6) * 10:02d}",
            price=pts[i % len(pts)].price,
            open_price=pts[i % len(pts)].open_price,
            high=pts[i % len(pts)].high,
            low=pts[i % len(pts)].low,
            vwap=pts[i % len(pts)].vwap,
            activity=10,
            date_label="24.12",
            buy_volume=100.0,
            sell_volume=40.0,
            open_interest=500_000.0 + i,
        )
        for i in range(90)
    )
    scaled, eff_bm, _ = scale_chart_points_for_timeframe(many, timeframe="1d", base_bucket_minutes=5)
    assert eff_bm == 15
    assert len(scaled) == 30
    assert scaled[0].buy_volume == pytest.approx(300.0)
    assert scaled[0].sell_volume == pytest.approx(120.0)
    assert scaled[0].open_interest == pytest.approx(500_002.0)


def test_render_ticker_chart_png_pro_futures_stock_and_legacy_fallback() -> None:
    # 1. Futures (with OI) -> 1080x940
    s_fut = IntradayChartSeries(
        ticker="GDH7",
        instrument_id="GDH7_SPBFUT",
        points=_sample_points(with_oi=True),
        last_price=3722.3,
        change_pct=1.15,
        prev_close=3680.1,
        display_name="Фьючерс на золото",
        timeframe_label="Сегодня · 10м",
        bar_label="10м",
    )
    im_fut = Image.open(io.BytesIO(render_ticker_chart_png(s_fut)))
    assert im_fut.size == (1080, 940)

    # 2. Stock (no OI -> RSI + Volume pane) -> 1080x940
    s_stk = IntradayChartSeries(
        ticker="SBER",
        instrument_id="SBER_TQBR",
        points=_sample_points(with_oi=False),
        last_price=277.3,
        change_pct=-0.42,
        prev_close=278.5,
        display_name="Сбербанк",
        timeframe_label="Сегодня · 10м",
        bar_label="10м",
    )
    im_stk = Image.open(io.BytesIO(render_ticker_chart_png(s_stk)))
    assert im_stk.size == (1080, 940)

    # 3. Legacy (no buy/sell vol) -> falls back to 1080x760
    legacy_pts = tuple(
        IntradayPoint(label=p.label, price=p.price, open_price=p.open_price, high=p.high, low=p.low, date_label=p.date_label)
        for p in _sample_points(with_oi=False)
    )
    s_leg = IntradayChartSeries(
        ticker="SBER",
        instrument_id="SBER_TQBR",
        points=legacy_pts,
        last_price=277.3,
        change_pct=-0.42,
    )
    im_leg = Image.open(io.BytesIO(render_ticker_chart_png(s_leg)))
    assert im_leg.size == (1080, 760)


def test_build_ticker_chart_card_merges_orderflow_and_falls_back(monkeypatch: pytest.MonkeyPatch) -> None:
    class _FakeRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        def get(self, k: str):
            val = self.kv.get(k)
            return val.encode("utf-8") if val is not None else None

        def set(self, k: str, v: str, ex: int | None = None) -> None:
            del ex
            self.kv[k] = v

        def lrange(self, *_a, **_kw):
            return []

        def hgetall(self, *_a, **_kw):
            return {}

    class _FakeAdapter:
        def __init__(self, *, fail_of: bool = False) -> None:
            self.fail_of = fail_of

        def fetch_intraday_series(self, _t, **_kw):
            now_b = datetime(2026, 12, 24, 6, 0, tzinfo=UTC)
            rows = [
                {
                    "bucket_utc": f"2026-12-24 0{6 + i // 6}:{(i % 6) * 10:02d}:00",
                    "open_px": 3710.0 + i,
                    "high_px": 3714.0 + i,
                    "low_px": 3708.0 + i,
                    "close_px": 3712.0 + i,
                    "avg_px": 3711.0 + i,
                    "trade_count": 50,
                    "tick_count": 80,
                }
                for i in range(6)
            ]
            del now_b
            return "GDH7_SPBFUT", rows

        def fetch_orderflow_bars(self, _inst, **_kw):
            if self.fail_of:
                raise RuntimeError("CH timeout")
            return {
                f"2026-12-24 0{6 + i // 6}:{(i % 6) * 10:02d}:00": {
                    "buy_qty": 500.0 + i * 50,
                    "sell_qty": 300.0 + i * 20,
                    "sum_pv": (3711.0 + i) * (800.0 + i * 70),
                    "oi": 590_000.0 + i * 100,
                }
                for i in range(6)
            }

        def close(self) -> None:
            return None

    rc = _FakeRedis()
    monkeypatch.setattr(visual_card_service, "build_redis_client", lambda: rc)
    monkeypatch.setattr(visual_card_service, "_load_dict", lambda *_a, **_kw: {})
    monkeypatch.setattr(visual_card_service, "_build_ch_adapter", lambda: _FakeAdapter(fail_of=False))
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_price_alerts.RedisPriceAlertStore.load",
        lambda _self: (),
    )

    card = visual_card_service.build_ticker_chart_card("GDH7", timeframe="1d")
    assert card is not None
    png, cap, kb = card
    assert Image.open(io.BytesIO(png)).size == (1080, 940)
    assert "GDH7" in cap
    assert kb is not None

    # Orderflow failure -> graceful fallback to 2-pane 1080x760
    rc_fb = _FakeRedis()
    monkeypatch.setattr(visual_card_service, "build_redis_client", lambda: rc_fb)
    monkeypatch.setattr(visual_card_service, "_build_ch_adapter", lambda: _FakeAdapter(fail_of=True))
    card_fb = visual_card_service.build_ticker_chart_card("GDH7", timeframe="1d")
    assert card_fb is not None
    assert Image.open(io.BytesIO(card_fb[0])).size == (1080, 760)
