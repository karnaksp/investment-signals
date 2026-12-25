"""Unit tests for the Variant B two-wing Morning Gap Predictor (/gaps) PNG card."""

from __future__ import annotations

import io
import json
from datetime import UTC, datetime
from typing import Any

import pytest
from PIL import Image

from tinvest_signal_engine.adapters.visual_cards import render_preopen_gaps_png
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.preopen_gap_predictor import (
    MoexCloseRef,
    build_overnight_tape,
    build_preopen_gap_forecasts,
    compute_overnight_spot_move_pct,
    format_preopen_gaps_caption,
    format_trading_date_ru,
    select_preopen_card_rows,
)
from tinvest_signal_engine.domain.telegram_callbacks import (
    build_gaps_action_keyboard,
    parse_callback_data,
)
from tinvest_signal_engine.services import preopen_gap_service


def _sample_quotes_and_closes() -> tuple[tuple[GlobalQuote, ...], dict[str, MoexCloseRef]]:
    now = datetime(2026, 12, 24, 3, 45, tzinfo=UTC)
    quotes = (
        GlobalQuote("NG=F", "Газ Henry Hub", 3.143, -11.29, "USD", "yahoo", now),
        GlobalQuote("BZ=F", "Brent (ICE)", 87.72, -3.23, "USD", "yahoo", now),
        GlobalQuote("SI=F", "Серебро (COMEX)", 42.70, 2.99, "USD", "yahoo", now),
        GlobalQuote("GC=F", "Золото (COMEX)", 3671.3, 1.46, "USD", "yahoo", now),
        GlobalQuote("NVDA", "NVIDIA (US)", 140.81, 4.36, "USD", "yahoo", now),
        GlobalQuote("BTC-USD", "Bitcoin (USD)", 47595.98, -0.81, "USD", "yahoo", now),
    )
    closes = {
        "NG": MoexCloseRef(ticker="NGZ6", prev_close=3.5465, class_code="SPBFUT"),
        "BR": MoexCloseRef(ticker="BMF7", prev_close=90.63, class_code="SPBFUT"),
        "SV": MoexCloseRef(ticker="SVH7", prev_close=42.71, class_code="SPBFUT"),
        "GD": MoexCloseRef(ticker="GDH7", prev_close=3680.14, class_code="SPBFUT"),
        "NVDAPERPA": MoexCloseRef(ticker="NVDAperpA", prev_close=139.71, class_code="SPBDMFUT"),
        "BTCUSDPERPA": MoexCloseRef(ticker="BTCUSDperpA", prev_close=47111.23, class_code="SPBDMFUT"),
        "BTCUSDF": MoexCloseRef(ticker="BTCUSDF", prev_close=47097.93, class_code="SPBFUT"),
        "NVTK": MoexCloseRef(ticker="NVTK", prev_close=915.26, class_code="TQBR"),
        "LKOH": MoexCloseRef(ticker="LKOH", prev_close=5279.64, class_code="TQBR"),
        "PLZL": MoexCloseRef(ticker="PLZL", prev_close=802.29, class_code="TQBR"),
    }
    return quotes, closes


def test_pricing_modes_parity_residual_proxy_and_scale_guard() -> None:
    quotes, closes = _sample_quotes_and_closes()
    hist = {
        "NGZ6": {"n": 54, "fill_rate_pct": 66.7, "trend_rate_pct": 33.3},
        "SVH7": {"n": 64, "fill_rate_pct": 39.1, "trend_rate_pct": 59.4},
        "NVTK": {"n": 13, "fill_rate_pct": 61.5, "trend_rate_pct": 38.5},
    }
    forecasts = build_preopen_gap_forecasts(quotes, hist_gap_stats=hist, moex_closes=closes, min_move_pct=0.6)
    by_t = {f.ticker: f for f in forecasts}

    # Commodity parity move
    ng = by_t["NG"]
    assert ng.display_ticker == "NGZ6"
    assert ng.pricing_mode == "parity_move"
    assert ng.price_unit == "$"
    assert ng.expected_gap_pct == -11.29
    assert ng.est_open is not None
    assert round(ng.est_open, 2) == 3.15

    # US perpetual uses real residual gap vs MOEX close, NOT raw Yahoo +4.36%
    nvda = by_t["NVDAperpA"]
    assert nvda.pricing_mode == "parity_spot"
    assert nvda.est_open == pytest.approx(140.81)
    assert nvda.expected_gap_pct == pytest.approx(0.79, abs=0.02)
    assert nvda.expected_direction == "UP"

    # RU equity uses beta proxy with cap
    nvtk = by_t["NVTK"]
    assert nvtk.pricing_mode == "equity_proxy"
    assert nvtk.price_unit == "₽"
    assert nvtk.expected_gap_pct == pytest.approx(-1.13, abs=0.02)
    assert nvtk.est_open is not None
    assert 900.0 <= nvtk.est_open <= 910.0

    # Crypto direction follows actual MOEX residual gap (+1.03% UP vs -0.81% Yahoo 24h)
    btc_perp = by_t["BTCUSDperpA"]
    assert btc_perp.expected_direction == "UP"
    assert btc_perp.expected_gap_pct == pytest.approx(1.03, abs=0.03)

    # Scale-mismatch guard falls back to relative move
    now = datetime(2026, 12, 24, 3, 45, tzinfo=UTC)
    mismatch = build_preopen_gap_forecasts(
        (GlobalQuote("NVDA", "NVIDIA (US)", 1400.0, 2.0, "USD", "yahoo", now),),
        moex_closes={"NVDAPERPA": MoexCloseRef(ticker="NVDAperpA", prev_close=140.0, class_code="SPBDMFUT")},
        min_move_pct=0.5,
    )
    assert mismatch[0].expected_gap_pct == 2.0
    assert mismatch[0].est_open == pytest.approx(142.8)


def test_dedup_crypto_pairs_tape_caption_and_keyboard() -> None:
    quotes, closes = _sample_quotes_and_closes()
    forecasts = build_preopen_gap_forecasts(quotes, moex_closes=closes, min_move_pct=0.6)
    up_rows, dn_rows = select_preopen_card_rows(forecasts, max_per_wing=9)

    btc_rows = [r for r in (*up_rows, *dn_rows) if r.driver_label == "Bitcoin (USD)"]
    assert len(btc_rows) == 1

    tape = build_overnight_tape(quotes, limit=7)
    assert tape[0].label == "Газ HH"
    assert tape[0].change_pct == -11.29

    caption = format_preopen_gaps_caption(forecasts, trading_date_str="2026-12-24")
    assert "24 дек 2026" in caption
    assert "NGZ6" in caption
    assert len(caption) <= 350
    assert format_trading_date_ru("2026-12-24") == "24 дек 2026"

    kb = build_gaps_action_keyboard([f.display_ticker or f.ticker for f in forecasts])
    assert kb is not None
    btns = [b for row in kb["inline_keyboard"] for b in row]  # type: ignore[index]
    assert 1 <= len(btns) <= 4
    for btn in btns:
        cb = btn["callback_data"]
        assert cb.startswith("sig:chart:")
        assert len(cb.encode("utf-8")) <= 64
        assert parse_callback_data(cb) is not None


def test_render_preopen_gaps_png_variants() -> None:
    quotes, closes = _sample_quotes_and_closes()
    hist = {
        "NGZ6": {"n": 54, "fill_rate_pct": 66.7, "trend_rate_pct": 33.3},
        "SVH7": {"n": 64, "fill_rate_pct": 39.1, "trend_rate_pct": 59.4},
        "BR": {"n": 41, "fill_rate_pct": 53.7, "trend_rate_pct": 46.3},
    }
    forecasts = build_preopen_gap_forecasts(quotes, hist_gap_stats=hist, moex_closes=closes, min_move_pct=0.6)
    tape = build_overnight_tape(quotes, limit=7)

    # Normal split
    png = render_preopen_gaps_png(forecasts, trading_date_str="2026-12-24", tape=tape, timestamp_label="06:45")
    im = Image.open(io.BytesIO(png))
    assert im.format == "PNG"
    assert im.size[0] == 1200
    assert im.size[1] >= 640

    # Empty DOWN wing
    only_up = tuple(f for f in forecasts if f.expected_direction == "UP")
    png_up = render_preopen_gaps_png(only_up, trading_date_str="2026-12-24", tape=tape)
    im_up = Image.open(io.BytesIO(png_up))
    assert im_up.size[0] == 1200

    # Empty UP wing & no tape
    only_dn = tuple(f for f in forecasts if f.expected_direction == "DOWN")
    png_dn = render_preopen_gaps_png(only_dn, trading_date_str="2026-12-24")
    im_dn = Image.open(io.BytesIO(png_dn))
    assert im_dn.size[0] == 1200


class _FakeResp:
    def __init__(self, status_code: int, payload: dict[str, Any] | None = None) -> None:
        self.status_code = status_code
        self._payload = payload or {"ok": True, "result": {"message_id": 99}}

    def json(self) -> dict[str, Any]:
        return self._payload


class _FakeHttp:
    def __init__(self, responses: list[_FakeResp]) -> None:
        self.responses = list(responses)
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def post(
        self,
        url: str,
        *,
        json: dict[str, Any] | None = None,  # noqa: A002
        data: dict[str, Any] | None = None,
        files: dict[str, Any] | None = None,
    ) -> _FakeResp:
        del files
        self.calls.append((url, json if json is not None else (data or {})))
        return self.responses.pop(0) if self.responses else _FakeResp(200)

    def close(self) -> None:
        return None


def test_service_card_and_briefing_photo_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    quotes, closes = _sample_quotes_and_closes()
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: None)
    monkeypatch.setattr(preopen_gap_service, "_load_fresh_global_quotes", lambda _rc, **_kw: quotes)
    monkeypatch.setattr(preopen_gap_service, "_load_or_refresh_hist_gap_stats", lambda _rc, **_kw: {})
    monkeypatch.setattr(preopen_gap_service, "_load_moex_prev_closes", lambda _rc, **_kw: closes)
    monkeypatch.setattr(preopen_gap_service, "_load_overnight_spot_moves", lambda _rc, **_kw: ({}, {}))
    monkeypatch.setattr(preopen_gap_service, "is_moex_holiday", lambda _d: False)
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda **_kw: None,
    )
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-100123")
    monkeypatch.setenv("TELEGRAM_MESSAGE_THREAD_ID", "42")
    monkeypatch.setenv("MORNING_PLAN_ATTACH_TO_GAPS", "false")

    card = preopen_gap_service.build_preopen_gaps_card(None)
    assert card is not None
    png, cap, kb, _ = card
    assert png.startswith(b"\x89PNG")
    assert "NGZ6" in cap
    assert kb is not None

    # 1. Photo succeeds -> sendPhoto called with sig:chart keyboard
    http_ok = _FakeHttp([_FakeResp(200)])
    monkeypatch.setattr("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client", lambda: http_ok)
    assert preopen_gap_service.run_preopen_gap_briefing(send=True) is not None
    assert len(http_ok.calls) == 1
    assert http_ok.calls[0][0].endswith("/sendPhoto")
    parsed_kb = json.loads(http_ok.calls[0][1]["reply_markup"])
    assert any(btn["callback_data"].startswith("sig:chart:") for row in parsed_kb["inline_keyboard"] for btn in row)

    # 2. Photo fails (500) -> graceful fallback to sendMessage HTML
    http_fb = _FakeHttp([_FakeResp(500), _FakeResp(200)])
    monkeypatch.setattr("tinvest_signal_engine.adapters.delivery_senders.telegram_http_client", lambda: http_fb)
    assert preopen_gap_service.run_preopen_gap_briefing(send=True) is not None
    assert [url.rsplit("/", 1)[-1] for url, _ in http_fb.calls] == ["sendPhoto", "sendMessage"]


def test_overnight_spot_move_holiday_and_night_session() -> None:
    # 1. Closed Western market (Christmas): last bar at 18:00 UTC before MOEX close 20:50 UTC -> 0.0%
    dec24_18 = datetime(2026, 12, 24, 18, 0, tzinfo=UTC)
    moex_close = datetime(2026, 12, 24, 20, 50, tzinfo=UTC)
    eval_open = datetime(2026, 12, 25, 3, 45, tzinfo=UTC)
    closed_series = (
        (datetime(2026, 12, 23, 18, 0, tzinfo=UTC), 3.54),
        (dec24_18, 3.12),
    )
    pct_closed, px_closed = compute_overnight_spot_move_pct(
        closed_series, anchor_utc=moex_close, eval_utc=eval_open
    )
    assert pct_closed == 0.0
    assert px_closed == pytest.approx(3.12)

    # 2. MOEX night session (last tick 01:45 MSK = 22:45 UTC): anchors from 22:45 UTC, NOT 20:50 UTC
    crypto_series = (
        (datetime(2026, 12, 24, 20, 45, tzinfo=UTC), 48000.0),
        (datetime(2026, 12, 24, 22, 45, tzinfo=UTC), 49000.0),
        (datetime(2026, 12, 25, 3, 45, tzinfo=UTC), 49980.0),
    )
    night_anchor = datetime(2026, 12, 24, 22, 45, tzinfo=UTC)
    pct_night, px_night = compute_overnight_spot_move_pct(
        crypto_series, anchor_utc=night_anchor, eval_utc=eval_open
    )
    assert pct_night == pytest.approx(2.0, abs=0.01)
    assert px_night == pytest.approx(49980.0)


def test_rollover_immune_and_neo_basis_isolated_with_overnight_moves() -> None:
    now = datetime(2026, 12, 25, 3, 45, tzinfo=UTC)
    # Stale 24h Yahoo quotes carry massive rollover (-11.8%) and daily moves (+7.3%),
    # while true overnight spot moves show NG=0%, MSTR=0%, BTC=+2.8%.
    quotes = (
        GlobalQuote("NG=F", "Газ Henry Hub", 3.125, -11.8, "USD", "yahoo", now),
        GlobalQuote("BZ=F", "Brent (ICE)", 88.22, -2.68, "USD", "yahoo", now),
        GlobalQuote("MSTR", "Strategy (US)", 65.90, 7.31, "USD", "yahoo", now),
        GlobalQuote("BTC-USD", "Bitcoin (USD)", 49900.0, 0.85, "USD", "yahoo", now),
    )
    closes = {
        "NG": MoexCloseRef(ticker="NGZ6", prev_close=3.40, class_code="SPBFUT"),
        "BR": MoexCloseRef(ticker="BMF7", prev_close=90.57, class_code="SPBFUT"),
        "MSTRPERPA": MoexCloseRef(ticker="MSTRperpA", prev_close=64.57, class_code="SPBDMFUT"),
        "BTCUSDPERPA": MoexCloseRef(ticker="BTCUSDperpA", prev_close=48300.0, class_code="SPBDMFUT"),
    }
    ov_by_tkr = {
        "NG": 0.0,
        "NVTK": 0.0,
        "BR": 0.0,
        "LKOH": 0.0,
        "ROSN": 0.0,
        "MSTRPERPA": 0.0,
        "BTCUSDPERPA": 2.8,
    }
    forecasts = build_preopen_gap_forecasts(
        quotes,
        moex_closes=closes,
        overnight_moves=ov_by_tkr,
        min_move_pct=0.6,
        always_show_top=False,
    )
    assert [f.ticker for f in forecasts] == ["BTCUSDperpA"]
    btc = forecasts[0]
    assert btc.pricing_mode == "parity_move"
    assert btc.expected_gap_pct == pytest.approx(2.8)
    assert btc.est_open == pytest.approx(48300.0 * 1.028)

    # Commodity spot overnight +1.5% applies cleanly to NGZ6's own close (3.40 -> 3.451), ignoring 3.125 curve spread
    ng_fc = build_preopen_gap_forecasts(
        quotes,
        moex_closes=closes,
        overnight_moves={"NG": 1.5, "NVTK": 1.5},
        min_move_pct=0.6,
        always_show_top=False,
    )
    by_t = {f.ticker: f for f in ng_fc}
    assert by_t["NG"].expected_gap_pct == pytest.approx(1.5)
    assert by_t["NG"].est_open == pytest.approx(3.40 * 1.015)

    # Tape omits closed 0.0% markets and displays real overnight BTC move
    tape = build_overnight_tape(
        quotes,
        overnight_moves_by_symbol={"NG=F": 0.0, "BZ=F": 0.0, "BTC-USD": 2.8},
    )
    assert [(t.label, t.change_pct) for t in tape] == [("BTC", 2.8)]


def test_preopen_moex_closes_sql_uses_exact_cutoff_for_night_sessions() -> None:
    sql = preopen_gap_service._build_moex_closes_sql(  # noqa: SLF001
        "signal_engine",
        cutoff_utc_str="2026-12-25 03:55:00",
    )
    assert "bucket < toDateTime('2026-12-25 03:55:00')" in sql
    assert "maxIf(bucket, bucket < toDateTime('2026-12-25 03:55:00')) AS last_tick_at" in sql


def test_overnight_tape_mirrors_card_forecasts_and_uses_cny_rub() -> None:
    now = datetime(2026, 12, 25, 3, 45, tzinfo=UTC)
    quotes = (
        GlobalQuote("CNYRUB=X", "CNY/RUB", 12.25, 0.25, "RUB", "yahoo", now),
        GlobalQuote("NVDA", "NVIDIA (US)", 140.86, 0.18, "USD", "yahoo", now),
        GlobalQuote("BTC-USD", "Bitcoin (USD)", 49900.0, 2.15, "USD", "yahoo", now),
        GlobalQuote("SOL-USD", "Solana (USD)", 61.5, 2.76, "USD", "yahoo", now),
    )
    closes = {
        "CR": MoexCloseRef(ticker="CRH7", prev_close=12.10, class_code="SPBFUT"),
        "NVDAPERPA": MoexCloseRef(ticker="NVDAperpA", prev_close=140.5, class_code="SPBDMFUT"),
        "BTCUSDPERPA": MoexCloseRef(ticker="BTCUSDperpA", prev_close=48380.0, class_code="SPBDMFUT"),
        "SOLUSDPERPA": MoexCloseRef(ticker="SOLUSDperpA", prev_close=59.87, class_code="SPBDMFUT"),
    }
    ov = {"CR": 0.25, "NVDAPERPA": 0.18, "BTCUSDPERPA": 2.15, "SOLUSDPERPA": 2.76}
    forecasts = build_preopen_gap_forecasts(
        quotes,
        moex_closes=closes,
        overnight_moves=ov,
        min_move_pct=0.8,
        always_show_top=False,
    )
    tape = build_overnight_tape(quotes, overnight_moves_by_symbol=ov, forecasts=forecasts)
    # Neither orphan NVDA (+0.18%) nor CNY/RUB (+0.25%) may appear in the header strip.
    assert [(t.label, t.change_pct) for t in tape] == [("SOL", 2.76), ("BTC", 2.15)]

    # When CNYRUB=X does exceed threshold, driver_label & pill use explicit CNY/RUB (not CNY or USD/CNY).
    ov_big_fx = {"CR": 1.4, "BTCUSDPERPA": 2.15}
    fc_fx = build_preopen_gap_forecasts(
        quotes,
        moex_closes=closes,
        overnight_moves=ov_big_fx,
        min_move_pct=0.8,
        always_show_top=False,
    )
    by_t = {f.ticker: f for f in fc_fx}
    assert by_t["CR"].driver_label == "CNY/RUB"
    assert by_t["CR"].expected_gap_pct == pytest.approx(1.4)
    tape_fx = build_overnight_tape(quotes, forecasts=fc_fx)
    assert [(t.label, t.change_pct) for t in tape_fx] == [("BTC", 2.15), ("CNY/RUB", 1.4)]
