"""Unit tests for expanded OKX, Hyperliquid, Sina SHFE, Ostium, Dukascopy, Finnhub, and cTrader."""

from __future__ import annotations

import json
import lzma
import struct
from datetime import UTC, datetime

from tinvest_signal_engine.adapters.ctrader_venue_adapter import CTraderDemoVenueAdapter
from tinvest_signal_engine.adapters.dukascopy_history_adapter import (
    aggregate_ticks_to_1m_bars,
    build_bi5_url,
    decode_bi5_ticks,
)
from tinvest_signal_engine.adapters.finnhub_venue_adapter import FinnhubVenueAdapter
from tinvest_signal_engine.adapters.hyperliquid_venue_adapter import (
    parse_hyperliquid_l2_book,
    parse_hyperliquid_meta_and_ctxs,
)
from tinvest_signal_engine.adapters.okx_venue_adapter import (
    OKX_DEEP_FLOW_INSTRUMENTS,
    OKX_FAST_CRYPTO_INSTRUMENTS,
    OKX_TRACKED_INSTRUMENTS,
    OkxPublicVenueAdapter,
)
from tinvest_signal_engine.adapters.ostium_venue_adapter import parse_ostium_message
from tinvest_signal_engine.adapters.sina_shfe_venue_adapter import (
    _resolve_sina_proxy_url,
    parse_sina_shfe_response,
)
from tinvest_signal_engine.application.global_venues import RefreshGlobalVenuesUseCase
from tinvest_signal_engine.domain.global_venues import (
    ExternalVenueQuote,
    format_external_venues_badge_ru,
)


class _MemStore:
    def __init__(self) -> None:
        self.quotes: tuple[ExternalVenueQuote, ...] = ()
        self.snapshot = None

    def save_quotes(self, quotes) -> None:
        self.quotes = tuple(quotes)

    def load_quotes(self) -> tuple[ExternalVenueQuote, ...]:
        return self.quotes

    def save_snapshot(self, snapshot) -> None:
        self.snapshot = snapshot

    def load_snapshot(self):
        return self.snapshot


def test_okx_expanded_universe_and_batched_oi() -> None:
    assert len(OKX_FAST_CRYPTO_INSTRUMENTS) == 3
    syms = {row[0] for row in OKX_TRACKED_INSTRUMENTS}
    assert "SPX-USDT-SWAP" not in syms  # meme token excluded
    for expected in ("CL-USDT-SWAP", "NG-USDT-SWAP", "XPT-USDT-SWAP", "NVDA-USDT-SWAP", "SPY-USDT-SWAP"):
        assert expected in syms
    assert "NVDA-USDT-SWAP" in OKX_DEEP_FLOW_INSTRUMENTS
    assert "AAPL-USDT-SWAP" not in OKX_DEEP_FLOW_INSTRUMENTS

    calls: list[tuple[str, dict | None]] = []

    class _FakeOkx(OkxPublicVenueAdapter):
        def _get_data(self, path, params=None):
            calls.append((path, params))
            if path == "/market/tickers":
                return [
                    {"instId": "CL-USDT-SWAP", "last": "78.5", "open24h": "77.0", "volCcy24h": "500000"},
                    {"instId": "AAPL-USDT-SWAP", "last": "344.0", "open24h": "340.0", "volCcy24h": "10000"},
                ]
            if path == "/public/open-interest" and (params or {}).get("instId") is None:
                return [
                    {"instId": "CL-USDT-SWAP", "oiUsd": "24000000"},
                    {"instId": "AAPL-USDT-SWAP", "oiUsd": "15000000"},
                ]
            if path == "/market/books":
                return [{"bids": [["78.4", "10"]], "asks": [["78.6", "5"]]}]
            if path == "/market/trades":
                return [{"px": "78.5", "sz": "2", "side": "buy", "ts": "1700000000000"}]
            if path == "/market/candles":
                return [["0", "0", "0", "0", "78.5"], ["0", "0", "0", "0", "78.0"]]
            if path == "/public/funding-rate":
                return [{"fundingRate": "0.0001"}]
            return []

    adapter = _FakeOkx()
    quotes = adapter.fetch_quotes()
    by_sym = {q.symbol: q for q in quotes}
    assert set(by_sym) == {"CL-USDT-SWAP", "AAPL-USDT-SWAP"}
    assert by_sym["CL-USDT-SWAP"].open_interest_usd == 24_000_000.0
    assert by_sym["CL-USDT-SWAP"].orderbook is not None
    assert by_sym["CL-USDT-SWAP"].funding_rate_bps == 1.0
    assert by_sym["AAPL-USDT-SWAP"].open_interest_usd == 15_000_000.0
    assert by_sym["AAPL-USDT-SWAP"].orderbook is None
    # Batched OI called once and no per-symbol book calls for AAPL
    assert sum(1 for p, par in calls if p == "/public/open-interest" and (par or {}).get("instId") is None) == 1
    assert not any(p == "/market/books" and (par or {}).get("instId") == "AAPL-USDT-SWAP" for p, par in calls)


def test_hyperliquid_meta_and_l2_parsing() -> None:
    payload = [
        {"universe": [{"name": "xyz:BRENTOIL"}, {"name": "xyz:IGNORED"}, {"name": "xyz:NBIS"}]},
        [
            {"markPx": "86.4", "prevDayPx": "85.0", "dayNtlVlm": "30000000", "openInterest": "900000", "funding": "0.000006"},
            {"markPx": "1.0", "prevDayPx": "1.0"},
            {"markPx": "92.2", "prevDayPx": "90.0", "dayNtlVlm": "7200000", "openInterest": "500000", "funding": "0.000013"},
        ],
    ]
    book = parse_hyperliquid_l2_book(
        {
            "levels": [
                [{"px": "86.3", "sz": "100"}, {"px": "86.2", "sz": "50"}],
                [{"px": "86.5", "sz": "40"}],
            ]
        }
    )
    assert book is not None
    assert book.obi_top5 > 0
    quotes = parse_hyperliquid_meta_and_ctxs(payload, orderbooks={"xyz:BRENTOIL": book}, captured_at="2026-12-30T06:00:00+00:00")
    by_sym = {q.symbol: q for q in quotes}
    assert set(by_sym) == {"xyz:BRENTOIL", "xyz:NBIS"}
    assert by_sym["xyz:BRENTOIL"].open_interest_usd == 77_760_000.0
    assert by_sym["xyz:BRENTOIL"].orderbook is book
    assert by_sym["xyz:BRENTOIL"].funding_rate_bps == 0.06
    assert by_sym["xyz:NBIS"].local_tickers == ("NBISperpA",)


def test_sina_shfe_upgrades_tv_quote_without_duplicates() -> None:
    sample = (
        'var hq_str_nf_AU0="黄金连续,135625,773.640,775.740,760.740,0.000,767.200,767.220,767.200,0.000,776.020,2,1,141234.000,209507,沪,黄金,2026-12-30,1,";\n'
        'var hq_str_nf_SC0="上海原油连续,135624,572.100,575.800,555.800,0.000,558.800,558.900,558.900,0.000,573.600,4,3,28335.000,94991,沪,上海原油,2026-12-30,1,";\n'
    )
    sina_quotes = parse_sina_shfe_response(sample, captured_at="2026-12-30T06:00:00+00:00")
    assert len(sina_quotes) == 2
    by_key = {(q.venue, q.symbol): q for q in sina_quotes}
    au = by_key[("SHFE", "SHFE:AU1!")]
    assert au.price == 767.2
    assert au.open_interest_contracts == 141234.0
    assert au.orderbook is not None and au.orderbook.obi_top5 > 0
    assert au.update_mode == "live_1s"
    assert ("INE", "INE:SC1!") in by_key

    tv_quote = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD", "PLZL"),
        label_ru="Золото Китай (SHFE)",
        price=765.0,
        relative_volume_10d=1.45,
        vwap=766.5,
    )

    class _Feed:
        def __init__(self, rows):
            self._rows = tuple(rows)

        def fetch_quotes(self):
            return self._rows

    store = _MemStore()
    uc = RefreshGlobalVenuesUseCase(feeds=(_Feed([tv_quote]), _Feed(sina_quotes)), store=store)
    merged, _snap = uc.execute(updated_at="2026-12-30T06:00:00+00:00")
    keys = [(q.venue, q.symbol) for q in merged]
    assert len(keys) == len(set(keys)) == 2
    upgraded_au = next(q for q in merged if q.symbol == "SHFE:AU1!")
    assert upgraded_au.price == 767.2
    assert upgraded_au.relative_volume_10d == 1.45
    assert upgraded_au.vwap == 766.5
    assert upgraded_au.update_mode == "live_1s"


def test_ostium_message_parsing() -> None:
    msg = json.dumps(
        {
            "type": "tick",
            "data": [
                {"from": "DAX", "to": "EUR", "bid": 26560.0, "mid": 26570.0, "ask": 26580.0, "isMarketOpen": True, "timestampSeconds": 1798610000},
                {"from": "XAU", "to": "USD", "bid": 3560.0, "mid": 3561.0, "ask": 3562.0, "isMarketOpen": True},
                {"from": "BRENT", "to": "USD", "bid": 86.3, "mid": 86.4, "ask": 86.5, "isMarketOpen": True},
            ],
        }
    )
    quotes = parse_ostium_message(msg)
    syms = {q.symbol for q in quotes}
    # XAU/USD intentionally excluded to avoid duplicating OKX/Hyperliquid
    assert syms == {"DAX/EUR", "BRENT/USD"}
    brent = next(q for q in quotes if q.symbol == "BRENT/USD")
    assert brent.venue == "OSTIUM"
    assert brent.update_mode == "open"
    assert brent.orderbook is not None


def test_dukascopy_bi5_url_decode_and_bars() -> None:
    dt = datetime(2026, 12, 30, 6, 0, tzinfo=UTC)
    assert build_bi5_url("xauusd", dt).endswith("/XAUUSD/2026/11/30/06h_ticks.bi5")
    pack = struct.Struct(">IIIff")
    raw = (
        pack.pack(1000, 3560500, 3560000, 1.5, 2.0)
        + pack.pack(5000, 3561000, 3560500, 0.5, 1.0)
        + pack.pack(65000, 3559500, 3559000, 3.0, 1.0)
    )
    compressed = lzma.compress(raw)
    ticks = decode_bi5_ticks(compressed, dt, price_scale=1000.0)
    assert len(ticks) == 3
    assert ticks[0].bid == 3560.0 and ticks[0].ask == 3560.5
    bars = aggregate_ticks_to_1m_bars(ticks)
    assert len(bars) == 2
    assert bars[0].tick_count == 2 and bars[0].low == 3560.25 and bars[0].high == 3560.75
    assert bars[1].tick_count == 1


def test_finnhub_and_ctrader_fail_open_and_normalize() -> None:
    fh_empty = FinnhubVenueAdapter(api_key="")
    assert not fh_empty.is_configured()
    assert fh_empty.fetch_quotes() == ()

    fh = FinnhubVenueAdapter(api_key="dummy-test-key")
    now = 1_798_610_000.0
    fh.record_trade_event(
        {
            "type": "trade",
            "data": [
                {"s": "NVDA", "p": 140.0, "v": 100, "t": int((now - 10) * 1000)},
                {"s": "NVDA", "p": 140.5, "v": 200, "t": int((now - 5) * 1000)},
            ],
        }
    )
    fh._thread = type("_Alive", (), {"is_alive": lambda self: True})()  # avoid opening live WS
    fh_quotes = fh.fetch_quotes(now_epoch=now)
    assert len(fh_quotes) == 1
    assert fh_quotes[0].venue == "FINNHUB"
    assert fh_quotes[0].tape is not None and fh_quotes[0].tape.trades_count == 2

    ct_empty = CTraderDemoVenueAdapter(config=None, config_file="/nonexistent/ctrader-demo.json")
    assert not ct_empty.is_configured()
    assert ct_empty.fetch_quotes() == ()

    from tinvest_signal_engine.adapters.ctrader_venue_adapter import CTraderDemoConfig

    ct = CTraderDemoVenueAdapter(
        config=CTraderDemoConfig(client_id="a", client_secret="b", access_token="c", account_id=12345)
    )
    ct._started = True  # avoid starting Twisted loop in unit test
    ct.record_depth_update(
        "BRENT",
        new_bids=[(1, 86.30, 10.0), (2, 86.25, 20.0)],
        new_asks=[(3, 86.35, 5.0)],
        ts=now - 3.0,
    )
    ct_quotes = ct.fetch_quotes(now_epoch=now)
    assert len(ct_quotes) == 1
    assert ct_quotes[0].venue == "CTRADER"
    assert ct_quotes[0].orderbook is not None and ct_quotes[0].orderbook.obi_top5 > 0


def test_badge_renders_new_venues_cleanly() -> None:
    quotes = (
        ExternalVenueQuote(
            venue="HYPERLIQUID",
            symbol="xyz:BRENTOIL",
            asset_group="energy",
            local_tickers=("BR",),
            label_ru="Brent HL",
            price=86.4,
            change_pct=1.2,
            open_interest_usd=80_000_000.0,
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="CL-USDT-SWAP",
            asset_group="energy",
            local_tickers=("BR",),
            label_ru="WTI OKX",
            price=78.3,
            change_pct=0.9,
        ),
    )
    badge = format_external_venues_badge_ru("BRG7", quotes, now_utc=datetime(2026, 12, 30, 9, 0, tzinfo=UTC))
    assert "HL BRENTOIL" in badge
    assert "OKX CL" in badge


def test_resolve_sina_proxy_url_precedence(monkeypatch) -> None:
    monkeypatch.delenv("SINA_SHFE_HTTPS_PROXY", raising=False)
    monkeypatch.delenv("TELEGRAM_HTTPS_PROXY", raising=False)
    monkeypatch.delenv("HTTPS_PROXY", raising=False)
    assert _resolve_sina_proxy_url() is None

    monkeypatch.setenv("HTTPS_PROXY", "http://std-proxy.local:3128")
    assert _resolve_sina_proxy_url() == "http://std-proxy.local:3128"

    monkeypatch.setenv("TELEGRAM_HTTPS_PROXY", "http://tg-proxy.local:8080")
    assert _resolve_sina_proxy_url() == "http://tg-proxy.local:8080"

    monkeypatch.setenv("SINA_SHFE_HTTPS_PROXY", "http://sina-proxy.local:8443")
    assert _resolve_sina_proxy_url() == "http://sina-proxy.local:8443"

    assert _resolve_sina_proxy_url("http://explicit.local:9000") == "http://explicit.local:9000"
    assert _resolve_sina_proxy_url("") is None
