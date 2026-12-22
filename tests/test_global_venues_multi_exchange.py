"""Tests for Multi-Venue Global Market Data & Cross-Venue Alpha Engine."""

from __future__ import annotations

import json
from typing import Any

from tinvest_signal_engine.adapters.okx_venue_adapter import (
    _parse_okx_candle_momentum,
    _parse_okx_orderbook,
    _parse_okx_tape,
)
from tinvest_signal_engine.adapters.redis_global_venues import (
    KEY_GLOBAL_VENUE_SNAPSHOT,
    KEY_GLOBAL_VENUES,
    RedisGlobalVenueStore,
)
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TV_AMERICA_META,
    TV_GLOBAL_META,
    _parse_tv_scan_rows,
)
from tinvest_signal_engine.application.global_venues import RefreshGlobalVenuesUseCase
from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalTapeSummary,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
    format_global_venue_context_for_copilot,
    format_global_venues_html,
    format_metals_global_anchors_html,
    lookup_local_price,
)
from tinvest_signal_engine.domain.telegram_commands import (
    BOT_MENU_COMMANDS,
    parse_zero_token_command,
)


class _FakeRedis:
    def __init__(self) -> None:
        self.data: dict[str, tuple[str, int | None]] = {}

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.data[key] = (value, ex)

    def get(self, key: str) -> str | None:
        entry = self.data.get(key)
        return entry[0] if entry is not None else None


def test_okx_parsers_orderbook_tape_and_momentum() -> None:
    book = _parse_okx_orderbook(
        {
            "bids": [["100.0", "10"], ["99.9", "10"], ["99.8", "5"], ["99.7", "5"], ["99.6", "5"]],
            "asks": [["100.1", "2"], ["100.2", "2"], ["100.3", "1"], ["100.4", "1"], ["100.5", "1"]],
        }
    )
    assert book is not None
    assert book.bid_price == 100.0
    assert book.ask_price == 100.1
    assert book.obi_top5 > 0.5
    assert book.spread_bps > 0

    tape = _parse_okx_tape(
        [
            {"px": "100", "sz": "5", "side": "buy", "ts": "1700000010000"},
            {"px": "100", "sz": "3", "side": "buy", "ts": "1700000005000"},
            {"px": "100", "sz": "2", "side": "sell", "ts": "1700000000000"},
        ]
    )
    assert tape is not None
    assert tape.trades_count == 3
    assert tape.buy_ratio_pct == 80.0
    assert tape.largest_trade_notional == 500.0
    assert tape.window_seconds == 10.0

    # Newest-first OKX 1m candles: [ts, o, h, l, c]
    candles = [
        ["6", "0", "0", "0", "102.0"],
        ["5", "0", "0", "0", "101.0"],
        ["4", "0", "0", "0", "100.5"],
        ["3", "0", "0", "0", "100.2"],
        ["2", "0", "0", "0", "100.1"],
        ["1", "0", "0", "0", "100.0"],
    ]
    chg1, chg5 = _parse_okx_candle_momentum(candles)
    assert chg1 is not None
    assert chg5 == 2.0


def test_tradingview_scanner_parsers_global_and_america() -> None:
    global_payload = {
        "data": [
            {"s": "COMEX:GC1!", "d": [3617.2, -0.51, 28549, 3622.9, 39.9, -0.05, -0.12]},
            {"s": "SHFE:AU1!", "d": [784.22, -0.77, 263043, 785.97, 38.9, None, None]},
        ]
    }
    global_quotes = _parse_tv_scan_rows(
        global_payload,
        meta_map=TV_GLOBAL_META,
        include_ext_hours=False,
        captured_at="2026-12-22T07:50:00+00:00",
    )
    assert len(global_quotes) == 2
    by_sym = {q.symbol: q for q in global_quotes}
    assert by_sym["COMEX:GC1!"].vwap == 3622.9
    assert by_sym["SHFE:AU1!"].venue == "SHFE"

    us_payload = {
        "data": [
            {"s": "NASDAQ:NVDA", "d": [141.44, 0.16, 145.03, 141.09, 239758384, 142.52, 46.2, 0.02, -0.04]},
        ]
    }
    us_quotes = _parse_tv_scan_rows(
        us_payload,
        meta_map=TV_AMERICA_META,
        include_ext_hours=True,
        captured_at="2026-12-22T07:50:00+00:00",
    )
    assert len(us_quotes) == 1
    assert us_quotes[0].official_close == 141.44
    assert us_quotes[0].premarket_price == 145.03
    assert us_quotes[0].postmarket_price == 141.09
    assert us_quotes[0].price == 141.09
    assert us_quotes[0].vwap == 142.52


def test_cross_venue_signals_shfe_scale_guard_and_formatters() -> None:
    ob_bull = ExternalOrderbookSummary(
        bid_price=45000.0,
        ask_price=45001.0,
        spread_bps=0.2,
        bid_notional_top5=100.0,
        ask_notional_top5=25.0,
        obi_top5=0.60,
        bid_notional_top20=300.0,
        ask_notional_top20=100.0,
        obi_top20=0.50,
    )
    tape_bull = ExternalTapeSummary(
        trades_count=100,
        buy_notional=700.0,
        sell_notional=300.0,
        net_delta_notional=400.0,
        buy_ratio_pct=70.0,
        largest_trade_notional=120.0,
        window_seconds=12.0,
    )
    quotes = (
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC (OKX)",
            price=45000.0,
            change_pct=1.5,
            funding_rate_bps=0.8,
            orderbook=ob_bull,
            tape=tape_bull,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
        ExternalVenueQuote(
            venue="NASDAQ",
            symbol="NASDAQ:NVDA",
            asset_group="us_equity",
            local_tickers=("NVDAperpA",),
            label_ru="NVIDIA (US)",
            price=141.0,
            official_close=141.4,
            postmarket_price=141.0,
            vwap=142.5,
            change_pct=0.2,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:GC1!",
            asset_group="metals",
            local_tickers=("GD",),
            label_ru="Золото (COMEX)",
            price=3620.0,
            vwap=3625.0,
            change_pct=1.2,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
        ExternalVenueQuote(
            venue="SHFE",
            symbol="SHFE:AU1!",
            asset_group="metals",
            local_tickers=("GD",),
            label_ru="Золото Китай (SHFE)",
            price=784.0,  # CNY/g — MUST NOT compute raw price basis against USD/oz
            change_pct=1.1,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="XAUT-USDT",
            asset_group="metals",
            local_tickers=("GD",),
            label_ru="Золото XAUT 24/7 (OKX)",
            price=3590.0,
            change_pct=0.9,
            orderbook=ob_bull,
            tape=tape_bull,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
    )
    moex_prices = {
        "BTCUSDperpA_SPBDMFUT": {"last": 44800.0, "change_pct": 0.2},  # -44.4 bps lag
        "BTCUSDF_SPBFUT": {"last": 44750.0, "change_pct": 0.1},  # -55.6 bps lag
        "NVDAperpA_SPBDMFUT": {"last": 136.0, "change_pct": -1.5},  # -354.6 bps vs 141.0
        "GDH7_SPBFUT": {"last": 3622.0, "change_pct": 0.2},  # lags COMEX/SHFE/XAUT
    }

    assert lookup_local_price("GD", moex_prices) == ("GDH7", 3622.0, 0.2)
    snap = compute_cross_venue_snapshot(quotes, moex_prices)
    sig_types = {s.signal_type for s in snap.signals}
    assert "global_crypto_lead_lag_long" in sig_types
    assert "us_close_anchor_reversion_long" in sig_types
    assert "global_metal_anchor_divergence_long" in sig_types

    # SHFE CNY/g comparison must never have a raw price basis_bps
    shfe_comp = next(c for c in snap.comparisons if c.venue == "SHFE")
    assert shfe_comp.basis_bps is None

    # Front-month lookup picks chronological nearest contract (NGZ6 over NGF7)
    # and expiring futures never produce fake cross-month raw-price basis_bps.
    ng_prices = {
        "NGF7_SPBFUT": {"last": 3.24, "change_pct": 0.5},
        "NGZ6_SPBFUT": {"last": 3.55, "change_pct": 0.4},
        "PDH7_SPBFUT": {"last": 930.0, "change_pct": -1.2},
    }
    assert lookup_local_price("NG", ng_prices) == ("NGZ6", 3.55, 0.4)
    ng_quotes = (
        ExternalVenueQuote(
            venue="NYMEX",
            symbol="NYMEX:NG1!",
            asset_group="energy",
            local_tickers=("NG",),
            label_ru="Газ Henry Hub (NYMEX)",
            price=3.61,
            change_pct=3.12,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
        ExternalVenueQuote(
            venue="NYMEX",
            symbol="NYMEX:PA1!",
            asset_group="metals",
            local_tickers=("PD",),
            label_ru="Палладий (NYMEX)",
            price=901.5,
            change_pct=-1.38,
            captured_at="2026-12-22T07:50:00+00:00",
        ),
    )
    ng_snap = compute_cross_venue_snapshot(ng_quotes, ng_prices)
    by_t = {c.local_ticker: c for c in ng_snap.comparisons}
    assert "NGZ6" in by_t
    assert "NGF7" not in by_t
    assert by_t["NGZ6"].basis_bps is None
    assert by_t["PDH7"].basis_bps is None
    ng_sigs = {s.ticker: s for s in ng_snap.signals}
    assert "NGZ6" in ng_sigs
    assert "PDH7" not in ng_sigs  # -1.38% vs -1.2% is only 0.18% diff, no fake +309 bps basis!

    html_out = format_global_venues_html(snap, quotes)
    assert "OKX" in html_out
    assert "SHFE" in html_out
    assert "NVDAperpA" in html_out
    assert "Сигналы возврата к якорю" in html_out

    metals_out = format_metals_global_anchors_html(quotes)
    assert "COMEX" in metals_out
    assert "SHFE" in metals_out
    assert "XAUT" in metals_out

    ctx_nvda = format_global_venue_context_for_copilot(quotes, moex_prices, ticker="NVDAperpA")
    assert "NASDAQ:NVDA" in ctx_nvda
    assert len(ctx_nvda) <= 700


def test_use_case_partial_failure_redis_roundtrip_and_aliases() -> None:
    sample_quote = ExternalVenueQuote(
        venue="OKX",
        symbol="BTC-USDT-SWAP",
        asset_group="crypto",
        local_tickers=("BTCUSDperpA",),
        label_ru="BTC (OKX)",
        price=45000.0,
        captured_at="2026-12-22T07:50:00+00:00",
    )

    class _GoodFeed:
        def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
            return (sample_quote,)

    class _BrokenFeed:
        def fetch_quotes(self) -> tuple[ExternalVenueQuote, ...]:
            raise RuntimeError("venue timeout")

    rc = _FakeRedis()
    store = RedisGlobalVenueStore(rc)
    uc = RefreshGlobalVenuesUseCase(feeds=(_BrokenFeed(), _GoodFeed()), store=store)
    quotes, snap = uc.execute(moex_prices={"BTCUSDperpA_SPBDMFUT": {"last": 44900.0}})
    assert len(quotes) == 1
    assert KEY_GLOBAL_VENUES in rc.data
    assert KEY_GLOBAL_VENUE_SNAPSHOT in rc.data
    assert len(json.loads(rc.data[KEY_GLOBAL_VENUES][0])) == 1
    assert store.load_quotes()[0].symbol == "BTC-USDT-SWAP"
    loaded_snap: Any = store.load_snapshot()
    assert loaded_snap is not None
    assert loaded_snap.venue_counts == snap.venue_counts

    for alias in ("/global", "/venues", "/neo", "/crypto"):
        assert parse_zero_token_command(alias) == "/divergence"
    assert len(BOT_MENU_COMMANDS) == 71
