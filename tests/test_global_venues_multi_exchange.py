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


def test_basis_history_stats_zscore_merge_and_synthetic_rub_metal() -> None:
    from tinvest_signal_engine.adapters.clickhouse_global_venues import (
        ClickHouseGlobalVenueStore,
        build_snapshot_rows,
    )
    from tinvest_signal_engine.adapters.okx_venue_adapter import (
        OKX_FAST_CRYPTO_INSTRUMENTS,
    )
    from tinvest_signal_engine.domain.global_venues import (
        compute_basis_history_stats,
        compute_basis_zscore,
        merge_external_venue_quotes,
    )

    samples = [-400.0 + (i % 5) * 5.0 for i in range(25)]  # median=-390, tight spread
    stats = compute_basis_history_stats("NVDAperpA", samples)
    assert stats is not None
    assert stats.sample_count == 25
    assert -395.0 <= stats.median_bps <= -385.0
    assert compute_basis_zscore(-460.0, stats) is not None
    assert (compute_basis_zscore(-460.0, stats) or 0.0) < -3.0
    # Cold-start returns None when sample_count < min_samples
    small_stats = compute_basis_history_stats("NVDAperpA", [-400.0, -405.0, -395.0])
    assert compute_basis_zscore(-460.0, small_stats) is None

    # Merge fast crypto tick preserves funding/OI/1m/5m from existing quote
    existing = (
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC (OKX)",
            price=45000.0,
            change_1m_pct=0.1,
            change_5m_pct=0.3,
            funding_rate_bps=1.2,
            open_interest_usd=1_500_000_000.0,
            captured_at="2026-12-22T08:00:00+00:00",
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
            captured_at="2026-12-22T08:00:00+00:00",
        ),
    )
    fresh = (
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC (OKX)",
            price=45120.0,
            captured_at="2026-12-22T08:00:15+00:00",
        ),
    )
    merged = merge_external_venue_quotes(existing, fresh)
    assert len(merged) == 2
    assert merged[0].price == 45120.0
    assert merged[0].funding_rate_bps == 1.2
    assert merged[0].open_interest_usd == 1_500_000_000.0
    assert merged[0].change_5m_pct == 0.3
    assert merged[1].symbol == "NASDAQ:NVDA"
    assert len(OKX_FAST_CRYPTO_INSTRUMENTS) == 3

    # Synthetic ruble gold parity (GLH7 vs GDH7 * SIH7 / 1000 / 31.1034768)
    moex_prices = {
        "GLH7_SPBFUT": {"last": 9880.85, "change_pct": -1.1},
        "GDH7_SPBFUT": {"last": 3677.8, "change_pct": -0.5},
        "SIH7_SPBFUT": {"last": 84070.5, "change_pct": -0.45},
        "NVDAperpA_SPBDMFUT": {"last": 135.0, "change_pct": -0.2},
    }
    snap = compute_cross_venue_snapshot(
        merged,
        moex_prices,
        basis_stats={"NVDAPERPA": stats},
        updated_at="2026-12-22T08:00:15+00:00",
    )
    gl_comp = next(c for c in snap.comparisons if c.local_ticker == "GLH7")
    assert gl_comp.asset_group == "metals_rub"
    assert gl_comp.venue == "MOEX_SYNTH"
    assert gl_comp.basis_bps is not None
    assert -70.0 < gl_comp.basis_bps < -50.0
    nvda_comp = next(c for c in snap.comparisons if c.local_ticker == "NVDAperpA")
    assert nvda_comp.basis_zscore is not None
    assert "Z=" in nvda_comp.note_ru

    rows = build_snapshot_rows(merged, snap)
    assert any(r["venue"] == "MOEX_SYNTH" and r["local_ticker"] == "GLH7" for r in rows)
    assert any(r["venue"] == "OKX" and r["symbol"] == "BTC-USDT-SWAP" for r in rows)

    class _FakeResp:
        def __init__(self, text: str = "") -> None:
            self.text = text

        def raise_for_status(self) -> None:
            return None

    posted: list[str] = []

    def _fake_post(url: str, *, params: dict[str, Any], content: bytes, **kwargs: Any) -> _FakeResp:
        del url, params, kwargs
        sql = content.decode("utf-8")
        posted.append(sql)
        if sql.startswith("SELECT "):
            return _FakeResp(json.dumps({"local_ticker": "NVDAPERPA", "vals": samples}) + "\n")
        return _FakeResp("")

    ch_store = ClickHouseGlobalVenueStore(post_fn=_fake_post)
    assert ch_store.insert_snapshot(merged, snap) == len(rows)
    assert any("CREATE TABLE IF NOT EXISTS" in p for p in posted)
    assert any("INSERT INTO" in p for p in posted)
    queried = ch_store.query_rolling_basis_stats(lookback_hours=72)
    assert "NVDAPERPA" in queried
    assert queried["NVDAPERPA"].sample_count == 25


def test_redis_basis_ring_and_okx_fast_fetch() -> None:
    from tinvest_signal_engine.adapters.okx_venue_adapter import OkxPublicVenueAdapter
    from tinvest_signal_engine.domain.global_venues import CrossVenueComparison

    class _RingRedis(_FakeRedis):
        def __init__(self) -> None:
            super().__init__()
            self.lists: dict[str, list[str]] = {}

        def pipeline(self) -> Any:
            return _RingPipe(self)

        def lrange(self, key: str, start: int, end: int) -> list[str]:
            items = self.lists.get(key, [])
            return items[start : end + 1] if end >= 0 else items[start:]

    class _RingPipe:
        def __init__(self, parent: _RingRedis) -> None:
            self._p = parent
            self._ops: list[tuple[str, tuple[Any, ...]]] = []

        def lpush(self, key: str, val: str) -> None:
            self._ops.append(("lpush", (key, val)))

        def ltrim(self, key: str, start: int, end: int) -> None:
            self._ops.append(("ltrim", (key, start, end)))

        def expire(self, key: str, ttl: int) -> None:
            self._ops.append(("expire", (key, ttl)))

        def execute(self) -> None:
            for op, args in self._ops:
                if op == "lpush":
                    self._p.lists.setdefault(args[0], []).insert(0, args[1])
                elif op == "ltrim":
                    k, s, e = args
                    self._p.lists[k] = self._p.lists.get(k, [])[s : e + 1]

    rc = _RingRedis()
    store = RedisGlobalVenueStore(rc)
    comp = CrossVenueComparison(
        asset_group="us_equity",
        label_ru="NVDA",
        venue="NASDAQ",
        external_symbol="NASDAQ:NVDA",
        local_ticker="NVDAperpA",
        external_price=141.0,
        local_price=135.0,
        basis_bps=-425.0,
        anchor_price=141.0,
        anchor_label="US Post",
        obi_top5=None,
        tape_buy_ratio_pct=None,
        funding_rate_bps=None,
        vwap=None,
        note_ru="",
    )
    store.append_basis_samples((comp,))
    store.append_basis_samples((comp,))
    ring_stats = store.load_ring_basis_stats(("NVDAperpA",))
    assert "NVDAPERPA" in ring_stats
    assert ring_stats["NVDAPERPA"].sample_count == 2
    store.save_basis_stats(ring_stats)
    loaded_stats = store.load_basis_stats()
    assert loaded_stats["NVDAPERPA"].median_bps == -425.0

    class _FakeHttpResp:
        def __init__(self, payload: dict[str, Any]) -> None:
            self.status_code = 200
            self._payload = payload

        def json(self) -> dict[str, Any]:
            return self._payload

    class _FakeOkxClient:
        def get(self, url: str, params: dict[str, Any] | None = None) -> _FakeHttpResp:
            del params
            if url.endswith("/market/tickers"):
                return _FakeHttpResp(
                    {
                        "code": "0",
                        "data": [
                            {"instId": "BTC-USDT-SWAP", "last": "45000", "open24h": "44000", "volCcy24h": "1000"},
                            {"instId": "ETH-USDT-SWAP", "last": "1450", "open24h": "1440", "volCcy24h": "5000"},
                            {"instId": "SOL-USDT-SWAP", "last": "57", "open24h": "56", "volCcy24h": "9000"},
                        ],
                    }
                )
            if url.endswith("/market/books"):
                return _FakeHttpResp({"code": "0", "data": [{"bids": [["100", "5"]], "asks": [["101", "2"]]}]})
            if url.endswith("/market/trades"):
                return _FakeHttpResp(
                    {"code": "0", "data": [{"px": "100", "sz": "2", "side": "buy", "ts": "1700000001000"}]}
                )
            return _FakeHttpResp({"code": "0", "data": []})

        def close(self) -> None:
            return None

    adapter = OkxPublicVenueAdapter(client=_FakeOkxClient())  # type: ignore[arg-type]
    fast = adapter.fetch_fast_crypto_quotes()
    assert len(fast) == 3
    assert fast[0].symbol == "BTC-USDT-SWAP"
    assert fast[0].orderbook is not None
    assert fast[0].tape is not None
    assert fast[0].funding_rate_bps is None


def test_signal_card_global_context_and_all_24_russian_labels() -> None:
    from datetime import UTC, datetime

    from tinvest_signal_engine.domain.global_venues import (
        format_signal_global_context_ru,
    )
    from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
        ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES,
    )
    from tinvest_signal_engine.domain.recent_signals_view import (
        _SIGNAL_TYPE_RU as RECENT_LABELS,
    )
    from tinvest_signal_engine.models import TriggerSignal
    from tinvest_signal_engine.signal_locale import (
        _SIGNAL_TYPE_RU as LOCALE_LABELS,
    )
    from tinvest_signal_engine.signal_locale import (
        build_telegram_html,
        format_plain_alert_ru,
    )

    for st in ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES:
        assert st in LOCALE_LABELS, f"Missing in signal_locale: {st}"
        assert st in RECENT_LABELS, f"Missing in recent_signals_view: {st}"

    quotes = (
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC (OKX)",
            price=45000.0,
            orderbook=ExternalOrderbookSummary(45000.0, 45001.0, 0.2, 100.0, 50.0, 0.35, 200.0, 100.0, 0.3),
            tape=ExternalTapeSummary(40, 700.0, 300.0, 400.0, 70.0, 100.0, 10.0),
            funding_rate_bps=1.2,
        ),
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:GC1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото (COMEX)",
            price=3606.6,
            change_pct=-0.5,
        ),
        ExternalVenueQuote(
            venue="SHFE",
            symbol="SHFE:AU1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото Китай (SHFE)",
            price=784.2,
            change_pct=-0.8,
        ),
        ExternalVenueQuote(
            venue="NASDAQ",
            symbol="NASDAQ:NVDA",
            asset_group="us_equity",
            local_tickers=("NVDAperpA",),
            label_ru="NVIDIA (US)",
            price=141.09,
            official_close=141.44,
            postmarket_price=141.09,
        ),
    )
    snap = compute_cross_venue_snapshot(
        quotes,
        {
            "BTCUSDperpA_SPBDMFUT": {"last": 44874.0},
            "NVDAperpA_SPBDMFUT": {"last": 134.5},
            "GLH7_SPBFUT": {"last": 9880.85},
            "GDH7_SPBFUT": {"last": 3677.8},
            "SIH7_SPBFUT": {"last": 84070.5},
        },
    )

    btc_ctx = format_signal_global_context_ru("BTCUSDperpA", quotes, snap)
    assert btc_ctx.startswith("Мир: OKX BTC")
    assert "покупки 70%" in btc_ctx
    assert "OBI +0.35" in btc_ctx
    assert "базис -28 б.п." in btc_ctx

    gd_ctx = format_signal_global_context_ru("GDH7_SPBFUT", quotes, snap)
    assert "COMEX GC1!" in gd_ctx
    assert "SHFE -0.80%" in gd_ctx

    gl_ctx = format_signal_global_context_ru("GLH7_SPBFUT", quotes, snap)
    assert "синтетика GDH7*SIH7/31.1" in gl_ctx

    nvda_ctx = format_signal_global_context_ru("NVDAperpA", quotes, snap)
    assert "NASDAQ NVDA US Post" in nvda_ctx

    # Domestic-only equity has no external venue context
    assert format_signal_global_context_ru("SBER_TQBR", quotes, snap) == ""

    sig = TriggerSignal(
        signal_id="sig-gv-1",
        detected_at=datetime(2026, 12, 22, 8, 30, tzinfo=UTC),
        instrument_id="inst-btc",
        ticker="BTCUSDperpA",
        class_code="SPBDMFUT",
        alias="BTC",
        source_event_type="trade",
        signal_type="global_crypto_lead_lag_long",
        severity=2,
        metric_value=44874.0,
        baseline_value=45000.0,
        z_score=2.5,
        window_seconds=60.0,
        summary="test",
        payload={"global_venue_context_ru": btc_ctx, "direction": "long"},
    )
    html_card = build_telegram_html(
        sig,
        {},
        ticker_terminal_url="https://example.com/term",
        instrument_page_url="https://example.com/inst",
    )
    assert "• Мир: OKX BTC" in html_card
    plain_card = format_plain_alert_ru(
        sig,
        ticker_terminal_url="https://example.com/term",
        instrument_page_url="https://example.com/inst",
    )
    assert "• Мир: OKX BTC" in plain_card

    div_html = format_global_venues_html(snap, quotes)
    assert "Синтетика GLH7" in div_html
