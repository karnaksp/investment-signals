"""Tests for cross-exchange arbitrage & session-handover detectors (Package 2)."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from tinvest_signal_engine.adapters.redis_global_venues import RedisGlobalVenueStore
from tinvest_signal_engine.domain.global_venues import (
    CrossVenueComparison,
    CrossVenueSnapshot,
    ExternalOrderbookSummary,
    ExternalTapeSummary,
    ExternalVenueQuote,
)
from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
    ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES,
    CROSS_VENUE_ARBITRAGE_SIGNAL_TYPES,
    detect_asia_eu_handover,
    detect_local_crypto_venue_spread,
    detect_neo_basis_zscore_reversion,
    detect_okx_funding_crowding_fade,
    detect_post_clearing_us_catchup,
    detect_synthetic_rub_metal_parity,
    detect_us_cash_open_convergence,
    detect_us_premarket_neo_lead_lag,
    detect_weekend_neo_anchor_fade,
    evaluate_cross_venue_arbitrage_signals,
)
from tinvest_signal_engine.domain.intraday_checkpoints import evaluate_pre_us_checkpoint
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.services.shadow_evaluator import (
    KEY_MOEX_PRICES,
    KEY_SHADOW_LIVE_EVENTS,
    evaluate_fast_crypto_shadow_once,
    evaluate_live_shadow_once,
)


def _tape(buy_pct: float) -> ExternalTapeSummary:
    return ExternalTapeSummary(
        trades_count=50,
        buy_notional=buy_pct * 100.0,
        sell_notional=(100.0 - buy_pct) * 100.0,
        net_delta_notional=(2.0 * buy_pct - 100.0) * 100.0,
        buy_ratio_pct=buy_pct,
        largest_trade_notional=500.0,
        window_seconds=10.0,
    )


def _ob(obi: float) -> ExternalOrderbookSummary:
    return ExternalOrderbookSummary(
        bid_price=45000.0,
        ask_price=45001.0,
        spread_bps=0.2,
        bid_notional_top5=100.0,
        ask_notional_top5=50.0,
        obi_top5=obi,
        bid_notional_top20=300.0,
        ask_notional_top20=150.0,
        obi_top20=obi,
    )


def test_neo_zscore_crypto_triple_funding_and_synth_metal() -> None:
    assert len(CROSS_VENUE_ARBITRAGE_SIGNAL_TYPES) == 18
    assert len(ALL_CROSS_VENUE_SHADOW_SIGNAL_TYPES) == 24

    nvda_comp = CrossVenueComparison(
        asset_group="us_equity",
        label_ru="NVIDIA (US)",
        venue="NASDAQ",
        external_symbol="NASDAQ:NVDA",
        local_ticker="NVDAperpA",
        external_price=141.0,
        local_price=133.0,
        basis_bps=-567.0,
        anchor_price=141.0,
        anchor_label="US Post",
        obi_top5=None,
        tape_buy_ratio_pct=None,
        funding_rate_bps=None,
        vwap=142.0,
        note_ru="",
        median_basis_bps=-400.0,
        basis_zscore=-3.1,
        basis_sample_count=40,
    )
    neo_sigs = detect_neo_basis_zscore_reversion((nvda_comp,))
    assert len(neo_sigs) == 1
    assert neo_sigs[0].signal_type == "neo_basis_zscore_reversion_long"

    # Normal structural discount (-410 vs median -400, Z=-0.4) must NOT trigger
    normal_comp = CrossVenueComparison(
        **{**nvda_comp.to_dict(), "basis_bps": -410.0, "basis_zscore": -0.4}  # type: ignore[arg-type]
    )
    assert detect_neo_basis_zscore_reversion((normal_comp,)) == []

    # Triple crypto arbitrage: Neo vs MOEX diverge by ~40 bps, Neo lags OKX further
    btc_q = ExternalVenueQuote(
        venue="OKX",
        symbol="BTC-USDT-SWAP",
        asset_group="crypto",
        local_tickers=("BTCUSDperpA", "BTCUSDF"),
        label_ru="BTC (OKX)",
        price=45000.0,
        funding_rate_bps=4.5,
        open_interest_usd=200_000_000.0,
        orderbook=_ob(-0.35),
        tape=_tape(35.0),
    )
    crypto_prices = {
        "BTCUSDperpA_SPBDMFUT": {"last": 45200.0},  # +44 bps vs OKX
        "BTCUSDF_SPBFUT": {"last": 45020.0},  # +4 bps vs OKX
    }
    triple_sigs = detect_local_crypto_venue_spread((btc_q,), crypto_prices)
    assert len(triple_sigs) == 1
    assert triple_sigs[0].signal_type == "local_crypto_venue_spread_short"
    assert triple_sigs[0].ticker == "BTCUSDperpA"

    # Funding crowding fade: high positive funding + sell tape + local premium
    btc_comp = CrossVenueComparison(
        asset_group="crypto",
        label_ru="BTC (OKX)",
        venue="OKX",
        external_symbol="BTC-USDT-SWAP",
        local_ticker="BTCUSDperpA",
        external_price=45000.0,
        local_price=45200.0,
        basis_bps=44.4,
        anchor_price=45000.0,
        anchor_label="OKX",
        obi_top5=-0.35,
        tape_buy_ratio_pct=35.0,
        funding_rate_bps=4.5,
        vwap=None,
        note_ru="",
    )
    fund_sigs = detect_okx_funding_crowding_fade((btc_q,), (btc_comp,))
    assert len(fund_sigs) == 1
    assert fund_sigs[0].signal_type == "okx_funding_crowding_fade_short"

    # Synthetic ruble gold parity: cold-start suppresses normal -60 bps, fires on -120 bps
    gl_normal = CrossVenueComparison(
        asset_group="metals_rub",
        label_ru="Золото RUB GLH7",
        venue="MOEX_SYNTH",
        external_symbol="GDH7*SIH7/31.1",
        local_ticker="GLH7",
        external_price=9940.0,
        local_price=9880.0,
        basis_bps=-60.0,
        anchor_price=9940.0,
        anchor_label="GDH7*SIH7/31.1",
        obi_top5=None,
        tape_buy_ratio_pct=None,
        funding_rate_bps=None,
        vwap=None,
        note_ru="",
        basis_sample_count=5,
    )
    assert detect_synthetic_rub_metal_parity((gl_normal,)) == []
    gl_extreme = CrossVenueComparison(**{**gl_normal.to_dict(), "basis_bps": -120.0})  # type: ignore[arg-type]
    assert detect_synthetic_rub_metal_parity((gl_extreme,))[0].signal_type == "synthetic_rub_metal_parity_long"
    # With mature Z-score history (n>=20), -45 bps deviation at Z=-2.4 fires
    gl_z = CrossVenueComparison(
        **{
            **gl_normal.to_dict(),
            "basis_bps": -105.0,
            "median_basis_bps": -60.0,
            "basis_zscore": -2.4,
            "basis_sample_count": 30,
        }  # type: ignore[arg-type]
    )
    assert detect_synthetic_rub_metal_parity((gl_z,))[0].signal_type == "synthetic_rub_metal_parity_long"


def test_session_handover_windows_and_weekend_neo_suppression() -> None:
    nvda_q = ExternalVenueQuote(
        venue="NASDAQ",
        symbol="NASDAQ:NVDA",
        asset_group="us_equity",
        local_tickers=("NVDAperpA",),
        label_ru="NVIDIA (US)",
        price=143.0,
        official_close=140.0,
        premarket_price=142.8,  # +2.0% premarket
        vwap=142.5,
        change_5m_pct=0.65,
        premarket_time="2026-12-22T09:00:00+00:00",  # 04:00 EST active premarket
        regular_time="2026-12-21T14:30:00+00:00",
        premarket_volume=150_000.0,
        captured_at="2026-12-22T10:29:30+00:00",
    )
    shfe_q = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="Золото Китай (SHFE)",
        price=790.0,
        change_pct=1.4,
    )
    moex_prices = {
        "NVDAperpA_SPBDMFUT": {"last": 140.2, "change_pct": 0.2, "change_5m_pct": 0.05},
        "GDH7_SPBFUT": {"last": 3670.0, "change_pct": 0.1},
    }

    # 10:05 MSK (07:05 UTC, Tuesday) -> Asia/EU handover fires, US premarket does NOT
    t_asia = datetime(2026, 12, 22, 7, 5, tzinfo=UTC)
    assert detect_asia_eu_handover((shfe_q,), moex_prices, now_utc=t_asia)[0].signal_type == "asia_eu_handover_long"
    assert detect_us_premarket_neo_lead_lag((nvda_q,), moex_prices, now_utc=t_asia) == []

    # 13:30 MSK (10:30 UTC, Tuesday) -> US premarket fires, Asia/EU does NOT
    t_pre = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)
    assert detect_us_premarket_neo_lead_lag((nvda_q,), moex_prices, now_utc=t_pre)[0].signal_type == "us_premarket_neo_lead_lag_long"
    assert detect_asia_eu_handover((shfe_q,), moex_prices, now_utc=t_pre) == []

    # 16:40 MSK (13:40 UTC, Tuesday) -> US cash open convergence fires
    t_open = datetime(2026, 12, 22, 13, 40, tzinfo=UTC)
    nvda_open_q = ExternalVenueQuote(
        **{**nvda_q.to_dict(), "captured_at": "2026-12-22T13:39:30+00:00"}  # type: ignore[arg-type]
    )
    open_comp = CrossVenueComparison(
        asset_group="us_equity",
        label_ru="NVIDIA (US)",
        venue="NASDAQ",
        external_symbol="NASDAQ:NVDA",
        local_ticker="NVDAperpA",
        external_price=143.0,
        local_price=140.2,
        basis_bps=-195.8,
        anchor_price=143.0,
        anchor_label="US Post",
        obi_top5=None,
        tape_buy_ratio_pct=None,
        funding_rate_bps=None,
        vwap=142.5,
        note_ru="",
    )
    assert detect_us_cash_open_convergence((nvda_open_q,), (open_comp,), now_utc=t_open)[0].signal_type == "us_cash_open_convergence_long"
    assert detect_us_cash_open_convergence((nvda_open_q,), (open_comp,), now_utc=t_pre) == []

    # 19:02 MSK (16:02 UTC, Tuesday) -> post-clearing catchup fires
    t_clr = datetime(2026, 12, 22, 16, 2, tzinfo=UTC)
    nvda_clr_q = ExternalVenueQuote(
        **{**nvda_q.to_dict(), "regular_time": "2026-12-22T14:30:00+00:00", "captured_at": "2026-12-22T16:01:30+00:00"}  # type: ignore[arg-type]
    )
    assert detect_post_clearing_us_catchup((nvda_clr_q,), moex_prices, now_utc=t_clr)[0].signal_type == "post_clearing_us_catchup_long"
    assert detect_post_clearing_us_catchup((nvda_clr_q,), moex_prices, now_utc=t_pre) == []

    # Saturday 14:00 MSK (11:00 UTC) -> weekend Neo fade fires, suppressed by Tier-1 news
    t_wk = datetime(2026, 12, 26, 11, 0, tzinfo=UTC)
    assert detect_weekend_neo_anchor_fade((open_comp,), now_utc=t_wk)[0].signal_type == "weekend_neo_anchor_fade_long"
    assert detect_weekend_neo_anchor_fade((open_comp,), now_utc=t_wk, active_tier1_news_tickers=frozenset({"NVDA"})) == []
    assert detect_weekend_neo_anchor_fade((open_comp,), now_utc=t_pre) == []

    # Orchestrator weekend_only skips weekday-only detectors
    snap = CrossVenueSnapshot(comparisons=(open_comp,), signals=(), venue_counts={"NASDAQ": 1}, updated_at="")
    wk_sigs = evaluate_cross_venue_arbitrage_signals((nvda_q,), snap, moex_prices, now_utc=t_wk, weekend_only=True)
    assert all(s.signal_type.startswith(("weekend_neo_", "local_crypto_", "okx_funding_")) for s in wk_sigs)


def test_weekend_shadow_evaluator_fast_crypto_and_pre_us_checkpoint() -> None:
    class _MemRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.lists: dict[str, list[str]] = {}

        def get(self, key: str) -> str | None:
            return self.kv.get(key)

        def set(self, key: str, value: str, ex: int | None = None, *, nx: bool = False) -> bool:
            del ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            return True

        def pipeline(self) -> Any:
            return _MemPipe(self)

        def lrange(self, key: str, start: int, end: int) -> list[str]:
            items = self.lists.get(key, [])
            return items[start : end + 1] if end >= 0 else items[start:]

    class _MemPipe:
        def __init__(self, parent: _MemRedis) -> None:
            self._p = parent
            self._ops: list[tuple[str, tuple[Any, ...]]] = []

        def lpush(self, key: str, value: str) -> None:
            self._ops.append(("lpush", (key, value)))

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

    rc = _MemRedis()
    rc.set(
        KEY_MOEX_PRICES,
        json.dumps(
            {
                "BTCUSDperpA_SPBDMFUT": {"last": 44800.0, "change_pct": 0.1},
                "BTCUSDF_SPBFUT": {"last": 45010.0, "change_pct": 0.3},
                "NVDAperpA_SPBDMFUT": {"last": 135.0, "change_pct": -1.2},
            }
        ),
    )
    store = RedisGlobalVenueStore(rc)
    quotes = (
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC (OKX)",
            price=45000.0,
            orderbook=_ob(0.45),
            tape=_tape(72.0),
        ),
        ExternalVenueQuote(
            venue="NASDAQ",
            symbol="NASDAQ:NVDA",
            asset_group="us_equity",
            local_tickers=("NVDAperpA",),
            label_ru="NVIDIA (US)",
            price=141.0,
            official_close=140.0,
            premarket_price=143.0,
            postmarket_price=141.0,
            premarket_time="2026-12-22T09:00:00+00:00",
            regular_time="2026-12-21T14:30:00+00:00",
            premarket_volume=200_000.0,
            captured_at="2026-12-22T13:14:30+00:00",
        ),
    )
    store.save_quotes(quotes)

    # Saturday 14:00 MSK -> evaluate_live_shadow_once STILL evaluates 24/7 crypto + weekend Neo fade!
    t_sat = datetime(2026, 12, 26, 11, 0, tzinfo=UTC)
    cnt = evaluate_live_shadow_once(rc, now=t_sat)
    assert cnt >= 2
    saved_types = {json.loads(x)["signal_type"] for x in rc.lists[KEY_SHADOW_LIVE_EVENTS]}
    assert "global_crypto_lead_lag_long" in saved_types
    assert "local_crypto_venue_spread_long" in saved_types
    assert "weekend_neo_anchor_fade_long" in saved_types

    # Fast crypto shadow uses fresh Redis instance and emits only crypto signals
    rc2 = _MemRedis()
    rc2.set(KEY_MOEX_PRICES, rc.kv[KEY_MOEX_PRICES])
    RedisGlobalVenueStore(rc2).save_quotes(quotes)
    assert evaluate_fast_crypto_shadow_once(rc2, now=t_sat) >= 2
    fast_types = {json.loads(x)["signal_type"] for x in rc2.lists[KEY_SHADOW_LIVE_EVENTS]}
    assert "weekend_neo_anchor_fade_long" not in fast_types
    assert "local_crypto_venue_spread_long" in fast_types

    # Enriched 16:15 MSK pre-US checkpoint fires on US premarket >= 1.5% even when MOEX is quiet
    quiet_snap = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 22, 13, 15, tzinfo=UTC),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.RANGE,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=0.1,
        rub_change_pct=0.05,
        calendar_flags=(),
        commodity_impulses={},
    )
    cv_snap = CrossVenueSnapshot(
        comparisons=(
            CrossVenueComparison(
                asset_group="us_equity",
                label_ru="NVIDIA",
                venue="NASDAQ",
                external_symbol="NASDAQ:NVDA",
                local_ticker="NVDAperpA",
                external_price=143.0,
                local_price=135.0,
                basis_bps=-559.0,
                anchor_price=143.0,
                anchor_label="US Pre",
                obi_top5=None,
                tape_buy_ratio_pct=None,
                funding_rate_bps=None,
                vwap=142.0,
                note_ru="",
                median_basis_bps=-400.0,
                basis_zscore=-2.8,
                basis_sample_count=30,
            ),
        ),
        signals=(),
        venue_counts={"NASDAQ": 1},
        updated_at="2026-12-22T13:15:00+00:00",
    )
    cp = evaluate_pre_us_checkpoint(
        quiet_snap,
        external_quotes=quotes,
        cross_venue_snapshot=cv_snap,
        today_date_iso="2026-12-22",
    )
    assert cp is not None
    assert "Премаркет США и базис Neo" in cp.body_html
    assert "NVDA" in cp.body_html
    assert "Z=-2.8" in cp.body_html
