"""Tests for Commit A: ClickHouse shadow store, multi-horizon audit, and single-source signal collection."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

import pytest

from tinvest_signal_engine.adapters.clickhouse_shadow_store import ClickHouseShadowStore
from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalTapeSummary,
    ExternalVenueQuote,
)
from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
    CROSS_VENUE_LIVE_ONLY_SIGNAL_TYPES,
    collect_cross_venue_shadow_signals,
    is_cross_venue_local_ticker,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowObservation,
    classify_bar_regime,
    select_best_horizon_verdict,
)
from tinvest_signal_engine.services.phase6_audit import merge_backtest_observations


def test_is_cross_venue_local_ticker_and_live_only_set() -> None:
    assert is_cross_venue_local_ticker("NVDAperpA_SPBDMFUT") is True
    assert is_cross_venue_local_ticker("GDH7") is True
    assert is_cross_venue_local_ticker("GLH7_SPBFUT") is True
    assert is_cross_venue_local_ticker("BTCUSDF_SPBFUT") is True
    assert is_cross_venue_local_ticker("LKOH_TQBR") is True
    assert is_cross_venue_local_ticker("SBER_TQBR") is False
    assert is_cross_venue_local_ticker("SiH7") is False
    assert is_cross_venue_local_ticker("") is False
    assert "global_crypto_lead_lag_long" in CROSS_VENUE_LIVE_ONLY_SIGNAL_TYPES
    assert "okx_funding_crowding_fade_short" in CROSS_VENUE_LIVE_ONLY_SIGNAL_TYPES
    assert len(CROSS_VENUE_LIVE_ONLY_SIGNAL_TYPES) == 4


def test_collect_cross_venue_shadow_signals_weekend_and_dedupe() -> None:
    quotes = (
        ExternalVenueQuote(
            venue="OKX",
            symbol="BTC-USDT-SWAP",
            asset_group="crypto",
            local_tickers=("BTCUSDperpA", "BTCUSDF"),
            label_ru="BTC (OKX)",
            price=45000.0,
            orderbook=ExternalOrderbookSummary(45000.0, 45001.0, 0.2, 100.0, 50.0, 0.45, 200.0, 100.0, 0.4),
            tape=ExternalTapeSummary(40, 720.0, 280.0, 440.0, 72.0, 100.0, 10.0),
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
        ),
    )
    prices = {
        "BTCUSDperpA_SPBDMFUT": {"last": 44800.0, "change_pct": 0.1},
        "BTCUSDF_SPBFUT": {"last": 45010.0, "change_pct": 0.3},
        "NVDAperpA_SPBDMFUT": {"last": 135.0, "change_pct": -1.2},
    }
    t_sat = datetime(2026, 12, 26, 11, 0, tzinfo=UTC)
    wk_sigs = collect_cross_venue_shadow_signals(quotes, prices, now_utc=t_sat, weekend_only=True)
    keys = [(s.signal_type, s.ticker.upper()) for s in wk_sigs]
    assert len(keys) == len(set(keys))
    types = {s.signal_type for s in wk_sigs}
    assert "global_crypto_lead_lag_long" in types
    assert "local_crypto_venue_spread_long" in types
    assert "weekend_neo_anchor_fade_long" in types
    assert "us_close_anchor_reversion_long" not in types


def test_clickhouse_shadow_store_ddl_insert_replace_and_error() -> None:
    calls: list[tuple[dict[str, str], str]] = []

    class _Resp:
        def __init__(self, text: str = "", *, fail: bool = False) -> None:
            self.text = text
            self._fail = fail

        def raise_for_status(self) -> None:
            if self._fail:
                raise RuntimeError("clickhouse down")

    def _post(url: str, *, params: dict[str, str], content: bytes, **kwargs: Any) -> _Resp:
        del url, kwargs
        sql = content.decode("utf-8")
        calls.append((dict(params), sql))
        if sql.startswith("SELECT "):
            row = {
                "at": "2026-12-22 08:00:00.000",
                "signal_type": "synthetic_rub_metal_parity_long",
                "ticker": "GLH7",
                "entry_price": 9880.0,
                "detail": "test",
                "effective_mode": "SHADOW",
            }
            return _Resp(json.dumps(row) + "\n")
        return _Resp("")

    store = ClickHouseShadowStore(post_fn=_post)
    assert store.ensure_tables(force=True) is True
    assert any("shadow_live_events" in sql and "CREATE TABLE" in sql for _, sql in calls)
    assert any("shadow_observations" in sql and "CREATE TABLE" in sql for _, sql in calls)

    cnt = store.insert_live_events(
        [{"at": "2026-12-22T08:00:00+00:00", "signal_type": "synthetic_rub_metal_parity_long", "ticker": "GLH7", "entry_price": 9880.0, "detail": "d", "effective_mode": "SHADOW"}]
    )
    assert cnt == 1
    assert any("INSERT INTO" in sql and "shadow_live_events" in sql for _, sql in calls)

    calls.clear()
    ins = store.replace_backtest_observations(
        [
            {
                "observed_at": "2026-12-20T10:00:00+00:00",
                "signal_type": "synthetic_rub_metal_parity_long",
                "ticker": "GLH7",
                "horizon_minutes": 60,
                "gross_return_bps": 45.0,
                "cost_bps": 10.0,
                "regime": "RANGE",
                "run_id": "run-1",
            }
        ],
        source="backtest",
    )
    assert ins == 1
    assert "INSERT INTO" in calls[0][1]
    assert "shadow_observations" in calls[0][1]
    assert calls[1][0].get("mutations_sync") == "1"
    assert "DELETE WHERE source = 'backtest' AND run_id !=" in calls[1][1]

    loaded = store.load_live_events(days=21, signal_types=("synthetic_rub_metal_parity_long",))
    assert len(loaded) == 1
    assert loaded[0]["ticker"] == "GLH7"

    # load_live_events MUST raise on error so callers can distinguish failure from empty
    def _fail_post(*args: Any, **kwargs: Any) -> _Resp:
        del args, kwargs
        return _Resp(fail=True)

    failing_store = ClickHouseShadowStore(post_fn=_fail_post)
    with pytest.raises(RuntimeError):
        failing_store.load_live_events(days=21)


def test_classify_regime_select_best_horizon_and_merge_backtest() -> None:
    # Saturday MSK -> WEEKEND
    assert classify_bar_regime(datetime(2026, 12, 26, 11, 0, tzinfo=UTC), []) == "WEEKEND"
    # Tuesday 08:30 MSK -> THIN_SESSION
    assert classify_bar_regime(datetime(2026, 12, 22, 5, 30, tzinfo=UTC), []) == "THIN_SESSION"
    # Tuesday 12:00 MSK with >= 0.4% move -> TREND
    assert classify_bar_regime(datetime(2026, 12, 22, 9, 0, tzinfo=UTC), [100.0, 100.1, 100.2, 100.3, 100.4, 100.6]) == "TREND"
    assert classify_bar_regime(datetime(2026, 12, 22, 9, 0, tzinfo=UTC), [100.0, 100.05, 100.1, 100.0, 100.05, 100.1]) == "RANGE"

    obs_30 = [ShadowObservation("t1", "GLH7", f"2026-12-{10 + (i % 5):02d}", "RANGE", 20.0, 10.0, 30) for i in range(25)]
    obs_60 = [ShadowObservation("t1", "GLH7", f"2026-12-{10 + (i % 5):02d}", "RANGE", 45.0, 10.0, 60) for i in range(25)]
    verdict = select_best_horizon_verdict("t1", obs_30, obs_60, ())
    assert verdict.horizon_minutes == 60
    assert verdict.gate_status == "AUTO_PROMOTED"
    assert verdict.net_avg_30m_bps == 10.0
    assert verdict.net_avg_60m_bps == 35.0
    assert verdict.net_avg_120m_bps is None

    buckets: dict[int, dict[str, list[ShadowObservation]]] = {30: {}, 60: {}, 120: {}}
    merged = merge_backtest_observations(
        [
            {
                "observed_at": "2026-12-18 11:00:00.000",
                "signal_type": "synthetic_rub_metal_parity_long",
                "ticker": "GLH7",
                "horizon_minutes": 60,
                "gross_return_bps": 40.0,
                "cost_bps": 10.0,
                "regime": "RANGE",
            }
        ],
        buckets,
    )
    assert merged == 1
    assert len(buckets[60]["synthetic_rub_metal_parity_long"]) == 1
    assert buckets[60]["synthetic_rub_metal_parity_long"][0].day_utc == "2026-12-18"


def test_detector_cross_venue_bridge_and_delivery_policy() -> None:
    from tinvest_signal_engine.config import DetectorSettings, RuntimeSettings
    from tinvest_signal_engine.delivery_policy import (
        CROSS_VENUE_PROMOTED_MIN_NOTIONAL_RUB,
        DELIVERY_DELIVERED,
        DELIVERY_SUPPRESSED,
        PROMOTED_SHADOW_MIN_NOTIONAL_RUB,
        DeliveryNotionalThresholds,
        DeliveryPolicy,
    )
    from tinvest_signal_engine.detector_core import SignalDetector
    from tinvest_signal_engine.domain.indicators import FiveMinuteBar
    from tinvest_signal_engine.models import NormalizedEvent, TriggerSignal
    from tinvest_signal_engine.services.cross_venue_context import CrossVenueContext

    provider_calls: list[tuple[datetime, bool]] = []

    def _fake_provider(now_utc: datetime, *, weekend: bool = False) -> CrossVenueContext:
        provider_calls.append((now_utc, weekend))
        return CrossVenueContext(
            quotes=(
                ExternalVenueQuote(
                    venue="NASDAQ",
                    symbol="NASDAQ:NVDA",
                    asset_group="us_equity",
                    local_tickers=("NVDAperpA",),
                    label_ru="NVIDIA (US)",
                    price=142.8,
                    official_close=140.0,
                    premarket_price=142.8,  # +2.0% premarket
                    premarket_time="2026-12-22T09:00:00+00:00",
                    regular_time="2026-12-21T14:30:00+00:00",
                    premarket_volume=100_000.0,
                    captured_at="2026-12-22T10:29:30+00:00",
                ),
            ),
            basis_stats={},
            moex_prices={"NVDAPERPA_SPBDMFUT": {"last": 140.28, "change_pct": 0.2}},
        )

    cfg = DetectorSettings()
    det = SignalDetector(cfg, cross_venue_context_provider=_fake_provider)
    ts = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)  # 13:30 MSK Tuesday

    # Domestic equity SBER must NEVER invoke the cross-venue provider
    sber_st = det.instrument_states["SBER_TQBR"]
    sber_st.five_minute_bars.append(
        FiveMinuteBar(ts, 270.0, 271.0, 269.5, 270.5, 100.0, 27_000_000.0, 10.0, 100)
    )
    sber_ev = NormalizedEvent(
        event_id="ev-sber",
        event_type="trade",
        source_time=ts,
        received_at=ts,
        instrument_id="SBER_TQBR",
        figi="FIGI-SBER",
        uid="uid-sber",
        ticker="SBER",
        class_code="TQBR",
        alias="sber",
        lot=1,
        payload={},
    )
    assert det._candidate_cross_venue_arbitrage(sber_ev, sber_st, cfg, source_event_type="trade") is None  # noqa: SLF001
    assert provider_calls == []

    # NVDAperpA triggers us_premarket_neo_lead_lag_long via the single source of truth
    nvda_st = det.instrument_states["NVDAperpA_SPBDMFUT"]
    nvda_st.five_minute_bars.append(
        FiveMinuteBar(ts, 140.0, 140.5, 139.9, 140.28, 100.0, 1_500_000.0, 20.0, 30)
    )
    nvda_ev = NormalizedEvent(
        event_id="ev-nvda",
        event_type="trade",
        source_time=ts,
        received_at=ts,
        instrument_id="NVDAperpA_SPBDMFUT",
        figi="FIGI-NVDA",
        uid="uid-nvda",
        ticker="NVDAperpA",
        class_code="SPBDMFUT",
        alias="nvda",
        lot=1,
        payload={},
    )
    sig = det._candidate_cross_venue_arbitrage(nvda_ev, nvda_st, cfg, source_event_type="trade")  # noqa: SLF001
    assert sig is not None
    assert sig.signal_type == "us_premarket_neo_lead_lag_long"
    assert sig.payload["direction"] == "long"
    assert sig.payload["signal_origin"] == "shadow_promoted"
    assert sig.payload["target_price"] > sig.payload["trigger_close"] > sig.payload["invalidation_price"]
    assert len(provider_calls) == 1

    # Delivery policy floors & dynamic promotion gate
    settings = RuntimeSettings.from_env()
    thresholds = DeliveryNotionalThresholds(settings)
    assert thresholds.minimum_for("neo_basis_zscore_reversion_long", "SPBDMFUT") == CROSS_VENUE_PROMOTED_MIN_NOTIONAL_RUB
    assert thresholds.minimum_for("gold_miner_catchup_long", "TQBR") == PROMOTED_SHADOW_MIN_NOTIONAL_RUB

    cv_sig = TriggerSignal(
        signal_id="cv-1",
        detected_at=ts,
        instrument_id="NVDAperpA_SPBDMFUT",
        ticker="NVDAperpA",
        class_code="SPBDMFUT",
        alias="nvda",
        source_event_type="trade",
        signal_type="us_premarket_neo_lead_lag_long",
        severity=2,
        metric_value=180.0,
        baseline_value=25.0,
        z_score=7.2,
        window_seconds=300,
        summary="cv",
        payload={"window_notional": 45_000_000.0, "direction": "long"},
    )
    pol_shadow = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({"auto_promoted": [], "disabled": [], "shadow": ["us_premarket_neo_lead_lag_long"]}, {}),
    )
    assert pol_shadow.apply(cv_sig).payload["delivery_status"] == DELIVERY_SUPPRESSED

    pol_live = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({"auto_promoted": ["us_premarket_neo_lead_lag_long"], "disabled": [], "shadow": []}, {}),
    )
    assert pol_live.apply(cv_sig).payload["delivery_status"] == DELIVERY_DELIVERED
