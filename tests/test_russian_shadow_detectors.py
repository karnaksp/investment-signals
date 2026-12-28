"""Unit tests for Phase 4 shadow-first Russian-market detectors."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import ClassVar

from tinvest_signal_engine.domain.indicators.global_parity import (
    detect_contour_premium_dislocation,
    detect_global_commodity_lead_moex_lag,
)
from tinvest_signal_engine.domain.indicators.moex_relative_value import (
    detect_dual_class_spread_dislocation,
    detect_sector_leader_follower_lag,
)
from tinvest_signal_engine.domain.indicators.moex_session_patterns import (
    detect_clearing_momentum_continuation,
    detect_clearing_trap_rebound,
    detect_evening_thin_dislocation,
    detect_morning_gap_continuation,
    detect_morning_open_gap_play,
)
from tinvest_signal_engine.domain.indicators.perpetual_basis import (
    detect_perpetual_funding_extreme,
    detect_spot_perp_basis_dislocation,
)


def test_global_parity_lead_lag_and_contour_premium() -> None:
    sig = detect_global_commodity_lead_moex_lag(
        global_symbol="GC=F",
        moex_ticker="GD",
        global_move_bps=45.0,
        moex_move_bps=5.0,
    )
    assert sig is not None
    assert sig.signal_type == "global_commodity_lead_moex_lag_long"
    assert sig.lag_bps == 40.0

    hist = [10.0 + (i % 5) for i in range(25)]
    prem = detect_contour_premium_dislocation(
        moex_ticker="GLDRUBF",
        global_usd_price=3600.0,
        usd_rub_rate=85.0,
        unit_scale=31.1035,
        moex_rub_price=(3600.0 * 85.0 / 31.1035) * 1.012,
        premium_history_bps=hist,
    )
    assert prem is not None
    assert prem.signal_type == "contour_premium_dislocation_short"


def test_perpetual_funding_and_basis_dislocation() -> None:
    hist = [6.0 + (i % 3) for i in range(20)]
    sig = detect_perpetual_funding_extreme(
        perp_ticker="USDRUBF",
        annualized_funding_pct=28.0,
        funding_history_pct=hist,
    )
    assert sig is not None
    assert sig.signal_type == "perpetual_funding_extreme_short"

    bhist = [5.0 + (i % 4) for i in range(25)]
    bsig = detect_spot_perp_basis_dislocation(
        perp_ticker="CNYRUBF",
        perp_price=12.40,
        spot_price=12.30,
        basis_history_bps=bhist,
    )
    assert bsig is not None
    assert bsig.signal_type == "spot_perp_basis_dislocation_short"


def test_moex_relative_value_detectors() -> None:
    ratio_hist = [1.005 + (i % 3) * 0.001 for i in range(35)]
    # Suppressed when dividend news exists
    assert (
        detect_dual_class_spread_dislocation(
            common_ticker="SBER",
            pref_ticker="SBERP",
            common_price=310.0,
            pref_price=300.0,
            ratio_history=ratio_hist,
            has_dividend_news=True,
        )
        is None
    )
    sig = detect_dual_class_spread_dislocation(
        common_ticker="SBER",
        pref_ticker="SBERP",
        common_price=310.0,
        pref_price=300.0,
        ratio_history=ratio_hist,
    )
    assert sig is not None
    assert sig.signal_type == "dual_class_spread_dislocation_long_pref"

    from tinvest_signal_engine.domain.indicators.moex_relative_value import (
        DUAL_CLASS_PAIRS,
    )
    assert ("MTLR", "MTLRP") in DUAL_CLASS_PAIRS
    # Stage 220 calibrated threshold (z ~= 2.2 triggers cleanly)
    hist_std = [1.0 + (0.01 if i % 2 == 0 else -0.01) for i in range(40)]
    sig22 = detect_dual_class_spread_dislocation(
        common_ticker="MTLR",
        pref_ticker="MTLRP",
        common_price=102.2,
        pref_price=100.0,
        ratio_history=hist_std,
    )
    assert sig22 is not None
    assert sig22.signal_type == "dual_class_spread_dislocation_long_pref"

    ll = detect_sector_leader_follower_lag(
        leader_ticker="LKOH",
        follower_ticker="ROSN",
        leader_move_bps=65.0,
        follower_move_bps=10.0,
        leader_volume_ratio=2.1,
    )
    assert ll is not None
    assert ll.signal_type == "sector_leader_follower_lag_long"


def test_moex_session_patterns() -> None:
    # 10:15 MSK = 07:15 UTC
    gap = detect_morning_open_gap_play(
        ticker="SBER",
        at=datetime(2026, 12, 16, 7, 15, tzinfo=UTC),
        prev_main_close=300.0,
        morning_price=303.0,
        open_price=301.8,
    )
    assert gap is not None
    assert gap.signal_type == "morning_open_gap_play_short"

    # 21:00 MSK = 18:00 UTC
    eve = detect_evening_thin_dislocation(
        ticker="GAZP",
        at=datetime(2026, 12, 16, 18, 0, tzinfo=UTC),
        main_session_vwap=150.0,
        current_price=151.5,
        has_tier1_news=False,
    )
    assert eve is not None
    assert eve.signal_type == "evening_thin_dislocation_short"
    assert (
        detect_evening_thin_dislocation(
            ticker="GAZP",
            at=datetime(2026, 12, 16, 18, 0, tzinfo=UTC),
            main_session_vwap=150.0,
            current_price=151.5,
            has_tier1_news=True,
        )
        is None
    )

    # 14:05 MSK = 11:05 UTC
    clr = detect_clearing_trap_rebound(
        ticker="Si",
        at=datetime(2026, 12, 16, 11, 5, tzinfo=UTC),
        pre_clearing_price=85000.0,
        sweep_extreme=84650.0,
        rebound_price=85020.0,
    )
    assert clr is not None
    assert clr.signal_type == "clearing_trap_rebound_long"


def test_stage176_clearing_momentum_and_morning_gap_continuation() -> None:
    # Wednesday 2026-12-16 14:05 MSK = 11:05 UTC
    cm_long = detect_clearing_momentum_continuation(
        ticker="SBER",
        at=datetime(2026, 12, 16, 11, 5, tzinfo=UTC),
        pre_clearing_price=270.0,
        current_price=271.2,
        bar_high=271.4,
        bar_low=270.1,
    )
    assert cm_long is not None
    assert cm_long.signal_type == "clearing_momentum_long"

    cm_short = detect_clearing_momentum_continuation(
        ticker="GAZP",
        at=datetime(2026, 12, 16, 15, 55, tzinfo=UTC),  # 18:55 MSK
        pre_clearing_price=150.0,
        current_price=149.2,
        bar_high=149.9,
        bar_low=149.0,
    )
    assert cm_short is not None
    assert cm_short.signal_type == "clearing_momentum_short"

    # Weekend must be skipped
    assert (
        detect_clearing_momentum_continuation(
            ticker="SBER",
            at=datetime(2026, 12, 19, 11, 5, tzinfo=UTC),  # Saturday
            pre_clearing_price=270.0,
            current_price=272.0,
            bar_high=272.0,
            bar_low=270.0,
        )
        is None
    )

    # Wednesday 10:15 MSK = 07:15 UTC
    mg_long = detect_morning_gap_continuation(
        ticker="LKOH",
        at=datetime(2026, 12, 16, 7, 15, tzinfo=UTC),
        prev_main_close=7000.0,
        morning_price=7045.0,
        open_price=7060.0,
    )
    assert mg_long is not None
    assert mg_long.signal_type == "morning_gap_continuation_long"

    mg_short = detect_morning_gap_continuation(
        ticker="VTBR",
        at=datetime(2026, 12, 16, 7, 15, tzinfo=UTC),
        prev_main_close=100.0,
        morning_price=99.2,
        open_price=99.0,
    )
    assert mg_short is not None
    assert mg_short.signal_type == "morning_gap_continuation_short"

    # Retraced gap must not emit continuation
    assert (
        detect_morning_gap_continuation(
            ticker="LKOH",
            at=datetime(2026, 12, 16, 7, 15, tzinfo=UTC),
            prev_main_close=7000.0,
            morning_price=7045.0,
            open_price=7020.0,
        )
        is None
    )


def test_stage180_sector_leader_and_cross_asset_catchup() -> None:
    from tinvest_signal_engine.domain.indicators.moex_relative_value import (
        detect_cross_asset_catchup,
        detect_sector_leader_follower_lag,
    )

    sl_long = detect_sector_leader_follower_lag(
        leader_ticker="SBER_TQBR",
        follower_ticker="VTBR_TQBR",
        leader_move_bps=60.0,
        follower_move_bps=10.0,
        leader_volume_ratio=2.0,
    )
    assert sl_long is not None
    assert sl_long.signal_type == "sector_leader_follower_lag_long"

    sl_short = detect_sector_leader_follower_lag(
        leader_ticker="LKOH_TQBR",
        follower_ticker="ROSN_TQBR",
        leader_move_bps=-55.0,
        follower_move_bps=-5.0,
        leader_volume_ratio=1.8,
    )
    assert sl_short is not None
    assert sl_short.signal_type == "sector_leader_follower_lag_short"

    assert (
        detect_sector_leader_follower_lag(
            leader_ticker="SBER_TQBR",
            follower_ticker="VTBR_TQBR",
            leader_move_bps=60.0,
            follower_move_bps=10.0,
            leader_volume_ratio=1.1,
        )
        is None
    )

    ca_long = detect_cross_asset_catchup(
        leader_ticker="GDH7_SPBFUT",
        follower_ticker="PLZL_TQBR",
        leader_move_bps=50.0,
        follower_move_bps=8.0,
        leader_volume_ratio=1.6,
    )
    assert ca_long is not None
    assert ca_long.signal_type == "cross_asset_catchup_long"

    ca_short = detect_cross_asset_catchup(
        leader_ticker="SIH7_SPBFUT",
        follower_ticker="SNGSP_TQBR",
        leader_move_bps=-45.0,
        follower_move_bps=-4.0,
        leader_volume_ratio=1.5,
    )
    assert ca_short is not None
    assert ca_short.signal_type == "cross_asset_catchup_short"

    from tinvest_signal_engine.domain.indicators.moex_relative_value import (
        CROSS_ASSET_CATCHUP_PAIRS,
    )

    assert len(CROSS_ASSET_CATCHUP_PAIRS) >= 18
    assert ("BMF7_SPBFUT", "LKOH_TQBR") in CROSS_ASSET_CATCHUP_PAIRS
    assert ("NGZ6_SPBFUT", "NVTK_TQBR") in CROSS_ASSET_CATCHUP_PAIRS


def test_stage187_gold_miner_and_energy_fx_exporter_catchup() -> None:
    from tinvest_signal_engine.domain.indicators.moex_relative_value import (
        ENERGY_FX_EXPORTER_PAIRS,
        GOLD_MINER_CATCHUP_PAIRS,
        detect_energy_fx_exporter_catchup,
        detect_gold_miner_catchup,
    )

    assert len(GOLD_MINER_CATCHUP_PAIRS) == 4
    assert len(ENERGY_FX_EXPORTER_PAIRS) == 11

    gm_long = detect_gold_miner_catchup(
        leader_ticker="GDH7_SPBFUT",
        follower_ticker="PLZL_TQBR",
        leader_move_bps=55.0,
        follower_move_bps=10.0,
        leader_volume_ratio=1.6,
    )
    assert gm_long is not None
    assert gm_long.signal_type == "gold_miner_catchup_long"

    gm_short = detect_gold_miner_catchup(
        leader_ticker="GDZ6_SPBFUT",
        follower_ticker="SELG_TQBR",
        leader_move_bps=-50.0,
        follower_move_bps=-5.0,
        leader_volume_ratio=1.6,
    )
    assert gm_short is not None
    assert gm_short.signal_type == "gold_miner_catchup_short"

    ef_long = detect_energy_fx_exporter_catchup(
        leader_ticker="BMF7_SPBFUT",
        follower_ticker="LKOH_TQBR",
        leader_move_bps=45.0,
        follower_move_bps=5.0,
        leader_volume_ratio=1.5,
    )
    assert ef_long is not None
    assert ef_long.signal_type == "energy_fx_exporter_catchup_long"

    ef_short = detect_energy_fx_exporter_catchup(
        leader_ticker="CRZ6_SPBFUT",
        follower_ticker="LKOH_TQBR",
        leader_move_bps=-45.0,
        follower_move_bps=-5.0,
        leader_volume_ratio=1.5,
    )
    assert ef_short is not None
    assert ef_short.signal_type == "energy_fx_exporter_catchup_short"


def test_refresh_moex_caches_proactively_renews_levels_before_ttl_expiry(monkeypatch) -> None:
    import json

    from tinvest_signal_engine.services import shadow_evaluator as se

    class _FakeRedis:
        def __init__(self, ttl_val: int) -> None:
            self.data = {se.KEY_MOEX_LEVELS: json.dumps({"SBER_TQBR": {"pdh": 274.0, "pdl": 270.0}})}
            self.ttls = {se.KEY_MOEX_LEVELS: ttl_val}
            self.sets: list[tuple[str, int | None]] = []

        def get(self, k: str):
            return self.data.get(k)

        def ttl(self, k: str) -> int:
            return self.ttls.get(k, -2)

        def set(self, k: str, v: str, ex: int | None = None) -> None:
            self.data[k] = v
            self.sets.append((k, ex))

    class _FakeAdapter:
        calls: ClassVar[dict[str, int]] = {"levels": 0, "prices": 0}

        def __init__(self, **kwargs) -> None:
            pass

        def fetch_latest_prices(self):
            self.calls["prices"] += 1
            return {"SBER_TQBR": {"last": 270.3}}

        def fetch_prev_day_levels(self):
            self.calls["levels"] += 1
            return {"SBER_TQBR": {"pdh": 275.0, "pdl": 269.0}}

        def close(self) -> None:
            pass

    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch:8123")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "secret")
    import tinvest_signal_engine.services.market_pulse as mp

    fake_cls = _FakeAdapter
    monkeypatch.setattr(mp, "ClickHouseMoexStatsAdapter", fake_cls)

    monkeypatch.setattr(se, "_MOEX_LEVELS_RETRY_AFTER_MONO", 0.0)

    # Case 1: levels present but TTL below refresh threshold -> must proactively refresh!
    fake_cls.calls = {"levels": 0, "prices": 0}
    rc_low = _FakeRedis(ttl_val=120)
    se.refresh_moex_caches_in_redis(rc_low)
    assert fake_cls.calls["levels"] == 1
    assert (se.KEY_MOEX_PRICES, se._MOEX_PRICES_TTL_SECONDS) in rc_low.sets
    assert (se.KEY_MOEX_LEVELS, se._MOEX_LEVELS_TTL_SECONDS) in rc_low.sets

    # Case 2: levels present and TTL fresh (>= refresh threshold) -> skip ClickHouse levels query!
    fake_cls.calls = {"levels": 0, "prices": 0}
    rc_ok = _FakeRedis(ttl_val=se._MOEX_LEVELS_REFRESH_BELOW_TTL + 600)
    se.refresh_moex_caches_in_redis(rc_ok)
    assert fake_cls.calls["levels"] == 0
    assert (se.KEY_MOEX_PRICES, se._MOEX_PRICES_TTL_SECONDS) in rc_ok.sets


def test_stage247_evaluate_live_shadow_session_gate_and_cooldown() -> None:
    import json

    from tinvest_signal_engine.adapters.redis_market_regime import KEY_GLOBAL_QUOTES
    from tinvest_signal_engine.domain.market_regime import GlobalQuote
    from tinvest_signal_engine.services import shadow_evaluator as se

    class _FakePipe:
        def __init__(self, parent: _FakeShadowRedis) -> None:
            self._p = parent
            self._ops: list[tuple[str, tuple]] = []

        def lpush(self, key: str, value: str) -> None:
            self._ops.append(("lpush", (key, value)))

        def ltrim(self, key: str, start: int, end: int) -> None:
            self._ops.append(("ltrim", (key, start, end)))

        def expire(self, key: str, seconds: int) -> None:
            self._ops.append(("expire", (key, seconds)))

        def execute(self) -> None:
            for op, args in self._ops:
                if op == "lpush":
                    self._p.events.insert(0, args[1])
                elif op == "ltrim":
                    self._p.events = self._p.events[args[1] : args[2] + 1]

    class _FakeShadowRedis:
        def __init__(self) -> None:
            gc_quote = GlobalQuote(
                symbol="GC=F",
                label_ru="Золото",
                price=3750.0,
                change_pct=-1.8,
                captured_at=datetime(2026, 12, 16, 9, 0, tzinfo=UTC),
                source="test",
            )
            self.data: dict[str, str] = {
                KEY_GLOBAL_QUOTES: json.dumps([gc_quote.to_dict()]),
                se.KEY_MOEX_PRICES: json.dumps(
                    {"GDH7_SPBFUT": {"last": 3740.0, "change_pct": -0.1}}
                ),
                se.KEY_MOEX_LEVELS: json.dumps(
                    {"GDH7_SPBFUT": {"prev_close": 3745.0, "pdh": 3760.0, "pdl": 3720.0}}
                ),
            }
            self.events: list[str] = []

        def get(self, key: str):
            return self.data.get(key)

        def set(self, key: str, value: str, *, ex: int | None = None, nx: bool = False) -> bool:
            del ex
            if nx and key in self.data:
                return False
            self.data[key] = value
            return True

        def pipeline(self) -> _FakePipe:
            return _FakePipe(self)

    rc = _FakeShadowRedis()
    # Saturday evening CLOSED -> suppressed
    assert se.evaluate_live_shadow_once(rc, now=datetime(2026, 12, 19, 17, 30, tzinfo=UTC)) == 0
    assert len(rc.events) == 0

    # Saturday daytime WEEKEND_THIN -> suppressed
    assert se.evaluate_live_shadow_once(rc, now=datetime(2026, 12, 19, 9, 0, tzinfo=UTC)) == 0
    assert len(rc.events) == 0

    # Wednesday 12:00 MSK (09:00 UTC) MAIN session -> emits live shadow event
    emitted = se.evaluate_live_shadow_once(rc, now=datetime(2026, 12, 16, 9, 0, tzinfo=UTC))
    assert emitted >= 1
    assert len(rc.events) == emitted

    # Immediate repeat 1 minute later -> deduplicated by 30m cooldown
    assert se.evaluate_live_shadow_once(rc, now=datetime(2026, 12, 16, 9, 1, tzinfo=UTC)) == 0
    assert len(rc.events) == emitted
