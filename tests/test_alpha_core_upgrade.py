"""Tests for Phase 2 alpha core upgrade: cost-aware Shadow Lab, cluster merge, regime dampening."""

from __future__ import annotations

from tinvest_signal_engine.adapters.redis_signal_cluster import RedisSignalClusterStore
from tinvest_signal_engine.domain.pattern_adaptation import (
    evaluate_pattern_dampening,
    format_regime_confidence_badge_ru,
    normalize_market_regime_bucket,
    select_regime_pattern_stats,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    ShadowCostModel,
    ShadowObservation,
    build_shadow_policy_state,
    evaluate_shadow_detector,
    resolve_effective_shadow_mode,
)
from tinvest_signal_engine.domain.signal_clustering import (
    ClusterFollower,
    merge_cluster_message_html,
)


class _MemRedis:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}

    def get(self, key: str):
        return self.data.get(key)

    def set(self, key: str, value: str, ex: int | None = None, *, nx: bool = False):
        del ex
        if nx and key in self.data:
            return False
        self.data[key] = value
        return True


def test_shadow_cost_model_and_auto_gates() -> None:
    cm = ShadowCostModel()
    assert cm.round_trip_cost_bps(is_futures=True, observed_spread_bps=4.0) == 10.0
    assert cm.round_trip_cost_bps(is_futures=False, observed_spread_bps=None) == 14.0

    # Clearly negative after costs -> DISABLE_NEGATIVE
    neg_obs = [
        ShadowObservation("bad_det", "SBER", f"2026-12-{10 + (i % 5):02d}", "RANGE", -2.0, 10.0)
        for i in range(30)
    ]
    v_neg = evaluate_shadow_detector("bad_det", neg_obs)
    assert v_neg.gate_status == "DISABLE_NEGATIVE"
    assert v_neg.net_avg_bps == -12.0

    # Stable positive across 5 days after costs (> 15 bps net) -> AUTO_PROMOTED
    pos_obs = [
        ShadowObservation("good_det", "PLZL", f"2026-12-{10 + (i % 5):02d}", "TREND", 35.0 if i % 4 else 12.0, 10.0)
        for i in range(25)
    ]
    v_pos = evaluate_shadow_detector("good_det", pos_obs)
    assert v_pos.gate_status == "AUTO_PROMOTED"
    assert v_pos.net_avg_bps > 3.0
    assert v_pos.net_win_rate_pct >= 52.0
    assert "TREND" in v_pos.by_regime

    policy = build_shadow_policy_state([v_neg, v_pos], audited_at="2026-12-20T12:00:00Z")
    assert policy["auto_promoted"] == ["good_det"]
    assert policy["disabled"] == ["bad_det"]
    assert resolve_effective_shadow_mode("good_det", policy_state=policy) == "LIVE"
    assert resolve_effective_shadow_mode("bad_det", policy_state=policy) == "OFF"
    # Manual Cockpit override always wins
    assert resolve_effective_shadow_mode("good_det", policy_state=policy, manual_overrides={"good_det": "SHADOW"}) == "SHADOW"


def test_redis_signal_cluster_consolidates_within_60s() -> None:
    rc = _MemRedis()
    store = RedisSignalClusterStore(rc)
    leader = store.register_leader(
        ticker="GDH7",
        direction="long",
        chat_id="-1001",
        message_id=555,
        message_thread_id=10,
        base_html="<b>GDH7 · ЛОНГ</b>",
        now_ts=1000.0,
    )
    assert leader is not None
    found = store.find_active_leader(
        ticker="PLZL",
        direction="long",
        chat_id="-1001",
        message_thread_id=10,
        now_ts=1025.0,
    )
    assert found is not None
    assert found.leader_ticker == "GDH7"
    assert found.message_id == 555

    # Expired after 60s
    assert store.find_active_leader(
        ticker="PLZL",
        direction="long",
        chat_id="-1001",
        message_thread_id=10,
        now_ts=1065.0,
    ) is None

    # Opposite direction does not merge
    assert store.find_active_leader(
        ticker="PLZL",
        direction="short",
        chat_id="-1001",
        message_thread_id=10,
        now_ts=1020.0,
    ) is None

    updated = store.append_follower(found, ticker="SVH7", move_pct=0.48)
    updated = store.append_follower(updated, ticker="PLZL", move_pct=0.35)
    merged = merge_cluster_message_html(
        updated.base_html,
        group_name=updated.group_name,
        followers=updated.followers,
    )
    assert merged is not None
    assert "<b>SVH7</b> (+0.48%)" in merged
    assert "<b>PLZL</b> (+0.35%)" in merged
    # Overflow returns None so caller falls back to 1-line reply
    assert merge_cluster_message_html("x" * 4090, group_name="precious_metals", followers=(ClusterFollower("PLZL"),)) is None


def test_regime_pattern_stats_and_auto_dampening() -> None:
    assert normalize_market_regime_bucket(equity_regime="TREND_UP", session_phase="MAIN_ACTIVE") == "TREND"
    assert normalize_market_regime_bucket(session_phase="WEEKEND_THIN") == "WEEKEND"
    assert normalize_market_regime_bucket(session_phase="EVENING_SESSION") == "THIN_SESSION"

    bad = evaluate_pattern_dampening(
        signal_type="trap_short",
        regime="RANGE",
        n=12,
        win_rate_pct=25.0,
        net_avg_bps=-8.5,
        median_minutes=15.0,
    )
    assert bad.dampened is True
    assert bad.notional_multiplier == 1.75
    badge = format_regime_confidence_badge_ru(bad)
    assert badge == "📊 Винрейт: 25%"
    assert "История 14д" not in badge
    assert "n=" not in badge and "медиана" not in badge

    payload = {
        "trap_short": {
            "ALL": evaluate_pattern_dampening(signal_type="trap_short", regime="ALL", n=20, win_rate_pct=50.0, net_avg_bps=2.0, median_minutes=10.0).to_dict(),
            "RANGE": bad.to_dict(),
        },
        "aggressive_trade_burst": {
            "ALL": evaluate_pattern_dampening(signal_type="aggressive_trade_burst", regime="ALL", n=25, win_rate_pct=100.0, net_avg_bps=8.0, median_minutes=5.0).to_dict(),
        },
        "thin_pattern_short": {
            "ALL": evaluate_pattern_dampening(signal_type="thin_pattern_short", regime="ALL", n=4, win_rate_pct=100.0, net_avg_bps=12.0, median_minutes=5.0).to_dict(),
        },
    }
    picked = select_regime_pattern_stats(payload, signal_type="trap_short", current_regime="RANGE")
    assert picked is not None
    assert picked.dampened is True
    fallback = select_regime_pattern_stats(payload, signal_type="trap_short", current_regime="TREND")
    assert fallback is not None
    assert fallback.regime == "ALL"
    assert select_regime_pattern_stats(payload, signal_type="aggressive_trade_burst", current_regime="RANGE") is None
    assert select_regime_pattern_stats(payload, signal_type="thin_pattern_short", current_regime="RANGE") is None


def test_shadow_calibration_and_120m_verdict_and_hash_overrides() -> None:
    from datetime import UTC, datetime

    from tinvest_signal_engine.domain.shadow_calibration import (
        ENERGY_FX_CATCHUP_CAL,
        EVENING_DISLOCATION_CAL,
        FUTURES_BULL_TRAP_CAL,
        GOLD_MINER_CATCHUP_CAL,
        SHADOW_AUDIT_WINDOW_DAYS,
        is_main_session_msk,
    )
    from tinvest_signal_engine.domain.shadow_evaluation import (
        AUTO_PROMOTE_MIN_NET_AVG_BPS,
        AUTO_PROMOTE_MIN_SAMPLES,
        AUTO_PROMOTE_MIN_WIN_RATE_PCT,
    )
    from tinvest_signal_engine.services.shadow_evaluator import _load_manual_overrides

    assert SHADOW_AUDIT_WINDOW_DAYS == 21
    assert GOLD_MINER_CATCHUP_CAL.lookback_bars_5m == 12
    assert ENERGY_FX_CATCHUP_CAL.lookback_bars_5m == 6
    assert EVENING_DISLOCATION_CAL.equities_only is True
    assert FUTURES_BULL_TRAP_CAL.futures_only is True

    # Strict promotion gates (raised to 15.0 bps net after costs)
    assert AUTO_PROMOTE_MIN_SAMPLES == 20
    assert AUTO_PROMOTE_MIN_NET_AVG_BPS == 15.0
    assert AUTO_PROMOTE_MIN_WIN_RATE_PCT == 52.0

    # Weekday 12:00 MSK (09:00 UTC) is main session; 20:00 MSK (17:00 UTC) and Sunday are not
    assert is_main_session_msk(datetime(2026, 12, 16, 9, 0, tzinfo=UTC)) is True
    assert is_main_session_msk(datetime(2026, 12, 16, 17, 0, tzinfo=UTC)) is False
    assert is_main_session_msk(datetime(2026, 12, 20, 9, 0, tzinfo=UTC)) is False

    # 120m field serialized in ShadowDetectorVerdict.to_dict()
    from dataclasses import replace

    obs = [
        ShadowObservation("gold_miner_catchup_long", "PLZL", f"2026-12-{10 + (i % 5):02d}", "TREND", 45.0, 14.5, 120)
        for i in range(25)
    ]
    v = replace(evaluate_shadow_detector("gold_miner_catchup_long", obs), horizon_minutes=120, net_avg_120m_bps=30.5)
    d = v.to_dict()
    assert d["horizon_minutes"] == 120
    assert d["net_avg_120m_bps"] == 30.5
    assert d["gate_status"] == "AUTO_PROMOTED"

    # _load_manual_overrides supports both Redis HASH and legacy JSON string
    class _HashRedis:
        def hgetall(self, _key: str):
            return {b"gold_miner_catchup_long": b"live", "bad": "MAYBE"}

        def get(self, _key: str):
            raise AssertionError("should not fall back when hash is populated")

    assert _load_manual_overrides(_HashRedis(), "shadow:manual:overrides") == {
        "gold_miner_catchup_long": "LIVE"
    }

    class _JsonRedis:
        def hgetall(self, _key: str):
            return {}

        def get(self, _key: str):
            return '{"evening_thin_dislocation_short": "off"}'

    assert _load_manual_overrides(_JsonRedis(), "shadow:manual:overrides") == {
        "evening_thin_dislocation_short": "OFF"
    }


def test_live_trap_evaluator_emits_tqbr_and_futures_traps(monkeypatch) -> None:
    from datetime import UTC, datetime

    from tinvest_signal_engine.services import phase6_audit, shadow_evaluator

    prev_bars = [
        {"instrument_id": inst, "o": 100.0, "h": 100.4, "l": 99.6, "c": 100.1, "v": 10, "sp": 4.0}
        for inst in ("SBER_TQBR", "SRH7_SPBFUT")
        for _ in range(12)
    ]
    # Bull trap candle: spikes above 100.4 to 101.2, closes back at 100.2 (<100.4) with long upper wick
    trap_bars = [
        {"instrument_id": "SBER_TQBR", "o": 100.3, "h": 101.2, "l": 100.1, "c": 100.2, "v": 25, "sp": 5.0},
        {"instrument_id": "SRH7_SPBFUT", "o": 100.3, "h": 101.2, "l": 100.1, "c": 100.2, "v": 25, "sp": 5.0},
    ]
    captured_sql: list[str] = []

    def _fake_query(sql: str):
        captured_sql.append(sql)
        return prev_bars + trap_bars

    monkeypatch.setattr(phase6_audit, "_clickhouse_config", lambda: ("http://ch", "signal_engine", "u", "p"))
    monkeypatch.setattr(phase6_audit, "_ch_query", _fake_query)

    rc = _MemRedis()
    ts = datetime(2026, 12, 16, 9, 0, tzinfo=UTC)  # Wed 12:00 MSK
    emitted = shadow_evaluator._evaluate_live_futures_traps(rc, ts=ts)
    assert captured_sql
    assert "SBER_TQBR" in captured_sql[0]
    assert "_SPBFUT" in captured_sql[0]
    types = {(e["signal_type"], e["ticker"]) for e in emitted}
    assert ("tqbr_bull_trap_short", "SBER") in types
    assert ("futures_bull_trap_short", "SRH7") in types


def test_refresh_pattern_stats_schedule_runs_every_30m() -> None:
    from tinvest_signal_engine.futures_orchestration_defs import (
        refresh_pattern_stats_schedule,
    )

    assert refresh_pattern_stats_schedule.cron_schedule == "10,40 * * * *"


def test_resolve_signal_win_rate_pct_universal_cascade() -> None:
    from tinvest_signal_engine.domain.pattern_adaptation import (
        resolve_signal_win_rate_pct,
    )

    regime_stats = {
        "confirmed_impulse_long": {
            "TREND": {"signal_type": "confirmed_impulse_long", "regime": "TREND", "n": 14, "win_rate_pct": 64.3, "net_avg_bps": 12.0, "median_minutes": 15.0, "dampened": False, "notional_multiplier": 1.0},
            "ALL": {"signal_type": "confirmed_impulse_long", "regime": "ALL", "n": 29, "win_rate_pct": 48.3, "net_avg_bps": 2.5, "median_minutes": 15.0, "dampened": False, "notional_multiplier": 1.0},
        },
        "volume_spike": {
            "ALL": {"signal_type": "volume_spike", "regime": "ALL", "n": 4, "win_rate_pct": 50.0, "net_avg_bps": 1.0, "median_minutes": 15.0, "dampened": False, "notional_multiplier": 1.0},
        },
    }
    stats_14d = {
        "price_jump": {"n": 8, "win_rate_pct": 47.8, "median_minutes": 15.0, "avg_bps": 3.1},
    }
    shadow_audit = {
        "detectors": [
            {"signal_type": "air_lobeta_sysup_eq_1100_fade_short", "n": 4, "net_win_rate_pct": 75.0},
        ]
    }

    assert resolve_signal_win_rate_pct(
        signal_type="confirmed_impulse_long",
        current_regime="TREND",
        regime_stats_payload=regime_stats,
        stats_14d_payload=stats_14d,
        shadow_audit_payload=shadow_audit,
    ) == 64.3
    assert resolve_signal_win_rate_pct(
        signal_type="price_jump",
        regime_stats_payload=regime_stats,
        stats_14d_payload=stats_14d,
        shadow_audit_payload=shadow_audit,
    ) == 47.8
    assert resolve_signal_win_rate_pct(
        signal_type="volume_spike",
        regime_stats_payload=regime_stats,
        stats_14d_payload=stats_14d,
        shadow_audit_payload=shadow_audit,
    ) == 50.0
    assert resolve_signal_win_rate_pct(
        signal_type="air_lobeta_sysup_eq_1100_fade_short",
        regime_stats_payload=regime_stats,
        stats_14d_payload=stats_14d,
        shadow_audit_payload=shadow_audit,
    ) == 75.0
    assert resolve_signal_win_rate_pct(signal_type="unknown_signal") is None
