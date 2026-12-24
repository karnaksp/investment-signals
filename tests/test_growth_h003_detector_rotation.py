"""Tests for H-003 detector rotation, quiet-hours guard, and Shadow/Live override consistency."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from typing import Any

from fastapi.testclient import TestClient

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.delivery_policy import (
    DELIVERY_DELIVERED,
    DELIVERY_SUPPRESSED,
    DeliveryPolicy,
)
from tinvest_signal_engine.domain.detector_overrides_control import (
    build_override_summary,
    merge_manual_overrides,
    normalize_override_map,
    parse_quiet_hour,
    parse_signal_type_csv,
    resolve_detector_effective_state,
)
from tinvest_signal_engine.domain.shadow_evaluation import (
    AUTO_PROMOTE_MIN_ACTIVE_DAYS,
    AUTO_PROMOTE_MIN_NET_AVG_BPS,
    AUTO_PROMOTE_MIN_SAMPLES,
    AUTO_PROMOTE_MIN_WIN_RATE_PCT,
    MAX_SINGLE_DAY_PNL_SHARE,
    is_quiet_hours_msk,
    shadow_promotion_criteria_dict,
)
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import api as api_module
from tinvest_signal_engine.services import shadow_evaluator


def _mk_signal(
    *,
    signal_id: str,
    signal_type: str,
    detected_at: datetime,
    ticker: str = "SBER",
    class_code: str = "TQBR",
    notional: float = 100_000_000.0,
) -> TriggerSignal:
    return TriggerSignal(
        signal_id=signal_id,
        detected_at=detected_at,
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="trade",
        signal_type=signal_type,
        severity=2,
        metric_value=30.0,
        baseline_value=10.0,
        z_score=4.5,
        window_seconds=300,
        summary=f"{signal_type} test",
        payload={"quality_score": 90, "window_notional": notional},
    )


class _FakeRedis:
    """In-memory Redis stub supporting both string and HASH override storage."""

    def __init__(self) -> None:
        self.strings: dict[str, str] = {}
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.lists: dict[str, list[str]] = {}
        self.expires: dict[str, int] = {}
        self.calls: list[tuple[Any, ...]] = []

    def get(self, key: str) -> bytes | None:
        if key in self.hashes:
            raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
        val = self.strings.get(key)
        return val.encode("utf-8") if val is not None else None

    def set(self, key: str, value: str, ex: int | None = None, *, nx: bool = False) -> bool:
        self.calls.append(("set", key, value))
        if nx and (key in self.strings or key in self.hashes):
            return False
        self.hashes.pop(key, None)
        self.strings[key] = value
        if ex is not None:
            self.expires[key] = ex
        return True

    def hset(self, key: str, field: str, value: str) -> int:
        self.calls.append(("hset", key, field, value))
        if key in self.strings:
            raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
        bucket = self.hashes.setdefault(key, {})
        raw_k = field.encode("utf-8")
        is_new = raw_k not in bucket
        bucket[raw_k] = value.encode("utf-8")
        return 1 if is_new else 0

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        if key in self.strings:
            raise RuntimeError("WRONGTYPE Operation against a key holding the wrong kind of value")
        return dict(self.hashes.get(key) or {})

    def hdel(self, key: str, field: str) -> int:
        self.calls.append(("hdel", key, field))
        bucket = self.hashes.get(key) or {}
        raw_k = field.encode("utf-8")
        if raw_k in bucket:
            del bucket[raw_k]
            return 1
        return 0

    def type(self, key: str) -> bytes:
        if key in self.hashes:
            return b"hash"
        if key in self.strings:
            return b"string"
        if key in self.lists:
            return b"list"
        return b"none"

    def lrange(self, key: str, start: int, end: int) -> list[bytes]:
        items = self.lists.get(key) or []
        slice_end = None if end == -1 else end + 1
        return [x.encode("utf-8") for x in items[start:slice_end]]

    def lpush(self, key: str, value: str) -> int:
        bucket = self.lists.setdefault(key, [])
        bucket.insert(0, value)
        return len(bucket)

    def ltrim(self, key: str, start: int, end: int) -> bool:
        bucket = self.lists.get(key) or []
        self.lists[key] = bucket[start : end + 1]
        return True

    def expire(self, key: str, seconds: int) -> bool:
        self.expires[key] = seconds
        return True

    def pipeline(self) -> _FakePipeline:
        return _FakePipeline(self)


class _FakePipeline:
    def __init__(self, parent: _FakeRedis) -> None:
        self._parent = parent
        self._ops: list[tuple[Any, ...]] = []

    def lpush(self, key: str, value: str) -> None:
        self._ops.append(("lpush", key, value))

    def ltrim(self, key: str, start: int, end: int) -> None:
        self._ops.append(("ltrim", key, start, end))

    def expire(self, key: str, seconds: int) -> None:
        self._ops.append(("expire", key, seconds))

    def execute(self) -> list[Any]:
        out: list[Any] = []
        for op in self._ops:
            if op[0] == "lpush":
                out.append(self._parent.lpush(op[1], op[2]))
            elif op[0] == "ltrim":
                out.append(self._parent.ltrim(op[1], op[2], op[3]))
            elif op[0] == "expire":
                out.append(self._parent.expire(op[1], op[2]))
        return out


def test_override_normalization_merge_and_csv_parsers() -> None:
    norm = normalize_override_map({b" det_a ": b"shadow", "det_b": "INVALID", "": "LIVE"})
    assert norm == {"det_a": "SHADOW"}

    merged = merge_manual_overrides(
        {"a": "LIVE", "b": "SHADOW", "c": "LIVE"},
        {"a": "SHADOW", "b": "OFF", "d": "LIVE"},
    )
    # Restrictive mode wins: OFF > SHADOW > LIVE
    assert merged == {"a": "SHADOW", "b": "OFF", "c": "LIVE", "d": "LIVE"}

    assert parse_signal_type_csv(" confirmed_impulse_short, , bad!id, global_crypto_lead_lag_short ") == frozenset(
        {"confirmed_impulse_short", "global_crypto_lead_lag_short"}
    )
    assert parse_quiet_hour("7", 0) == 7
    assert parse_quiet_hour("24", 7) == 7
    assert parse_quiet_hour("abc", 7) == 7
    assert parse_quiet_hour(None, 7) == 7


def test_quiet_hours_msk_and_promotion_criteria_source_of_truth() -> None:
    # 00:00..06:59 MSK
    assert is_quiet_hours_msk(datetime(2026, 12, 23, 21, 0, tzinfo=UTC)) is True  # 00:00 MSK
    assert is_quiet_hours_msk(datetime(2026, 12, 24, 3, 59, 59, tzinfo=UTC)) is True  # 06:59:59 MSK
    assert is_quiet_hours_msk(datetime(2026, 12, 24, 4, 0, tzinfo=UTC)) is False  # 07:00 MSK
    assert is_quiet_hours_msk(datetime(2026, 12, 23, 20, 59, 59, tzinfo=UTC)) is False  # 23:59:59 MSK
    # Naive datetime treated as UTC
    assert is_quiet_hours_msk(datetime(2026, 12, 24, 0, 30)) is True  # noqa: DTZ001
    # Wrap-around window 23:00..07:00 MSK
    assert is_quiet_hours_msk(datetime(2026, 12, 23, 20, 30, tzinfo=UTC), start_hour_msk=23, end_hour_msk=7) is True
    assert is_quiet_hours_msk(datetime(2026, 12, 23, 19, 30, tzinfo=UTC), start_hour_msk=23, end_hour_msk=7) is False
    # Disabled when start == end
    assert is_quiet_hours_msk(datetime(2026, 12, 24, 0, 0, tzinfo=UTC), start_hour_msk=0, end_hour_msk=0) is False

    crit = shadow_promotion_criteria_dict()
    assert crit["auto_promote_min_samples"] == AUTO_PROMOTE_MIN_SAMPLES == 20
    assert crit["auto_promote_min_net_avg_bps"] == AUTO_PROMOTE_MIN_NET_AVG_BPS == 15.0
    assert crit["auto_promote_min_win_rate_pct"] == AUTO_PROMOTE_MIN_WIN_RATE_PCT == 52.0
    assert crit["auto_promote_min_active_days"] == AUTO_PROMOTE_MIN_ACTIVE_DAYS == 3
    assert crit["max_single_day_pnl_share"] == MAX_SINGLE_DAY_PNL_SHARE == 0.60


def test_resolve_detector_effective_state_and_override_summary() -> None:
    # Live table row with shadow manual override MUST resolve to SHADOW
    eve = resolve_detector_effective_state(
        "evening_thin_dislocation_short",
        policy_state={"auto_promoted": ["evening_thin_dislocation_short"]},
        shadow_overrides={"evening_thin_dislocation_short": "SHADOW"},
        live_overrides={},
        default_mode="LIVE",
    )
    assert eve.effective_mode == "SHADOW"
    assert eve.manual_override == "SHADOW"
    assert eve.override_source == "shadow"
    assert eve.is_manual is True

    # Config force-shadow keeps confirmed_impulse_short in SHADOW without touching long
    ci_short = resolve_detector_effective_state(
        "confirmed_impulse_short",
        default_mode="LIVE",
        config_shadow_types={"confirmed_impulse_short"},
    )
    ci_long = resolve_detector_effective_state(
        "confirmed_impulse_long",
        default_mode="LIVE",
        config_shadow_types={"confirmed_impulse_short"},
    )
    assert ci_short.effective_mode == "SHADOW"
    assert ci_short.override_source == "config"
    assert ci_long.effective_mode == "LIVE"
    assert ci_long.override_source is None

    # Config promote promotes candidate ONLY if not auto-disabled on net metrics
    gc_ok = resolve_detector_effective_state(
        "global_crypto_lead_lag_short",
        policy_state={"auto_promoted": [], "disabled": []},
        default_mode="SHADOW",
        config_promote_shadow_types={"global_crypto_lead_lag_short"},
    )
    assert gc_ok.effective_mode == "LIVE"
    assert gc_ok.reason_code == "shadow_config_promoted_live"

    gc_disabled = resolve_detector_effective_state(
        "global_crypto_lead_lag_short",
        policy_state={"auto_promoted": [], "disabled": ["global_crypto_lead_lag_short"]},
        default_mode="SHADOW",
        config_promote_shadow_types={"global_crypto_lead_lag_short"},
    )
    assert gc_disabled.effective_mode == "OFF"
    assert gc_disabled.reason_code == "shadow_policy_disabled"

    # Override summary explains count mismatch (8 total vs 1 visible)
    sh_ov = {
        "evening_thin_dislocation_short": "SHADOW",
        "legacy_a": "OFF",
        "legacy_b": "SHADOW",
        "legacy_c": "SHADOW",
        "legacy_d": "OFF",
    }
    lv_ov = {
        "legacy_d": "LIVE",  # conflict with shadow OFF
        "legacy_e": "SHADOW",
        "legacy_f": "OFF",
        "legacy_g": "SHADOW",
    }
    summary = build_override_summary(
        sh_ov,
        lv_ov,
        visible_detector_ids={"evening_thin_dislocation_short", "global_crypto_lead_lag_short"},
    )
    assert summary["total_unique_overrides"] == 8
    assert summary["visible_manual_count"] == 1
    assert len(summary["unmatched_override_ids"]) == 7
    assert summary["conflict_ids"] == ["legacy_d"]
    assert summary["merged"]["legacy_d"] == "OFF"


def test_delivery_policy_h003_rotation_keeps_impulse_long_and_guards_quiet_hours(monkeypatch) -> None:
    monkeypatch.setenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", "conf/delivery-notional-policy.json")
    monkeypatch.setenv("SIGNAL_DELIVERY_FORCE_SHADOW_TYPES", "confirmed_impulse_short")
    monkeypatch.setenv("SIGNAL_DELIVERY_PROMOTE_SHADOW_TYPES", "global_crypto_lead_lag_short")
    monkeypatch.setenv("SIGNAL_DELIVERY_QUIET_HOURS_BLOCKED_TYPES", "global_crypto_lead_lag_short")
    monkeypatch.setenv("SIGNAL_DELIVERY_QUIET_HOURS_MSK_START", "0")
    monkeypatch.setenv("SIGNAL_DELIVERY_QUIET_HOURS_MSK_END", "7")

    settings = RuntimeSettings.from_env(service_name="delivery_worker")
    policy = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({"auto_promoted": [], "disabled": []}, {}),
    )
    day_ts = datetime(2026, 12, 24, 9, 0, tzinfo=UTC)  # 12:00 MSK
    night_ts = datetime(2026, 12, 24, 0, 15, tzinfo=UTC)  # 03:15 MSK

    # confirmed_impulse_short -> SHADOW; confirmed_impulse_long -> DELIVERED
    s_short = policy.apply(_mk_signal(signal_id="i-s", signal_type="confirmed_impulse_short", detected_at=day_ts))
    assert s_short.payload["delivery_status"] == DELIVERY_SUPPRESSED
    assert s_short.payload["delivery_reason"] == "config_shadow_override"

    s_long = policy.apply(_mk_signal(signal_id="i-l", signal_type="confirmed_impulse_long", detected_at=day_ts))
    assert s_long.payload["delivery_status"] == DELIVERY_DELIVERED

    # global_crypto_lead_lag_short blocked during 00-07 MSK, delivered at 12:00 MSK (and quiet block does not burn cooldown)
    gc_night = policy.apply(
        _mk_signal(
            signal_id="gc-n",
            signal_type="global_crypto_lead_lag_short",
            detected_at=night_ts,
            ticker="BTCUSDperpA",
            class_code="SPBDMFUT",
            notional=100_000_000.0,
        )
    )
    assert gc_night.payload["delivery_status"] == DELIVERY_SUPPRESSED
    assert gc_night.payload["delivery_reason"] == "quiet_hours_msk_blocked"

    gc_day = policy.apply(
        _mk_signal(
            signal_id="gc-d",
            signal_type="global_crypto_lead_lag_short",
            detected_at=day_ts,
            ticker="BTCUSDperpA",
            class_code="SPBDMFUT",
            notional=100_000_000.0,
        )
    )
    assert gc_day.payload["delivery_status"] == DELIVERY_DELIVERED
    assert gc_day.payload["delivery_reason"] == "shadow_config_promoted_live"

    # Auto-disable (negative net metrics) STILL blocks config promotion
    policy_disabled = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({"auto_promoted": [], "disabled": ["global_crypto_lead_lag_short"]}, {}),
    )
    gc_blocked = policy_disabled.apply(
        _mk_signal(
            signal_id="gc-b",
            signal_type="global_crypto_lead_lag_short",
            detected_at=day_ts,
            ticker="BTCUSDperpA",
            class_code="SPBDMFUT",
            notional=500_000.0,
        )
    )
    assert gc_blocked.payload["delivery_status"] == DELIVERY_SUPPRESSED
    assert gc_blocked.payload["delivery_reason"] == "shadow_policy_not_promoted"

    # Manual Cockpit LIVE override reverses force-shadow without restart
    policy_rollback = DeliveryPolicy(
        settings,
        shadow_policy_provider=lambda: ({}, {"confirmed_impulse_short": "LIVE"}),
    )
    s_short_live = policy_rollback.apply(
        _mk_signal(signal_id="i-s-rb", signal_type="confirmed_impulse_short", detected_at=day_ts)
    )
    assert s_short_live.payload["delivery_status"] == DELIVERY_DELIVERED


def test_delivery_sender_and_shadow_evaluator_merge_hash_and_json_overrides(monkeypatch) -> None:
    rc = _FakeRedis()
    rc.hashes["shadow:manual:overrides"] = {b"evening_thin_dislocation_short": b"SHADOW"}
    rc.strings["detector:manual:overrides"] = json.dumps({"confirmed_impulse_short": "OFF"})

    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: rc)
    sender = object.__new__(ConfiguredDeliverySender)
    assert sender._is_detector_muted_in_cockpit("evening_thin_dislocation_short") is True  # noqa: SLF001
    assert sender._is_detector_muted_in_cockpit("confirmed_impulse_short") is True  # noqa: SLF001
    assert sender._is_detector_muted_in_cockpit("confirmed_impulse_long") is False  # noqa: SLF001

    merged = shadow_evaluator._load_merged_manual_overrides(rc)  # noqa: SLF001
    assert merged == {
        "evening_thin_dislocation_short": "SHADOW",
        "confirmed_impulse_short": "OFF",
    }

    monkeypatch.setenv("SIGNAL_DELIVERY_PROMOTE_SHADOW_TYPES", "global_crypto_lead_lag_short")
    monkeypatch.setenv("SIGNAL_DELIVERY_FORCE_SHADOW_TYPES", "confirmed_impulse_short")
    saved_events: list[dict[str, object]] = []
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.clickhouse_shadow_store.ClickHouseShadowStore.insert_live_events",
        lambda _self, batch: saved_events.extend(batch) or len(batch),
    )
    count = shadow_evaluator._persist_shadow_triggers(  # noqa: SLF001
        rc,
        [
            {
                "at": "2026-12-24T09:00:00+00:00",
                "signal_type": "global_crypto_lead_lag_short",
                "ticker": "BTCUSDperpA",
                "entry_price": 90000.0,
                "detail": "test",
            },
            {
                "at": "2026-12-24T09:00:00+00:00",
                "signal_type": "evening_thin_dislocation_short",
                "ticker": "SBER",
                "entry_price": 270.0,
                "detail": "test",
            },
        ],
        policy_state={"auto_promoted": [], "disabled": []},
        manual_overrides=merged,
    )
    assert count == 2
    modes = {e["signal_type"]: e["effective_mode"] for e in saved_events}
    assert modes["global_crypto_lead_lag_short"] == "LIVE"
    assert modes["evening_thin_dislocation_short"] == "SHADOW"


def test_admin_shadow_lab_consistency_and_toggle_deduplicates_scopes(monkeypatch) -> None:
    rc = _FakeRedis()
    rc.hashes["shadow:manual:overrides"] = {
        b"evening_thin_dislocation_short": b"SHADOW",
        b"legacy_shadow_only": b"SHADOW",
    }
    rc.strings["detector:manual:overrides"] = json.dumps({"legacy_live_only": "OFF"})
    rc.strings["shadow:policy:state"] = json.dumps({"auto_promoted": [], "disabled": []})
    rc.strings["shadow:audit:latest"] = json.dumps(
        {
            "window_days": 21,
            "audited_at": "2026-12-23T18:00:00+00:00",
            "detectors": [
                {
                    "signal_type": "global_crypto_lead_lag_short",
                    "n": 35,
                    "net_win_rate_pct": 65.7,
                    "net_avg_bps": 20.81,
                    "gate_status": "SHADOW",
                },
                {
                    "signal_type": "evening_thin_dislocation_short",
                    "n": 25,
                    "net_win_rate_pct": 45.0,
                    "net_avg_bps": -1.2,
                    "gate_status": "SHADOW",
                },
            ],
            "live_detectors_14d": [
                {
                    "signal_type": "evening_thin_dislocation_short",
                    "delivered": 21,
                    "win_rate_pct": 9.5,
                    "avg_bps": -29.88,
                },
                {
                    "signal_type": "confirmed_impulse_short",
                    "delivered": 28,
                    "win_rate_pct": 29.6,
                    "avg_bps": -7.97,
                },
                {
                    "signal_type": "confirmed_impulse_long",
                    "delivered": 27,
                    "win_rate_pct": 55.6,
                    "avg_bps": 20.72,
                },
            ],
        }
    )

    from unittest.mock import MagicMock

    mock_store = MagicMock()
    mock_store.ping.return_value = True
    mock_store.close = MagicMock()
    monkeypatch.setattr(
        api_module,
        "create_postgres_signal_store_with_retry",
        lambda *_args, **_kwargs: mock_store,
    )
    monkeypatch.setenv("ADMIN_API_RATE_LIMIT_PER_MINUTE", "0")
    monkeypatch.setenv("ADMIN_API_TOKEN", "test-token")
    monkeypatch.setenv("SIGNAL_DELIVERY_FORCE_SHADOW_TYPES", "confirmed_impulse_short")
    monkeypatch.setenv("SIGNAL_DELIVERY_PROMOTE_SHADOW_TYPES", "global_crypto_lead_lag_short")
    monkeypatch.setenv("SIGNAL_DELIVERY_QUIET_HOURS_BLOCKED_TYPES", "global_crypto_lead_lag_short")
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: rc)

    app = api_module.create_app()
    headers = {"X-Admin-Token": "test-token"}
    with TestClient(app) as client:
        resp = client.get("/admin/api/shadow-lab", headers=headers)
        assert resp.status_code == 200
        body = resp.json()

        shadow_by_id = {d["signal_type"]: d for d in body["detectors"]}
        live_by_id = {d["signal_type"]: d for d in body["live_detectors_14d"]}

        # Consistency fix: BOTH tables show SHADOW (manual: shadow)
        assert shadow_by_id["evening_thin_dislocation_short"]["effective_mode"] == "SHADOW"
        assert shadow_by_id["evening_thin_dislocation_short"]["override_source"] == "shadow"
        assert live_by_id["evening_thin_dislocation_short"]["effective_mode"] == "SHADOW"
        assert live_by_id["evening_thin_dislocation_short"]["is_manual"] is True
        assert live_by_id["evening_thin_dislocation_short"]["override_source"] == "shadow"

        # Rotation state reflected consistently
        assert live_by_id["confirmed_impulse_short"]["effective_mode"] == "SHADOW"
        assert live_by_id["confirmed_impulse_short"]["override_source"] == "config"
        assert live_by_id["confirmed_impulse_long"]["effective_mode"] == "LIVE"
        assert shadow_by_id["global_crypto_lead_lag_short"]["effective_mode"] == "LIVE"
        assert shadow_by_id["global_crypto_lead_lag_short"]["quiet_hours_guarded"] is True

        # Real promotion criteria and override summary exposed
        assert body["promotion_criteria"]["auto_promote_min_net_avg_bps"] == 15.0
        assert body["override_summary"]["total_unique_overrides"] == 3
        assert body["override_summary"]["visible_manual_count"] == 1
        assert body["override_summary"]["unmatched_override_ids"] == ["legacy_live_only", "legacy_shadow_only"]
        assert body["override_summary"]["audit_log_count"] == 0

        # Toggling evening_thin_dislocation_short in live scope removes stale hash entry from shadow scope
        t_resp = client.post(
            "/admin/api/detectors/toggle",
            headers=headers,
            json={"detector_id": "evening_thin_dislocation_short", "mode": "LIVE", "scope": "live"},
        )
        assert t_resp.status_code == 200
        assert t_resp.json()["entry"]["old_mode"] == "SHADOW"
    assert shadow_evaluator._load_manual_overrides(rc, "shadow:manual:overrides") == {"legacy_shadow_only": "SHADOW"}  # noqa: SLF001
    assert shadow_evaluator._load_manual_overrides(rc, "detector:manual:overrides") == {  # noqa: SLF001
        "legacy_live_only": "OFF",
        "evening_thin_dislocation_short": "LIVE",
    }


def test_admin_toggle_detector_preserves_redis_hash_keys(monkeypatch) -> None:
    rc = _FakeRedis()
    rc.hashes["shadow:manual:overrides"] = {
        b"evening_thin_dislocation_short": b"SHADOW",
        b"legacy_shadow_only": b"SHADOW",
    }
    rc.hashes["detector:manual:overrides"] = {
        b"legacy_live_only": b"OFF",
    }

    from unittest.mock import MagicMock

    mock_store = MagicMock()
    mock_store.ping.return_value = True
    mock_store.close = MagicMock()
    monkeypatch.setattr(
        api_module,
        "create_postgres_signal_store_with_retry",
        lambda *_args, **_kwargs: mock_store,
    )
    monkeypatch.setenv("ADMIN_API_RATE_LIMIT_PER_MINUTE", "0")
    monkeypatch.setenv("ADMIN_API_TOKEN", "test-token")
    monkeypatch.setattr("tinvest_signal_engine.services.market_pulse.build_redis_client", lambda: rc)

    app = api_module.create_app()
    headers = {"X-Admin-Token": "test-token"}
    with TestClient(app) as client:
        resp_live = client.post(
            "/admin/api/detectors/toggle",
            headers=headers,
            json={"detector_id": "evening_thin_dislocation_short", "mode": "LIVE", "scope": "live"},
        )
        assert resp_live.status_code == 200
        assert resp_live.json()["entry"]["old_mode"] == "SHADOW"
        assert resp_live.json()["entry"]["new_mode"] == "LIVE"

        assert ("hset", "detector:manual:overrides", "evening_thin_dislocation_short", "LIVE") in rc.calls
        assert ("hdel", "shadow:manual:overrides", "evening_thin_dislocation_short") in rc.calls
        assert not any(call[0] == "set" for call in rc.calls)
        assert "detector:manual:overrides" not in rc.strings
        assert "shadow:manual:overrides" not in rc.strings
        assert rc.hashes["detector:manual:overrides"] == {
            b"legacy_live_only": b"OFF",
            b"evening_thin_dislocation_short": b"LIVE",
        }
        assert rc.hashes["shadow:manual:overrides"] == {
            b"legacy_shadow_only": b"SHADOW",
        }

        rc.calls.clear()
        resp_shadow = client.post(
            "/admin/api/detectors/toggle",
            headers=headers,
            json={"detector_id": "evening_thin_dislocation_short", "mode": "SHADOW", "scope": "shadow"},
        )
        assert resp_shadow.status_code == 200
        assert resp_shadow.json()["entry"]["old_mode"] == "LIVE"
        assert resp_shadow.json()["entry"]["new_mode"] == "SHADOW"

        assert ("hset", "shadow:manual:overrides", "evening_thin_dislocation_short", "SHADOW") in rc.calls
        assert ("hdel", "detector:manual:overrides", "evening_thin_dislocation_short") in rc.calls
        assert not any(call[0] == "set" for call in rc.calls)
        assert rc.hashes["shadow:manual:overrides"] == {
            b"legacy_shadow_only": b"SHADOW",
            b"evening_thin_dislocation_short": b"SHADOW",
        }
        assert rc.hashes["detector:manual:overrides"] == {
            b"legacy_live_only": b"OFF",
        }
