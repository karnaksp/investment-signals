"""Tests for Phase 4: post-signal follow-up telemetry (+15m/+1h) and Cockpit detector toggle validation."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta

import pytest

from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
    RedisSignalLifecycleStore,
)
from tinvest_signal_engine.domain.detector_overrides_control import (
    validate_detector_toggle,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    SignalFollowupRecord,
    format_signal_followup_for_copilot,
    update_followup_telemetry,
)


class _MemRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    def get(self, key: str):
        return self.kv.get(key)

    def set(self, key: str, val: str, ex: int | None = None):
        del ex
        self.kv[key] = val
        return True

    def hset(self, name: str, key: str, val: str):
        self.hashes.setdefault(name, {})[key] = val

    def hgetall(self, name: str):
        return dict(self.hashes.get(name, {}))

    def hkeys(self, name: str):
        return list(self.hashes.get(name, {}).keys())

    def hdel(self, name: str, *keys: str):
        for k in keys:
            self.hashes.get(name, {}).pop(k, None)

    def expire(self, _key: str, _ttl: int):
        return True


def test_signal_followup_checkpoints_and_copilot_formatting() -> None:
    t0 = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    rec = SignalFollowupRecord(
        signal_id="sig-1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="bear_trap_long",
        direction="long",
        entry_price=270.0,
        chat_id="-1001",
        message_id=777,
        opened_at=t0,
        entry_regime="TREND",
    )
    rc = _MemRedis()
    store = RedisSignalLifecycleStore(rc)
    store.save_followup(rec)

    # +16m move up +0.5% (+50 bps) -> WORKED_OUT
    r1 = update_followup_telemetry(rec, current_price=271.35, now=t0 + timedelta(minutes=16))
    assert r1.ret_15m_bps == 50.0
    assert r1.ret_1h_bps is None
    assert r1.mfe_bps == 50.0
    assert r1.post_status == "WORKED_OUT"

    # +62m pullback to +0.2% (+20 bps) -> ret_1h recorded, MFE preserved
    r2 = update_followup_telemetry(r1, current_price=270.54, now=t0 + timedelta(minutes=62))
    assert r2.ret_1h_bps == 20.0
    assert r2.mfe_bps == 50.0
    store.save_followup(r2)

    loaded = store.load_followup_by_message("-1001", 777)
    assert loaded is not None
    txt = format_signal_followup_for_copilot(loaded)
    assert "SBER" in txt
    assert "отработал в плюс" in txt
    assert "+15 мин: +50.0 б.п." in txt
    assert "+1 час: +20.0 б.п." in txt


def test_detector_toggle_validation() -> None:
    cmd = validate_detector_toggle(detector_id="gold_miner_catchup_long", mode="live", scope="shadow", actor="owner")
    assert cmd.new_mode == "LIVE"
    assert cmd.scope == "shadow"

    with pytest.raises(ValueError, match="Invalid detector_id"):
        validate_detector_toggle(detector_id="../bad;id", mode="OFF")

    with pytest.raises(ValueError, match="Unsupported mode"):
        validate_detector_toggle(detector_id="good_id", mode="MAYBE")

    with pytest.raises(ValueError, match="Unsupported scope"):
        validate_detector_toggle(detector_id="good_id", mode="OFF", scope="kernel")
