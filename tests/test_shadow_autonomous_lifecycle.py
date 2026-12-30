"""Tests for autonomous Shadow Lab ↔ LIVE rotation, live-drift circuit breaker, recalibration, and delivery floors."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
import pytest

from tinvest_signal_engine.adapters.redis_shadow_lifecycle import (
    ClickHouseShadowLifecycleStore,
    RedisShadowLifecycleStore,
)
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.delivery_policy import DeliveryNotionalThresholds
from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
    DetectorRecalibrationRecord,
    LiveSignalPerformance,
    ShadowLifecycleTransition,
    evaluate_autonomous_shadow_cycle,
    format_recent_shadow_transitions_html,
    format_shadow_rotation_alert_html,
)
from tinvest_signal_engine.domain.shadow_evaluation import ShadowDetectorVerdict
from tinvest_signal_engine.services.phase6_audit import (
    run_autonomous_shadow_lifecycle_cycle,
)


class _FakePipe:
    def __init__(self, r: _FakeRedis) -> None:
        self._r = r
        self._ops: list[Any] = []

    def lpush(self, key: str, value: str) -> _FakePipe:
        self._ops.append(lambda: self._r.lpush(key, value))
        return self

    def ltrim(self, key: str, start: int, end: int) -> _FakePipe:
        self._ops.append(lambda: self._r.ltrim(key, start, end))
        return self

    def expire(self, key: str, seconds: int) -> _FakePipe:
        return self

    def execute(self) -> None:
        for fn in self._ops:
            fn()


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.lists: dict[str, list[str]] = {}

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.kv[key] = value
        self.hashes.pop(key, None)

    def hset(self, key: str, field: str, value: str) -> None:
        self.hashes.setdefault(key, {})[field] = value
        self.kv.pop(key, None)

    def hget(self, key: str, field: str) -> str | None:
        return self.hashes.get(key, {}).get(field)

    def hdel(self, key: str, field: str) -> None:
        self.hashes.get(key, {}).pop(field, None)

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def type(self, key: str) -> str:
        if key in self.hashes:
            return "hash"
        if key in self.kv:
            return "string"
        if key in self.lists:
            return "list"
        return "none"

    def lpush(self, key: str, value: str) -> None:
        self.lists.setdefault(key, []).insert(0, value)

    def ltrim(self, key: str, start: int, end: int) -> None:
        if key in self.lists:
            self.lists[key] = self.lists[key][start : end + 1]

    def lrange(self, key: str, start: int, end: int) -> list[str]:
        return self.lists.get(key, [])[start : end + 1]

    def expire(self, key: str, seconds: int) -> None:
        return None

    def pipeline(self) -> _FakePipe:
        return _FakePipe(self)


def _verdict(st: str, gate: str, *, n: int = 25, wr: float = 60.0, net_bps: float = 22.0) -> ShadowDetectorVerdict:
    return ShadowDetectorVerdict(
        signal_type=st,
        n=n,
        active_days=5,
        gross_avg_bps=net_bps + 8.0,
        net_avg_bps=net_bps,
        avg_cost_bps=8.0,
        gross_win_rate_pct=wr + 5.0,
        net_win_rate_pct=wr,
        max_single_day_share=0.3,
        gate_status=gate,
        reason_ru=f"test {gate} WR={wr:.0f}% net={net_bps:+.1f} (n={n})",
    )


def test_autonomous_cycle_bootstrap_and_transitions() -> None:
    now = datetime(2026, 12, 26, 20, 55, tzinfo=UTC)
    verdicts = [
        _verdict("pat_promo", "AUTO_PROMOTED", wr=64.0, net_bps=24.0),
        _verdict("pat_drop", "SHADOW", wr=46.0, net_bps=4.0),
        _verdict("pat_bad", "DISABLE_NEGATIVE", wr=32.0, net_bps=-14.0),
    ]
    new_policy = {
        "auto_promoted": ["pat_promo"],
        "shadow": ["pat_drop"],
        "disabled": ["pat_bad"],
    }

    # Bootstrap run records baseline silently without spam
    d_boot = evaluate_autonomous_shadow_cycle(
        prev_effective_modes={},
        new_policy=new_policy,
        verdicts=verdicts,
        now=now,
    )
    assert d_boot.is_bootstrap is True
    assert d_boot.transitions == ()
    assert d_boot.effective_modes["pat_promo"] == "LIVE"
    assert d_boot.effective_modes["pat_bad"] == "OFF"

    # Subsequent run emits PROMOTED_TO_LIVE, DEMOTED_TO_SHADOW, DISABLED_NEGATIVE
    prev = {"pat_promo": "SHADOW", "pat_drop": "LIVE", "pat_bad": "SHADOW"}
    dec = evaluate_autonomous_shadow_cycle(
        prev_effective_modes=prev,
        new_policy=new_policy,
        verdicts=verdicts,
        now=now,
    )
    assert dec.is_bootstrap is False
    actions = {t.signal_type: t.action for t in dec.transitions}
    assert actions == {
        "pat_promo": "PROMOTED_TO_LIVE",
        "pat_drop": "DEMOTED_TO_SHADOW",
        "pat_bad": "DISABLED_NEGATIVE",
    }

    msg = format_shadow_rotation_alert_html(
        dec.transitions,
        effective_modes=dec.effective_modes,
        audited_at_msk="26.12 23:55 МСК",
        label_fn=lambda s: f"Тест {s}",
    )
    assert "Добавлены в канал (LIVE)" in msg
    assert "Возвращены в Shadow" in msg
    assert "Отключены" in msg
    assert format_shadow_rotation_alert_html((), effective_modes={}, audited_at_msk="") == ""


def test_live_drift_circuit_breaker_and_recalibration_grace() -> None:
    now = datetime(2026, 12, 26, 20, 55, tzinfo=UTC)
    dec = evaluate_autonomous_shadow_cycle(
        prev_effective_modes={"manual_bad": "LIVE", "manual_small": "LIVE", "manual_recal": "LIVE"},
        new_policy={"auto_promoted": [], "shadow": ["manual_bad", "manual_small"], "disabled": ["manual_recal"]},
        verdicts=[_verdict("manual_recal", "DISABLE_NEGATIVE", wr=30.0, net_bps=-15.0)],
        manual_overrides={"manual_bad": "LIVE", "manual_small": "LIVE", "manual_recal": "LIVE"},
        live_perf_by_type={
            "manual_bad": LiveSignalPerformance("manual_bad", n=14, win_rate_pct=35.7, avg_bps=-11.2),
            "manual_small": LiveSignalPerformance("manual_small", n=6, win_rate_pct=16.7, avg_bps=-25.0),
        },
        recalibrations={
            "manual_recal": DetectorRecalibrationRecord(
                signal_type="manual_recal",
                recalibrated_at=now - timedelta(days=2),
                target_mode="LIVE",
            )
        },
        now=now,
    )
    # manual_bad demoted by live-drift circuit breaker and manual LIVE cleared
    assert dec.effective_modes["manual_bad"] == "SHADOW"
    assert "manual_bad" in dec.manual_overrides_to_clear
    tr = [t for t in dec.transitions if t.signal_type == "manual_bad"]
    assert len(tr) == 1 and tr[0].trigger_source == "live_drift_guard"

    # manual_small protected by n < 12
    assert dec.effective_modes["manual_small"] == "LIVE"
    assert "manual_small" not in dec.manual_overrides_to_clear

    # manual_recal protected by 7-day recalibration grace against stale audit DISABLE_NEGATIVE
    assert dec.effective_modes["manual_recal"] == "LIVE"
    assert "manual_recal" not in dec.manual_overrides_to_clear


def test_redis_and_clickhouse_shadow_lifecycle_stores(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    rc = _FakeRedis()
    store = RedisShadowLifecycleStore(rc)

    # Hash override demotion + JSON file sync
    rc.hset("shadow:manual:overrides", "sig_hash", "LIVE")
    rc.set("detector:manual:overrides", json.dumps({"sig_str": "LIVE", "keep_me": "SHADOW"}))
    f_sh = tmp_path / "shadow-manual-overrides.json"
    f_sh.write_text(json.dumps({"sig_hash": "LIVE"}), encoding="utf-8")

    assert store.demote_manual_live_override("sig_hash", runtime_health_dir=tmp_path) is True
    assert rc.hget("shadow:manual:overrides", "sig_hash") is None
    assert "sig_hash" not in json.loads(f_sh.read_text(encoding="utf-8"))

    assert store.demote_manual_live_override("sig_str", runtime_health_dir=tmp_path) is True
    det_after = json.loads(rc.get("detector:manual:overrides") or "{}")
    assert "sig_str" not in det_after and det_after["keep_me"] == "SHADOW"

    rec = DetectorRecalibrationRecord("sig_hash", datetime(2026, 12, 26, 10, 0, tzinfo=UTC), "admin", "recalibrated", "SHADOW")
    store.record_recalibration(rec)
    assert store.load_recalibrations()["sig_hash"].note == "recalibrated"

    tr = ShadowLifecycleTransition(
        signal_type="sig_hash",
        previous_mode="LIVE",
        new_mode="SHADOW",
        action="DEMOTED_TO_SHADOW",
        trigger_source="live_drift_guard",
        reason_ru="WR 30%",
        at_iso="2026-12-26T20:55:00+00:00",
        n=15,
        win_rate_pct=30.0,
        net_avg_bps=-12.0,
    )
    store.append_transitions((tr,))
    assert len(store.list_recent_transitions(limit=5)) == 1
    assert "Последние переводы" in format_recent_shadow_transitions_html(store.list_recent_transitions())

    # ClickHouse store DDL & insert
    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch.local:8123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "signal_engine")
    monkeypatch.setenv("CLICKHOUSE_USERNAME", "u")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "p")
    sqls: list[str] = []

    def _fake_post(url: str, *, params: Any, content: bytes, auth: Any, timeout: float, trust_env: bool) -> httpx.Response:
        sqls.append(content.decode("utf-8"))
        return httpx.Response(200, text="", request=httpx.Request("POST", url))

    ch = ClickHouseShadowLifecycleStore(post_fn=_fake_post)
    assert ch.ensure_table(force=True) is True
    assert ch.insert_transitions((tr,)) == 1
    assert any("shadow_lifecycle_transitions" in s for s in sqls)


def test_delivery_notional_floors_for_bridged_live_signals(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE", raising=False)
    monkeypatch.setenv("SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB", "100000000")
    thresholds = DeliveryNotionalThresholds(RuntimeSettings.from_env())

    # Hard 40M RUB floor across all promoted/bridged shadow signals (no sub-40M exceptions)
    for below in (51_066.0, 300_000.0, 1_000_000.0, 39_999_999.0):
        assert thresholds.allows("okx_moex_basis_jump_mr_short", {"window_notional": below}, class_code="SPBFUT", ticker="SOLUSDF") is False
        assert thresholds.allows("gap_id_ov10_fade_short", {"window_notional": below}, class_code="TQBR", ticker="SBER") is False

    assert thresholds.allows("okx_moex_basis_jump_mr_short", {"window_notional": 40_000_000.0}, class_code="SPBFUT", ticker="SOLUSDF") is True
    assert thresholds.allows("gap_id_ov10_fade_short", {"window_notional": 40_000_000.0}, class_code="TQBR", ticker="SBER") is True


def test_run_autonomous_shadow_lifecycle_cycle_end_to_end() -> None:
    rc = _FakeRedis()
    lc_store = RedisShadowLifecycleStore(rc)
    lc_store.save_effective_modes({"alpha_one": "SHADOW", "bad_manual": "LIVE"})
    rc.hset("shadow:manual:overrides", "bad_manual", "LIVE")

    sent_alerts: list[str] = []

    class _FakeCH:
        def insert_transitions(self, trs: Any) -> int:
            return len(trs)

    res = run_autonomous_shadow_lifecycle_cycle(
        rc=rc,
        ch_store=_FakeCH(),
        audit_fn=lambda **k: {
            "audited_at": "2026-12-26T20:55:00+00:00",
            "detectors": [_verdict("alpha_one", "AUTO_PROMOTED", wr=66.0, net_bps=28.0).to_dict()],
        },
        stats_fn=lambda **k: {
            "bad_manual": {"n": 15, "win_rate_pct": 33.3, "avg_bps": -14.0},
        },
        notify_fn=lambda html_txt: (sent_alerts.append(html_txt) or True),
        send_notifications=True,
    )
    assert res["notification_sent"] is True
    assert res["demoted_manual_live"] == ["bad_manual"]
    assert res["transitions_count"] == 2
    assert rc.hget("shadow:manual:overrides", "bad_manual") is None
    assert len(sent_alerts) == 1
    assert "Добавлены в канал (LIVE)" in sent_alerts[0]
    assert "Возвращены в Shadow" in sent_alerts[0]
    assert "+28.0 б.п." in sent_alerts[0]
    assert "n=15" in sent_alerts[0]
    assert "alpha_one" not in sent_alerts[0]
    assert "bad_manual" not in sent_alerts[0]

    # Re-running with no changes sends 0 notifications
    sent_alerts.clear()
    res2 = run_autonomous_shadow_lifecycle_cycle(
        rc=rc,
        ch_store=_FakeCH(),
        audit_fn=lambda **k: {
            "audited_at": "2026-12-26T20:56:00+00:00",
            "detectors": [_verdict("alpha_one", "AUTO_PROMOTED", wr=66.0, net_bps=28.0).to_dict()],
        },
        stats_fn=lambda **k: {},
        notify_fn=lambda html_txt: (sent_alerts.append(html_txt) or True),
        send_notifications=True,
    )
    assert res2["transitions_count"] == 0
    assert res2["notification_sent"] is False
    assert sent_alerts == []


def test_rotation_alert_humanizes_slugs_and_manual_override_reasons() -> None:
    transitions = (
        ShadowLifecycleTransition(
            signal_type="bpv_j_lo05_gdsv_1600_fade_short",
            previous_mode="SHADOW",
            new_mode="LIVE",
            action="PROMOTED_TO_LIVE",
            trigger_source="auto_audit",
            reason_ru="Накопление данных (17/20)",
            at_iso="2026-12-29T20:56:00+00:00",
            n=17,
        ),
        ShadowLifecycleTransition(
            signal_type="pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short",
            previous_mode="SHADOW",
            new_mode="LIVE",
            action="PROMOTED_TO_LIVE",
            trigger_source="manual_override",
            reason_ru="Включён вручную",
            at_iso="2026-12-29T20:56:00+00:00",
        ),
        ShadowLifecycleTransition(
            signal_type="clearing_trap_rebound_short",
            previous_mode="SHADOW",
            new_mode="OFF",
            action="DISABLED_NEGATIVE",
            trigger_source="auto_audit",
            reason_ru="Авто-отключён: net -19.7 б.п. после издержек (n=20)",
            at_iso="2026-12-29T20:56:00+00:00",
            n=20,
            net_avg_bps=-19.7,
        ),
    )
    msg = format_shadow_rotation_alert_html(
        transitions,
        effective_modes={"a": "LIVE", "b": "SHADOW", "c": "OFF"},
        audited_at_msk="29.12 23:56 МСК",
    )
    assert "bpv_j_lo05_gdsv_1600_fade_short" not in msg
    assert "pdfhv25lv25_rsj30_allb_sdn_eq_1500_resdn100_cont_short" not in msg
    assert "clearing_trap_rebound_short" not in msg
    assert "Включён вручную" in msg
    assert "Накопление данных" not in msg
    assert "золото/серебро" in msg
    assert "Ловушка у клиринга (шорт)" in msg
    assert "-19.7 б.п." in msg
    assert "n=20" in msg
    assert "\n\n• " in msg

    # Evaluate cycle tags manual LIVE overrides accurately when not AUTO_PROMOTED
    now = datetime(2026, 12, 29, 20, 56, tzinfo=UTC)
    dec = evaluate_autonomous_shadow_cycle(
        prev_effective_modes={"gap_sbn_fade_long": "SHADOW"},
        new_policy={"auto_promoted": [], "shadow": ["gap_sbn_fade_long"], "disabled": []},
        verdicts=[_verdict("gap_sbn_fade_long", "SHADOW", n=17, wr=58.0, net_bps=12.0)],
        manual_overrides={"gap_sbn_fade_long": "LIVE"},
        now=now,
    )
    assert len(dec.transitions) == 1
    assert dec.transitions[0].trigger_source == "manual_override"
    assert dec.transitions[0].reason_ru == "Включён вручную"
