"""Tests for Swing Pattern Lab domain, stores, service, scanner wiring, and admin API."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

import httpx
import pytest
from fastapi.testclient import TestClient

from tinvest_signal_engine.adapters.swing_lab_store import (
    ClickHouseSwingLabStore,
    RedisSwingLabStore,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    backtest_swing_bars,
    collect_swing_backtest_trades,
)
from tinvest_signal_engine.domain.shadow_autonomous_lifecycle import (
    DetectorRecalibrationRecord,
)
from tinvest_signal_engine.domain.signal_horizon import SwingCandidate
from tinvest_signal_engine.domain.swing_lifecycle import SwingOutcomeRecord
from tinvest_signal_engine.domain.swing_shadow_lab import (
    SwingLivePerformance,
    SwingShadowObservation,
    build_swing_policy_state,
    evaluate_autonomous_swing_cycle,
    evaluate_swing_detector,
    format_swing_rotation_alert_html,
    parse_swing_lab_key,
    swing_lab_key,
)
from tinvest_signal_engine.services import api as api_module
from tinvest_signal_engine.services.swing_lab_service import (
    evaluate_swing_shadow_forward_outcomes,
    load_swing_live_performance,
    resolve_effective_swing_approval,
    run_autonomous_swing_lifecycle_cycle,
)


class _FakePipe:
    def __init__(self, rc: _FakeRedis) -> None:
        self._rc = rc
        self._ops: list[tuple] = []

    def lpush(self, key: str, val: str) -> _FakePipe:
        self._ops.append(("lpush", key, val))
        return self

    def ltrim(self, key: str, s: int, e: int) -> _FakePipe:
        self._ops.append(("ltrim", key, s, e))
        return self

    def sadd(self, key: str, *vals: str) -> _FakePipe:
        self._ops.append(("sadd", key, *vals))
        return self

    def expire(self, key: str, ttl: int) -> _FakePipe:
        return self

    def execute(self) -> list[bool]:
        for op in self._ops:
            if op[0] == "lpush":
                self._rc.lists.setdefault(op[1], []).insert(0, op[2].encode("utf-8"))
            elif op[0] == "ltrim":
                self._rc.lists[op[1]] = self._rc.lists.get(op[1], [])[op[2] : op[3] + 1]
            elif op[0] == "sadd":
                s = self._rc.sets.setdefault(op[1], set())
                for v in op[2:]:
                    s.add(v.encode("utf-8"))
        self._ops.clear()
        return [True]


class _FakeRedis:
    def __init__(self) -> None:
        self.strings: dict[str, bytes] = {}
        self.hashes: dict[str, dict[bytes, bytes]] = {}
        self.lists: dict[str, list[bytes]] = {}
        self.sets: dict[str, set[bytes]] = {}

    def get(self, key: str) -> bytes | None:
        return self.strings.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> bool:
        self.strings[key] = value.encode("utf-8")
        return True

    def hget(self, key: str, field: str) -> bytes | None:
        return self.hashes.get(key, {}).get(field.encode("utf-8"))

    def hset(self, key: str, field: str, value: str) -> int:
        self.hashes.setdefault(key, {})[field.encode("utf-8")] = value.encode("utf-8")
        return 1

    def hdel(self, key: str, *fields: str) -> int:
        bucket = self.hashes.get(key, {})
        c = 0
        for f in fields:
            if bucket.pop(f.encode("utf-8"), None) is not None:
                c += 1
        return c

    def hgetall(self, key: str) -> dict[bytes, bytes]:
        return dict(self.hashes.get(key, {}))

    def lrange(self, key: str, s: int, e: int) -> list[bytes]:
        return self.lists.get(key, [])[s : e + 1]

    def sismember(self, key: str, val: str) -> bool:
        return val.encode("utf-8") in self.sets.get(key, set())

    def expire(self, key: str, ttl: int) -> bool:
        return True

    def pipeline(self) -> _FakePipe:
        return _FakePipe(self)


def _mk_obs(
    sig: str,
    cc: str,
    rets: list[float],
    *,
    tickers: list[str] | None = None,
    source: str = "swing_baseline_backtest",
) -> list[SwingShadowObservation]:
    out: list[SwingShadowObservation] = []
    base = datetime(2026, 6, 1, tzinfo=UTC)
    for i, r in enumerate(rets):
        tkr = tickers[i % len(tickers)] if tickers else f"T{i % 4}"
        out.append(
            SwingShadowObservation(
                signal_type=sig,
                class_code=cc,
                ticker=tkr,
                entry_date=(base + timedelta(days=i * 2)).strftime("%Y-%m-%d"),
                net_pct=r,
                win=r > 0.0,
                tp1_hit=r > 1.0,
                source=source,
            )
        )
    return out


def test_swing_lab_key_helpers() -> None:
    k = swing_lab_key("swing_vcp_breakout_short", "tqbr")
    assert k == "swing_vcp_breakout_short@TQBR"
    assert parse_swing_lab_key(k) == ("swing_vcp_breakout_short", "TQBR")
    assert parse_swing_lab_key("bare") == ("bare", "")


def test_evaluate_swing_detector_gates() -> None:
    # Promotes: n=16, balanced tickers, H1>0, H2>0, WR>52%, PF>1.25
    good_rets = [1.5, -0.8, 1.2, 0.9, -0.5, 1.4, 1.1, 0.8, 1.6, -0.7, 1.0, 1.3, -0.6, 1.2, 0.9, 1.1]
    v_good = evaluate_swing_detector("alpha_a@TQBR", _mk_obs("alpha_a", "TQBR", good_rets))
    assert v_good.gate_status == "AUTO_PROMOTED"
    assert v_good.wf_stable is True

    # Disables: n=16, avg net <= -0.25%
    bad_rets = [-1.2, -0.8, 0.3, -1.0, -0.6, -0.9, 0.2, -1.1, -0.5, -0.7, 0.1, -1.3, -0.6, -0.8, -0.9, 0.2]
    v_bad = evaluate_swing_detector("alpha_b@TQBR", _mk_obs("alpha_b", "TQBR", bad_rets))
    assert v_bad.gate_status == "DISABLE_NEGATIVE"

    # WF unstable (H1 positive, H2 negative, overall slightly positive)
    wf_rets = [2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, 2.0, -0.5, -0.5, -0.5, -0.5, -0.5, -0.5, -0.5, -0.5]
    v_wf = evaluate_swing_detector("alpha_c@TQBR", _mk_obs("alpha_c", "TQBR", wf_rets))
    assert v_wf.gate_status == "SHADOW"
    assert v_wf.wf_stable is False

    # Single ticker concentration > 50%
    conc_rets = [1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0, 1.0]
    conc_tkrs = ["ONE", "ONE", "ONE", "ONE", "ONE", "ONE", "ONE", "ONE", "ONE", "TWO", "THREE"]
    v_conc = evaluate_swing_detector(
        "alpha_d@TQBR", _mk_obs("alpha_d", "TQBR", conc_rets, tickers=conc_tkrs)
    )
    assert v_conc.gate_status == "SHADOW"
    assert v_conc.max_single_ticker_share > 0.50

    pol = build_swing_policy_state([v_good, v_bad, v_wf])
    assert pol["auto_promoted"] == ["alpha_a@TQBR"]
    assert pol["disabled"] == ["alpha_b@TQBR"]
    assert pol["shadow"] == ["alpha_c@TQBR"]


def test_autonomous_swing_cycle_bootstrap_promotion_drift_and_grace() -> None:
    now = datetime(2026, 12, 26, 20, 40, tzinfo=UTC)
    good_rets = [1.5, -0.5, 1.2, 0.9, -0.4, 1.4, 1.1, 0.8, 1.6, -0.5, 1.0, 1.3, -0.4, 1.2, 0.9, 1.1]
    v_good = evaluate_swing_detector("new_lab@TQBR", _mk_obs("new_lab", "TQBR", good_rets))

    # Bootstrap seeds baseline LIVE with is_bootstrap=True
    dec_boot = evaluate_autonomous_swing_cycle(
        prev_effective_modes=None,
        verdicts=[],
        baseline_live_keys=["base_a@TQBR"],
        now=now,
    )
    assert dec_boot.is_bootstrap is True
    assert dec_boot.effective_modes["base_a@TQBR"] == "LIVE"
    assert dec_boot.transitions == ()

    # Next cycle promotes new_lab and demotes manual LIVE on live drift (outside grace)
    dec = evaluate_autonomous_swing_cycle(
        prev_effective_modes={"base_a@TQBR": "LIVE", "new_lab@TQBR": "SHADOW", "manual_bad@TQBR": "LIVE", "manual_grace@TQBR": "LIVE"},
        verdicts=[v_good],
        baseline_live_keys=["base_a@TQBR"],
        manual_overrides={"manual_bad@TQBR": "LIVE", "manual_grace@TQBR": "LIVE"},
        live_perf_by_key={
            "manual_bad@TQBR": SwingLivePerformance("manual_bad@TQBR", n=9, win_rate_pct=33.3, avg_net_pct=-0.8),
            "manual_grace@TQBR": SwingLivePerformance("manual_grace@TQBR", n=9, win_rate_pct=33.3, avg_net_pct=-0.8),
        },
        recalibrations={
            "manual_grace@TQBR": DetectorRecalibrationRecord(
                "manual_grace@TQBR", now - timedelta(days=2), "admin", "tuned", "LIVE"
            ),
        },
        now=now,
    )
    assert dec.is_bootstrap is False
    assert dec.effective_modes["new_lab@TQBR"] == "LIVE"
    assert dec.effective_modes["manual_bad@TQBR"] == "SHADOW"
    assert "manual_bad@TQBR" in dec.manual_overrides_to_clear
    assert dec.effective_modes["manual_grace@TQBR"] == "LIVE"
    assert dec.effective_modes["base_a@TQBR"] == "LIVE"

    alert = format_swing_rotation_alert_html(dec.transitions)
    assert "SWING Lab: ротация сетапов" in alert
    assert "new_lab" in alert and "manual_bad" in alert


def test_collect_swing_backtest_trades_matches_backtest_swing_bars() -> None:
    base = datetime(2025, 1, 1, 10, 0, tzinfo=UTC)
    bars: list[DailyBar] = []
    px = 100.0
    for i in range(90):
        # Volatility squeeze then drift down/up
        rng = 0.6 if 20 <= i <= 35 else 2.0
        delta = -0.8 if i > 36 and i % 3 == 0 else (0.5 if i % 2 == 0 else -0.3)
        o = px
        c = max(50.0, px + delta)
        bars.append(DailyBar(base + timedelta(days=i), o, max(o, c) + rng, min(o, c) - rng, c, 1000.0 + i * 10))
        px = c
    data = {"TEST": tuple(bars)}
    trades = collect_swing_backtest_trades(data)
    summaries = backtest_swing_bars(data)
    by_type: dict[str, int] = {}
    for tr in trades:
        by_type[tr.signal_type] = by_type.get(tr.signal_type, 0) + 1
    assert {k: v.n_trades for k, v in summaries.items()} == by_type


def test_resolve_effective_swing_approval_and_forward_dedupe() -> None:
    rc = _FakeRedis()
    assert resolve_effective_swing_approval(rc) is None

    store = RedisSwingLabStore(rc)
    store.save_effective_modes(
        {
            "sig_a@TQBR": "LIVE",
            "sig_b@TQBR": "SHADOW",
            "sig_c@SPBFUT": "LIVE",
        }
    )
    resolved = resolve_effective_swing_approval(rc)
    assert resolved == {
        "TQBR": frozenset({"sig_a"}),
        "SPBFUT": frozenset({"sig_c"}),
        "SPBDMFUT": frozenset(),
        "TQOB": frozenset(),
        "TQCB": frozenset(),
    }

    # Forward outcome dedupe
    old_dt = datetime(2026, 12, 10, 10, 0, tzinfo=UTC)
    cand = SwingCandidate(
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="swing_vcp_breakout_short",
        direction="short",
        entry_low=99.5,
        entry_high=100.5,
        entry_mid=100.0,
        stop_price=103.0,
        tp1_price=97.0,
        tp2_price=94.0,
        daily_atr_pct=2.0,
        potential_pct=6.0,
        risk_reward=2.0,
        confluence_score=4,
        confluence_reasons_ru=("test",),
        carry_note_ru="",
        holding_window_ru="3-7 дн.",
        detected_at=old_dt,
    )
    from tinvest_signal_engine.adapters.redis_swing_store import RedisSwingStore

    sw_store = RedisSwingStore(rc)
    sw_store.record_shadow_event(cand.to_dict())
    fwd_bars = [
        DailyBar(old_dt + timedelta(days=i), 100.0, 101.0, 96.0 if i == 2 else 99.0, 97.0, 1000.0)
        for i in range(-10, 8)
    ]
    sw_store.save_cached_bars("SBER_TQBR", fwd_bars)

    inserted_rows: list[list] = []

    class _FakeCH:
        def insert_observations(self, rows):
            inserted_rows.append(list(rows))
            return len(rows)

        def load_observations(self, days=730):
            return ()

        def insert_transitions(self, trs):
            return len(trs)

    now = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    c1 = evaluate_swing_shadow_forward_outcomes(rc=rc, ch_store=_FakeCH(), now=now)
    c2 = evaluate_swing_shadow_forward_outcomes(rc=rc, ch_store=_FakeCH(), now=now)
    assert c1 == 1
    assert c2 == 0
    assert inserted_rows[0][0].source == "swing_live_shadow"


def test_load_swing_live_performance_and_lifecycle_cycle() -> None:
    rc = _FakeRedis()
    now = datetime(2026, 12, 26, 20, 40, tzinfo=UTC)
    rec = SwingOutcomeRecord(
        signal_id="s1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="swing_vcp_breakout_short",
        direction="short",
        entry_price=100.0,
        stop_price=103.0,
        tp1_price=97.0,
        tp2_price=94.0,
        potential_pct=6.0,
        confluence_score=4,
        opened_at=now - timedelta(days=3),
        status="TP2_HIT",
        tp1_hit=True,
        exit_price=94.0,
        realized_return_pct=4.5,
        mfe_pct=6.0,
        mae_pct=-0.5,
        holding_hours=72.0,
        closed_at=now,
        updated_at=now,
    )

    class _FakeOutcomeStore:
        def load_recent_outcomes(self, days=60, limit=2000):
            return (rec,)

    perf = load_swing_live_performance(outcome_store=_FakeOutcomeStore())
    assert perf["swing_vcp_breakout_short@TQBR"].n == 1
    assert perf["swing_vcp_breakout_short@TQBR"].avg_net_pct == 4.5

    class _FakeCH:
        def insert_observations(self, rows):
            return len(rows)

        def load_observations(self, days=730):
            return ()

        def insert_transitions(self, trs):
            return len(trs)

    sent: list[str] = []
    res = run_autonomous_swing_lifecycle_cycle(
        rc=rc,
        ch_store=_FakeCH(),
        outcome_store=_FakeOutcomeStore(),
        send_notifications=True,
        notify_fn=lambda txt: (sent.append(txt) or True),
        now=now,
    )
    assert res["baseline_seeded"] is True
    assert res["notification_sent"] is False
    assert sent == []
    assert resolve_effective_swing_approval(rc) is not None


def test_swing_lab_admin_endpoints_and_clickhouse_store(monkeypatch: pytest.MonkeyPatch) -> None:
    rc = _FakeRedis()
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
        assert client.get("/admin/api/swing-lab").status_code in {401, 403}
        r_get = client.get("/admin/api/swing-lab", headers=headers)
        assert r_get.status_code == 200
        assert isinstance(r_get.json()["verdicts"], list)

        r_bad = client.post("/admin/api/swing-lab/toggle", headers=headers, json={"key": "bad", "mode": "LIVE"})
        assert r_bad.status_code == 400

        r_on = client.post(
            "/admin/api/swing-lab/toggle",
            headers=headers,
            json={"key": "swing_lab_demo@TQBR", "mode": "LIVE", "reason": "manual check"},
        )
        assert r_on.status_code == 200
        assert RedisSwingLabStore(rc).load_manual_overrides()["swing_lab_demo@TQBR"] == "LIVE"
        assert "swing_lab_demo@TQBR" in RedisSwingLabStore(rc).load_recalibrations()

        r_auto = client.post(
            "/admin/api/swing-lab/toggle",
            headers=headers,
            json={"key": "swing_lab_demo@TQBR", "mode": "AUTO"},
        )
        assert r_auto.status_code == 200
        assert "swing_lab_demo@TQBR" not in RedisSwingLabStore(rc).load_manual_overrides()

    # ClickHouse store DDL & insert
    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch.local:8123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "signal_engine")
    monkeypatch.setenv("CLICKHOUSE_USERNAME", "u")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "p")
    sqls: list[str] = []

    def _fake_post(url: str, *, params, content: bytes, auth, timeout: float, trust_env: bool):
        sqls.append(content.decode("utf-8"))
        return httpx.Response(200, text="", request=httpx.Request("POST", url))

    ch = ClickHouseSwingLabStore(post_fn=_fake_post)
    assert ch.ensure_tables(force=True) is True
    assert ch.insert_observations(_mk_obs("demo", "TQBR", [1.0, -0.5])) == 2
    assert any("swing_shadow_observations" in s for s in sqls)
    assert any("swing_lab_transitions" in s for s in sqls)
    assert json.loads(sqls[-1].splitlines()[1])["source"] == "swing_baseline_backtest"
