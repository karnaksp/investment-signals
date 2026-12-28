from __future__ import annotations

from datetime import UTC, datetime, timedelta
from unittest.mock import MagicMock

from fastapi.testclient import TestClient

from tinvest_signal_engine.domain.indicators import bond_lab_patterns
from tinvest_signal_engine.domain.indicators.bond_lab_patterns import (
    BondDailyBar,
    detect_bond_lab_candidates,
    simulate_bond_swing_trade,
)
from tinvest_signal_engine.domain.signal_horizon import (
    SWING_SIGNAL_LABELS_RU,
    SWING_SIGNAL_TYPES,
    SwingCandidate,
)
from tinvest_signal_engine.domain.swing_shadow_lab import (
    SWING_LAB_CLASSES,
    SwingShadowObservation,
    evaluate_swing_detector,
)
from tinvest_signal_engine.services import api as api_module
from tinvest_signal_engine.services.bond_scanner_service import (
    run_bond_swing_scan_once,
)
from tinvest_signal_engine.services.swing_scanner_service import _send_swing_alert


def _bond_candidate(
    *,
    ticker: str = "SU26248RMFS3",
    instrument_id: str = "SU26248RMFS3_TQOB",
    signal_type: str = "bond_demo_long",
    direction: str = "long",
    entry: float = 76.0,
    stop: float = 74.0,
    tp1: float = 78.0,
    tp2: float = 80.0,
) -> SwingCandidate:
    return SwingCandidate(
        ticker=ticker,
        instrument_id=instrument_id,
        signal_type=signal_type,
        direction=direction,
        entry_low=entry - 0.1,
        entry_high=entry + 0.1,
        entry_mid=entry,
        stop_price=stop,
        tp1_price=tp1,
        tp2_price=tp2,
        daily_atr_pct=0.8,
        potential_pct=((tp2 - entry) / entry) * 100.0,
        risk_reward=2.0,
        confluence_score=4,
        confluence_reasons_ru=("Тестовый сетап",),
        carry_note_ru="Без маржинального плеча; купон начисляется ежедневно (НКД).",
        holding_window_ru="5–20 дн.",
        detected_at=datetime(2026, 12, 1, 9, 0, tzinfo=UTC),
    )


def test_bond_daily_bar_converts_to_daily_bar() -> None:
    ts = datetime(2026, 12, 1, tzinfo=UTC)
    b = BondDailyBar(
        ts=ts,
        open=76.0,
        high=76.8,
        low=75.7,
        close=76.5,
        volume=1000.0,
        value_rub=76_500_000.0,
        yield_close=17.4,
        duration_days=2100.0,
        coupon_pct=12.25,
        days_to_maturity=4000,
    )
    d = b.to_daily_bar()
    assert (d.ts, d.open, d.high, d.low, d.close, d.volume) == (
        ts,
        76.0,
        76.8,
        75.7,
        76.5,
        1000.0,
    )


def test_simulate_bond_swing_trade_stop_priority_and_coupon_accrual() -> None:
    cand = _bond_candidate(entry=100.0, stop=98.0, tp1=102.0, tp2=104.0)
    # Same bar hits BOTH stop (97.5 <= 98.0) and TP2 (105.0 >= 104.0): stop wins!
    ambiguous = [
        BondDailyBar(
            ts=cand.detected_at + timedelta(days=10),
            open=100.0,
            high=105.0,
            low=97.5,
            close=103.0,
            volume=500.0,
        )
    ]
    net_pct, tp1_hit, mfe_pct = simulate_bond_swing_trade(
        cand, ambiguous, fee_bps=15.0, coupon_pct=18.25
    )
    assert tp1_hit is False
    assert mfe_pct == 5.0
    # -2.0% price + 0.5% coupon (18.25% * 10 / 365) - 0.15% fee = -1.65%
    assert abs(net_pct - (-1.65)) < 1e-6

    # TP1 hit -> stop moves to breakeven (entry), then TP2 hit on day 10
    win_bars = [
        BondDailyBar(
            ts=cand.detected_at + timedelta(days=3),
            open=100.2,
            high=102.5,
            low=99.5,
            close=102.0,
            volume=500.0,
        ),
        BondDailyBar(
            ts=cand.detected_at + timedelta(days=10),
            open=102.0,
            high=104.5,
            low=101.0,
            close=104.0,
            volume=500.0,
        ),
    ]
    net_win, tp1_win, _ = simulate_bond_swing_trade(
        cand, win_bars, fee_bps=15.0, coupon_pct=18.25
    )
    assert tp1_win is True
    assert abs(net_win - (4.0 + 0.5 - 0.15)) < 1e-6


def test_detect_bond_lab_candidates_enforces_long_only(monkeypatch) -> None:
    def _long_det(*_args, **_kwargs):
        return _bond_candidate(signal_type="bond_test_long", direction="long")

    def _short_det(*_args, **_kwargs):
        return _bond_candidate(signal_type="bond_test_short", direction="short")

    monkeypatch.setattr(bond_lab_patterns, "BOND_LAB_DETECTORS", (_long_det, _short_det))
    bar = BondDailyBar(
        ts=datetime(2026, 12, 1, tzinfo=UTC),
        open=76.0,
        high=76.5,
        low=75.8,
        close=76.2,
        volume=100.0,
    )
    cands = detect_bond_lab_candidates("SU26248RMFS3", "SU26248RMFS3_TQOB", (bar,))
    assert [c.signal_type for c in cands] == ["bond_test_long"]


def test_swing_lab_classes_and_evaluator_support_tqob_and_tqcb() -> None:
    assert "TQOB" in SWING_LAB_CLASSES
    assert "TQCB" in SWING_LAB_CLASSES
    assert isinstance(SWING_SIGNAL_TYPES, frozenset)
    assert isinstance(SWING_SIGNAL_LABELS_RU, dict)

    for cc in ("TQOB", "TQCB"):
        obs = [
            SwingShadowObservation(
                signal_type="bond_demo_long",
                class_code=cc,
                ticker=f"BOND{i}",
                entry_date=f"2026-0{(i % 6) + 1}-{(i % 20) + 1:02d}",
                net_pct=0.8 if i % 4 != 0 else -0.4,
                win=(i % 4 != 0),
                tp1_hit=(i % 4 != 0),
                source="bond_lab_backtest",
            )
            for i in range(20)
        ]
        verdict = evaluate_swing_detector(f"bond_demo_long@{cc}", obs)
        assert verdict.class_code == cc
        assert verdict.gate_status == "AUTO_PROMOTED"


def test_run_bond_swing_scan_fast_exit_when_no_detectors(monkeypatch) -> None:
    monkeypatch.setattr(bond_lab_patterns, "BOND_LAB_DETECTORS", ())
    res = run_bond_swing_scan_once(send=False)
    assert res["reason"] == "no_bond_detectors"
    assert res["scanned"] == 0
    assert res["sent"] == 0


def test_send_swing_alert_omits_keyboard_and_uses_bond_url(monkeypatch) -> None:
    captured: dict[str, object] = {}

    class FakeResp:
        status_code = 200

        def json(self):
            return {"ok": True, "result": {"message_id": 42}}

    class FakeClient:
        def post(self, _url, *, json):
            captured["json"] = json
            return FakeResp()

        def close(self):
            pass

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        lambda: FakeClient(),
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.signal_llm_factory.get_global_llm_service",
        lambda: None,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.swing_scanner_service._load_or_refresh_swing_winrates",
        lambda _rc: {},
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: None,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.redis_audience_analytics.track_published_topic_post",
        lambda **_kw: None,
    )

    cand = _bond_candidate(ticker="RU000A10DPM5", instrument_id="RU000A10DPM5_TQCB")
    mid = _send_swing_alert(
        cand,
        token="test-token",
        chat_id="123",
        thread_id=777,
    )
    assert mid == 42
    payload = captured["json"]
    assert isinstance(payload, dict)
    assert "reply_markup" not in payload
    assert "/invest/bonds/RU000A10DPM5/" in str(payload["text"])


def test_admin_swing_lab_toggle_accepts_tqob_and_tqcb(monkeypatch) -> None:
    class FakeRedis:
        def __init__(self) -> None:
            self._kv: dict[str, str] = {}
            self._hashes: dict[str, dict[str, str]] = {}
            self._lists: dict[str, list[str]] = {}

        def get(self, k: str):
            return self._kv.get(k)

        def set(self, k: str, v: str, **_kw):
            self._kv[k] = v

        def hset(self, k: str, field: str, val: str):
            self._hashes.setdefault(k, {})[field] = val

        def hdel(self, k: str, field: str):
            self._hashes.get(k, {}).pop(field, None)

        def hgetall(self, k: str):
            return dict(self._hashes.get(k, {}))

        def lpush(self, k: str, val: str):
            self._lists.setdefault(k, []).insert(0, val)

        def ltrim(self, k: str, start: int, end: int):
            self._lists[k] = self._lists.get(k, [])[start : end + 1]

        def lrange(self, k: str, start: int, end: int):
            return self._lists.get(k, [])[start : end + 1]

    rc = FakeRedis()
    monkeypatch.setenv("ADMIN_API_TOKEN", "test-admin-token")
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: rc,
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.swing_lab_store.ClickHouseSwingLabStore.insert_transitions",
        lambda self, _trs: 0,
    )

    mock_store = MagicMock()
    mock_store.ping.return_value = True
    mock_store.close = MagicMock()
    monkeypatch.setattr(
        api_module,
        "create_postgres_signal_store_with_retry",
        lambda *_args, **_kwargs: mock_store,
    )
    monkeypatch.setenv("ADMIN_API_RATE_LIMIT_PER_MINUTE", "0")
    app = api_module.create_app()
    headers = {"X-Admin-Token": "test-admin-token"}

    with TestClient(app) as client:
        for cc in ("TQOB", "TQCB"):
            resp = client.post(
                "/admin/api/swing-lab/toggle",
                json={"key": f"bond_demo_long@{cc}", "mode": "LIVE", "reason": "bond test"},
                headers=headers,
            )
            assert resp.status_code == 200, resp.text
            assert resp.json()["key"] == f"bond_demo_long@{cc}"
            assert resp.json()["mode"] == "LIVE"
