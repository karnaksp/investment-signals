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
from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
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
    monkeypatch.setattr(
        "tinvest_signal_engine.services.bond_scanner_service.BOND_LAB_DETECTORS",
        (),
    )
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


def _make_corp_spread_series(
    *,
    last_yield: float = 17.55,
    last_close: float = 98.4,
    last_open: float = 98.0,
    last_value_rub: float = 45_000_000.0,
    last_dur: float = 540.0,
    prev_dur: float = 541.0,
    coupon_pct: float | None = 16.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    for i in range(36):
        ts = base + timedelta(days=i)
        # Small alternating noise gives non-zero std (~0.11 pct pt) around 17.0% yield
        yld = 17.0 + (0.12 if i % 2 == 0 else -0.12)
        dur = prev_dur if i == 34 else 540.0
        o, c = 99.0, 99.05
        val = 25_000_000.0
        rg_c = 109.0
        if i == 35:
            yld = last_yield
            dur = last_dur
            o, c = last_open, last_close
            val = last_value_rub
            rg_c = rgbi_last
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=max(o, c) + 0.15,
                low=min(o, c) - 0.15,
                close=c,
                volume=1000.0,
                value_rub=val,
                yield_close=yld,
                duration_days=dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if i == 35 else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_corp_spread_z30_reclaim_long_fires_and_is_registered() -> None:
    assert "bond_corp_spread_z30_reclaim_long" in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert "bond_corp_spread_z30_reclaim_long" in SWING_SIGNAL_TYPES
    assert "bond_corp_spread_z30_reclaim_long" in SWING_SIGNAL_LABELS_RU
    assert bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_spread_series()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ТестКорп1Р",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
    )
    hits = [c for c in cands if c.signal_type == "bond_corp_spread_z30_reclaim_long"]
    assert len(hits) == 1
    cand = hits[0]
    assert cand.signal_type == "bond_corp_spread_z30_reclaim_long"
    assert cand.direction == "long"
    assert cand.entry_mid == 98.4
    assert cand.stop_price < cand.entry_mid < cand.tp1_price < cand.tp2_price
    assert cand.holding_window_ru == "5–20 торг. дн."
    assert cand.confluence_score == 5


def test_corp_spread_z30_reclaim_long_guards() -> None:
    bars, rgbi = _make_corp_spread_series()
    # Wrong board (TQOB excluded)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0, duration_days=540.0
        )
        is None
    )
    # Floater (no coupon)
    bars_flt, rgbi_flt = _make_corp_spread_series(coupon_pct=None)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10FLT", "RU000A10FLT_TQCB", bars_flt, rgbi_bars=rgbi_flt, coupon_pct=None, duration_days=540.0
        )
        is None
    )
    # FX / sub alias excluded
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10CNY", "RU000A10CNY_TQCB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=16.0
        )
        is None
    )
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10SUB", "RU000A10SUB_TQCB", bars, rgbi_bars=rgbi, alias="ВТБСУБТ2-1", coupon_pct=16.0
        )
        is None
    )
    # Near maturity excluded
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10MAT", "RU000A10MAT_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, days_to_maturity=90
        )
        is None
    )
    # Red candle excluded
    bars_red, rgbi_red = _make_corp_spread_series(last_open=98.6, last_close=98.4)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10RED", "RU000A10RED_TQCB", bars_red, rgbi_bars=rgbi_red, coupon_pct=16.0
        )
        is None
    )
    # Date misalignment with RGBI excluded
    bars_mis, rgbi_mis = _make_corp_spread_series(shift_last_rgbi_days=1)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10MIS", "RU000A10MIS_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=16.0
        )
        is None
    )
    # RGBI 5d selloff excluded
    bars_rg, rgbi_rg = _make_corp_spread_series(rgbi_last=107.5)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10RG", "RU000A10RG_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=16.0
        )
        is None
    )
    # Low turnover excluded
    bars_val, rgbi_val = _make_corp_spread_series(last_value_rub=5_000_000.0)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10VAL", "RU000A10VAL_TQCB", bars_val, rgbi_bars=rgbi_val, coupon_pct=16.0
        )
        is None
    )
    # Offer / duration discontinuity excluded
    bars_jmp, rgbi_jmp = _make_corp_spread_series(prev_dur=900.0, last_dur=540.0)
    assert (
        bond_lab_patterns.detect_bond_corp_spread_z30_reclaim_long(
            "RU000A10JMP", "RU000A10JMP_TQCB", bars_jmp, rgbi_bars=rgbi_jmp, coupon_pct=16.0
        )
        is None
    )


def _make_corp_volshock_series(
    *,
    last_yield: float = 17.55,
    last_open: float = 98.4,
    last_high: float = 98.6,
    last_low: float = 97.6,
    last_close: float = 98.2,
    last_value_rub: float = 60_000_000.0,
    hist_value_rub: float = 20_000_000.0,
    last_dur: float = 540.0,
    prev_dur: float = 541.0,
    coupon_pct: float | None = 16.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    for i in range(28):
        ts = base + timedelta(days=i)
        yld = 17.0 + (0.12 if i % 2 == 0 else -0.12)
        dur = prev_dur if i == 26 else 540.0
        o, h, lo, c = 99.0, 99.2, 98.9, 99.05
        val = hist_value_rub
        rg_c = 109.0
        if i == 27:
            yld = last_yield
            dur = last_dur
            o, h, lo, c = last_open, last_high, last_low, last_close
            val = last_value_rub
            rg_c = rgbi_last
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=val,
                yield_close=yld,
                duration_days=dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if i == 27 else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_corp_volshock_spread_absorb_long_fires_and_is_registered() -> None:
    sig = "bond_corp_volshock_spread_absorb_long"
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert bond_lab_patterns.detect_bond_corp_volshock_spread_absorb_long in bond_lab_patterns.BOND_LAB_DETECTORS

    # Red hammer (lower_wick=0.60, close_pos=0.60) with 3x turnover and high Z20
    bars, rgbi = _make_corp_volshock_series()
    cands = detect_bond_lab_candidates(
        "RU000A10VOL",
        "RU000A10VOL_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ГТЛК 1P-21",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    cand = hits[0]
    assert cand.direction == "long"
    assert cand.entry_mid == 98.2
    assert cand.stop_price < cand.entry_mid < cand.tp1_price < cand.tp2_price
    assert cand.holding_window_ru == "5–20 торг. дн."
    assert cand.confluence_score == 5

    # Green reclaim with upper-half close also qualifies even with small lower wick
    bars_gr, rgbi_gr = _make_corp_volshock_series(
        last_open=97.9, last_low=97.8, last_high=98.6, last_close=98.5, last_value_rub=42_000_000.0
    )
    cand_gr = bond_lab_patterns.detect_bond_corp_volshock_spread_absorb_long(
        "RU000A10GRN", "RU000A10GRN_TQCB", bars_gr, rgbi_bars=rgbi_gr, coupon_pct=16.0
    )
    assert cand_gr is not None
    assert cand_gr.confluence_score == 4


def test_corp_volshock_spread_absorb_long_guards() -> None:
    fn = bond_lab_patterns.detect_bond_corp_volshock_spread_absorb_long
    bars, rgbi = _make_corp_volshock_series()
    # Wrong board (TQOB excluded)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0) is None
    # Floater (no coupon)
    bars_flt, rgbi_flt = _make_corp_volshock_series(coupon_pct=None)
    assert fn("RU000A10FLT", "RU000A10FLT_TQCB", bars_flt, rgbi_bars=rgbi_flt, coupon_pct=None) is None
    # FX / sub alias excluded
    assert fn("RU000A10CNY", "RU000A10CNY_TQCB", bars, rgbi_bars=rgbi, alias="Газпром CNY", coupon_pct=16.0) is None
    assert fn("RU000A10SUB", "RU000A10SUB_TQCB", bars, rgbi_bars=rgbi, alias="ВТБСУБТ2-1", coupon_pct=16.0) is None
    # Near maturity excluded
    assert fn("RU000A10MAT", "RU000A10MAT_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, days_to_maturity=90) is None
    # Insufficient turnover ratio (< 2.0x median)
    bars_lv, rgbi_lv = _make_corp_volshock_series(last_value_rub=35_000_000.0, hist_value_rub=20_000_000.0)
    assert fn("RU000A10LV", "RU000A10LV_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=16.0) is None
    # Absolute turnover < 10M excluded
    bars_val, rgbi_val = _make_corp_volshock_series(last_value_rub=8_000_000.0, hist_value_rub=2_000_000.0)
    assert fn("RU000A10VAL", "RU000A10VAL_TQCB", bars_val, rgbi_bars=rgbi_val, coupon_pct=16.0) is None
    # Flat bar excluded
    bars_flat, rgbi_flat = _make_corp_volshock_series(last_open=98.0, last_high=98.0, last_low=98.0, last_close=98.0)
    assert fn("RU000A10FLT2", "RU000A10FLT2_TQCB", bars_flat, rgbi_bars=rgbi_flat, coupon_pct=16.0) is None
    # Close in lower half excluded
    bars_low, rgbi_low = _make_corp_volshock_series(last_open=98.5, last_high=98.6, last_low=97.6, last_close=97.9)
    assert fn("RU000A10LOW", "RU000A10LOW_TQCB", bars_low, rgbi_bars=rgbi_low, coupon_pct=16.0) is None
    # Low Z20 (< 1.0) excluded
    bars_lz, rgbi_lz = _make_corp_volshock_series(last_yield=17.05)
    assert fn("RU000A10LZ", "RU000A10LZ_TQCB", bars_lz, rgbi_bars=rgbi_lz, coupon_pct=16.0) is None
    # Date misalignment with RGBI excluded
    bars_mis, rgbi_mis = _make_corp_volshock_series(shift_last_rgbi_days=1)
    assert fn("RU000A10MIS", "RU000A10MIS_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=16.0) is None
    # RGBI 5d selloff excluded
    bars_rg, rgbi_rg = _make_corp_volshock_series(rgbi_last=107.5)
    assert fn("RU000A10RG", "RU000A10RG_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=16.0) is None
    # Offer / duration discontinuity excluded
    bars_jmp, rgbi_jmp = _make_corp_volshock_series(prev_dur=900.0, last_dur=540.0)
    assert fn("RU000A10JMP", "RU000A10JMP_TQCB", bars_jmp, rgbi_bars=rgbi_jmp, coupon_pct=16.0) is None


def _make_su26_curve(
    dates,
    *,
    last_noise_bps: float = 0.0,
    prev5_noise_bps: float = 0.0,
    hist_noise_bps: float = 0.0,
    base_shift: float = 0.0,
):
    """Build synthetic 8-point SU26* curve (dur 250..2100d) with controllable NS residual noise."""
    durs = (250.0, 420.0, 620.0, 880.0, 1180.0, 1500.0, 1820.0, 2150.0)
    out = {}
    n = len(dates)
    for idx, dt in enumerate(dates):
        if idx == n - 1:
            amp = last_noise_bps / 100.0
        elif idx == n - 6:
            amp = prev5_noise_bps / 100.0
        else:
            amp = (hist_noise_bps / 100.0) + (0.04 if idx % 2 == 0 else -0.04)
        pts = []
        for j, d in enumerate(durs):
            # Smooth upward curve ~14.0%..17.2% plus alternating residual noise
            base_y = 14.0 + base_shift + 0.0016 * d
            err = amp if (j % 2 == 0) else -amp
            pts.append((f"SU2620{j}RMFS0", d, base_y + err))
        out[dt] = tuple(pts)
    return out


def _make_curve_bars(
    *,
    count: int = 44,
    last_yield: float = 17.55,
    base_yield: float = 16.9,
    last_dur: float = 540.0,
    prev_dur: float = 541.0,
    last_open: float = 98.0,
    last_high: float = 98.6,
    last_low: float = 97.9,
    last_close: float = 98.4,
    last_value_rub: float = 55_000_000.0,
    hist_value_rub: float = 20_000_000.0,
    coupon_pct: float | None = 12.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    dates = []
    for i in range(count):
        ts = base + timedelta(days=i)
        dates.append(ts.date())
        yld = base_yield + (0.08 if i % 2 == 0 else -0.08)
        dur = prev_dur if i == count - 2 else last_dur
        o, h, lo, c = 99.0, 99.2, 98.9, 99.05
        val = hist_value_rub
        rg_c = 109.0
        if i == count - 1:
            yld = last_yield
            dur = last_dur
            o, h, lo, c = last_open, last_high, last_low, last_close
            val = last_value_rub
            rg_c = rgbi_last
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=val,
                yield_close=yld,
                duration_days=dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if i == count - 1 else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi), tuple(dates)


def test_corp_gspread_z40_reclaim_long_fires_and_guards() -> None:
    sig = "bond_corp_gspread_z40_reclaim_long"
    fn = bond_lab_patterns.detect_bond_corp_gspread_z40_reclaim_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Curve at dur=540 has yield ~14.864%; bond base_yield=16.90% -> G-spread ~2.04%, last=17.55% -> ~2.69%
    bars, rgbi, dates = _make_curve_bars(count=44, base_yield=16.90, last_yield=17.55, coupon_pct=16.0)
    curve = _make_su26_curve(dates, hist_noise_bps=0.0, prev5_noise_bps=0.0, last_noise_bps=0.0)
    cands = detect_bond_lab_candidates(
        "RU000A10GSP",
        "RU000A10GSP_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-30",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
        ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–15 торг. дн."
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Backwards-compat: returns None without ofz_curve_by_date
    assert fn("RU000A10GSP", "RU000A10GSP_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    # Rejects G-spread > 5.5% (distressed credit)
    bars_hi, rgbi_hi, dates_hi = _make_curve_bars(count=44, base_yield=20.0, last_yield=21.0, coupon_pct=16.0)
    assert (
        fn(
            "RU000A10DST",
            "RU000A10DST_TQCB",
            bars_hi,
            rgbi_bars=rgbi_hi,
            coupon_pct=16.0,
            ofz_curve_by_date=_make_su26_curve(dates_hi),
        )
        is None
    )
    # Rejects TQOB board and CNY alias
    assert (
        fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0, ofz_curve_by_date=curve)
        is None
    )
    assert (
        fn(
            "RU000A10CNY",
            "RU000A10CNY_TQCB",
            bars,
            rgbi_bars=rgbi,
            alias="Полюс CNY",
            coupon_pct=16.0,
            ofz_curve_by_date=curve,
        )
        is None
    )


def test_ofz_ns_z30_vol_reclaim_long_fires_and_guards() -> None:
    sig = "bond_ofz_ns_z30_vol_reclaim_long"
    fn = bond_lab_patterns.detect_bond_ofz_ns_z30_vol_reclaim_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Curve at dur=540 has fitted NS yield ~14.864%; bond hovers around ~14.86% then spikes cheap to 15.25% on 2.75x turnover
    bars, rgbi, dates = _make_curve_bars(
        count=36,
        base_yield=14.864,
        last_yield=15.25,
        last_dur=540.0,
        prev_dur=541.0,
        last_value_rub=55_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=9.0,
    )
    curve = _make_su26_curve(dates)
    cands = detect_bond_lab_candidates(
        "SU26237RMFS6",
        "SU26237RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26237",
        coupon_pct=9.0,
        duration_days=540.0,
        days_to_maturity=744,
        ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–15 торг. дн."
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Rejects non-SU26 (floater / CNY / TQCB), missing curve, low turnover (<40M), long duration (>1100d)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert (
        fn("RU000A10DQA8", "RU000A10DQA8_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=7.0, ofz_curve_by_date=curve)
        is None
    )
    assert (
        fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve)
        is None
    )
    bars_lv, rgbi_lv, dates_lv = _make_curve_bars(
        count=36, base_yield=14.864, last_yield=15.25, last_value_rub=25_000_000.0, coupon_pct=9.0
    )
    assert (
        fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=9.0, ofz_curve_by_date=_make_su26_curve(dates_lv))
        is None
    )
    bars_ld, rgbi_ld, dates_ld = _make_curve_bars(
        count=36, base_yield=16.5, last_yield=17.0, last_dur=1500.0, prev_dur=1501.0, coupon_pct=12.0
    )
    assert (
        fn("SU26248RMFS3", "SU26248RMFS3_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=12.0, ofz_curve_by_date=_make_su26_curve(dates_ld))
        is None
    )


def test_corp_hpw_noise_relief_long_fires_and_guards() -> None:
    sig = "bond_corp_hpw_noise_relief_long"
    fn = bond_lab_patterns.detect_bond_corp_hpw_noise_relief_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, dates = _make_curve_bars(count=36, base_yield=17.0, last_yield=17.05, coupon_pct=16.0)
    # Noise history ~15-23 bps, spiked to 30 bps 5d ago, now relieving to 24 bps (still above 30d mean!)
    curve_relief = _make_su26_curve(dates, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)
    cands = detect_bond_lab_candidates(
        "RU000A10HPW",
        "RU000A10HPW_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="Сбер1Р-40",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
        ofz_curve_by_date=curve_relief,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5

    # Rejects worsening noise (chg5 >= 0) and low noise (z30 < 0) and missing curve
    curve_spiking = _make_su26_curve(dates, hist_noise_bps=16.0, prev5_noise_bps=22.0, last_noise_bps=28.0)
    assert fn("RU000A10HPW", "RU000A10HPW_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, ofz_curve_by_date=curve_spiking) is None
    curve_low = _make_su26_curve(dates, hist_noise_bps=18.0, prev5_noise_bps=16.0, last_noise_bps=10.0)
    assert fn("RU000A10HPW", "RU000A10HPW_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, ofz_curve_by_date=curve_low) is None
    assert fn("RU000A10HPW", "RU000A10HPW_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    # Strictly causal: future noisy dates after last bar must NOT alter decision
    future_curve = dict(curve_low)
    for k in range(1, 6):
        future_curve[dates[-1] + timedelta(days=k)] = _make_su26_curve([dates[-1]], last_noise_bps=50.0)[dates[-1]]
    assert fn("RU000A10HPW", "RU000A10HPW_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, ofz_curve_by_date=future_curve) is None


def test_ofz_ew6_factor_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_ew6_factor_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_ew6_factor_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Curve at dur=540 ~ 14.864%; bond dips cheap to 15.30% on 3x turnover with upper-half close & relieving HPW noise
    bars, rgbi, dates = _make_curve_bars(
        count=36,
        base_yield=14.864,
        last_yield=15.30,
        last_dur=540.0,
        prev_dur=541.0,
        last_open=98.0,
        last_high=98.6,
        last_low=97.9,
        last_close=98.5,
        last_value_rub=60_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=9.0,
    )
    curve_relief = _make_su26_curve(dates, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)
    cands = detect_bond_lab_candidates(
        "SU26237RMFS6",
        "SU26237RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26237",
        coupon_pct=9.0,
        duration_days=540.0,
        days_to_maturity=744,
        ofz_curve_by_date=curve_relief,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–15 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Rejects missing curve, non-SU26, CNY alias, TQCB, low turnover (<40M), long duration (>1100d), worsening low-score
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve_relief) is None
    assert fn("RU000A10DQA8", "RU000A10DQA8_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=7.0, ofz_curve_by_date=curve_relief) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0, ofz_curve_by_date=curve_relief) is None
    bars_lv, rgbi_lv, dates_lv = _make_curve_bars(
        count=36, base_yield=14.864, last_yield=15.30, last_value_rub=25_000_000.0, coupon_pct=9.0
    )
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=9.0, ofz_curve_by_date=_make_su26_curve(dates_lv, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    bars_ld, rgbi_ld, dates_ld = _make_curve_bars(
        count=36, base_yield=16.5, last_yield=17.0, last_dur=1500.0, prev_dur=1501.0, coupon_pct=12.0
    )
    assert fn("SU26248RMFS3", "SU26248RMFS3_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=12.0, ofz_curve_by_date=_make_su26_curve(dates_ld, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    # Strictly causal: future noisy dates after last bar must NOT alter decision
    curve_low = _make_su26_curve(dates, hist_noise_bps=18.0, prev5_noise_bps=16.0, last_noise_bps=10.0)
    future_curve = dict(curve_low)
    for k in range(1, 6):
        future_curve[dates[-1] + timedelta(days=k)] = _make_su26_curve([dates[-1]], last_noise_bps=50.0)[dates[-1]]
    bars_flat, rgbi_flat, _ = _make_curve_bars(
        count=36, base_yield=14.864, last_yield=14.80, last_open=99.2, last_high=99.3, last_low=98.8, last_close=98.85, last_value_rub=42_000_000.0, hist_value_rub=40_000_000.0, coupon_pct=9.0
    )
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_flat, rgbi_bars=rgbi_flat, coupon_pct=9.0, ofz_curve_by_date=future_curve) is None


def test_corp_ew5_factor_long_fires_and_guards() -> None:
    sig = "bond_corp_ew5_factor_long"
    fn = bond_lab_patterns.detect_bond_corp_ew5_factor_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, dates = _make_curve_bars(
        count=36,
        base_yield=17.0,
        last_yield=17.05,
        last_open=98.0,
        last_high=98.6,
        last_low=97.9,
        last_close=98.5,
        last_value_rub=60_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=16.0,
    )
    curve_relief = _make_su26_curve(dates, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)
    cands = detect_bond_lab_candidates(
        "RU000A10EW5",
        "RU000A10EW5_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-44R",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
        ofz_curve_by_date=curve_relief,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Guards: missing curve, TQOB, floater, FX/sub, near maturity, low turnover, RGBI selloff, low composite
    assert fn("RU000A10EW5", "RU000A10EW5_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0, ofz_curve_by_date=curve_relief) is None
    assert fn("RU000A10CNY", "RU000A10CNY_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=16.0, ofz_curve_by_date=curve_relief) is None
    assert fn("RU000A10SUB", "RU000A10SUB_TQCB", bars, rgbi_bars=rgbi, alias="ВТБСУБТ2-1", coupon_pct=16.0, ofz_curve_by_date=curve_relief) is None
    assert fn("RU000A10MAT", "RU000A10MAT_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, days_to_maturity=90, ofz_curve_by_date=curve_relief) is None
    bars_flt, rgbi_flt, dates_flt = _make_curve_bars(count=36, coupon_pct=None)
    assert fn("RU000A10FLT", "RU000A10FLT_TQCB", bars_flt, rgbi_bars=rgbi_flt, coupon_pct=None, ofz_curve_by_date=_make_su26_curve(dates_flt, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    bars_rg, rgbi_rg, dates_rg = _make_curve_bars(count=36, coupon_pct=16.0, rgbi_last=107.5)
    assert fn("RU000A10RG", "RU000A10RG_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=16.0, ofz_curve_by_date=_make_su26_curve(dates_rg, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    curve_worsening_low = _make_su26_curve(dates, hist_noise_bps=18.0, prev5_noise_bps=12.0, last_noise_bps=18.0)
    bars_low, rgbi_low, _ = _make_curve_bars(
        count=36,
        base_yield=17.0,
        last_yield=17.0,
        last_open=99.0,
        last_high=99.3,
        last_low=98.9,
        last_close=98.95,
        last_value_rub=20_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=16.0,
    )
    assert fn("RU000A10LOW", "RU000A10LOW_TQCB", bars_low, rgbi_bars=rgbi_low, coupon_pct=16.0, ofz_curve_by_date=curve_worsening_low) is None


def test_ofz_hpw_noise_relief_s1500_long_fires_and_guards() -> None:
    sig = "bond_ofz_hpw_noise_relief_s1500_long"
    fn = bond_lab_patterns.detect_bond_ofz_hpw_noise_relief_s1500_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Belly SU26* (dur=1350 in [120, 1500]) with green close, >=40M turnover & relieving HPW noise
    bars, rgbi, dates = _make_curve_bars(
        count=36,
        base_yield=16.0,
        last_yield=16.05,
        last_dur=1350.0,
        prev_dur=1351.0,
        last_value_rub=55_000_000.0,
        coupon_pct=10.0,
    )
    curve_relief = _make_su26_curve(dates, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)
    cands = detect_bond_lab_candidates(
        "SU26218RMFS6",
        "SU26218RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26218",
        coupon_pct=10.0,
        duration_days=1350.0,
        days_to_maturity=1900,
        ofz_curve_by_date=curve_relief,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Rejects missing curve, non-SU26, CNY alias, TQCB, red candle, low turnover (<40M), dur > 1500, spiking/low noise
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=10.0) is None
    assert fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve_relief) is None
    assert fn("RU000A10DQA8", "RU000A10DQA8_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=7.0, ofz_curve_by_date=curve_relief) is None
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=10.0, ofz_curve_by_date=curve_relief) is None
    bars_red, rgbi_red, dates_red = _make_curve_bars(
        count=36, last_dur=1350.0, prev_dur=1351.0, last_open=98.6, last_close=98.2, last_value_rub=55_000_000.0, coupon_pct=10.0
    )
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQOB", bars_red, rgbi_bars=rgbi_red, coupon_pct=10.0, ofz_curve_by_date=_make_su26_curve(dates_red, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    bars_lv, rgbi_lv, dates_lv = _make_curve_bars(
        count=36, last_dur=1350.0, prev_dur=1351.0, last_value_rub=25_000_000.0, coupon_pct=10.0
    )
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=10.0, ofz_curve_by_date=_make_su26_curve(dates_lv, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    bars_ld, rgbi_ld, dates_ld = _make_curve_bars(
        count=36, last_dur=1700.0, prev_dur=1701.0, last_value_rub=55_000_000.0, coupon_pct=12.0
    )
    assert fn("SU26248RMFS3", "SU26248RMFS3_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=12.0, ofz_curve_by_date=_make_su26_curve(dates_ld, hist_noise_bps=16.0, prev5_noise_bps=30.0, last_noise_bps=24.0)) is None
    curve_spiking = _make_su26_curve(dates, hist_noise_bps=16.0, prev5_noise_bps=22.0, last_noise_bps=28.0)
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=10.0, ofz_curve_by_date=curve_spiking) is None
    curve_low = _make_su26_curve(dates, hist_noise_bps=18.0, prev5_noise_bps=16.0, last_noise_bps=10.0)
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=10.0, ofz_curve_by_date=curve_low) is None
    # Strictly causal: future noisy dates after last bar must NOT alter decision
    future_curve = dict(curve_low)
    for k in range(1, 6):
        future_curve[dates[-1] + timedelta(days=k)] = _make_su26_curve([dates[-1]], last_noise_bps=50.0)[dates[-1]]
    assert fn("SU26218RMFS6", "SU26218RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=10.0, ofz_curve_by_date=future_curve) is None


def test_corp_gspread_ns4_volshock_long_fires_and_guards() -> None:
    sig = "bond_corp_gspread_ns4_volshock_long"
    fn = bond_lab_patterns.detect_bond_corp_gspread_ns4_volshock_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Verify pure-stdlib 4p NS+Coupon recovers known coupon slope gamma=0.08 pp per 1% coupon
    durs = (250.0, 420.0, 620.0, 880.0, 1180.0, 1500.0, 1820.0, 2150.0)
    cpns = (7.0, 12.0, 8.5, 13.5, 7.5, 11.5, 9.0, 13.0)
    ofz_coupons = {f"SU2620{j}RMFS0": c for j, c in enumerate(cpns)}
    pts4 = [(d, 14.0 + 0.0016 * d + 0.08 * c, c) for d, c in zip(durs, cpns, strict=True)]
    beta4 = bond_lab_patterns._fit_ns_coupon(pts4)
    assert beta4 is not None
    assert abs(beta4[3] - 0.08) < 0.01

    bars, rgbi, dates = _make_curve_bars(
        count=32,
        base_yield=17.5,
        last_yield=18.2,
        last_dur=540.0,
        prev_dur=541.0,
        last_open=98.0,
        last_high=98.6,
        last_low=97.9,
        last_close=98.5,
        last_value_rub=60_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=16.0,
    )
    curve = {}
    for idx, dt in enumerate(dates):
        shift = 0.02 if idx % 2 == 0 else -0.02
        curve[dt] = tuple(
            (f"SU2620{j}RMFS0", d, 14.0 + shift + 0.0016 * d + 0.08 * c)
            for j, (d, c) in enumerate(zip(durs, cpns, strict=True))
        )
    cands = detect_bond_lab_candidates(
        "RU000A10NS4",
        "RU000A10NS4_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-45R",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
        ofz_curve_by_date=curve,
        ofz_coupons=ofz_coupons,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Guards: missing coupons/curve, TQOB, FX/sub, near maturity, low vol_ratio, low Z20, RGBI selloff
    assert fn("RU000A10NS4", "RU000A10NS4_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, ofz_curve_by_date=curve) is None
    assert fn("RU000A10NS4", "RU000A10NS4_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, ofz_coupons=ofz_coupons) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0, ofz_curve_by_date=curve, ofz_coupons=ofz_coupons) is None
    assert fn("RU000A10CNY", "RU000A10CNY_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=16.0, ofz_curve_by_date=curve, ofz_coupons=ofz_coupons) is None
    assert fn("RU000A10NS4", "RU000A10NS4_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, days_to_maturity=90, ofz_curve_by_date=curve, ofz_coupons=ofz_coupons) is None
    bars_lv, rgbi_lv, dates_lv = _make_curve_bars(
        count=32, base_yield=17.5, last_yield=18.2, last_value_rub=25_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=16.0
    )
    curve_lv = {dt: curve[dates[0]] for dt in dates_lv}
    assert fn("RU000A10NS4", "RU000A10NS4_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=16.0, ofz_curve_by_date=curve_lv, ofz_coupons=ofz_coupons) is None
    bars_flat, rgbi_flat, dates_flat = _make_curve_bars(
        count=32, base_yield=17.5, last_yield=17.5, last_value_rub=60_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=16.0
    )
    curve_flat = {dt: curve[dates[0]] for dt in dates_flat}
    assert fn("RU000A10NS4", "RU000A10NS4_TQCB", bars_flat, rgbi_bars=rgbi_flat, coupon_pct=16.0, ofz_curve_by_date=curve_flat, ofz_coupons=ofz_coupons) is None
    bars_rg, rgbi_rg, dates_rg = _make_curve_bars(
        count=32, base_yield=17.5, last_yield=18.2, last_value_rub=60_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=16.0, rgbi_last=107.5
    )
    curve_rg = {dt: curve[dates[0]] for dt in dates_rg}
    assert fn("RU000A10NS4", "RU000A10NS4_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=16.0, ofz_curve_by_date=curve_rg, ofz_coupons=ofz_coupons) is None


def test_corp_idio_g_volshock_long_fires_and_guards() -> None:
    sig = "bond_corp_idio_g_volshock_long"
    fn = bond_lab_patterns.detect_bond_corp_idio_g_volshock_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, dates = _make_curve_bars(
        count=34,
        base_yield=17.5,
        last_yield=18.2,
        last_dur=540.0,
        prev_dur=541.0,
        last_open=98.0,
        last_high=98.6,
        last_low=97.9,
        last_close=98.5,
        last_value_rub=60_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=16.0,
    )
    peer_g4 = {}
    for idx, dt in enumerate(dates):
        # 7 distinct non-same-issuer peers hovering around G=2.2%; target sits ~2.4% then widens to 3.1%
        day_map = {
            f"PEER{j}": (f"ISS{j}", 2.20 + (0.04 if (idx + j) % 2 == 0 else -0.04))
            for j in range(7)
        }
        # Same-issuer sibling MUST be excluded from peer median
        day_map["SIBLING"] = ("RZD", 4.90)
        own_g = 3.10 if idx == len(dates) - 1 else (2.40 + (0.08 if idx % 2 == 0 else -0.08))
        day_map["RU000A10IDIO"] = ("RZD", own_g)
        peer_g4[dt] = day_map

    cands = detect_bond_lab_candidates(
        "RU000A10IDIO",
        "RU000A10IDIO_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-50R",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
        peer_g4_by_date=peer_g4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Guards: missing peers, <6 non-same-issuer peers, TQOB, FX/sub, near maturity, low turnover, low Z30, RGBI selloff
    assert fn("RU000A10IDIO", "RU000A10IDIO_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-50R", coupon_pct=16.0) is None
    sparse_peers = {
        dt: {k: v for k, v in dm.items() if k in {"RU000A10IDIO", "SIBLING", "PEER0", "PEER1", "PEER2", "PEER3", "PEER4"}}
        for dt, dm in peer_g4.items()
    }
    assert fn("RU000A10IDIO", "RU000A10IDIO_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-50R", coupon_pct=16.0, peer_g4_by_date=sparse_peers) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10CNY", "RU000A10CNY_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10IDIO", "RU000A10IDIO_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-50R", coupon_pct=16.0, days_to_maturity=90, peer_g4_by_date=peer_g4) is None
    bars_lv, rgbi_lv, dates_lv = _make_curve_bars(
        count=34, base_yield=17.5, last_yield=18.2, last_value_rub=25_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=16.0
    )
    assert fn("RU000A10IDIO", "RU000A10IDIO_TQCB", bars_lv, rgbi_bars=rgbi_lv, alias="РЖД 1Р-50R", coupon_pct=16.0, peer_g4_by_date={d: peer_g4[dates[i]] for i, d in enumerate(dates_lv)}) is None
    flat_peers = {dt: {**dm, "RU000A10IDIO": ("RZD", 2.40)} for dt, dm in peer_g4.items()}
    assert fn("RU000A10IDIO", "RU000A10IDIO_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-50R", coupon_pct=16.0, peer_g4_by_date=flat_peers) is None
    bars_rg, rgbi_rg, dates_rg = _make_curve_bars(
        count=34, base_yield=17.5, last_yield=18.2, last_value_rub=60_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=16.0, rgbi_last=107.5
    )
    assert fn("RU000A10IDIO", "RU000A10IDIO_TQCB", bars_rg, rgbi_bars=rgbi_rg, alias="РЖД 1Р-50R", coupon_pct=16.0, peer_g4_by_date={d: peer_g4[dates[i]] for i, d in enumerate(dates_rg)}) is None


def test_ofz_kink_z30_vol_reclaim_long_fires_and_guards() -> None:
    sig = "bond_ofz_kink_z30_vol_reclaim_long"
    fn = bond_lab_patterns.detect_bond_ofz_kink_z30_vol_reclaim_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, dates = _make_curve_bars(
        count=34,
        base_yield=15.5,
        last_yield=15.9,
        last_dur=900.0,
        prev_dur=901.0,
        last_open=98.0,
        last_high=98.6,
        last_low=97.9,
        last_close=98.4,
        last_value_rub=60_000_000.0,
        hist_value_rub=20_000_000.0,
        coupon_pct=10.0,
    )
    curve = {}
    for idx, dt in enumerate(dates):
        kink = 0.28 if idx == len(dates) - 1 else (0.04 if idx % 2 == 0 else -0.04)
        # Bracketed strictly between dur=500 and dur=1300 (span=800 in [80, 1600])
        curve[dt] = (
            ("SU26237RMFS6", 500.0, 15.0),
            ("SU26224RMFS4", 900.0, 15.5 + kink),
            ("SU26218RMFS6", 1300.0, 16.0),
        )

    cands = detect_bond_lab_candidates(
        "SU26224RMFS4",
        "SU26224RMFS4_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26224",
        coupon_pct=10.0,
        duration_days=900.0,
        days_to_maturity=1200,
        ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–15 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Guards: missing curve, non-SU26, TQCB, low turnover (<40M), dur > 1500, wide bracket (>1600), low vol ratio (<1.5x)
    assert fn("SU26224RMFS4", "SU26224RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=10.0) is None
    assert fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve) is None
    assert fn("SU26224RMFS4", "SU26224RMFS4_TQCB", bars, rgbi_bars=rgbi, coupon_pct=10.0, ofz_curve_by_date=curve) is None
    bars_lv, rgbi_lv, _ = _make_curve_bars(
        count=34, base_yield=15.5, last_yield=15.9, last_dur=900.0, prev_dur=901.0, last_value_rub=25_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=10.0
    )
    assert fn("SU26224RMFS4", "SU26224RMFS4_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=10.0, ofz_curve_by_date=curve) is None
    bars_ld, rgbi_ld, _ = _make_curve_bars(
        count=34, base_yield=15.5, last_yield=15.9, last_dur=1700.0, prev_dur=1701.0, last_value_rub=60_000_000.0, hist_value_rub=20_000_000.0, coupon_pct=10.0
    )
    assert fn("SU26224RMFS4", "SU26224RMFS4_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=10.0, ofz_curve_by_date=curve) is None
    wide_curve = {
        dt: (
            ("SU26237RMFS6", 200.0, 14.5),
            ("SU26224RMFS4", 900.0, 15.5 + (0.28 if idx == len(dates) - 1 else (0.04 if idx % 2 == 0 else -0.04))),
            ("SU26218RMFS6", 2100.0, 16.5),
        )
        for idx, dt in enumerate(dates)
    }
    assert fn("SU26224RMFS4", "SU26224RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=10.0, ofz_curve_by_date=wide_curve) is None


def _make_block_bars(
    *,
    last_val: float = 90_000_000.0,
    last_nt: int = 100,
    hist_val: float = 30_000_000.0,
    hist_nt: int = 100,
    last_yield: float = 17.2,
    last_open: float = 98.4,
    last_high: float = 98.6,
    last_low: float = 97.6,
    last_close: float = 98.2,
    coupon_pct: float | None = 16.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    for i in range(28):
        ts = base + timedelta(days=i)
        is_last = i == 27
        o, h, lo, c = (
            (last_open, last_high, last_low, last_close)
            if is_last
            else (99.0, 99.2, 98.9, 99.05)
        )
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=last_val if is_last else hist_val,
                yield_close=last_yield if is_last else 17.0,
                duration_days=540.0 if is_last else 541.0,
                coupon_pct=coupon_pct,
                num_trades=last_nt if is_last else hist_nt,
            )
        )
        rg_c = rgbi_last if is_last else 109.0
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_corp_block_absorb_long_fires_and_guards() -> None:
    sig = "bond_corp_block_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_block_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # val_ratio = 3.0x, avg_trade_ratio = 3.0x (0.90M vs 0.30M), hammer absorption
    bars, rgbi = _make_block_bars(last_val=90_000_000.0, last_nt=100, hist_val=30_000_000.0, hist_nt=100)
    cands = detect_bond_lab_candidates(
        "RU000A10BLK",
        "RU000A10BLK_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-55R",
        coupon_pct=16.0,
        duration_days=540.0,
        days_to_maturity=600,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Retail panic: same 3.0x value, but 3.0x trade count -> avg_trade_ratio = 1.0x -> REJECTED!
    bars_ret, rgbi_ret = _make_block_bars(last_val=90_000_000.0, last_nt=300, hist_val=30_000_000.0, hist_nt=100)
    assert fn("RU000A10BLK", "RU000A10BLK_TQCB", bars_ret, rgbi_bars=rgbi_ret, coupon_pct=16.0) is None
    # Missing num_trades (0) rejected cleanly
    bars_nt0, rgbi_nt0 = _make_block_bars(last_nt=0)
    assert fn("RU000A10BLK", "RU000A10BLK_TQCB", bars_nt0, rgbi_bars=rgbi_nt0, coupon_pct=16.0) is None
    # Turnover < 40M rejected
    bars_lv, rgbi_lv = _make_block_bars(last_val=35_000_000.0, last_nt=10, hist_val=15_000_000.0, hist_nt=100)
    assert fn("RU000A10BLK", "RU000A10BLK_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=16.0) is None
    # Yield > 20% rejected (quality cap against distressed corporate blowups)
    bars_hy, rgbi_hy = _make_block_bars(last_yield=21.5)
    assert fn("RU000A10BLK", "RU000A10BLK_TQCB", bars_hy, rgbi_bars=rgbi_hy, coupon_pct=16.0) is None
    # TQOB, FX alias, RGBI selloff, date misalignment rejected
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0) is None
    assert fn("RU000A10CNY", "RU000A10CNY_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=16.0) is None
    bars_rg, rgbi_rg = _make_block_bars(rgbi_last=107.5)
    assert fn("RU000A10BLK", "RU000A10BLK_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=16.0) is None
    bars_mis, rgbi_mis = _make_block_bars(shift_last_rgbi_days=1)
    assert fn("RU000A10BLK", "RU000A10BLK_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=16.0) is None


def test_fetch_moex_iss_bond_universe_filters_floaters_before_top_n() -> None:
    from tinvest_signal_engine.services.bond_scanner_service import (
        fetch_moex_iss_bond_universe,
    )

    class FakeResp:
        def __init__(self, payload):
            self.status_code = 200
            self._payload = payload

        def json(self):
            return self._payload

    class FakeClient:
        def get(self, url, params=None):
            if "/TQOB/" in url:
                return FakeResp(
                    {
                        "securities": {
                            "columns": ["SECID", "SHORTNAME", "MATDATE", "COUPONPERCENT", "CURRENCYID", "FACEUNIT"],
                            "data": [
                                ["SU29031RMFS0", "ОФЗ 29031", "2035-01-01", None, "SUR", "SUR"],
                                ["RU000A10DQA8", "ОФЗ 33 CNY", "2030-01-01", 7.0, "CNY", "CNY"],
                                ["SU52002RMFS1", "ОФЗ 52002", "2028-01-01", 2.5, "SUR", "SUR"],
                                ["SU26248RMFS3", "ОФЗ 26248", "2040-05-16", 12.25, "SUR", "SUR"],
                            ],
                        },
                        "marketdata": {
                            "columns": ["SECID", "LAST", "VALTODAY", "YIELD", "DURATION"],
                            "data": [
                                ["SU29031RMFS0", 99.0, 900_000_000.0, None, None],
                                ["RU000A10DQA8", 99.0, 500_000_000.0, 7.0, 1000.0],
                                ["SU52002RMFS1", 98.0, 400_000_000.0, 2.5, 500.0],
                                ["SU26248RMFS3", 76.0, 80_000_000.0, 17.5, 2170.0],
                            ],
                        },
                    }
                )
            return FakeResp(
                {
                    "securities": {
                        "columns": ["SECID", "SHORTNAME", "MATDATE", "COUPONPERCENT", "CURRENCYID", "FACEUNIT"],
                        "data": [
                            ["RU000A10FLT1", "Флоатер1", "2029-01-01", None, "SUR", "SUR"],
                            ["RU000A10LOW1", "Линкер1", "2029-01-01", 2.0, "SUR", "SUR"],
                            ["RU000A10SUB1", "ВТБСУБТ2-1", "0000-00-00", 16.0, "SUR", "SUR"],
                            ["RU000A10CNY1", "Полюс CNY", "2029-01-01", 9.0, "SUR", "CNY"],
                            ["RU000A10FIX1", "РЖД 1Р-44", "2029-01-01", 16.0, "SUR", "SUR"],
                        ],
                    },
                    "marketdata": {
                        "columns": ["SECID", "LAST", "VALTODAY", "YIELD", "DURATION"],
                        "data": [
                            ["RU000A10FLT1", 100.0, 900_000_000.0, None, None],
                            ["RU000A10LOW1", 99.0, 800_000_000.0, 15.0, 500.0],
                            ["RU000A10SUB1", 98.0, 700_000_000.0, 16.0, 500.0],
                            ["RU000A10CNY1", 98.0, 600_000_000.0, 9.0, 500.0],
                            ["RU000A10FIX1", 99.0, 50_000_000.0, 16.5, 540.0],
                        ],
                    },
                }
            )

    # With max_per_board=1, raw slicing would have kept ONLY floaters and dropped both clean bonds!
    items = fetch_moex_iss_bond_universe(max_per_board=1, client=FakeClient())
    assert [(x.class_code, x.ticker) for x in items] == [
        ("TQOB", "SU26248RMFS3"),
        ("TQCB", "RU000A10FIX1"),
    ]


def _make_ofz_comp_block_bars(
    *,
    last_val: float = 90_000_000.0,
    last_nt: int = 100,
    hist_val: float = 30_000_000.0,
    hist_nt: int = 100,
    recent_range: float = 0.25,
    old_range: float = 0.60,
    last_dur: float = 900.0,
    last_yield: float = 15.8,
    coupon_pct: float | None = 11.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 28
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        is_recent = count - 6 <= i < count - 1
        if is_last:
            o, h, lo, c = 92.2, 92.5, 91.6, 92.3  # green + hammer, close_pos=0.78
        else:
            r = recent_range if is_recent else old_range
            o, h, lo, c = 92.0, 92.0 + r / 2.0, 92.0 - r / 2.0, 92.05
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=last_val if is_last else hist_val,
                yield_close=last_yield if is_last else 15.7,
                duration_days=last_dur if is_last else last_dur + 1.0,
                coupon_pct=coupon_pct,
                num_trades=last_nt if is_last else hist_nt,
            )
        )
        rg_c = rgbi_last if is_last else 109.0
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_comp_block_absorb_long_fires_and_guards() -> None:
    sig = "bond_ofz_comp_block_absorb_long"
    fn = bond_lab_patterns.detect_bond_ofz_comp_block_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # comp = 0.25/0.5125 = 0.49 <= 0.75, avg_trade_ratio = 3.0 >= 1.5
    bars, rgbi = _make_ofz_comp_block_bars()
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=9.0,
        duration_days=900.0,
        days_to_maturity=1000,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Range NOT compressed (recent_range >= old_range) rejected
    bars_exp, rgbi_exp = _make_ofz_comp_block_bars(recent_range=0.80, old_range=0.50)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_exp, rgbi_bars=rgbi_exp, coupon_pct=9.0) is None
    # Retail spike (avg_trade_ratio = 1.0x despite 3x value) rejected
    bars_ret, rgbi_ret = _make_ofz_comp_block_bars(last_val=90_000_000.0, last_nt=300, hist_val=30_000_000.0, hist_nt=100)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_ret, rgbi_bars=rgbi_ret, coupon_pct=9.0) is None
    # Missing num_trades (0) rejected
    bars_nt0, rgbi_nt0 = _make_ofz_comp_block_bars(last_nt=0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_nt0, rgbi_bars=rgbi_nt0, coupon_pct=9.0) is None
    # Duration > 1500d rejected
    bars_ld, rgbi_ld = _make_ofz_comp_block_bars(last_dur=1700.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=9.0) is None
    # Non-SU26 / TQCB / FX alias / <40M / RGBI selloff / date shift rejected
    assert fn("SU29030RMFS2", "SU29030RMFS2_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=9.0) is None
    bars_lv, rgbi_lv = _make_ofz_comp_block_bars(last_val=35_000_000.0, last_nt=10)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=9.0) is None
    bars_rg, rgbi_rg = _make_ofz_comp_block_bars(rgbi_last=107.5)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=9.0) is None
    bars_mis, rgbi_mis = _make_ofz_comp_block_bars(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=9.0) is None


def _make_corp_updn_asym_bars(
    *,
    up_step: float = 0.25,
    dn_step: float = 0.12,
    last_val: float = 65_000_000.0,
    last_dur: float = 550.0,
    last_yield: float = 16.5,
    coupon_pct: float | None = 15.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 28
    px = 99.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            # Green hammer absorption with positive up move
            o, h, lo, c = px - 0.05, px + up_step + 0.05, px - 0.15, px + up_step
        else:
            delta = up_step if (i % 2 == 0) else -dn_step
            new_px = px + delta
            o, h, lo, c = px, max(px, new_px) + 0.05, min(px, new_px) - 0.05, new_px
            px = new_px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=last_val if is_last else 25_000_000.0,
                yield_close=last_yield if is_last else 16.6,
                duration_days=last_dur if is_last else last_dur + 1.0,
                coupon_pct=coupon_pct,
                num_trades=120,
            )
        )
        rg_c = rgbi_last if is_last else 109.0
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_corp_updn_asym_absorb_long_fires_and_guards() -> None:
    sig = "bond_corp_updn_asym_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_updn_asym_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_updn_asym_bars(up_step=0.25, dn_step=0.12)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="Тест 1P1",
        coupon_pct=15.0,
        duration_days=550.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5  # low vol20 <= 0.25
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # High volatility (>0.25%) still fires with score=4 when asymmetry >= 1.3x
    bars_hv, rgbi_hv = _make_corp_updn_asym_bars(up_step=0.60, dn_step=0.30)
    hit_hv = fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_hv, rgbi_bars=rgbi_hv, coupon_pct=15.0)
    assert hit_hv is not None
    assert hit_hv.confluence_score == 4

    # Weak / negative asymmetry rejected
    bars_flat, rgbi_flat = _make_corp_updn_asym_bars(up_step=0.15, dn_step=0.15)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_flat, rgbi_bars=rgbi_flat, coupon_pct=15.0) is None
    # TQOB, FX alias, yield > 20%, val < 40M, duration out of range, coupon < 5%, RGBI selloff, date shift rejected
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="Тест CNY", coupon_pct=15.0) is None
    bars_hiy, rgbi_hiy = _make_corp_updn_asym_bars(last_yield=21.5)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_hiy, rgbi_bars=rgbi_hiy, coupon_pct=15.0) is None
    bars_lv, rgbi_lv = _make_corp_updn_asym_bars(last_val=35_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=15.0) is None
    bars_ld, rgbi_ld = _make_corp_updn_asym_bars(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=15.0) is None
    bars_lc, rgbi_lc = _make_corp_updn_asym_bars(coupon_pct=4.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_lc, rgbi_bars=rgbi_lc, coupon_pct=4.0) is None
    bars_rg, rgbi_rg = _make_corp_updn_asym_bars(rgbi_last=107.5)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=15.0) is None
    bars_mis, rgbi_mis = _make_corp_updn_asym_bars(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=15.0) is None


def _make_ofz_intraday_minus_gap_bars(
    *,
    intra_step: float = 0.04,
    gap_step: float = -0.01,
    last_val: float = 80_000_000.0,
    last_dur: float = 700.0,
    coupon_pct: float | None = 8.5,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 28
    px = 95.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        o = px * (1.0 + gap_step / 100.0) if i > 0 else px
        c = o * (1.0 + intra_step / 100.0)
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=max(o, c) + 0.05,
                low=min(o, c) - 0.05,
                close=c,
                volume=1000.0,
                value_rub=last_val if is_last else 60_000_000.0,
                yield_close=15.0,
                duration_days=last_dur if is_last else last_dur + 1.0,
                coupon_pct=coupon_pct,
                num_trades=100,
            )
        )
        px = c
        rg_c = rgbi_last if is_last else 109.0
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_intraday_minus_gap_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_intraday_minus_gap_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_intraday_minus_gap_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # 20 * (0.04 - (-0.01)) = +1.00% >= 0.80% -> score=5
    bars, rgbi = _make_ofz_intraday_minus_gap_bars(intra_step=0.04, gap_step=-0.01)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=8.5,
        duration_days=700.0,
        days_to_maturity=900,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # 20 * (0.03 - 0.00) = +0.60% in [0.50, 0.80) -> score=4
    bars_m, rgbi_m = _make_ofz_intraday_minus_gap_bars(intra_step=0.03, gap_step=0.00)
    hit_m = fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_m, rgbi_bars=rgbi_m, coupon_pct=8.5)
    assert hit_m is not None
    assert hit_m.confluence_score == 4

    # Weak/negative diff rejected
    bars_neg, rgbi_neg = _make_ofz_intraday_minus_gap_bars(intra_step=-0.01, gap_step=0.04)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_neg, rgbi_bars=rgbi_neg, coupon_pct=8.5) is None
    # Duration > 1100d, non-SU26, TQCB, FX alias, <40M, RGBI selloff, date shift rejected
    bars_ld, rgbi_ld = _make_ofz_intraday_minus_gap_bars(last_dur=1250.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=8.5) is None
    assert fn("SU29030RMFS2", "SU29030RMFS2_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=8.5) is None
    bars_lv, rgbi_lv = _make_ofz_intraday_minus_gap_bars(last_val=35_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=8.5) is None
    bars_rg, rgbi_rg = _make_ofz_intraday_minus_gap_bars(rgbi_last=107.5)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=8.5) is None
    bars_mis, rgbi_mis = _make_ofz_intraday_minus_gap_bars(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=8.5) is None


def _make_ofz_tkt_med_asym_bars(
    *,
    up_num_trades: int = 40,
    dn_num_trades: int = 100,
    compress_last5: bool = False,
    last_val: float = 80_000_000.0,
    last_dur: float = 700.0,
    coupon_pct: float | None = 8.5,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 28
    px = 95.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        is_up = (i % 2) == 0
        c = px + (0.10 if is_up else -0.05)
        # bars[-21:-1] corresponds to indices 7..26; indices 22..26 are last 5 of that window
        pad = 0.02 if (compress_last5 and 22 <= i <= 26) else 0.20
        val = last_val if is_last else 60_000_000.0
        nt = up_num_trades if is_up else dn_num_trades
        bars.append(
            BondDailyBar(
                ts=ts,
                open=px,
                high=max(px, c) + pad,
                low=min(px, c) - pad,
                close=c,
                volume=1000.0,
                value_rub=val,
                yield_close=15.0,
                duration_days=last_dur if is_last else last_dur + 1.0,
                coupon_pct=coupon_pct,
                num_trades=nt,
            )
        )
        px = c
        rg_c = rgbi_last if is_last else 109.0
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_tkt_med_asym_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_tkt_med_asym_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_tkt_med_asym_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Up-day ticket 60M/40=1.5M vs down-day 60M/100=0.6M (2.5x >= 1.15x), no compression -> score=4
    bars, rgbi = _make_ofz_tkt_med_asym_bars(up_num_trades=40, dn_num_trades=100, compress_last5=False)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=8.5,
        duration_days=700.0,
        days_to_maturity=900,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Compressed trailing range (comp <= 0.75) upgrades confluence_score to 5
    bars_c, rgbi_c = _make_ofz_tkt_med_asym_bars(up_num_trades=40, dn_num_trades=100, compress_last5=True)
    hit_c = fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_c, rgbi_bars=rgbi_c, coupon_pct=8.5)
    assert hit_c is not None
    assert hit_c.confluence_score == 5

    # Inverse / flat ticket ratio rejected
    bars_inv, rgbi_inv = _make_ofz_tkt_med_asym_bars(up_num_trades=100, dn_num_trades=40)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_inv, rgbi_bars=rgbi_inv, coupon_pct=8.5) is None
    bars_eq, rgbi_eq = _make_ofz_tkt_med_asym_bars(up_num_trades=100, dn_num_trades=100)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_eq, rgbi_bars=rgbi_eq, coupon_pct=8.5) is None
    # Missing NUMTRADES rejected
    bars_nont, rgbi_nont = _make_ofz_tkt_med_asym_bars(up_num_trades=0, dn_num_trades=100)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_nont, rgbi_bars=rgbi_nont, coupon_pct=8.5) is None
    # Duration > 1100d, non-SU26, TQCB, FX alias, <40M, RGBI selloff, date shift rejected
    bars_ld, rgbi_ld = _make_ofz_tkt_med_asym_bars(last_dur=1250.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=8.5) is None
    assert fn("SU29030RMFS2", "SU29030RMFS2_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=8.5) is None
    bars_lv, rgbi_lv = _make_ofz_tkt_med_asym_bars(last_val=35_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=8.5) is None
    bars_rg, rgbi_rg = _make_ofz_tkt_med_asym_bars(rgbi_last=107.5)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=8.5) is None
    bars_mis, rgbi_mis = _make_ofz_tkt_med_asym_bars(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=8.5) is None


def _make_corp_quiet_range_bars(
    *,
    hist_half_range: float = 0.12,
    last_open: float = 99.0,
    last_high: float = 99.22,
    last_low: float = 98.95,
    last_close: float = 99.20,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 520.0,
    prev_dur: float = 521.0,
    coupon_pct: float | None = 15.0,
    rgbi_last: float = 109.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 10, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 24
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            o, h, lo, c = last_open, last_high, last_low, last_close
            val, yld, dur = last_val, last_yld, last_dur
        else:
            o, c = 99.0, 99.02
            h, lo = 99.0 + hist_half_range, 99.0 - hist_half_range
            val, yld, dur = 50_000_000.0, 16.5, prev_dur
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=val,
                yield_close=yld,
                duration_days=dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_c = rgbi_last if is_last else 109.0
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_corp_quiet_range_absorb_long_fires_and_guards() -> None:
    sig = "bond_corp_quiet_range_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_quiet_range_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_quiet_range_bars(hist_half_range=0.12)
    cands = detect_bond_lab_candidates(
        "RU000A10QRNG",
        "RU000A10QRNG_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБ 1P10",
        coupon_pct=15.0,
        duration_days=520.0,
        days_to_maturity=600,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Wide 20d range (>0.35%) rejected
    bars_w, rgbi_w = _make_corp_quiet_range_bars(hist_half_range=0.30)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_w, rgbi_bars=rgbi_w, coupon_pct=15.0) is None
    # No absorption (weak close near low) rejected
    bars_na, rgbi_na = _make_corp_quiet_range_bars(last_open=99.2, last_high=99.25, last_low=98.9, last_close=98.95)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_na, rgbi_bars=rgbi_na, coupon_pct=15.0) is None
    # Causal yield > 20%, TQOB, FX alias, low coupon, <40M, offer jump, near maturity, RGBI selloff, date shift rejected
    bars_hy, rgbi_hy = _make_corp_quiet_range_bars(last_yld=21.0)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_hy, rgbi_bars=rgbi_hy, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=15.0) is None
    bars_c4, rgbi_c4 = _make_corp_quiet_range_bars(coupon_pct=4.0)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_c4, rgbi_bars=rgbi_c4, coupon_pct=4.0) is None
    bars_c0, rgbi_c0 = _make_corp_quiet_range_bars(coupon_pct=None)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_c0, rgbi_bars=rgbi_c0, coupon_pct=None) is None
    bars_lv, rgbi_lv = _make_corp_quiet_range_bars(last_val=35_000_000.0)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=15.0) is None
    bars_oj, rgbi_oj = _make_corp_quiet_range_bars(prev_dur=900.0)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_oj, rgbi_bars=rgbi_oj, coupon_pct=15.0) is None
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0, days_to_maturity=90) is None
    bars_rg, rgbi_rg = _make_corp_quiet_range_bars(rgbi_last=107.5)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=15.0) is None
    bars_mis, rgbi_mis = _make_corp_quiet_range_bars(shift_last_rgbi_days=1)
    assert fn("RU000A10QRNG", "RU000A10QRNG_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=15.0) is None


def _make_ofz_salience_bars(
    *,
    salient_down: bool = True,
    last_dur: float = 780.0,
    prev_dur: float = 781.0,
    last_val: float = 60_000_000.0,
    last_yld: float = 15.2,
    coupon_pct: float | None = 8.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 24
    b_close = 95.0
    rg_close = 109.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        # Inject one sharp salient relative loss (or gain) with small steady drift otherwise.
        if i == 10:
            b_ret = -0.015 if salient_down else 0.015
            rg_ret = 0.002 if salient_down else -0.002
        elif i == 14:
            b_ret = -0.012 if salient_down else 0.012
            rg_ret = 0.001 if salient_down else -0.001
        else:
            b_ret = 0.002 if salient_down else -0.002
            rg_ret = 0.0
        if is_last and rgbi_last_drop_pct != 0.0:
            rg_ret = rgbi_last_drop_pct / 100.0
        b_close *= 1.0 + b_ret
        rg_close *= 1.0 + rg_ret
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_close * 0.999,
                high=b_close * 1.002,
                low=b_close * 0.998,
                close=b_close,
                volume=1000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_salience_rgbi_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_salience_rgbi_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_salience_rgbi_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_ofz_salience_bars(salient_down=True)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=8.5,
        duration_days=780.0,
        days_to_maturity=950,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Salient upside gains (positive ST) rejected
    bars_up, rgbi_up = _make_ofz_salience_bars(salient_down=False)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_up, rgbi_bars=rgbi_up, coupon_pct=8.5) is None
    # Duration > 1100d, non-SU26, TQCB, FX alias, <40M, missing coupon, RGBI 5d selloff, date shift rejected
    bars_ld, rgbi_ld = _make_ofz_salience_bars(last_dur=1250.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=8.5) is None
    assert fn("SU29030RMFS2", "SU29030RMFS2_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=8.5) is None
    bars_lv, rgbi_lv = _make_ofz_salience_bars(last_val=35_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=8.5) is None
    bars_nc, rgbi_nc = _make_ofz_salience_bars(coupon_pct=None)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None) is None
    bars_rg, rgbi_rg = _make_ofz_salience_bars(rgbi_last_drop_pct=-1.2)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=8.5) is None
    bars_mis, rgbi_mis = _make_ofz_salience_bars(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=8.5) is None


def _make_corp_gspread_ac1_fixture(
    *,
    oscillating: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 540.0,
    prev_dur: float = 541.0,
    last_val: float = 55_000_000.0,
    coupon_pct: float | None = 15.0,
    green_absorb: bool = True,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    count = 34
    g_val = 2.0
    rg_close = 109.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        # Oscillating first-differences yield AC1(Δg4) ~ -1.0; trending steps yield AC1 > 0.
        if i >= 1:
            if oscillating:
                g_val += 0.12 if i % 2 == 0 else -0.12
            else:
                g_val += 0.04 + 0.004 * i
        if is_last and rgbi_last_drop_pct != 0.0:
            rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
        b_open = 98.0 if green_absorb else 98.5
        b_close = 98.4 if green_absorb else 98.1
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_open,
                high=98.5,
                low=97.9,
                close=b_close,
                volume=1000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
        peer_g4[ts.date()] = {"RU000A10GAC1": ("RZD", g_val)}
    return tuple(bars), tuple(rgbi), peer_g4


def test_corp_gspread_ac1_absorb_long_fires_and_guards() -> None:
    sig = "bond_corp_gspread_ac1_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_gspread_ac1_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_g4 = _make_corp_gspread_ac1_fixture(oscillating=True)
    cands = detect_bond_lab_candidates(
        "RU000A10GAC1",
        "RU000A10GAC1_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-60R",
        coupon_pct=15.0,
        duration_days=540.0,
        days_to_maturity=600,
        peer_g4_by_date=peer_g4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Strictly lagged: perturbing current bar's g4 must NOT alter the decision
    peer_perturbed = dict(peer_g4)
    peer_perturbed[bars[-1].ts.date()] = {"RU000A10GAC1": ("RZD", 4.99)}
    assert (
        fn(
            "RU000A10GAC1",
            "RU000A10GAC1_TQCB",
            bars,
            rgbi_bars=rgbi,
            alias="РЖД 1Р-60R",
            coupon_pct=15.0,
            peer_g4_by_date=peer_perturbed,
        )
        is not None
    )

    # Rejects trending/drifting G-spread (AC1 > -0.15), missing peer_g4, TQOB, FX/sub, yld>20%, <40M, red bar, RGBI drop, date shift
    bars_tr, rgbi_tr, peer_tr = _make_corp_gspread_ac1_fixture(oscillating=False)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_tr, rgbi_bars=rgbi_tr, coupon_pct=15.0, peer_g4_by_date=peer_tr) is None
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=15.0, peer_g4_by_date=peer_g4) is None
    bars_hy, rgbi_hy, peer_hy = _make_corp_gspread_ac1_fixture(last_yld=21.5)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_hy, rgbi_bars=rgbi_hy, coupon_pct=15.0, peer_g4_by_date=peer_hy) is None
    bars_lv, rgbi_lv, peer_lv = _make_corp_gspread_ac1_fixture(last_val=35_000_000.0)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=15.0, peer_g4_by_date=peer_lv) is None
    bars_red, rgbi_red, peer_red = _make_corp_gspread_ac1_fixture(green_absorb=False)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_red, rgbi_bars=rgbi_red, coupon_pct=15.0, peer_g4_by_date=peer_red) is None
    bars_rg, rgbi_rg, peer_rg = _make_corp_gspread_ac1_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=15.0, peer_g4_by_date=peer_rg) is None
    bars_mis, rgbi_mis, peer_mis = _make_corp_gspread_ac1_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=15.0, peer_g4_by_date=peer_mis) is None
    bars_nc, rgbi_nc, peer_nc = _make_corp_gspread_ac1_fixture(coupon_pct=None)
    assert fn("RU000A10GAC1", "RU000A10GAC1_TQCB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None, peer_g4_by_date=peer_nc) is None


def _make_corp_lambda_asym_fixture(
    *,
    up_step: float = 0.16,
    dn_step: float = 0.12,
    up_val: float = 20_000_000.0,
    dn_val: float = 50_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 540.0,
    prev_dur: float = 541.0,
    last_val: float = 55_000_000.0,
    coupon_pct: float | None = 15.0,
    green_absorb: bool = True,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 24
    px = 98.0
    rg_close = 109.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            if rgbi_last_drop_pct != 0.0:
                rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
            b_open = px - 0.1 if green_absorb else px + 0.3
            b_close = px + 0.2 if green_absorb else px - 0.1
            b_high = max(b_open, b_close) + 0.05
            b_low = min(b_open, b_close) - 0.1
            b_val = last_val
        else:
            delta = up_step if i % 2 == 0 else -dn_step
            new_px = px + delta
            b_open, b_close = px, new_px
            b_high = max(b_open, b_close) + 0.04
            b_low = min(b_open, b_close) - 0.04
            b_val = up_val if delta > 0 else dn_val
            px = new_px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_open,
                high=b_high,
                low=b_low,
                close=b_close,
                volume=1000.0,
                value_rub=b_val,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_corp_lambda_asym_absorb_long_fires_and_guards() -> None:
    sig = "bond_corp_lambda_asym_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_lambda_asym_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Low-vol fixture: up_lam ~ 0.0082/M vs dn_lam ~ 0.0024/M -> ratio ~ 3.4x >= 1.50x, vol20 <= 0.25% -> score 5
    bars, rgbi = _make_corp_lambda_asym_fixture(up_step=0.16, dn_step=0.12, up_val=20_000_000.0, dn_val=50_000_000.0)
    cands = detect_bond_lab_candidates(
        "RU000A10LAM1",
        "RU000A10LAM1_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-65R",
        coupon_pct=15.0,
        duration_days=540.0,
        days_to_maturity=600,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Higher-vol fixture (vol20 > 0.25%) still fires with confluence_score == 4
    bars_hv, rgbi_hv = _make_corp_lambda_asym_fixture(up_step=0.40, dn_step=0.35, up_val=20_000_000.0, dn_val=50_000_000.0)
    hit_hv = fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_hv, rgbi_bars=rgbi_hv, alias="РЖД 1Р-65R", coupon_pct=15.0)
    assert hit_hv is not None
    assert hit_hv.confluence_score == 4

    # Inverted impact (sellers move price more per RUB than buyers) rejected
    bars_inv, rgbi_inv = _make_corp_lambda_asym_fixture(up_step=0.12, dn_step=0.20, up_val=50_000_000.0, dn_val=20_000_000.0)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_inv, rgbi_bars=rgbi_inv, coupon_pct=15.0) is None
    # Guards: TQOB, FX alias, yld>20%, <40M, red bar, RGBI drop, date shift, missing coupon
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=12.0) is None
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars, rgbi_bars=rgbi, alias="Полюс CNY", coupon_pct=15.0) is None
    bars_hy, rgbi_hy = _make_corp_lambda_asym_fixture(last_yld=21.5)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_hy, rgbi_bars=rgbi_hy, coupon_pct=15.0) is None
    bars_lv, rgbi_lv = _make_corp_lambda_asym_fixture(last_val=35_000_000.0)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=15.0) is None
    bars_red, rgbi_red = _make_corp_lambda_asym_fixture(green_absorb=False)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_red, rgbi_bars=rgbi_red, coupon_pct=15.0) is None
    bars_rg, rgbi_rg = _make_corp_lambda_asym_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=15.0) is None
    bars_mis, rgbi_mis = _make_corp_lambda_asym_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=15.0) is None
    bars_nc, rgbi_nc = _make_corp_lambda_asym_fixture(coupon_pct=None)
    assert fn("RU000A10LAM1", "RU000A10LAM1_TQCB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None) is None


def _make_ofz_cgw_vol_cont_fixture(
    *,
    continuation: bool = True,
    last_dur: float = 720.0,
    prev_dur: float = 721.0,
    last_yld: float = 15.2,
    last_val: float = 55_000_000.0,
    coupon_pct: float | None = 9.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    last_close_delta: float = -0.25,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    # High-volume impulse followed by same-sign follow-through (CGW r >> +0.25); reversed if continuation=False.
    pattern = (
        (+0.30, 80_000_000.0),
        (+0.22, 20_000_000.0),
        (-0.30, 80_000_000.0),
        (-0.22, 20_000_000.0),
    ) if continuation else (
        (+0.30, 80_000_000.0),
        (-0.28, 20_000_000.0),
        (-0.30, 80_000_000.0),
        (+0.28, 20_000_000.0),
    )
    count = 24
    px = 98.0
    rg_close = 109.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            if rgbi_last_drop_pct != 0.0:
                rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
            b_open = px
            b_close = px + last_close_delta
            b_val = last_val
        else:
            delta, b_val = pattern[i % len(pattern)]
            b_open = px
            b_close = px + delta
            px = b_close
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_open,
                high=max(b_open, b_close) + 0.04,
                low=min(b_open, b_close) - 0.04,
                close=b_close,
                volume=1000.0,
                value_rub=b_val,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_cgw_vol_cont_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_cgw_vol_cont_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_cgw_vol_cont_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Works even on a red current bar (NOABS) with zero curve/HPW/NUMTRADES dependency.
    bars, rgbi = _make_ofz_cgw_vol_cont_fixture(continuation=True, last_close_delta=-0.25)
    cands = detect_bond_lab_candidates(
        "SU26237RMFS6",
        "SU26237RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26237",
        coupon_pct=9.0,
        duration_days=720.0,
        days_to_maturity=800,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Reversal regime (negative CGW correlation) rejected
    bars_rev, rgbi_rev = _make_ofz_cgw_vol_cont_fixture(continuation=False)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_rev, rgbi_bars=rgbi_rev, coupon_pct=9.0) is None
    # Guards: non-SU26, TQCB, CNY alias, dur>1100d, <40M, RGBI drop, date shift, missing coupon
    assert fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=9.0) is None
    bars_ld, rgbi_ld = _make_ofz_cgw_vol_cont_fixture(last_dur=1350.0, prev_dur=1351.0)
    assert fn("SU26248RMFS3", "SU26248RMFS3_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=12.0) is None
    bars_lv, rgbi_lv = _make_ofz_cgw_vol_cont_fixture(last_val=35_000_000.0)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=9.0) is None
    bars_rg, rgbi_rg = _make_ofz_cgw_vol_cont_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=9.0) is None
    bars_mis, rgbi_mis = _make_ofz_cgw_vol_cont_fixture(shift_last_rgbi_days=1)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=9.0) is None
    bars_nc, rgbi_nc = _make_ofz_cgw_vol_cont_fixture(coupon_pct=None)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None) is None


def _make_corp_gspread_widen_vol_fixture(
    *,
    widen_heavy: bool = True,
    step_abs: float = 0.05,
    last_yld: float = 17.5,
    last_dur: float = 550.0,
    prev_dur: float = 551.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    dg_jump: float = 0.0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    tk = "RU000A10TEST"
    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    count = 30
    px = 99.0
    rg_close = 109.0
    g4 = 2.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if i > 0:
            if dg_jump != 0.0 and i == 10:
                g4 += dg_jump
            elif i % 2 == 1:
                g4 += 0.08  # widening
                b_val = 90_000_000.0 if widen_heavy else 45_000_000.0
            else:
                g4 -= 0.08  # tightening
                b_val = 45_000_000.0 if widen_heavy else 90_000_000.0
            px += step_abs if i % 2 == 0 else -step_abs
        else:
            b_val = 50_000_000.0
        if dg_jump != 0.0 and i == 10:
            b_val = 150_000_000.0
        if is_last:
            b_val = last_val
            if rgbi_last_drop_pct != 0.0:
                rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=px,
                high=px + 0.05,
                low=px - 0.05,
                close=px,
                volume=1000.0,
                value_rub=b_val,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        peer_g4[ts.date()] = {tk: ("TEST", g4)}
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
    return tk, tuple(bars), tuple(rgbi), peer_g4


def test_corp_gspread_widen_vol_long_fires_and_guards() -> None:
    sig = "bond_corp_gspread_widen_vol_long"
    fn = bond_lab_patterns.detect_bond_corp_gspread_widen_vol_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Low-vol fixture -> confluence_score == 5
    tk, bars, rgbi, pg4 = _make_corp_gspread_widen_vol_fixture(widen_heavy=True, step_abs=0.05)
    cands = detect_bond_lab_candidates(
        tk,
        f"{tk}_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ТЕСТ БО 01",
        coupon_pct=15.0,
        duration_days=550.0,
        days_to_maturity=700,
        peer_g4_by_date=pg4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 5
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Higher-vol fixture -> confluence_score == 4
    tk_hv, bars_hv, rgbi_hv, pg4_hv = _make_corp_gspread_widen_vol_fixture(widen_heavy=True, step_abs=0.45)
    hit_hv = fn(tk_hv, f"{tk_hv}_TQCB", bars_hv, rgbi_bars=rgbi_hv, coupon_pct=15.0, peer_g4_by_date=pg4_hv)
    assert hit_hv is not None
    assert hit_hv.confluence_score == 4

    # Tightening-heavy (opposite) rejected
    tk_o, bars_o, rgbi_o, pg4_o = _make_corp_gspread_widen_vol_fixture(widen_heavy=False)
    assert fn(tk_o, f"{tk_o}_TQCB", bars_o, rgbi_bars=rgbi_o, coupon_pct=15.0, peer_g4_by_date=pg4_o) is None
    # Guards: missing peer_g4, TQOB, yld>20, CNY, dur>950, <40M, RGBI drop, date shift, missing coupon, short bars
    assert fn(tk, f"{tk}_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=None) is None
    assert fn(tk, f"{tk}_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn(tk, f"{tk}_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn(tk, f"{tk}_TQCB", bars[:26], rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=pg4) is None
    tk_hy, bars_hy, rgbi_hy, pg4_hy = _make_corp_gspread_widen_vol_fixture(last_yld=21.5)
    assert fn(tk_hy, f"{tk_hy}_TQCB", bars_hy, rgbi_bars=rgbi_hy, coupon_pct=15.0, peer_g4_by_date=pg4_hy) is None
    tk_ld, bars_ld, rgbi_ld, pg4_ld = _make_corp_gspread_widen_vol_fixture(last_dur=1050.0, prev_dur=1051.0)
    assert fn(tk_ld, f"{tk_ld}_TQCB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=15.0, peer_g4_by_date=pg4_ld) is None
    tk_lv, bars_lv, rgbi_lv, pg4_lv = _make_corp_gspread_widen_vol_fixture(last_val=35_000_000.0)
    assert fn(tk_lv, f"{tk_lv}_TQCB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=15.0, peer_g4_by_date=pg4_lv) is None
    tk_rg, bars_rg, rgbi_rg, pg4_rg = _make_corp_gspread_widen_vol_fixture(rgbi_last_drop_pct=-1.2)
    assert fn(tk_rg, f"{tk_rg}_TQCB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=15.0, peer_g4_by_date=pg4_rg) is None
    tk_ms, bars_ms, rgbi_ms, pg4_ms = _make_corp_gspread_widen_vol_fixture(shift_last_rgbi_days=1)
    assert fn(tk_ms, f"{tk_ms}_TQCB", bars_ms, rgbi_bars=rgbi_ms, coupon_pct=15.0, peer_g4_by_date=pg4_ms) is None
    tk_nc, bars_nc, rgbi_nc, pg4_nc = _make_corp_gspread_widen_vol_fixture(coupon_pct=None)
    assert fn(tk_nc, f"{tk_nc}_TQCB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None, peer_g4_by_date=pg4_nc) is None


def _make_ofz_ret_vol_corr_fixture(
    *,
    positive: bool = True,
    last_dur: float = 700.0,
    prev_dur: float = 701.0,
    last_yld: float = 14.5,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 9.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    last_close_delta: float = -0.25,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    count = 24
    px = 98.0
    rg_close = 109.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            b_open = px
            b_close = px + last_close_delta
            b_val = last_val
            if rgbi_last_drop_pct != 0.0:
                rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
        else:
            up = i % 2 == 0
            delta = 0.20 if up else -0.20
            b_open = px
            b_close = px + delta
            px = b_close
            if positive:
                b_val = 120_000_000.0 if up else 30_000_000.0
            else:
                b_val = 30_000_000.0 if up else 120_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_open,
                high=max(b_open, b_close) + 0.04,
                low=min(b_open, b_close) - 0.04,
                close=b_close,
                volume=1000.0,
                value_rub=b_val,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_ret_vol_corr_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_ret_vol_corr_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_ret_vol_corr_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Works even on a red current bar (NOABS) with zero curve/HPW/NUMTRADES dependency.
    bars, rgbi = _make_ofz_ret_vol_corr_fixture(positive=True, last_close_delta=-0.25)
    cands = detect_bond_lab_candidates(
        "SU26237RMFS6",
        "SU26237RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26237",
        coupon_pct=9.0,
        duration_days=700.0,
        days_to_maturity=800,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative correlation (opposite) rejected
    bars_neg, rgbi_neg = _make_ofz_ret_vol_corr_fixture(positive=False)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_neg, rgbi_bars=rgbi_neg, coupon_pct=9.0) is None
    # Guards: non-SU26, TQCB, CNY, dur>1100, <40M, RGBI drop, date shift, missing coupon
    assert fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=9.0) is None
    bars_ld, rgbi_ld = _make_ofz_ret_vol_corr_fixture(last_dur=1350.0, prev_dur=1351.0)
    assert fn("SU26248RMFS3", "SU26248RMFS3_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=12.0) is None
    bars_lv, rgbi_lv = _make_ofz_ret_vol_corr_fixture(last_val=35_000_000.0)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=9.0) is None
    bars_rg, rgbi_rg = _make_ofz_ret_vol_corr_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=9.0) is None
    bars_mis, rgbi_mis = _make_ofz_ret_vol_corr_fixture(shift_last_rgbi_days=1)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=9.0) is None
    bars_nc, rgbi_nc = _make_ofz_ret_vol_corr_fixture(coupon_pct=None)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None) is None


def _make_ofz_low_beta_fixture(
    *,
    beta_slope: float = 0.15,
    last_dur: float = 700.0,
    prev_dur: float = 701.0,
    last_yld: float = 14.5,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 9.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    last_close_delta: float = -0.20,
    count: int = 24,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    px = 98.0
    rg_close = 109.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            b_open = px
            b_close = px + last_close_delta
            if rgbi_last_drop_pct != 0.0:
                rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
        else:
            rg_ret = 0.40 if i % 2 == 0 else -0.40
            rg_close *= 1.0 + rg_ret / 100.0
            b_open = px
            b_close = px * (1.0 + (beta_slope * rg_ret) / 100.0)
            px = b_close
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_open,
                high=max(b_open, b_close) + 0.04,
                low=min(b_open, b_close) - 0.04,
                close=b_close,
                volume=1000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_ofz_low_beta_rgbi_s1100_long_fires_and_guards() -> None:
    sig = "bond_ofz_low_beta_rgbi_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_low_beta_rgbi_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Fires even on a red current bar (NOABS) with zero vol/curve/HPW/NUMTRADES dependency.
    bars, rgbi = _make_ofz_low_beta_fixture(beta_slope=0.15, last_close_delta=-0.20)
    cands = detect_bond_lab_candidates(
        "SU26237RMFS6",
        "SU26237RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26237",
        coupon_pct=9.0,
        duration_days=700.0,
        days_to_maturity=800,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # High beta (opposite) rejected
    bars_hi, rgbi_hi = _make_ofz_low_beta_fixture(beta_slope=0.65)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_hi, rgbi_bars=rgbi_hi, coupon_pct=9.0) is None
    # Strictly lagged: extreme current-bar jump does not alter lagged beta decision
    bars_lag, rgbi_lag = _make_ofz_low_beta_fixture(beta_slope=0.15, last_close_delta=3.0)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_lag, rgbi_bars=rgbi_lag, coupon_pct=9.0) is not None
    # Guards: short bars, non-SU26, TQCB, CNY, dur>1100, <40M, RGBI drop, date shift, missing coupon
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars[:22], rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU29010RMFS4", "SU29010RMFS4_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=9.0) is None
    bars_ld, rgbi_ld = _make_ofz_low_beta_fixture(last_dur=1350.0, prev_dur=1351.0)
    assert fn("SU26248RMFS3", "SU26248RMFS3_TQOB", bars_ld, rgbi_bars=rgbi_ld, coupon_pct=12.0) is None
    bars_lv, rgbi_lv = _make_ofz_low_beta_fixture(last_val=35_000_000.0)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_lv, rgbi_bars=rgbi_lv, coupon_pct=9.0) is None
    bars_rg, rgbi_rg = _make_ofz_low_beta_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_rg, rgbi_bars=rgbi_rg, coupon_pct=9.0) is None
    bars_mis, rgbi_mis = _make_ofz_low_beta_fixture(shift_last_rgbi_days=1)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_mis, rgbi_bars=rgbi_mis, coupon_pct=9.0) is None
    bars_nc, rgbi_nc = _make_ofz_low_beta_fixture(coupon_pct=None)
    assert fn("SU26237RMFS6", "SU26237RMFS6_TQOB", bars_nc, rgbi_bars=rgbi_nc, coupon_pct=None) is None


def _make_corp_hy_cmom60_fixture(
    *,
    g4_val: float = 2.6,
    self_cmom: float = 1.8,
    peer_cmoms: tuple[float, ...] = (-0.5, -0.2, 0.0, 0.2, 0.4, 0.6, 0.8, 1.0, 1.2),
    last_open: float = 99.0,
    last_high: float = 99.3,
    last_low: float = 98.7,
    last_close: float = 99.2,
    last_dur: float = 500.0,
    prev_dur: float = 501.0,
    last_yld: float = 17.5,
    last_val: float = 55_000_000.0,
    coupon_pct: float | None = 16.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    count: int = 66,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 7, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    px = 98.0
    rg_close = 110.0
    for i in range(count):
        ts = base + timedelta(days=i)
        is_last = i == count - 1
        if is_last:
            b_open, b_high, b_low, b_close = last_open, last_high, last_low, last_close
            if rgbi_last_drop_pct != 0.0:
                rg_close *= 1.0 + rgbi_last_drop_pct / 100.0
        else:
            rg_ret = 0.30 if i % 2 == 0 else -0.30
            rg_close *= 1.0 + rg_ret / 100.0
            b_open = px
            b_close = px * (1.0 + (0.20 * rg_ret + 0.03) / 100.0)
            b_high = max(b_open, b_close) + 0.05
            b_low = min(b_open, b_close) - 0.05
            px = b_close
        bars.append(
            BondDailyBar(
                ts=ts,
                open=b_open,
                high=b_high,
                low=b_low,
                close=b_close,
                volume=1000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur if is_last else prev_dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close + 0.1, low=rg_close - 0.1, close=rg_close, volume=0.0))

    last_date = bars[-1].ts.date()
    peer_g4 = {last_date: {"RU000A10HY01": ("ISS_A", g4_val)}}
    cm_day = {"RU000A10HY01": ("ISS_A", self_cmom)}
    for idx, pv in enumerate(peer_cmoms):
        cm_day[f"RU000A10P{idx:03d}"] = (f"ISS_P{idx}", pv)
    peer_cm = {last_date: cm_day}
    return tuple(bars), tuple(rgbi), peer_g4, peer_cm


def test_corp_hy_cmom60_absorb_long_fires_and_guards() -> None:
    sig = "bond_corp_hy_cmom60_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_hy_cmom60_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_g4, peer_cm = _make_corp_hy_cmom60_fixture()
    rg_map = {b.ts.date(): b.close for b in rgbi}
    cm_val = bond_lab_patterns.compute_bond_lagged_cmom60(bars, rg_map, len(bars) - 1, window=60)
    assert cm_val is not None and cm_val > 1.5

    cands = detect_bond_lab_candidates(
        "RU000A10HY01",
        "RU000A10HY01_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="КОРП ХАЙИЛД 1Р",
        coupon_pct=16.0,
        duration_days=500.0,
        days_to_maturity=600,
        peer_g4_by_date=peer_g4,
        peer_cmom60_by_date=peer_cm,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Backward-compatible None peer_cmom60_by_date returns None
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    # IG (g4 <= 2.0) rejected
    _, _, ig_g4, _ = _make_corp_hy_cmom60_fixture(g4_val=1.5)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=ig_g4, peer_cmom60_by_date=peer_cm) is None
    # Distress (g4 > 5.5) rejected
    _, _, ds_g4, _ = _make_corp_hy_cmom60_fixture(g4_val=6.0)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=ds_g4, peer_cmom60_by_date=peer_cm) is None
    # Low rank rejected
    _, _, _, low_cm = _make_corp_hy_cmom60_fixture(self_cmom=-0.1)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=peer_g4, peer_cmom60_by_date=low_cm) is None
    # Fewer than 8 LOO peers rejected
    _, _, _, few_cm = _make_corp_hy_cmom60_fixture(peer_cmoms=(0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6))
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=peer_g4, peer_cmom60_by_date=few_cm) is None
    # Non-absorption red candle rejected
    b_red, r_red, g_red, c_red = _make_corp_hy_cmom60_fixture(last_open=99.2, last_high=99.3, last_low=98.7, last_close=98.8)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_red, rgbi_bars=r_red, coupon_pct=16.0, peer_g4_by_date=g_red, peer_cmom60_by_date=c_red) is None
    # Guards: TQOB, CNY, yld>20, <40M, RGBI drop, date shift, missing coupon, dur out of bounds
    assert fn("RU000A10HY01", "RU000A10HY01_TQOB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=peer_g4, peer_cmom60_by_date=peer_cm) is None
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, alias="БОНД CNY", coupon_pct=16.0, peer_g4_by_date=peer_g4, peer_cmom60_by_date=peer_cm) is None
    b_y, r_y, g_y, c_y = _make_corp_hy_cmom60_fixture(last_yld=21.5)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_y, rgbi_bars=r_y, coupon_pct=16.0, peer_g4_by_date=g_y, peer_cmom60_by_date=c_y) is None
    b_lv, r_lv, g_lv, c_lv = _make_corp_hy_cmom60_fixture(last_val=35_000_000.0)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=16.0, peer_g4_by_date=g_lv, peer_cmom60_by_date=c_lv) is None
    b_rg, r_rg, g_rg, c_rg = _make_corp_hy_cmom60_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=16.0, peer_g4_by_date=g_rg, peer_cmom60_by_date=c_rg) is None
    b_ms, r_ms, g_ms, c_ms = _make_corp_hy_cmom60_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=16.0, peer_g4_by_date=g_ms, peer_cmom60_by_date=c_ms) is None
    b_nc, r_nc, g_nc, c_nc = _make_corp_hy_cmom60_fixture(coupon_pct=None)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, peer_g4_by_date=g_nc, peer_cmom60_by_date=c_nc) is None
    b_du, r_du, g_du, c_du = _make_corp_hy_cmom60_fixture(last_dur=1100.0, prev_dur=1101.0)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_du, rgbi_bars=r_du, coupon_pct=16.0, peer_g4_by_date=g_du, peer_cmom60_by_date=c_du) is None


def test_corp_cmom60_gspread_pullback_long_fires_and_guards() -> None:
    sig = "bond_corp_cmom60_gspread_pullback_long"
    fn = bond_lab_patterns.detect_bond_corp_cmom60_gspread_pullback_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_TYPES
    assert sig in SWING_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Reuse fixture with a red last candle too (verifies NOABS: no absorption candle requirement!).
    bars, rgbi, _, _ = _make_corp_hy_cmom60_fixture(
        last_open=99.2,
        last_high=99.3,
        last_low=98.7,
        last_close=98.8,
        last_yld=17.5,
        last_val=55_000_000.0,
    )
    d_lag = bars[-2].ts.date()
    d_p6 = bars[-7].ts.date()
    peer_g4 = {
        d_p6: {"RU000A10HY01": ("ISS_A", 1.70)},
        d_lag: {"RU000A10HY01": ("ISS_A", 1.88)},  # IG works too, dg4_5d = +0.18 >= +0.10
    }
    cands = detect_bond_lab_candidates(
        "RU000A10HY01",
        "RU000A10HY01_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-60R",
        coupon_pct=16.0,
        duration_days=500.0,
        days_to_maturity=600,
        peer_g4_by_date=peer_g4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Backward-compatible None peer_g4_by_date -> None
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, coupon_pct=16.0) is None
    # Insufficient pullback (dg4_5d < 0.10) -> None
    assert fn(
        "RU000A10HY01",
        "RU000A10HY01_TQCB",
        bars,
        rgbi_bars=rgbi,
        coupon_pct=16.0,
        peer_g4_by_date={d_p6: {"RU000A10HY01": ("ISS_A", 1.80)}, d_lag: {"RU000A10HY01": ("ISS_A", 1.88)}},
    ) is None
    # Jump > 2.0 pp (data anomaly) -> None
    assert fn(
        "RU000A10HY01",
        "RU000A10HY01_TQCB",
        bars,
        rgbi_bars=rgbi,
        coupon_pct=16.0,
        peer_g4_by_date={d_p6: {"RU000A10HY01": ("ISS_A", 1.00)}, d_lag: {"RU000A10HY01": ("ISS_A", 3.50)}},
    ) is None
    # Distress g4 > 5.5 -> None
    assert fn(
        "RU000A10HY01",
        "RU000A10HY01_TQCB",
        bars,
        rgbi_bars=rgbi,
        coupon_pct=16.0,
        peer_g4_by_date={d_p6: {"RU000A10HY01": ("ISS_A", 5.40)}, d_lag: {"RU000A10HY01": ("ISS_A", 5.65)}},
    ) is None
    # Strictly lagged: current bar g4 is ignored if prev/p6 are absent
    assert fn(
        "RU000A10HY01",
        "RU000A10HY01_TQCB",
        bars,
        rgbi_bars=rgbi,
        coupon_pct=16.0,
        peer_g4_by_date={bars[-1].ts.date(): {"RU000A10HY01": ("ISS_A", 3.00)}, d_p6: {"RU000A10HY01": ("ISS_A", 1.70)}},
    ) is None
    # Negative cmom60 rejected
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 7, 1, tzinfo=UTC)
    bars_dn: list[BondDailyBar] = []
    rgbi_dn: list[DailyBar] = []
    px, rg_c = 100.0, 110.0
    for i in range(66):
        ts = base + timedelta(days=i)
        rg_ret = 0.30 if i % 2 == 0 else -0.30
        rg_c *= 1.0 + rg_ret / 100.0
        b_open = px
        b_close = px * (1.0 + (0.20 * rg_ret - 0.04) / 100.0)
        px = b_close
        bars_dn.append(BondDailyBar(ts=ts, open=b_open, high=max(b_open, b_close) + 0.05, low=min(b_open, b_close) - 0.05, close=b_close, volume=1000.0, value_rub=50_000_000.0, yield_close=17.5, duration_days=500.0, coupon_pct=16.0))
        rgbi_dn.append(DailyBar(ts=ts, open=rg_c, high=rg_c + 0.1, low=rg_c - 0.1, close=rg_c, volume=0.0))
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", tuple(bars_dn), rgbi_bars=tuple(rgbi_dn), coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    # Guards: TQOB, CNY, yld>20, <40M, RGBI drop, date shift, missing coupon, dur out of bounds, short bars
    assert fn("RU000A10HY01", "RU000A10HY01_TQOB", bars, rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars, rgbi_bars=rgbi, alias="БОНД CNY", coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", bars[-40:], rgbi_bars=rgbi, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    b_y, r_y, _, _ = _make_corp_hy_cmom60_fixture(last_yld=21.5)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_y, rgbi_bars=r_y, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    b_lv, r_lv, _, _ = _make_corp_hy_cmom60_fixture(last_val=35_000_000.0)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    b_rg, r_rg, _, _ = _make_corp_hy_cmom60_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    b_ms, r_ms, _, _ = _make_corp_hy_cmom60_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None
    b_nc, r_nc, _, _ = _make_corp_hy_cmom60_fixture(coupon_pct=None)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, peer_g4_by_date=peer_g4) is None
    b_du, r_du, _, _ = _make_corp_hy_cmom60_fixture(last_dur=1100.0, prev_dur=1101.0)
    assert fn("RU000A10HY01", "RU000A10HY01_TQCB", b_du, rgbi_bars=r_du, coupon_pct=16.0, peer_g4_by_date=peer_g4) is None


def _make_corp_gap_share_fixture(
    *,
    gap_pct: float = 0.25,
    intra_pct: float = 0.10,
    last_yld: float = 16.5,
    last_dur: float = 500.0,
    last_val: float = 55_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    px, rg = 99.0, 110.0
    for i in range(25):
        ts = base + timedelta(days=i)
        if i == 24:
            # Current bar intentionally has tiny gap & huge intraday move to verify strict lag.
            op = px
            cl = px * 1.012
            val = last_val
            yld = last_yld
            dur = last_dur
        else:
            sg = 1.0 if i % 2 == 0 else -1.0
            op = px * (1.0 + sg * gap_pct / 100.0)
            cl = op * (1.0 - sg * intra_pct / 100.0)
            val = 50_000_000.0
            yld = 16.5
            dur = 500.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=op,
                high=max(op, cl) + 0.03,
                low=min(op, cl) - 0.03,
                close=cl,
                volume=1000.0,
                value_rub=val,
                yield_close=yld,
                duration_days=dur,
                coupon_pct=coupon_pct,
            )
        )
        px = cl
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if i == 24 else 0)
        if i == 24 and rgbi_last_drop_pct != 0.0:
            rg = rg * (1.0 + rgbi_last_drop_pct / 100.0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_gap_share_long_detection_and_guards() -> None:
    sig = "bond_corp_gap_share_long"
    fn = bond_lab_patterns.detect_bond_corp_gap_share_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_gap_share_fixture(gap_pct=0.25, intra_pct=0.10)
    cands = detect_bond_lab_candidates(
        "RU000A10GS01",
        "RU000A10GS01_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РОССЕТИ 1Р",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=600,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Low gap_share (intraday-dominated) -> None
    b_lo, r_lo = _make_corp_gap_share_fixture(gap_pct=0.05, intra_pct=0.35)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_lo, rgbi_bars=r_lo, coupon_pct=15.0) is None
    # Guards: TQOB, CNY, short bars, yld>20, <40M, RGBI drop, date shift, missing coupon, dur out of bounds
    assert fn("RU000A10GS01", "RU000A10GS01_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", bars, rgbi_bars=rgbi, alias="БОНД CNY", coupon_pct=15.0) is None
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", bars[-15:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    b_y, r_y = _make_corp_gap_share_fixture(last_yld=21.5)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_y, rgbi_bars=r_y, coupon_pct=15.0) is None
    b_lv, r_lv = _make_corp_gap_share_fixture(last_val=35_000_000.0)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_corp_gap_share_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_corp_gap_share_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_corp_gap_share_fixture(coupon_pct=None)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None
    b_du, r_du = _make_corp_gap_share_fixture(last_dur=1100.0)
    assert fn("RU000A10GS01", "RU000A10GS01_TQCB", b_du, rgbi_bars=r_du, coupon_pct=15.0) is None


def _make_ofz_lsc_dyres10_fixture(
    *,
    tail_cheapen_bp: float = 2.6,
    last_dur: float = 650.0,
    last_yld: float = 15.0,
    last_val: float = 120_000_000.0,
    coupon_pct: float | None = 11.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    import math

    base = datetime(2026, 8, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    curve: dict = {}
    durs = [220.0, 350.0, 500.0, 700.0, 950.0, 1250.0, 1550.0, 1850.0, 2150.0, 2450.0]
    lvl, slp, crv = 14.5, 0.35, -0.15
    y_bond = 14.7
    rg = 112.0
    x0 = math.log(3.0)
    for i in range(40):
        ts = base + timedelta(days=i)
        d_cur = ts.date()
        dl = 0.08 * math.sin(i * 0.7) + 0.03 * math.cos(i * 1.1)
        ds = 0.04 * math.cos(i * 0.5)
        dc = 0.03 * math.sin(i * 0.9)
        lvl += dl
        slp += ds
        crv += dc
        pts = []
        for idx_p, pd in enumerate(durs):
            dx = math.log(pd / 365.0) - x0
            py = lvl + slp * dx + crv * dx * dx
            pts.append((f"SU2620{idx_p}RMFS0", pd, py))
        curve[d_cur] = tuple(pts)
        # Bond tracks LSC cleanly until the last 10 lagged days (i=29..38), where it cheapens.
        if i == 39:
            y_cur = last_yld
        elif 29 <= i <= 38:
            y_bond += 0.8 * dl + 0.2 * ds + (tail_cheapen_bp / 100.0)
            y_cur = y_bond
        else:
            y_bond += 0.8 * dl + 0.2 * ds + 0.01 * math.sin(i * 1.9)
            y_cur = y_bond
        bars.append(
            BondDailyBar(
                ts=ts,
                open=96.0,
                high=96.3,
                low=95.8,
                close=96.1,
                volume=5000.0,
                value_rub=last_val if i == 39 else 80_000_000.0,
                yield_close=y_cur,
                duration_days=last_dur if i == 39 else 650.0,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if i == 39 else 0)
        if i == 39 and rgbi_last_drop_pct != 0.0:
            rg = rg * (1.0 + rgbi_last_drop_pct / 100.0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi), curve


def test_bond_ofz_lsc_dyres10_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_lsc_dyres10_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_lsc_dyres10_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, curve = _make_ofz_lsc_dyres10_fixture(tail_cheapen_bp=2.6)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=11.0,
        duration_days=650.0,
        days_to_maturity=900,
        ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Backward-compatible None curve -> None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=11.0) is None
    # Flat / negative residual -> None
    b_fl, r_fl, c_fl = _make_ofz_lsc_dyres10_fixture(tail_cheapen_bp=-2.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_fl, rgbi_bars=r_fl, coupon_pct=11.0, ofz_curve_by_date=c_fl) is None
    # Guards: TQCB, non-SU26, CNY, dur>1100, <40M, RGBI drop, date shift, missing coupon, short bars
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=11.0, ofz_curve_by_date=curve) is None
    assert fn("SU29014RMFS6", "SU29014RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=11.0, ofz_curve_by_date=curve) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=11.0, ofz_curve_by_date=curve) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars[-20:], rgbi_bars=rgbi, coupon_pct=11.0, ofz_curve_by_date=curve) is None
    b_du, r_du, c_du = _make_ofz_lsc_dyres10_fixture(last_dur=1350.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_du, rgbi_bars=r_du, coupon_pct=11.0, ofz_curve_by_date=c_du) is None
    b_lv, r_lv, c_lv = _make_ofz_lsc_dyres10_fixture(last_val=30_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=11.0, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_ofz_lsc_dyres10_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=11.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_ofz_lsc_dyres10_fixture(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=11.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_ofz_lsc_dyres10_fixture(coupon_pct=None)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nc, rgbi_bars=r_nc, coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_corp_ar_comp_fixture(
    *,
    n_bars: int = 66,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 500.0,
    coupon_pct: float | None = 15.0,
    recent_wide: bool = False,
    flat_hist: bool = False,
    bearish_last: bool = False,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    """Build deterministic TQCB fixture with high lagged AR20 and tight AR5 (or negative variants)."""
    from datetime import datetime, timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        # Alternate closes around mid with wide oscillation in older bars and tight in recent 6 lagged bars
        is_recent_lag = (n_bars - 7) <= i < (n_bars - 1)
        is_last = i == n_bars - 1
        if flat_hist:
            op, hi, lo, cl = 99.0, 99.01, 98.99, 99.0
        elif is_last:
            if bearish_last:
                op, hi, lo, cl = 99.4, 99.5, 98.6, 98.7
            else:
                op, hi, lo, cl = 98.9, 99.4, 98.7, 99.3
        elif is_recent_lag and not recent_wide:
            # Very tight close near midpoint -> near-zero AR5
            op, hi, lo, cl = 99.0, 99.08, 98.92, 99.01 if i % 2 == 0 else 98.99
        else:
            # High bid-ask bounce: close near high then low, midpoint shifted opposite -> large positive AR20
            if i % 2 == 0:
                op, hi, lo, cl = 99.0, 99.6, 98.4, 99.55
            else:
                op, hi, lo, cl = 99.0, 99.6, 98.4, 98.45
        bars.append(
            BondDailyBar(
                ts=ts,
                open=op,
                high=hi,
                low=lo,
                close=cl,
                volume=50_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rg_val = rg * (1.0 + rgbi_last_drop_pct / 100.0) if is_last and rgbi_last_drop_pct != 0.0 else rg
        rgbi.append(DailyBar(ts=rg_ts, open=rg_val, high=rg_val + 0.1, low=rg_val - 0.1, close=rg_val, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_abdi_ranaldo_comp_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_abdi_ranaldo_comp_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_abdi_ranaldo_comp_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_ar_comp_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A1082Y8",
        "RU000A1082Y8_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБО",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: wide AR5, flat AR20, bearish candle, unseasoned (<63 bars), TQOB, SU*, CNY, yld>20, <40M, RGBI drop, date shift, missing coupon
    b_w, r_w = _make_corp_ar_comp_fixture(recent_wide=True)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_w, rgbi_bars=r_w, coupon_pct=15.0) is None
    b_fl, r_fl = _make_corp_ar_comp_fixture(flat_hist=True)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_fl, rgbi_bars=r_fl, coupon_pct=15.0) is None
    b_br, r_br = _make_corp_ar_comp_fixture(bearish_last=True)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_br, rgbi_bars=r_br, coupon_pct=15.0) is None
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0) is None
    b_hy, r_hy = _make_corp_ar_comp_fixture(last_yld=22.0)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_lv, r_lv = _make_corp_ar_comp_fixture(last_val=30_000_000.0)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_corp_ar_comp_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_corp_ar_comp_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_corp_ar_comp_fixture(coupon_pct=None)
    assert fn("RU000A1082Y8", "RU000A1082Y8_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_cmf_fixture(
    *,
    n_bars: int = 50,
    close_near_low: bool = True,
    flat_hist: bool = False,
    last_yld: float = 16.0,
    last_dur: float = 500.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    from datetime import timezone

    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if flat_hist and not is_last:
            op, hi, lo, cl = 99.0, 99.0, 99.0, 99.0
        elif close_near_low:
            op, hi, lo, cl = 99.2, 99.5, 98.5, 98.65
        else:
            op, hi, lo, cl = 98.8, 99.5, 98.5, 99.35
        bars.append(
            BondDailyBar(
                ts=ts,
                open=op,
                high=hi,
                low=lo,
                close=cl,
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rg_val = rg * (1.0 + rgbi_last_drop_pct / 100.0) if is_last and rgbi_last_drop_pct != 0.0 else rg
        rgbi.append(DailyBar(ts=rg_ts, open=rg_val, high=rg_val + 0.1, low=rg_val - 0.1, close=rg_val, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_cmf20_exhaust_long_detection_and_guards() -> None:
    sig = "bond_corp_cmf20_exhaust_long"
    fn = bond_lab_patterns.detect_bond_corp_cmf20_exhaust_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi = _make_corp_cmf_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10EF52",
        "RU000A10EF52_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБО",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: positive CMF, flat history, short history, TQOB, SU*, CNY, yld>20, <40M, RGBI drop, date shift, missing coupon
    b_hi, r_hi = _make_corp_cmf_fixture(close_near_low=False)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_hi, rgbi_bars=r_hi, coupon_pct=15.0) is None
    b_fl, r_fl = _make_corp_cmf_fixture(flat_hist=True)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_fl, rgbi_bars=r_fl, coupon_pct=15.0) is None
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", bars[-40:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10EF52", "RU000A10EF52_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0) is None
    b_hy, r_hy = _make_corp_cmf_fixture(last_yld=22.0)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_lv, r_lv = _make_corp_cmf_fixture(last_val=30_000_000.0)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_corp_cmf_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_corp_cmf_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_corp_cmf_fixture(coupon_pct=None)
    assert fn("RU000A10EF52", "RU000A10EF52_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_rsj_ex_rgbi_fixture(
    *,
    n_bars: int = 70,
    down_jumps: bool = True,
    flat_hist: bool = False,
    last_yld: float = 16.0,
    last_dur: float = 500.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    px = 99.0
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if flat_hist:
            ret = 0.0
        elif down_jumps:
            # Repeated sharp -0.45% relative drops interleaved with tiny +0.10% drifts
            ret = -0.45 if i % 4 == 2 else 0.10
        else:
            # Opposite: sharp +0.45% upside jumps interleaved with tiny -0.10% dips
            ret = 0.45 if i % 4 == 2 else -0.10
        if i > 0:
            px *= 1.0 + ret / 100.0
        rg_step = rgbi_last_drop_pct if is_last and rgbi_last_drop_pct != 0.0 else 0.0
        if i > 0 and rg_step != 0.0:
            rg *= 1.0 + rg_step / 100.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(px * 0.999, 4),
                high=round(px * 1.002, 4),
                low=round(px * 0.998, 4),
                close=round(px, 4),
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(
            DailyBar(
                ts=rg_ts,
                open=round(rg, 4),
                high=round(rg + 0.1, 4),
                low=round(rg - 0.1, 4),
                close=round(rg, 4),
                volume=0.0,
            )
        )
    return tuple(bars), tuple(rgbi)


def test_bond_corp_rsj15_ex_rgbi_long_detection_and_guards() -> None:
    sig = "bond_corp_rsj15_ex_rgbi_long"
    fn = bond_lab_patterns.detect_bond_corp_rsj15_ex_rgbi_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi = _make_rsj_ex_rgbi_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10DS74",
        "RU000A10DS74_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБО",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: upside jumps, flat history, unseasoned (<63), TQOB, SU*, CNY, yld>20, <40M, RGBI drop, date shift, missing coupon
    b_up, r_up = _make_rsj_ex_rgbi_fixture(down_jumps=False)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_up, rgbi_bars=r_up, coupon_pct=15.0) is None
    b_fl, r_fl = _make_rsj_ex_rgbi_fixture(flat_hist=True)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_fl, rgbi_bars=r_fl, coupon_pct=15.0) is None
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10DS74", "RU000A10DS74_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0) is None
    b_hy, r_hy = _make_rsj_ex_rgbi_fixture(last_yld=22.0)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_lv, r_lv = _make_rsj_ex_rgbi_fixture(last_val=30_000_000.0)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_rsj_ex_rgbi_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_rsj_ex_rgbi_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_rsj_ex_rgbi_fixture(coupon_pct=None)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def test_bond_ofz_rsj20_ex_rgbi_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_rsj20_ex_rgbi_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_rsj20_ex_rgbi_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_rsj_ex_rgbi_fixture(n_bars=50, last_yld=14.5, last_dur=850.0, coupon_pct=9.0)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=9.0,
        duration_days=850.0,
        days_to_maturity=1200,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: upside jumps, flat history, short (<43), dur>1100, non-SU26*, TQCB, CNY, <40M, RGBI drop, date shift
    b_up, r_up = _make_rsj_ex_rgbi_fixture(n_bars=50, down_jumps=False, last_yld=14.5, last_dur=850.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_up, rgbi_bars=r_up, coupon_pct=9.0) is None
    b_fl, r_fl = _make_rsj_ex_rgbi_fixture(n_bars=50, flat_hist=True, last_yld=14.5, last_dur=850.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_fl, rgbi_bars=r_fl, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars[-35:], rgbi_bars=rgbi, coupon_pct=9.0) is None
    b_ld, r_ld = _make_rsj_ex_rgbi_fixture(n_bars=50, last_yld=14.5, last_dur=1300.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ld, rgbi_bars=r_ld, coupon_pct=9.0) is None
    assert fn("SU29014RMFS6", "SU29014RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=9.0) is None
    b_lv, r_lv = _make_rsj_ex_rgbi_fixture(n_bars=50, last_yld=14.5, last_dur=850.0, last_val=30_000_000.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=9.0) is None
    b_rg, r_rg = _make_rsj_ex_rgbi_fixture(n_bars=50, last_yld=14.5, last_dur=850.0, coupon_pct=9.0, rgbi_last_drop_pct=-1.2)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=9.0) is None
    b_ms, r_ms = _make_rsj_ex_rgbi_fixture(n_bars=50, last_yld=14.5, last_dur=850.0, coupon_pct=9.0, shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=9.0) is None


def _make_ex_ui15_fixture(
    *,
    n_bars: int = 70,
    deep_dd: bool = True,
    absorb: bool = True,
    last_yld: float = 16.0,
    last_dur: float = 500.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    px = 100.0
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        in_tail = i >= n_bars - 15
        if i > 0 and in_tail and deep_dd and not is_last:
            px *= 0.9975
        elif i > 0 and in_tail and not deep_dd and not is_last:
            px *= 1.0002
        if i > 0 and is_last and rgbi_last_drop_pct != 0.0:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        if is_last and absorb:
            o, h, lo, c = px * 0.999, px * 1.002, px * 0.996, px * 1.001
        elif is_last and not absorb:
            o, h, lo, c = px * 1.002, px * 1.003, px * 0.996, px * 0.9965
        else:
            o, h, lo, c = px, px * 1.001, px * 0.999, px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(o, 4),
                high=round(h, 4),
                low=round(lo, 4),
                close=round(c, 4),
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(
            DailyBar(
                ts=rg_ts,
                open=round(rg, 4),
                high=round(rg + 0.1, 4),
                low=round(rg - 0.1, 4),
                close=round(rg, 4),
                volume=0.0,
            )
        )
    return tuple(bars), tuple(rgbi)


def test_bond_corp_ex_ui15_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_ex_ui15_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_ex_ui15_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi = _make_ex_ui15_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10DS74",
        "RU000A10DS74_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБО",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: shallow drawdown, no absorption candle, unseasoned (<63), TQOB, SU*, CNY, yld>20, <40M, RGBI drop, date shift, missing coupon
    b_sh, r_sh = _make_ex_ui15_fixture(deep_dd=False)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_sh, rgbi_bars=r_sh, coupon_pct=15.0) is None
    b_na, r_na = _make_ex_ui15_fixture(absorb=False)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_na, rgbi_bars=r_na, coupon_pct=15.0) is None
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10DS74", "RU000A10DS74_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0) is None
    b_hy, r_hy = _make_ex_ui15_fixture(last_yld=22.0)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_lv, r_lv = _make_ex_ui15_fixture(last_val=30_000_000.0)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_ex_ui15_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_ex_ui15_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_ex_ui15_fixture(coupon_pct=None)
    assert fn("RU000A10DS74", "RU000A10DS74_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_coskew40_fixture(
    *,
    n_bars: int = 50,
    pos_coskew: bool = True,
    flat_rgbi: bool = False,
    last_yld: float = 14.5,
    last_dur: float = 850.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 9.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    px = 99.0
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if flat_rgbi:
            r_m = 0.0
            r_b = 0.1 if i % 2 == 0 else -0.1
        elif is_last and rgbi_last_drop_pct != 0.0:
            r_m = rgbi_last_drop_pct
            r_b = 0.0
        else:
            # Periodic large RGBI moves paired with positive (or negative) bond reaction
            if i < n_bars - 6 and i % 5 == 2:
                r_m = 0.80 if (i // 5) % 2 == 0 else -0.80
                r_b = 0.45 if pos_coskew else -0.45
            else:
                r_m = 0.05 if i % 2 == 0 else -0.05
                r_b = -0.05 if pos_coskew else 0.05
        if i > 0:
            px *= 1.0 + r_b / 100.0
            rg *= 1.0 + r_m / 100.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(px * 0.999, 4),
                high=round(px * 1.002, 4),
                low=round(px * 0.998, 4),
                close=round(px, 4),
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=1200,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(
            DailyBar(
                ts=rg_ts,
                open=round(rg, 4),
                high=round(rg + 0.1, 4),
                low=round(rg - 0.1, 4),
                close=round(rg, 4),
                volume=0.0,
            )
        )
    return tuple(bars), tuple(rgbi)


def test_bond_ofz_coskew40_rgbi_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_coskew40_rgbi_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_coskew40_rgbi_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_coskew40_fixture()
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=9.0,
        duration_days=850.0,
        days_to_maturity=1200,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: negative coskewness, flat RGBI, short (<43), dur>1100, non-SU26*, TQCB, CNY, <40M, RGBI drop, date shift
    b_neg, r_neg = _make_coskew40_fixture(pos_coskew=False)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_neg, rgbi_bars=r_neg, coupon_pct=9.0) is None
    b_fl, r_fl = _make_coskew40_fixture(flat_rgbi=True)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_fl, rgbi_bars=r_fl, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars[-35:], rgbi_bars=rgbi, coupon_pct=9.0) is None
    b_ld, r_ld = _make_coskew40_fixture(last_dur=1300.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ld, rgbi_bars=r_ld, coupon_pct=9.0) is None
    assert fn("SU29014RMFS6", "SU29014RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=9.0) is None
    b_lv, r_lv = _make_coskew40_fixture(last_val=30_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=9.0) is None
    b_rg, r_rg = _make_coskew40_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=9.0) is None
    b_ms, r_ms = _make_coskew40_fixture(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=9.0) is None


def _make_dg4_decel_fixture(
    *,
    n_bars: int = 66,
    decel: bool = True,
    absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 500.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    drop_last_g4: bool = False,
):
    from datetime import timezone

    tk = "RU000A10DDEC"
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    px = 99.0
    rg = 110.0
    g = 2.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if i >= n_bars - 10 and i < n_bars - 5:
            g += 0.08 if decel else -0.02
        elif i >= n_bars - 5:
            g += -0.02 if decel else 0.08
        if is_last and rgbi_last_drop_pct != 0.0:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        if is_last and absorb:
            o, h, lo, c = px * 0.999, px * 1.002, px * 0.996, px * 1.001
        elif is_last and not absorb:
            o, h, lo, c = px * 1.002, px * 1.003, px * 0.996, px * 0.9965
        else:
            o, h, lo, c = px, px * 1.001, px * 0.999, px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(o, 4),
                high=round(h, 4),
                low=round(lo, 4),
                close=round(c, 4),
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        if not (is_last and drop_last_g4):
            peer_g4[ts.date()] = {tk: ("TEST", round(g, 4))}
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=round(rg, 4), high=round(rg + 0.1, 4), low=round(rg - 0.1, 4), close=round(rg, 4), volume=0.0))
    return tk, tuple(bars), tuple(rgbi), peer_g4


def test_bond_corp_dg4_decel_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_dg4_decel_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_dg4_decel_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    tk, bars, rgbi, pg4 = _make_dg4_decel_fixture()
    cands = detect_bond_lab_candidates(
        tk,
        f"{tk}_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБО",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=700,
        peer_g4_by_date=pg4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    _, b_ac, r_ac, p_ac = _make_dg4_decel_fixture(decel=False)
    assert fn(tk, f"{tk}_TQCB", b_ac, rgbi_bars=r_ac, coupon_pct=15.0, peer_g4_by_date=p_ac) is None
    _, b_na, r_na, p_na = _make_dg4_decel_fixture(absorb=False)
    assert fn(tk, f"{tk}_TQCB", b_na, rgbi_bars=r_na, coupon_pct=15.0, peer_g4_by_date=p_na) is None
    _, b_dg, r_dg, p_dg = _make_dg4_decel_fixture(drop_last_g4=True)
    assert fn(tk, f"{tk}_TQCB", b_dg, rgbi_bars=r_dg, coupon_pct=15.0, peer_g4_by_date=p_dg) is None
    assert fn(tk, f"{tk}_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=None) is None
    assert fn(tk, f"{tk}_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn(tk, f"{tk}_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn(tk, f"{tk}_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    _, b_hy, r_hy, p_hy = _make_dg4_decel_fixture(last_yld=22.0)
    assert fn(tk, f"{tk}_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0, peer_g4_by_date=p_hy) is None
    _, b_lv, r_lv, p_lv = _make_dg4_decel_fixture(last_val=30_000_000.0)
    assert fn(tk, f"{tk}_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0, peer_g4_by_date=p_lv) is None
    _, b_rg, r_rg, p_rg = _make_dg4_decel_fixture(rgbi_last_drop_pct=-1.2)
    assert fn(tk, f"{tk}_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0, peer_g4_by_date=p_rg) is None
    _, b_ms, r_ms, p_ms = _make_dg4_decel_fixture(shift_last_rgbi_days=1)
    assert fn(tk, f"{tk}_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0, peer_g4_by_date=p_ms) is None
    _, b_nc, r_nc, p_nc = _make_dg4_decel_fixture(coupon_pct=None)
    assert fn(tk, f"{tk}_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, peer_g4_by_date=p_nc) is None


def _make_dur_lag10_fixture(
    *,
    n_bars: int = 66,
    rgbi_rally_10d_pct: float = 1.6,
    bond_10d_pct: float = -0.1,
    absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 730.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    shift_lag10_rgbi_days: int = 0,
):
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    px = 99.0
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if n_bars - 10 <= i < n_bars:
            px *= 1.0 + (bond_10d_pct / 10.0) / 100.0
            rg *= 1.0 + (rgbi_rally_10d_pct / 10.0) / 100.0
        if is_last and rgbi_last_drop_pct != 0.0:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        if is_last and absorb:
            o, h, lo, c = px * 0.999, px * 1.002, px * 0.996, px * 1.001
        elif is_last and not absorb:
            o, h, lo, c = px * 1.002, px * 1.003, px * 0.996, px * 0.9965
        else:
            o, h, lo, c = px, px * 1.001, px * 0.999, px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(o, 4),
                high=round(h, 4),
                low=round(lo, 4),
                close=round(c, 4),
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=900,
                num_trades=400,
            )
        )
        rg_shift = shift_last_rgbi_days if is_last else (shift_lag10_rgbi_days if i == n_bars - 11 else 0)
        rg_ts = ts + timedelta(days=rg_shift)
        rgbi.append(DailyBar(ts=rg_ts, open=round(rg, 4), high=round(rg + 0.1, 4), low=round(rg - 0.1, 4), close=round(rg, 4), volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_dur_lag10_rgbi_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_dur_lag10_rgbi_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_dur_lag10_rgbi_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_dur_lag10_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10DL10",
        "RU000A10DL10_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД БО",
        coupon_pct=15.0,
        duration_days=730.0,
        days_to_maturity=900,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards: bond already caught up, no absorb, unseasoned (<63), TQOB, SU*, CNY, yld>20, <40M, RGBI drop, date shift on last OR lag10
    b_cu, r_cu = _make_dur_lag10_fixture(bond_10d_pct=1.2)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_cu, rgbi_bars=r_cu, coupon_pct=15.0) is None
    b_na, r_na = _make_dur_lag10_fixture(absorb=False)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_na, rgbi_bars=r_na, coupon_pct=15.0) is None
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10DL10", "RU000A10DL10_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0) is None
    b_hy, r_hy = _make_dur_lag10_fixture(last_yld=22.0)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_lv, r_lv = _make_dur_lag10_fixture(last_val=30_000_000.0)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_dur_lag10_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_dur_lag10_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_ml, r_ml = _make_dur_lag10_fixture(shift_lag10_rgbi_days=1)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_ml, rgbi_bars=r_ml, coupon_pct=15.0) is None
    b_nc, r_nc = _make_dur_lag10_fixture(coupon_pct=None)
    assert fn("RU000A10DL10", "RU000A10DL10_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_ex_sflow20_fixture(
    *,
    n_bars: int = 66,
    ex_ret_step_pct: float = -0.15,
    last_yld: float = 16.5,
    last_dur: float = 500.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    shift_hist_rgbi_days: int = 0,
):
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    px = 100.0
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if n_bars - 21 <= i < n_bars - 1:
            px *= 1.0 + ex_ret_step_pct / 100.0
        if is_last and rgbi_last_drop_pct != 0.0:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(px, 4),
                high=round(px * 1.002, 4),
                low=round(px * 0.998, 4),
                close=round(px, 4),
                volume=50_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_shift = shift_last_rgbi_days if is_last else (shift_hist_rgbi_days if i == n_bars - 5 else 0)
        rg_ts = ts + timedelta(days=rg_shift)
        rgbi.append(DailyBar(ts=rg_ts, open=round(rg, 4), high=round(rg + 0.1, 4), low=round(rg - 0.1, 4), close=round(rg, 4), volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_ex_sflow20_long_detection_and_guards() -> None:
    sig = "bond_corp_ex_sflow20_long"
    fn = bond_lab_patterns.detect_bond_corp_ex_sflow20_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi = _make_ex_sflow20_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10SF20",
        "RU000A10SF20_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБО",
        coupon_pct=15.0,
        duration_days=500.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_pos, r_pos = _make_ex_sflow20_fixture(ex_ret_step_pct=0.15)
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", b_pos, rgbi_bars=r_pos, coupon_pct=15.0) is None
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10SF20", "RU000A10SF20_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", bars, rgbi_bars=rgbi, alias="CNY БО", coupon_pct=15.0) is None
    b_hy, r_hy = _make_ex_sflow20_fixture(last_yld=22.0)
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_lv, r_lv = _make_ex_sflow20_fixture(last_val=30_000_000.0)
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_ex_sflow20_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_ex_sflow20_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_ex_sflow20_fixture(coupon_pct=None)
    assert fn("RU000A10SF20", "RU000A10SF20_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_ofz_curve_skew_fixture(
    *,
    n_bars: int = 46,
    neg_skew: bool = True,
    last_dur: float = 650.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 9.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    rg = 110.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        if is_last and rgbi_last_drop_pct != 0.0:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=98.0,
                high=98.4,
                low=97.8,
                close=98.2,
                volume=100_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=15.5,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=900,
                num_trades=600,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=round(rg, 4), high=round(rg + 0.1, 4), low=round(rg - 0.1, 4), close=round(rg, 4), volume=0.0))
    cur_date = bars[-1].ts.date()
    # Flat baseline at 15.5% except one ultra-rich squeezed outlier (13.0%) -> negative mean-median skew!
    outlier_y = 13.0 if neg_skew else 18.0
    curve_pts = [
        (f"SU2620{k}RMFS0", 300.0 + k * 250.0, outlier_y if k == 4 else 15.5)
        for k in range(10)
    ]
    return tuple(bars), tuple(rgbi), {cur_date: tuple(curve_pts)}


def test_bond_ofz_curve_skew_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_curve_skew_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_curve_skew_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, curve = _make_ofz_curve_skew_fixture()
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=9.0,
        duration_days=650.0,
        days_to_maturity=900,
        ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_ps, r_ps, c_ps = _make_ofz_curve_skew_fixture(neg_skew=False)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ps, rgbi_bars=r_ps, coupon_pct=9.0, ofz_curve_by_date=c_ps) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0, ofz_curve_by_date=None) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars[-35:], rgbi_bars=rgbi, coupon_pct=9.0, ofz_curve_by_date=curve) is None
    b_ld, r_ld, c_ld = _make_ofz_curve_skew_fixture(last_dur=1300.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ld, rgbi_bars=r_ld, coupon_pct=9.0, ofz_curve_by_date=c_ld) is None
    assert fn("SU29014RMFS6", "SU29014RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0, ofz_curve_by_date=curve) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0, ofz_curve_by_date=curve) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=9.0, ofz_curve_by_date=curve) is None
    b_lv, r_lv, c_lv = _make_ofz_curve_skew_fixture(last_val=30_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=9.0, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_ofz_curve_skew_fixture(rgbi_last_drop_pct=-1.2)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=9.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_ofz_curve_skew_fixture(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=9.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_ofz_curve_skew_fixture(coupon_pct=None)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nc, rgbi_bars=r_nc, coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_hv_dur_lag10_fixture(
    *,
    n_bars: int = 80,
    high_vol_rgbi: bool = True,
    bond_rally_in_lag: bool = False,
    last_absorb: bool = True,
    last_dur: float = 600.0,
    last_yld: float = 15.0,
    last_val: float = 60_000_000.0,
    coupon_pct: float | None = 14.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from datetime import timezone

    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    base_dt = datetime(2026, 6, 1, 16, 0, tzinfo=timezone.utc)
    rg = 108.0
    px = 96.0
    for i in range(n_bars):
        ts = base_dt + timedelta(days=i)
        is_last = i == n_bars - 1
        # Moderate alternating baseline; then either high-vol choppy rally or low-vol steady drift
        if i < n_bars - 12:
            rg *= 1.0 + (0.003 if i % 2 == 0 else -0.003)
        elif not is_last:
            if high_vol_rgbi:
                rg *= 1.0 + (0.012 if i % 2 == 0 else -0.004)
            else:
                rg *= 1.0 + 0.0025
        else:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0

        # Bond flat (lags RGBI!) unless bond_rally_in_lag is True
        if bond_rally_in_lag and n_bars - 12 <= i < n_bars - 1:
            px *= 1.005

        if is_last:
            if last_absorb:
                o, hi, lo, cl = px - 0.1, px + 0.25, px - 0.35, px + 0.2
            else:
                o, hi, lo, cl = px + 0.2, px + 0.25, px - 0.35, px - 0.3
        else:
            o, hi, lo, cl = px - 0.05, px + 0.15, px - 0.15, px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(o, 4),
                high=round(hi, 4),
                low=round(lo, 4),
                close=round(cl, 4),
                volume=100_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=900,
                num_trades=600,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(
            DailyBar(
                ts=rg_ts,
                open=round(rg, 4),
                high=round(rg + 0.1, 4),
                low=round(rg - 0.1, 4),
                close=round(rg, 4),
                volume=0.0,
            )
        )
    return tuple(bars), tuple(rgbi)


def test_bond_corp_hv_dur_lag10_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_hv_dur_lag10_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_hv_dur_lag10_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_hv_dur_lag10_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10HV10",
        "RU000A10HV10_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СберБ BO",
        coupon_pct=14.0,
        duration_days=600.0,
        days_to_maturity=900,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_lv, r_lv = _make_hv_dur_lag10_fixture(high_vol_rgbi=False)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=14.0) is None
    b_nr, r_nr = _make_hv_dur_lag10_fixture(bond_rally_in_lag=True)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_nr, rgbi_bars=r_nr, coupon_pct=14.0) is None
    b_na, r_na = _make_hv_dur_lag10_fixture(last_absorb=False)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_na, rgbi_bars=r_na, coupon_pct=14.0) is None
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", bars[-55:], rgbi_bars=rgbi, coupon_pct=14.0) is None
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", bars, rgbi_bars=rgbi[-30:], coupon_pct=14.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=14.0) is None
    assert fn("RU000A10HV10", "RU000A10HV10_TQOB", bars, rgbi_bars=rgbi, coupon_pct=14.0) is None
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", bars, rgbi_bars=rgbi, alias="Газпром CNY", coupon_pct=14.0) is None
    b_hy, r_hy = _make_hv_dur_lag10_fixture(last_yld=22.0)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=14.0) is None
    b_lv2, r_lv2 = _make_hv_dur_lag10_fixture(last_val=30_000_000.0)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_lv2, rgbi_bars=r_lv2, coupon_pct=14.0) is None
    b_rg, r_rg = _make_hv_dur_lag10_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=14.0) is None
    b_ms, r_ms = _make_hv_dur_lag10_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=14.0) is None
    b_nc, r_nc = _make_hv_dur_lag10_fixture(coupon_pct=None)
    assert fn("RU000A10HV10", "RU000A10HV10_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def test_bond_ofz_hv_dur_lag10_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_hv_dur_lag10_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_hv_dur_lag10_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Works even without candle absorption (NOABS)
    bars, rgbi = _make_hv_dur_lag10_fixture(last_absorb=False, last_dur=650.0, last_yld=15.5, coupon_pct=9.0)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=9.0,
        duration_days=650.0,
        days_to_maturity=900,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_lv, r_lv = _make_hv_dur_lag10_fixture(high_vol_rgbi=False, last_dur=650.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=9.0) is None
    b_nr, r_nr = _make_hv_dur_lag10_fixture(bond_rally_in_lag=True, last_dur=650.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nr, rgbi_bars=r_nr, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars[-35:], rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi[-30:], coupon_pct=9.0) is None
    b_ld, r_ld = _make_hv_dur_lag10_fixture(last_dur=1300.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ld, rgbi_bars=r_ld, coupon_pct=9.0) is None
    assert fn("SU29014RMFS6", "SU29014RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=9.0) is None
    b_lv2, r_lv2 = _make_hv_dur_lag10_fixture(last_val=30_000_000.0, last_dur=650.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv2, rgbi_bars=r_lv2, coupon_pct=9.0) is None
    b_rg, r_rg = _make_hv_dur_lag10_fixture(rgbi_last_drop_pct=-5.0, last_dur=650.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=9.0) is None
    b_ms, r_ms = _make_hv_dur_lag10_fixture(shift_last_rgbi_days=1, last_dur=650.0, coupon_pct=9.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=9.0) is None
    b_nc, r_nc = _make_hv_dur_lag10_fixture(coupon_pct=None, last_dur=650.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_ofz_ex_ui15_fixture(
    *,
    last_absorb: bool = True,
    with_drawdown: bool = True,
    last_dur: float = 700.0,
    last_yld: float = 15.2,
    last_val: float = 65_000_000.0,
    coupon_pct: float | None = 9.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    n_bars = 46
    px = 96.0
    rg = 110.0
    for i in range(n_bars):
        ts = base + timedelta(days=i)
        is_last = i == n_bars - 1
        if with_drawdown and n_bars - 14 <= i <= n_bars - 8:
            px *= 0.997  # sustained ex-RGBI drawdown inside lagged window
        if is_last:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
            if last_absorb:
                o, hi, lo, cl = px - 0.1, px + 0.25, px - 0.35, px + 0.2
            else:
                o, hi, lo, cl = px + 0.2, px + 0.25, px - 0.35, px - 0.3
        else:
            o, hi, lo, cl = px - 0.05, px + 0.15, px - 0.15, px
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(o, 4),
                high=round(hi, 4),
                low=round(lo, 4),
                close=round(cl, 4),
                volume=100_000.0,
                value_rub=last_val if is_last else 55_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=900,
                num_trades=600,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(
            DailyBar(
                ts=rg_ts,
                open=round(rg, 4),
                high=round(rg + 0.1, 4),
                low=round(rg - 0.1, 4),
                close=round(rg, 4),
                volume=0.0,
            )
        )
    return tuple(bars), tuple(rgbi)


def test_bond_ofz_ex_ui15_absorb_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_ex_ui15_absorb_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_ex_ui15_absorb_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_ofz_ex_ui15_fixture()
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6",
        "SU26242RMFS6_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26242",
        coupon_pct=9.0,
        duration_days=700.0,
        days_to_maturity=900,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_nd, r_nd = _make_ofz_ex_ui15_fixture(with_drawdown=False)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nd, rgbi_bars=r_nd, coupon_pct=9.0) is None
    b_na, r_na = _make_ofz_ex_ui15_fixture(last_absorb=False)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_na, rgbi_bars=r_na, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars[-30:], rgbi_bars=rgbi, coupon_pct=9.0) is None
    b_ld, r_ld = _make_ofz_ex_ui15_fixture(last_dur=1300.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ld, rgbi_bars=r_ld, coupon_pct=9.0) is None
    assert fn("SU29014RMFS6", "SU29014RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=9.0) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=9.0) is None
    b_lv, r_lv = _make_ofz_ex_ui15_fixture(last_val=30_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=9.0) is None
    b_rg, r_rg = _make_ofz_ex_ui15_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=9.0) is None
    b_ms, r_ms = _make_ofz_ex_ui15_fixture(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=9.0) is None
    b_nc, r_nc = _make_ofz_ex_ui15_fixture(coupon_pct=None)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_ew5_orth_fixture(
    *,
    with_stress: bool = True,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 550.0,
    coupon_pct: float | None = 14.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    base = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    px = 98.0
    rg = 110.0
    for i in range(66):
        ts = base + timedelta(days=i)
        is_last = i == 65
        val = last_val if is_last else 50_000_000.0
        if with_stress and 44 <= i <= 64:
            if i % 2 == 0:
                # Sharp down move on heavy turnover (weak λ_dn, high UI15, negative RSJ15, negative CMF20)
                px -= 0.45
                rg += 0.25
                o, hi, lo, cl = px + 0.35, px + 0.40, px - 0.15, px - 0.10
                val = 120_000_000.0
            else:
                # Mild up move on light turnover (high λ_up -> λ_up/λ_dn >> 1)
                px += 0.25
                rg += 0.20
                o, hi, lo, cl = px - 0.05, px + 0.20, px - 0.20, px
                val = 15_000_000.0
        else:
            if i % 2 == 0:
                px += 0.05
                o, hi, lo, cl = px - 0.05, px + 0.15, px - 0.15, px + 0.05
            else:
                px -= 0.04
                o, hi, lo, cl = px + 0.05, px + 0.15, px - 0.15, px - 0.04
            rg += 0.02
        if is_last:
            rg = rg * (1.0 + rgbi_last_drop_pct / 100.0)
            o, hi, lo, cl = px + 0.05, px + 0.10, px - 0.10, px - 0.02  # red candle OK (NOABS)
        bars.append(
            BondDailyBar(
                ts=ts,
                open=round(o, 4),
                high=round(hi, 4),
                low=round(lo, 4),
                close=round(cl, 4),
                volume=100_000.0,
                value_rub=val,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(
            DailyBar(
                ts=rg_ts,
                open=round(rg, 4),
                high=round(rg + 0.1, 4),
                low=round(rg - 0.1, 4),
                close=round(rg, 4),
                volume=0.0,
            )
        )
    return tuple(bars), tuple(rgbi)


def test_bond_corp_ew5_orth_long_detection_and_guards() -> None:
    sig = "bond_corp_ew5_orth_long"
    fn = bond_lab_patterns.detect_bond_corp_ew5_orth_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_ew5_orth_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СБЕР БО-01",
        coupon_pct=14.5,
        duration_days=550.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_ns, r_ns = _make_corp_ew5_orth_fixture(with_stress=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ns, rgbi_bars=r_ns, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[-50:], rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="БО CNY", coupon_pct=14.5) is None
    b_hy, r_hy = _make_corp_ew5_orth_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=14.5) is None
    b_lv, r_lv = _make_corp_ew5_orth_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=14.5) is None
    b_ld, r_ld = _make_corp_ew5_orth_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=14.5) is None
    b_rg, r_rg = _make_corp_ew5_orth_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=14.5) is None
    b_ms, r_ms = _make_corp_ew5_orth_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=14.5) is None
    b_nc, r_nc = _make_corp_ew5_orth_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_g4_vr5_fixture(
    *,
    mean_reverting: bool = True,
    green_absorb: bool = True,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 550.0,
    coupon_pct: float | None = 14.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    base = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    g = 2.50
    rg = 110.0
    for i in range(65):
        ts = base + timedelta(days=i)
        is_last = i == 64
        if mean_reverting:
            # Alternating spread jumps yield VR(5) << 0.65.
            g = 2.50 + (0.20 if i % 2 == 0 else -0.20)
        else:
            # Accelerating upward trend in spread yields persistent Δg4 (VR(5) > 1.0).
            g += 0.01 + 0.0015 * i
        peer_g4[ts.date()] = {"RU000A10TEST": ("TEST", round(g, 4))}
        rg += 0.02
        if is_last:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        if is_last and green_absorb:
            o, hi, lo, cl = 98.00, 98.20, 97.70, 98.15
        elif is_last:
            o, hi, lo, cl = 98.20, 98.25, 97.70, 97.75
        else:
            o, hi, lo, cl = 98.00, 98.15, 97.85, 98.05
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=hi,
                low=lo,
                close=cl,
                volume=100_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi), peer_g4


def test_bond_corp_g4_vr5_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_g4_vr5_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_g4_vr5_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_g4 = _make_corp_g4_vr5_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СБЕР БО-01",
        coupon_pct=14.5,
        duration_days=550.0,
        days_to_maturity=700,
        peer_g4_by_date=peer_g4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_tr, r_tr, g_tr = _make_corp_g4_vr5_fixture(mean_reverting=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_tr, rgbi_bars=r_tr, coupon_pct=14.5, peer_g4_by_date=g_tr) is None
    b_red, r_red, g_red = _make_corp_g4_vr5_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=14.5, peer_g4_by_date=g_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[-50:], rgbi_bars=rgbi, coupon_pct=14.5, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=14.5, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=14.5, peer_g4_by_date=None) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="БО CNY", coupon_pct=14.5, peer_g4_by_date=peer_g4) is None
    b_hy, r_hy, g_hy = _make_corp_g4_vr5_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=14.5, peer_g4_by_date=g_hy) is None
    b_lv, r_lv, g_lv = _make_corp_g4_vr5_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=14.5, peer_g4_by_date=g_lv) is None
    b_ld, r_ld, g_ld = _make_corp_g4_vr5_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=14.5, peer_g4_by_date=g_ld) is None
    b_rg, r_rg, g_rg = _make_corp_g4_vr5_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=14.5, peer_g4_by_date=g_rg) is None
    b_ms, r_ms, g_ms = _make_corp_g4_vr5_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=14.5, peer_g4_by_date=g_ms) is None
    b_nc, r_nc, g_nc = _make_corp_g4_vr5_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, peer_g4_by_date=g_nc) is None


def _make_corp_cs_tight_z5_fixture(
    *,
    tightening: bool = True,
    green_absorb: bool = True,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 550.0,
    coupon_pct: float | None = 14.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    base = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    rg = 110.0
    n = 35
    for i in range(n):
        ts = base + timedelta(days=i)
        is_last = i == n - 1
        rg += 0.02
        if is_last:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        # Prior 5d (n-11..n-7) wide, recent 5d (n-6..n-2) tight when tightening=True.
        if tightening:
            if n - 11 <= i <= n - 7:
                half = 0.90 if i % 2 == 0 else 0.70
            elif n - 6 <= i <= n - 2:
                half = 0.14 if i % 2 == 0 else 0.10
            else:
                half = 0.45 if i % 2 == 0 else 0.25
        else:
            if n - 11 <= i <= n - 7:
                half = 0.14 if i % 2 == 0 else 0.10
            elif n - 6 <= i <= n - 2:
                half = 0.90 if i % 2 == 0 else 0.70
            else:
                half = 0.45 if i % 2 == 0 else 0.25
        if is_last and green_absorb:
            o, hi, lo, cl = 98.00, 98.20, 97.70, 98.15
        elif is_last:
            o, hi, lo, cl = 98.20, 98.25, 97.70, 97.75
        else:
            o, hi, lo, cl = 98.00, 98.00 + half, 98.00 - half, 98.02
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=hi,
                low=lo,
                close=cl,
                volume=100_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_cs_tight_z5_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_cs_tight_z5_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_cs_tight_z5_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi = _make_corp_cs_tight_z5_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СБЕР БО-01",
        coupon_pct=14.5,
        duration_days=550.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_w, r_w = _make_corp_cs_tight_z5_fixture(tightening=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_w, rgbi_bars=r_w, coupon_pct=14.5) is None
    b_red, r_red = _make_corp_cs_tight_z5_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[-18:], rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="БО CNY", coupon_pct=14.5) is None
    b_hy, r_hy = _make_corp_cs_tight_z5_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=14.5) is None
    b_lv, r_lv = _make_corp_cs_tight_z5_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=14.5) is None
    b_ld, r_ld = _make_corp_cs_tight_z5_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=14.5) is None
    b_rg, r_rg = _make_corp_cs_tight_z5_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=14.5) is None
    b_ms, r_ms = _make_corp_cs_tight_z5_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=14.5) is None
    b_nc, r_nc = _make_corp_cs_tight_z5_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_eg4_vr5_fixture(
    *,
    mean_reverting: bool = True,
    green_absorb: bool = True,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 550.0,
    coupon_pct: float | None = 14.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    base = datetime(2026, 6, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    own_g = 2.50
    mkt_g = 2.00
    rg = 110.0
    n = 45
    for i in range(n):
        ts = base + timedelta(days=i)
        is_last = i == n - 1
        # Market spread moves smoothly; own bond adds alternating idiosyncratic shocks (or trending).
        mkt_step = 0.02 if i % 3 == 0 else -0.01
        mkt_g += mkt_step
        if mean_reverting:
            own_g = 2.50 + 0.5 * (mkt_g - 2.00) + (0.22 if i % 2 == 0 else -0.22)
        else:
            own_g += 0.5 * mkt_step + 0.01 + 0.002 * i
        day_map = {"RU000A10TEST": ("TEST", round(own_g, 4))}
        for k in range(7):
            pk = f"RU000A10P00{k}"
            day_map[pk] = (f"PEER{k}", round(mkt_g + 0.1 * k + (0.01 if (i + k) % 2 == 0 else -0.01), 4))
        peer_g4[ts.date()] = day_map
        rg += 0.02
        if is_last:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        if is_last and green_absorb:
            o, hi, lo, cl = 98.00, 98.20, 97.70, 98.15
        elif is_last:
            o, hi, lo, cl = 98.20, 98.25, 97.70, 97.75
        else:
            o, hi, lo, cl = 98.00, 98.15, 97.85, 98.05
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=hi,
                low=lo,
                close=cl,
                volume=100_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=400,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi), peer_g4


def test_bond_corp_eg4_vr5_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_eg4_vr5_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_eg4_vr5_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_g4 = _make_corp_eg4_vr5_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СБЕР БО-01",
        coupon_pct=14.5,
        duration_days=550.0,
        days_to_maturity=700,
        peer_g4_by_date=peer_g4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Negative guards
    b_tr, r_tr, g_tr = _make_corp_eg4_vr5_fixture(mean_reverting=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_tr, rgbi_bars=r_tr, coupon_pct=14.5, peer_g4_by_date=g_tr) is None
    b_red, r_red, g_red = _make_corp_eg4_vr5_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=14.5, peer_g4_by_date=g_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[-20:], rgbi_bars=rgbi, coupon_pct=14.5, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=14.5, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=14.5, peer_g4_by_date=None) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="БО CNY", coupon_pct=14.5, peer_g4_by_date=peer_g4) is None
    b_hy, r_hy, g_hy = _make_corp_eg4_vr5_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=14.5, peer_g4_by_date=g_hy) is None
    b_lv, r_lv, g_lv = _make_corp_eg4_vr5_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=14.5, peer_g4_by_date=g_lv) is None
    b_ld, r_ld, g_ld = _make_corp_eg4_vr5_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=14.5, peer_g4_by_date=g_ld) is None
    b_rg, r_rg, g_rg = _make_corp_eg4_vr5_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=14.5, peer_g4_by_date=g_rg) is None
    b_ms, r_ms, g_ms = _make_corp_eg4_vr5_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=14.5, peer_g4_by_date=g_ms) is None
    b_nc, r_nc, g_nc = _make_corp_eg4_vr5_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, peer_g4_by_date=g_nc) is None


def _make_corp_er_body20_fixture(
    *,
    bearish_bodies: bool = True,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 550.0,
    last_val: float = 55_000_000.0,
    coupon_pct: float | None = 14.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
):
    from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar

    base = datetime(2026, 9, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    rg = 110.0
    n = 25
    for i in range(n):
        ts = base + timedelta(days=i)
        is_last = i == n - 1
        rg += 0.02
        if is_last:
            rg *= 1.0 + rgbi_last_drop_pct / 100.0
        if is_last and green_absorb:
            o, hi, lo, cl = 98.00, 98.20, 97.70, 98.15
        elif is_last:
            o, hi, lo, cl = 98.20, 98.25, 97.70, 97.75
        elif bearish_bodies:
            # Persistent negative body efficiency (~-0.60 <= -0.15)
            o, hi, lo, cl = 98.20, 98.30, 97.80, 97.90
        else:
            # Positive body efficiency (~+0.60)
            o, hi, lo, cl = 97.90, 98.30, 97.80, 98.20
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=hi,
                low=lo,
                close=cl,
                volume=100_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=200,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_er_body20_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_er_body20_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_er_body20_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    # Zero curves / peer_g4 / NUMTRADES dependency
    bars, rgbi = _make_corp_er_body20_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="СБЕР БО-01",
        coupon_pct=14.5,
        duration_days=550.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite positive body efficiency rejected
    b_pos, r_pos = _make_corp_er_body20_fixture(bearish_bodies=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_pos, rgbi_bars=r_pos, coupon_pct=14.5) is None
    # Non-absorption red current bar rejected
    b_red, r_red = _make_corp_er_body20_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=14.5) is None
    # Strict lag: huge green body on current bar does not cancel trailing -0.60 efficiency
    bars_lag = bars[:-1] + (
        BondDailyBar(
            ts=bars[-1].ts,
            open=97.00,
            high=102.00,
            low=97.00,
            close=101.90,
            volume=100_000.0,
            value_rub=55_000_000.0,
            yield_close=16.5,
            duration_days=550.0,
            coupon_pct=14.5,
            days_to_maturity=700,
        ),
    )
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars_lag, rgbi_bars=rgbi, coupon_pct=14.5) is not None
    # Standard guards
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[-20:], rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=14.5) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="БО CNY", coupon_pct=14.5) is None
    b_hy, r_hy = _make_corp_er_body20_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=14.5) is None
    b_lv, r_lv = _make_corp_er_body20_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=14.5) is None
    b_ld, r_ld = _make_corp_er_body20_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=14.5) is None
    b_rg, r_rg = _make_corp_er_body20_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=14.5) is None
    b_ms, r_ms = _make_corp_er_body20_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=14.5) is None
    b_nc, r_nc = _make_corp_er_body20_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_ofz_ns4_cheap_fixture(
    *,
    cheap_spread_pp: float = 0.25,
    green_absorb: bool = True,
    last_dur: float = 480.0,
    last_val: float = 60_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 7.5,
    num_curve_pts: int = 10,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    days = [base_d + timedelta(days=i) for i in range(50)]
    curve_by_date: dict[_date, list[tuple[str, float, float]]] = {}
    ofz_coupons: dict[str, float] = {}
    for k in range(num_curve_pts):
        tk_c = f"SU262{10 + k}RMFS{k}"
        d_c = 180.0 + k * 140.0
        cpn_c = 6.5 + (k % 4) * 1.4
        # Smooth linear-plus-coupon synthetic curve (exactly represented by NS4)
        y_c = 14.0 + 0.0007 * d_c - 0.05 * cpn_c
        ofz_coupons[tk_c] = cpn_c
        for d in days:
            curve_by_date.setdefault(d, []).append((tk_c, d_c, y_c))

    target_cpn = 7.5 if coupon_pct is None else coupon_pct
    fair_y = 14.0 + 0.0007 * last_dur - 0.05 * target_cpn
    prev_yld = fair_y + cheap_spread_pp

    bars = []
    rgbi = []
    for i, d in enumerate(days):
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == len(days) - 1
        is_prev = i == len(days) - 2
        if is_last:
            o_px, c_px = (95.0, 95.25) if green_absorb else (95.30, 95.00)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
            yld_v = fair_y
        elif is_prev:
            o_px, c_px, h_px, l_px = 95.05, 95.00, 95.15, 94.90
            val_r = 55_000_000.0
            yld_v = prev_yld
        else:
            o_px, c_px, h_px, l_px = 95.10, 95.05, 95.20, 94.95
            val_r = 55_000_000.0
            yld_v = fair_y
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o_px,
                high=h_px,
                low=l_px,
                close=c_px,
                volume=100_000.0,
                value_rub=val_r,
                yield_close=yld_v,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=int(last_dur) + 80,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi), curve_by_date, ofz_coupons


def test_bond_ofz_ns4_cheap_absorb_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_ns4_cheap_absorb_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_ns4_cheap_absorb_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi, curve, coupons = _make_ofz_ns4_cheap_fixture()
    cands = detect_bond_lab_candidates(
        "SU26207RMFS9",
        "SU26207RMFS9_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26207",
        coupon_pct=7.5,
        duration_days=480.0,
        days_to_maturity=560,
        ofz_curve_by_date=curve,
        ofz_coupons=coupons,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite rich issue rejected
    b_rich, r_rich, c_rich, cp_rich = _make_ofz_ns4_cheap_fixture(cheap_spread_pp=-0.20)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_rich, rgbi_bars=r_rich, ofz_curve_by_date=c_rich, ofz_coupons=cp_rich, coupon_pct=7.5) is None
    # Non-absorption red candle rejected
    b_red, r_red, c_red, cp_red = _make_ofz_ns4_cheap_fixture(green_absorb=False)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_red, rgbi_bars=r_red, ofz_curve_by_date=c_red, ofz_coupons=cp_red, coupon_pct=7.5) is None
    # Standard guards (board, SU26 prefix, CNY, duration > 1100, low value, RGBI drop/misaligned, missing curve/coupons, <9 pts)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQCB", bars, rgbi_bars=rgbi, ofz_curve_by_date=curve, ofz_coupons=coupons, coupon_pct=7.5) is None
    assert fn("RU000A10DQA8", "RU000A10DQA8_TQOB", bars, rgbi_bars=rgbi, ofz_curve_by_date=curve, ofz_coupons=coupons, coupon_pct=7.5) is None
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", ofz_curve_by_date=curve, ofz_coupons=coupons, coupon_pct=7.5) is None
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", bars, rgbi_bars=rgbi, ofz_curve_by_date=None, ofz_coupons=coupons, coupon_pct=7.5) is None
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", bars, rgbi_bars=rgbi, ofz_curve_by_date=curve, ofz_coupons=None, coupon_pct=7.5) is None
    b_ld, r_ld, c_ld, cp_ld = _make_ofz_ns4_cheap_fixture(last_dur=1250.0)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_ld, rgbi_bars=r_ld, ofz_curve_by_date=c_ld, ofz_coupons=cp_ld, coupon_pct=7.5) is None
    b_lv, r_lv, c_lv, cp_lv = _make_ofz_ns4_cheap_fixture(last_val=30_000_000.0)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_lv, rgbi_bars=r_lv, ofz_curve_by_date=c_lv, ofz_coupons=cp_lv, coupon_pct=7.5) is None
    b_rg, r_rg, c_rg, cp_rg = _make_ofz_ns4_cheap_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_rg, rgbi_bars=r_rg, ofz_curve_by_date=c_rg, ofz_coupons=cp_rg, coupon_pct=7.5) is None
    b_ms, r_ms, c_ms, cp_ms = _make_ofz_ns4_cheap_fixture(shift_last_rgbi_days=1)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_ms, rgbi_bars=r_ms, ofz_curve_by_date=c_ms, ofz_coupons=cp_ms, coupon_pct=7.5) is None
    b_8, r_8, c_8, cp_8 = _make_ofz_ns4_cheap_fixture(num_curve_pts=8)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_8, rgbi_bars=r_8, ofz_curve_by_date=c_8, ofz_coupons=cp_8, coupon_pct=7.5) is None


def _make_corp_tkt_dn_asym_fixture(
    *,
    up_trades: int = 200,
    dn_trades: int = 80,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    bars = []
    rgbi = []
    px = 96.0
    for i in range(45):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 44
        if is_last:
            o_px, c_px = (px, px + 0.25) if green_absorb else (px + 0.25, px - 0.10)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
            nt = 100
        else:
            is_up = (i % 2 == 0)
            o_px = px
            c_px = px + (0.08 if is_up else -0.08)
            h_px, l_px = max(o_px, c_px) + 0.04, min(o_px, c_px) - 0.04
            px = c_px
            val_r = 50_000_000.0
            nt = up_trades if is_up else dn_trades
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o_px,
                high=h_px,
                low=l_px,
                close=c_px,
                volume=50_000.0,
                value_rub=val_r,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=nt,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_tkt_dn_asym_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_tkt_dn_asym_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_tkt_dn_asym_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    # avg_ticket_up = 50M/200 = 250k, avg_ticket_dn = 50M/80 = 625k -> ratio = 0.40 <= 0.80
    bars, rgbi = _make_corp_tkt_dn_asym_fixture()
    cands = detect_bond_lab_candidates(
        "RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01", coupon_pct=15.0, duration_days=620.0, days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite ticket asymmetry (ratio = 2.0 > 0.80) rejected
    b_opp, r_opp = _make_corp_tkt_dn_asym_fixture(up_trades=80, dn_trades=160)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, coupon_pct=15.0) is None
    # Non-absorption red candle rejected
    b_red, r_red = _make_corp_tkt_dn_asym_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=15.0) is None
    # Missing NUMTRADES rejected
    b_nt, r_nt = _make_corp_tkt_dn_asym_fixture(up_trades=0, dn_trades=0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nt, rgbi_bars=r_nt, coupon_pct=15.0) is None
    # Standard guards (board, CNY, yield > 20, dur, low value, RGBI drop/misalign, coupon None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0) is None
    b_hy, r_hy = _make_corp_tkt_dn_asym_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_ld, r_ld = _make_corp_tkt_dn_asym_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=15.0) is None
    b_lv, r_lv = _make_corp_tkt_dn_asym_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_corp_tkt_dn_asym_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_corp_tkt_dn_asym_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_corp_tkt_dn_asym_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_vc_buyfrac_shift_fixture(
    *,
    shift_up: bool = True,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    bars = []
    rgbi = []
    for i in range(45):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 44
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            # Earlier half of lagged 20-bar window closes near low (weak buy frac), later half near high (strong buy frac)
            in_late = i >= 34
            bull_bar = in_late if shift_up else (not in_late)
            if bull_bar:
                o_px, h_px, l_px, c_px = 96.00, 96.40, 95.95, 96.38
            else:
                o_px, h_px, l_px, c_px = 96.30, 96.40, 95.95, 95.98
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o_px,
                high=h_px,
                low=l_px,
                close=c_px,
                volume=50_000.0,
                value_rub=val_r,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
                num_trades=100,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_vc_buyfrac_shift_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_vc_buyfrac_shift_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_vc_buyfrac_shift_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_vc_buyfrac_shift_fixture(shift_up=True)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01", coupon_pct=15.0, duration_days=620.0, days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite shift (weakening buy frac) rejected
    b_opp, r_opp = _make_corp_vc_buyfrac_shift_fixture(shift_up=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, coupon_pct=15.0) is None
    # Non-absorption red candle rejected
    b_red, r_red = _make_corp_vc_buyfrac_shift_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=15.0) is None
    # Standard guards
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0) is None
    b_hy, r_hy = _make_corp_vc_buyfrac_shift_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_ld, r_ld = _make_corp_vc_buyfrac_shift_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=15.0) is None
    b_lv, r_lv = _make_corp_vc_buyfrac_shift_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_corp_vc_buyfrac_shift_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_corp_vc_buyfrac_shift_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_corp_vc_buyfrac_shift_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_ofz_wvb_fixture(
    *,
    last_belly_drop: float = 0.60,
    min_per_bucket: int = 2,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    add_future_shock: bool = False,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    bars = []
    rgbi = []
    curve = {}
    for i in range(45):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 44
        is_prev = i == 43
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts, open=o_px, high=h_px, low=l_px, close=c_px,
                volume=50_000.0, value_rub=val_r, yield_close=last_yld,
                duration_days=last_dur, coupon_pct=coupon_pct,
                days_to_maturity=700, num_trades=100,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        jitter = 0.06 if (i % 2 == 0) else -0.06
        belly_y = 14.5 + jitter - (last_belly_drop if is_prev else 0.0)
        pts = [
            ("SU26201", 350.0, 14.0),
            ("SU26202", 1200.0, belly_y),
            ("SU26203", 2200.0, 15.0),
        ]
        if min_per_bucket >= 2:
            pts.extend([
                ("SU26204", 500.0, 14.0),
                ("SU26205", 1350.0, belly_y),
                ("SU26206", 2400.0, 15.0),
            ])
        curve[d] = tuple(pts)
    if add_future_shock:
        for k in range(1, 5):
            fd = base_d + timedelta(days=44 + k)
            curve[fd] = (
                ("SU26201", 350.0, 14.0), ("SU26204", 500.0, 14.0),
                ("SU26202", 1200.0, 10.0), ("SU26205", 1350.0, 10.0),
                ("SU26203", 2200.0, 15.0), ("SU26206", 2400.0, 15.0),
            )
    return tuple(bars), tuple(rgbi), curve


def test_bond_corp_ofz_wings_belly_z30_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_ofz_wings_belly_z30_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_ofz_wings_belly_z30_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES)
    assert len(bond_lab_patterns.BOND_LAB_DETECTORS) == len(bond_lab_patterns.BOND_SIGNAL_LABELS_RU)

    bars, rgbi, curve = _make_corp_ofz_wvb_fixture(last_belly_drop=0.60, min_per_bucket=2)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01", coupon_pct=15.0, duration_days=620.0,
        days_to_maturity=700, ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite butterfly (rich wings / cheap belly) rejected & strictly causal wrt future dates
    b_opp, r_opp, c_opp = _make_corp_ofz_wvb_fixture(last_belly_drop=-0.60, add_future_shock=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, coupon_pct=15.0, ofz_curve_by_date=c_opp) is None
    # Fewer than 2 SU26* bonds per bucket rejected
    b_1, r_1, c_1 = _make_corp_ofz_wvb_fixture(min_per_bucket=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_1, rgbi_bars=r_1, coupon_pct=15.0, ofz_curve_by_date=c_1) is None
    # Missing curve, non-absorption, board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    b_red, r_red, c_red = _make_corp_ofz_wvb_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=15.0, ofz_curve_by_date=c_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, ofz_curve_by_date=curve) is None
    b_hy, r_hy, c_hy = _make_corp_ofz_wvb_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0, ofz_curve_by_date=c_hy) is None
    b_ld, r_ld, c_ld = _make_corp_ofz_wvb_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=15.0, ofz_curve_by_date=c_ld) is None
    b_lv, r_lv, c_lv = _make_corp_ofz_wvb_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_corp_ofz_wvb_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_corp_ofz_wvb_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_corp_ofz_wvb_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_corp_vmt_bf_shift_fixture(
    *,
    inst_accum: bool = True,
    zero_trades: bool = False,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    bars = []
    rgbi = []
    for i in range(45):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 44
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
            nt = 100
        elif i < 24:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
            nt = 100
        else:
            # Earlier half (24..33): retail bullish small-ticket vs institutional bearish block.
            # Late half (34..43): institutional bullish block vs retail bearish small-ticket.
            in_late = i >= 34
            # High-value / low-trade days are bullish late (or early if reversed)
            is_bull_block = in_late if inst_accum else (not in_late)
            if is_bull_block:
                # Alternate: bullish high-VALUE/low-NT day & bearish low-VALUE/high-NT day
                if i % 2 == 0:
                    o_px, h_px, l_px, c_px = 96.00, 96.40, 95.95, 96.38
                    val_r, nt = 90_000_000.0, 40
                else:
                    o_px, h_px, l_px, c_px = 96.30, 96.40, 95.95, 95.97
                    val_r, nt = 15_000_000.0, 400
            else:
                if i % 2 == 0:
                    o_px, h_px, l_px, c_px = 96.30, 96.40, 95.95, 95.97
                    val_r, nt = 90_000_000.0, 40
                else:
                    o_px, h_px, l_px, c_px = 96.00, 96.40, 95.95, 96.38
                    val_r, nt = 15_000_000.0, 400
        if zero_trades:
            nt = 0
        bars.append(
            BondDailyBar(
                ts=ts, open=o_px, high=h_px, low=l_px, close=c_px,
                volume=50_000.0, value_rub=val_r, yield_close=last_yld,
                duration_days=last_dur, coupon_pct=coupon_pct,
                days_to_maturity=700, num_trades=nt,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_vmt_bf_shift_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_vmt_bf_shift_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_vmt_bf_shift_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi = _make_corp_vmt_bf_shift_fixture(inst_accum=True)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01", coupon_pct=15.0, duration_days=620.0, days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Reversed clock divergence (retail chasing vs institutional selling) rejected
    b_opp, r_opp = _make_corp_vmt_bf_shift_fixture(inst_accum=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, coupon_pct=15.0) is None
    # Missing NUMTRADES rejected
    b_nt, r_nt = _make_corp_vmt_bf_shift_fixture(zero_trades=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nt, rgbi_bars=r_nt, coupon_pct=15.0) is None
    # Non-absorption, board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    b_red, r_red = _make_corp_vmt_bf_shift_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0) is None
    b_hy, r_hy = _make_corp_vmt_bf_shift_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0) is None
    b_ld, r_ld = _make_corp_vmt_bf_shift_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=15.0) is None
    b_lv, r_lv = _make_corp_vmt_bf_shift_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0) is None
    b_rg, r_rg = _make_corp_vmt_bf_shift_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0) is None
    b_ms, r_ms = _make_corp_vmt_bf_shift_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0) is None
    b_nc, r_nc = _make_corp_vmt_bf_shift_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None) is None


def _make_corp_ofz_wvb4_chg10_fixture(
    *,
    wvb4_delta: float = 0.25,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    add_future_shock: bool = False,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    ofz_specs = (
        ("SU26201RMFS1", 350.0, 7.0),
        ("SU26202RMFS2", 520.0, 12.0),
        ("SU26203RMFS3", 1050.0, 8.0),
        ("SU26204RMFS4", 1320.0, 11.5),
        ("SU26205RMFS5", 2050.0, 7.5),
        ("SU26206RMFS6", 2450.0, 12.5),
        ("SU26207RMFS7", 750.0, 9.0),
        ("SU26208RMFS8", 1680.0, 10.0),
        ("SU26209RMFS9", 2650.0, 8.5),
        ("SU26210RMFS0", 420.0, 10.5),
    )
    ofz_coupons = {tk: cpn for tk, _d, cpn in ofz_specs}
    curve = {}
    bars = []
    rgbi = []
    for i in range(30):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 29
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts, open=o_px, high=h_px, low=l_px, close=c_px,
                volume=50_000.0, value_rub=val_r, yield_close=last_yld,
                duration_days=last_dur, coupon_pct=coupon_pct, days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        # Apply belly drop on lagged day (i == 28) relative to 10 days earlier (i == 18)
        belly_shift = -wvb4_delta if i == 28 else 0.0
        pts = []
        for tk_o, dur_o, cpn_o in ofz_specs:
            base_y = 14.0 + 0.05 * cpn_o + 0.3 * (dur_o / 1000.0)
            if 900.0 <= dur_o <= 1500.0:
                base_y += belly_shift
            pts.append((tk_o, dur_o, base_y))
        curve[d] = tuple(pts)
    if add_future_shock:
        fut_d = base_d + timedelta(days=30)
        curve[fut_d] = tuple((tk_o, dur_o, 14.0 - (5.0 if 900.0 <= dur_o <= 1500.0 else 0.0)) for tk_o, dur_o, _ in ofz_specs)
    return tuple(bars), tuple(rgbi), curve, ofz_coupons


def test_bond_corp_ofz_wvb4_chg10_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_ofz_wvb4_chg10_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_ofz_wvb4_chg10_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, curve, coupons = _make_corp_ofz_wvb4_chg10_fixture(wvb4_delta=0.25)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01", coupon_pct=15.0, duration_days=620.0,
        days_to_maturity=700, ofz_curve_by_date=curve, ofz_coupons=coupons,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite delta rejected & strictly causal wrt future dates
    b_opp, r_opp, c_opp, cp_opp = _make_corp_ofz_wvb4_chg10_fixture(wvb4_delta=-0.25, add_future_shock=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, coupon_pct=15.0, ofz_curve_by_date=c_opp, ofz_coupons=cp_opp) is None
    # Missing curve or coupons rejected
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_coupons=coupons) is None
    # Non-absorption, board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    b_red, r_red, c_red, cp_red = _make_corp_ofz_wvb4_chg10_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=15.0, ofz_curve_by_date=c_red, ofz_coupons=cp_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve, ofz_coupons=coupons) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, ofz_curve_by_date=curve, ofz_coupons=coupons) is None
    b_hy, r_hy, c_hy, cp_hy = _make_corp_ofz_wvb4_chg10_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0, ofz_curve_by_date=c_hy, ofz_coupons=cp_hy) is None
    b_ld, r_ld, c_ld, cp_ld = _make_corp_ofz_wvb4_chg10_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=15.0, ofz_curve_by_date=c_ld, ofz_coupons=cp_ld) is None
    b_lv, r_lv, c_lv, cp_lv = _make_corp_ofz_wvb4_chg10_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0, ofz_curve_by_date=c_lv, ofz_coupons=cp_lv) is None
    b_rg, r_rg, c_rg, cp_rg = _make_corp_ofz_wvb4_chg10_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0, ofz_curve_by_date=c_rg, ofz_coupons=cp_rg) is None
    b_ms, r_ms, c_ms, cp_ms = _make_corp_ofz_wvb4_chg10_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0, ofz_curve_by_date=c_ms, ofz_coupons=cp_ms) is None
    b_nc, r_nc, c_nc, cp_nc = _make_corp_ofz_wvb4_chg10_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, ofz_curve_by_date=c_nc, ofz_coupons=cp_nc) is None


def _make_corp_ofz_curve_skew_fixture(
    *,
    outlier_shift: float = -1.2,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    cur_date_only_skew: bool = False,
):
    from datetime import date as _date

    base_d = _date(2026, 8, 1)
    durs = (220.0, 400.0, 620.0, 880.0, 1150.0, 1480.0, 1850.0, 2250.0, 2650.0, 3100.0)
    bars = []
    rgbi = []
    curve = {}
    for i in range(25):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 24
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts, open=o_px, high=h_px, low=l_px, close=c_px,
                volume=50_000.0, value_rub=val_r, yield_close=last_yld,
                duration_days=last_dur, coupon_pct=coupon_pct, days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        use_skew = (i == 24) if cur_date_only_skew else (i == 23)
        pts = []
        for idx_d, dur_o in enumerate(durs):
            y_o = 14.5 + 0.25 * (dur_o / 1000.0)
            if use_skew and idx_d == 4:
                y_o += outlier_shift
            pts.append((f"SU2620{idx_d}RMFS{idx_d}", dur_o, y_o))
        curve[d] = tuple(pts)
    return tuple(bars), tuple(rgbi), curve


def test_bond_corp_ofz_curve_skew_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_ofz_curve_skew_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_ofz_curve_skew_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, curve = _make_corp_ofz_curve_skew_fixture(outlier_shift=-1.2)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01", coupon_pct=15.0, duration_days=620.0,
        days_to_maturity=700, ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite right skew rejected
    b_opp, r_opp, c_opp = _make_corp_ofz_curve_skew_fixture(outlier_shift=1.2)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, coupon_pct=15.0, ofz_curve_by_date=c_opp) is None
    # Strictly lagged at prev.ts.date() — skew only on last bar is ignored
    b_lag, r_lag, c_lag = _make_corp_ofz_curve_skew_fixture(outlier_shift=-1.2, cur_date_only_skew=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, coupon_pct=15.0, ofz_curve_by_date=c_lag) is None
    # Missing curve, non-absorption, board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, coupon_pct=15.0) is None
    b_red, r_red, c_red = _make_corp_ofz_curve_skew_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, coupon_pct=15.0, ofz_curve_by_date=c_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, coupon_pct=15.0, ofz_curve_by_date=curve) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, ofz_curve_by_date=curve) is None
    b_hy, r_hy, c_hy = _make_corp_ofz_curve_skew_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, coupon_pct=15.0, ofz_curve_by_date=c_hy) is None
    b_ld, r_ld, c_ld = _make_corp_ofz_curve_skew_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, coupon_pct=15.0, ofz_curve_by_date=c_ld) is None
    b_lv, r_lv, c_lv = _make_corp_ofz_curve_skew_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, coupon_pct=15.0, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_corp_ofz_curve_skew_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, coupon_pct=15.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_corp_ofz_curve_skew_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, coupon_pct=15.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_corp_ofz_curve_skew_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_ofz_dmod_ret15_rank_fixture(
    *,
    target_dy: float = 0.60,
    peer_dy: float = 0.05,
    last_dur: float = 650.0,
    last_yld: float = 15.0,
    last_val: float = 50_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 11.0,
    cur_date_only_move: bool = False,
    n_peers: int = 9,
):
    from datetime import date as _date

    base_d = _date(2026, 7, 1)
    bars = []
    rgbi = []
    curve = {}
    tk = "SU26242RMFS6"
    for i in range(44):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 43
        val_r = last_val if is_last else 55_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=96.0,
                high=96.15,
                low=95.85,
                close=96.0,
                volume=50_000.0,
                value_rub=val_r,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=800,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        move_idx = 43 if cur_date_only_move else 42
        pts = [(tk, last_dur, 14.5 + (target_dy if i >= move_idx else 0.0))]
        for j in range(n_peers):
            p_dur = 300.0 + 90.0 * j
            pts.append((f"SU2620{j}RMFS{j}", p_dur, 14.5 + (peer_dy if i >= move_idx else 0.0)))
        curve[d] = tuple(pts)
    return tuple(bars), tuple(rgbi), curve


def test_bond_ofz_dmod_ret15_rank_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_dmod_ret15_rank_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_dmod_ret15_rank_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, curve = _make_ofz_dmod_ret15_rank_fixture(target_dy=0.60, peer_dy=0.05)
    cands = detect_bond_lab_candidates(
        "SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi,
        alias="ОФЗ 26242", coupon_pct=11.0, duration_days=650.0,
        days_to_maturity=800, ofz_curve_by_date=curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite winner (target rallied more than peers) rejected
    b_opp, r_opp, c_opp = _make_ofz_dmod_ret15_rank_fixture(target_dy=-0.40, peer_dy=0.10)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_opp, rgbi_bars=r_opp, coupon_pct=11.0, ofz_curve_by_date=c_opp) is None
    # Strictly causal lag at prev.ts.date() — move only on last bar ignored
    b_lag, r_lag, c_lag = _make_ofz_dmod_ret15_rank_fixture(target_dy=0.60, peer_dy=0.05, cur_date_only_move=True)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lag, rgbi_bars=r_lag, coupon_pct=11.0, ofz_curve_by_date=c_lag) is None
    # Missing curve, non-SU26, wrong board, CNY, dur>1100, low val, too few peers, RGBI drop/misalign, coupon None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", bars, rgbi_bars=rgbi, coupon_pct=11.0) is None
    assert fn("RU000A10DQA8", "RU000A10DQA8_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 33 CNY", coupon_pct=11.0, ofz_curve_by_date=curve) is None
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQCB", bars, rgbi_bars=rgbi, coupon_pct=11.0, ofz_curve_by_date=curve) is None
    b_ld, r_ld, c_ld = _make_ofz_dmod_ret15_rank_fixture(last_dur=1250.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ld, rgbi_bars=r_ld, coupon_pct=11.0, ofz_curve_by_date=c_ld) is None
    b_lv, r_lv, c_lv = _make_ofz_dmod_ret15_rank_fixture(last_val=30_000_000.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_lv, rgbi_bars=r_lv, coupon_pct=11.0, ofz_curve_by_date=c_lv) is None
    b_fp, r_fp, c_fp = _make_ofz_dmod_ret15_rank_fixture(n_peers=5)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_fp, rgbi_bars=r_fp, coupon_pct=11.0, ofz_curve_by_date=c_fp) is None
    b_rg, r_rg, c_rg = _make_ofz_dmod_ret15_rank_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_rg, rgbi_bars=r_rg, coupon_pct=11.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_ofz_dmod_ret15_rank_fixture(shift_last_rgbi_days=1)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_ms, rgbi_bars=r_ms, coupon_pct=11.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_ofz_dmod_ret15_rank_fixture(coupon_pct=None)
    assert fn("SU26242RMFS6", "SU26242RMFS6_TQOB", b_nc, rgbi_bars=r_nc, coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_corp_cmom60_skew_z30_fixture(
    *,
    outlier_shift: float = 2.0,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    cur_date_only_spike: bool = False,
    own_issuer_only_spike: bool = False,
    n_peers: int = 9,
):
    from datetime import date as _date

    base_d = _date(2026, 7, 1)
    bars = []
    rgbi = []
    peer_cmom: dict = {}
    for i in range(34):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == 33
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o_px,
                high=h_px,
                low=l_px,
                close=c_px,
                volume=50_000.0,
                value_rub=val_r,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        spike_idx = 33 if cur_date_only_spike else 32
        day_map: dict[str, tuple[str, float]] = {}
        for j in range(n_peers):
            val = 1.0 + (0.02 * (j - n_peers / 2))
            if j == 0:
                val += 0.45 if i % 2 == 1 else -0.45
            if i == spike_idx and j == 0 and not own_issuer_only_spike:
                val += outlier_shift
            day_map[f"RU000A10P{j:02d}"] = (f"PEER{j}", val)
        # Target's own issuer has a huge spike to verify LOIO exclusion
        own_val = 1.0 + (outlier_shift * 2.0 if (i == spike_idx and own_issuer_only_spike) else 0.0)
        own_iss = bond_lab_patterns._bond_issuer_key("ТЕСТ 001P-01", "RU000A10TEST")
        day_map["RU000A10TEST"] = (own_iss, own_val)
        peer_cmom[d] = day_map
    return tuple(bars), tuple(rgbi), peer_cmom


def test_bond_corp_cmom60_skew_z30_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_cmom60_skew_z30_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_cmom60_skew_z30_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_cmom = _make_corp_cmom60_skew_z30_fixture(outlier_shift=2.0)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01",
        coupon_pct=15.0,
        duration_days=620.0,
        days_to_maturity=700,
        peer_cmom60_by_date=peer_cmom,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite left skew rejected
    b_opp, r_opp, p_opp = _make_corp_cmom60_skew_z30_fixture(outlier_shift=-2.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_opp) is None
    # Strictly causal lag at prev.ts.date() — spike only on last bar ignored
    b_lag, r_lag, p_lag = _make_corp_cmom60_skew_z30_fixture(outlier_shift=2.0, cur_date_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_lag) is None
    # LOIO excludes own issuer spike
    b_own, r_own, p_own = _make_corp_cmom60_skew_z30_fixture(outlier_shift=2.0, own_issuer_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_own, rgbi_bars=r_own, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_own) is None
    # Guards: missing peers, too few peers, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0) is None
    b_fp, r_fp, p_fp = _make_corp_cmom60_skew_z30_fixture(n_peers=5)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fp, rgbi_bars=r_fp, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_fp) is None
    b_red, r_red, p_red = _make_corp_cmom60_skew_z30_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=peer_cmom) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, peer_cmom60_by_date=peer_cmom) is None
    b_hy, r_hy, p_hy = _make_corp_cmom60_skew_z30_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_hy) is None
    b_ld, r_ld, p_ld = _make_corp_cmom60_skew_z30_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_ld) is None
    b_lv, r_lv, p_lv = _make_corp_cmom60_skew_z30_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_lv) is None
    b_rg, r_rg, p_rg = _make_corp_cmom60_skew_z30_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_rg) is None
    b_ms, r_ms, p_ms = _make_corp_cmom60_skew_z30_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_ms) is None
    b_nc, r_nc, p_nc = _make_corp_cmom60_skew_z30_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="ТЕСТ 001P-01", coupon_pct=None, peer_cmom60_by_date=p_nc) is None


def test_bond_corp_cmom60_lskew_z20_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_cmom60_lskew_z20_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_cmom60_lskew_z20_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_cmom = _make_corp_cmom60_skew_z30_fixture(outlier_shift=2.0)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01",
        coupon_pct=15.0,
        duration_days=620.0,
        days_to_maturity=700,
        peer_cmom60_by_date=peer_cmom,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite left L-skew rejected
    b_opp, r_opp, p_opp = _make_corp_cmom60_skew_z30_fixture(outlier_shift=-2.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_opp) is None
    # Strictly causal lag at prev.ts.date() — spike only on last bar ignored
    b_lag, r_lag, p_lag = _make_corp_cmom60_skew_z30_fixture(outlier_shift=2.0, cur_date_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_lag) is None
    # LOIO excludes own issuer spike
    b_own, r_own, p_own = _make_corp_cmom60_skew_z30_fixture(outlier_shift=2.0, own_issuer_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_own, rgbi_bars=r_own, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_own) is None
    # Guards: missing peers, too few peers, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0) is None
    b_fp, r_fp, p_fp = _make_corp_cmom60_skew_z30_fixture(n_peers=5)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fp, rgbi_bars=r_fp, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_fp) is None
    b_red, r_red, p_red = _make_corp_cmom60_skew_z30_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=peer_cmom) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, peer_cmom60_by_date=peer_cmom) is None
    b_hy, r_hy, p_hy = _make_corp_cmom60_skew_z30_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_hy) is None
    b_ld, r_ld, p_ld = _make_corp_cmom60_skew_z30_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_ld) is None
    b_lv, r_lv, p_lv = _make_corp_cmom60_skew_z30_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_lv) is None
    b_rg, r_rg, p_rg = _make_corp_cmom60_skew_z30_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_rg) is None
    b_ms, r_ms, p_ms = _make_corp_cmom60_skew_z30_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="ТЕСТ 001P-01", coupon_pct=15.0, peer_cmom60_by_date=p_ms) is None
    b_nc, r_nc, p_nc = _make_corp_cmom60_skew_z30_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="ТЕСТ 001P-01", coupon_pct=None, peer_cmom60_by_date=p_nc) is None


def _make_corp_ofz_dmod15_lscale_fixture(
    *,
    last_dispersion: float = 0.02,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    cur_date_only_compress: bool = False,
    n_peers: int = 9,
):
    from datetime import date as _date

    base_d = _date(2026, 7, 1)
    n_days = 40  # >= 20 + 15 + 1 = 36 curve dates up to prev_date (idx=38)
    bars = []
    rgbi = []
    ofz_curve: dict = {}
    for i in range(n_days):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == n_days - 1
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o_px,
                high=h_px,
                low=l_px,
                close=c_px,
                volume=50_000.0,
                value_rub=val_r,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))

        # Construct SU26* curve yields so 15-date yield differences have moderate varying L2 in history
        # and compressed (or expanded) L2 strictly at target_idx (prev_date=38, or cur=39 for lag test).
        target_idx = n_days - 1 if cur_date_only_compress else n_days - 2
        if i == target_idx:
            spread_scale = last_dispersion
        else:
            spread_scale = 0.45 if (i % 2 == 0) else 0.25
        pts = []
        for j in range(n_peers):
            dur_j = 400.0 + 150.0 * j
            # For i < 15 baseline is flat 15.0; for i >= 15 offset relative to 15.0 creates dy15
            if i < 15:
                y_j = 15.0
            else:
                sign = (j - (n_peers - 1) / 2.0) / max(1.0, (n_peers - 1) / 2.0)
                y_j = 15.0 + spread_scale * sign
                if i >= 30:
                    # Keep 15d lag diff equal to spread_scale * sign by referencing actual i-15
                    prev_pts = ofz_curve[base_d + timedelta(days=i - 15)]
                    y_j = prev_pts[j][2] + spread_scale * sign
            pts.append((f"SU2620{j}RMFS1", dur_j, y_j))
        ofz_curve[d] = tuple(pts)
    return tuple(bars), tuple(rgbi), ofz_curve


def test_bond_corp_ofz_dmod15_lscale_z20_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_ofz_dmod15_lscale_z20_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_ofz_dmod15_lscale_z20_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, ofz_curve = _make_corp_ofz_dmod15_lscale_fixture(last_dispersion=0.02)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01",
        coupon_pct=15.0,
        duration_days=620.0,
        days_to_maturity=700,
        ofz_curve_by_date=ofz_curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite dispersion expansion rejected
    b_opp, r_opp, c_opp = _make_corp_ofz_dmod15_lscale_fixture(last_dispersion=1.20)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_opp) is None
    # Strictly causal lag at prev.ts.date() — compression only on last bar ignored
    b_lag, r_lag, c_lag = _make_corp_ofz_dmod15_lscale_fixture(last_dispersion=0.02, cur_date_only_compress=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_lag) is None
    # Guards: missing curve, too few peers, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0) is None
    b_fp, r_fp, c_fp = _make_corp_ofz_dmod15_lscale_fixture(n_peers=5)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fp, rgbi_bars=r_fp, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_fp) is None
    b_red, r_red, c_red = _make_corp_ofz_dmod15_lscale_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=ofz_curve) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, ofz_curve_by_date=ofz_curve) is None
    b_hy, r_hy, c_hy = _make_corp_ofz_dmod15_lscale_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_hy) is None
    b_ld, r_ld, c_ld = _make_corp_ofz_dmod15_lscale_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_ld) is None
    b_lv, r_lv, c_lv = _make_corp_ofz_dmod15_lscale_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_corp_ofz_dmod15_lscale_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_corp_ofz_dmod15_lscale_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_corp_ofz_dmod15_lscale_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="ТЕСТ 001P-01", coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_corp_ofz_dmod15_dw_ew_fixture(
    *,
    last_long_lead: float = 0.80,
    green_absorb: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 620.0,
    last_val: float = 55_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    cur_date_only_lead: bool = False,
    n_peers: int = 9,
):
    from datetime import date as _date

    base_d = _date(2026, 7, 1)
    n_days = 40  # >= 20 + 15 + 1 = 36 curve dates up to prev_date (idx=38)
    bars = []
    rgbi = []
    ofz_curve: dict = {}
    target_idx = n_days - 1 if cur_date_only_lead else n_days - 2
    for i in range(n_days):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, tzinfo=UTC)
        is_last = i == n_days - 1
        if is_last:
            o_px, c_px = (96.0, 96.30) if green_absorb else (96.30, 95.95)
            h_px, l_px = max(o_px, c_px) + 0.05, min(o_px, c_px) - 0.05
            val_r = last_val
        else:
            o_px, h_px, l_px, c_px = 96.0, 96.2, 95.9, 96.1
            val_r = 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o_px,
                high=h_px,
                low=l_px,
                close=c_px,
                volume=50_000.0,
                value_rub=val_r,
                yield_close=last_yld,
                duration_days=last_dur,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))

        # Long-duration SU26* issues yield drop relative to short issues creates positive DW - EW
        # (-D_mod * dy > 0 for high dur_j). Alternate small baseline in history; jump at target_idx.
        if i == target_idx:
            tilt = last_long_lead
        else:
            tilt = 0.08 if (i % 2 == 0) else -0.08
        pts = []
        for j in range(n_peers):
            dur_j = 400.0 + 180.0 * j
            rank = (j - (n_peers - 1) / 2.0) / max(1.0, (n_peers - 1) / 2.0)
            if i < 15:
                y_j = 15.0
            elif i < 30:
                y_j = 15.0 - tilt * rank
            else:
                prev_pts = ofz_curve[base_d + timedelta(days=i - 15)]
                y_j = prev_pts[j][2] - tilt * rank
            pts.append((f"SU2620{j}RMFS1", dur_j, y_j))
        ofz_curve[d] = tuple(pts)
    return tuple(bars), tuple(rgbi), ofz_curve


def test_bond_corp_ofz_dmod15_dw_ew_z20_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_ofz_dmod15_dw_ew_z20_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_ofz_dmod15_dw_ew_z20_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, ofz_curve = _make_corp_ofz_dmod15_dw_ew_fixture(last_long_lead=0.80)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="ТЕСТ 001P-01",
        coupon_pct=15.0,
        duration_days=620.0,
        days_to_maturity=700,
        ofz_curve_by_date=ofz_curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite short-end leadership rejected
    b_opp, r_opp, c_opp = _make_corp_ofz_dmod15_dw_ew_fixture(last_long_lead=-0.80)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_opp) is None
    # Strictly causal lag at prev.ts.date() — leadership only on last bar ignored
    b_lag, r_lag, c_lag = _make_corp_ofz_dmod15_dw_ew_fixture(last_long_lead=0.80, cur_date_only_lead=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_lag) is None
    # Guards: missing curve, too few peers, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0) is None
    b_fp, r_fp, c_fp = _make_corp_ofz_dmod15_dw_ew_fixture(n_peers=5)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fp, rgbi_bars=r_fp, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_fp) is None
    b_red, r_red, c_red = _make_corp_ofz_dmod15_dw_ew_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=ofz_curve) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="ТЕСТ CNY", coupon_pct=15.0, ofz_curve_by_date=ofz_curve) is None
    b_hy, r_hy, c_hy = _make_corp_ofz_dmod15_dw_ew_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_hy) is None
    b_ld, r_ld, c_ld = _make_corp_ofz_dmod15_dw_ew_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_ld) is None
    b_lv, r_lv, c_lv = _make_corp_ofz_dmod15_dw_ew_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_corp_ofz_dmod15_dw_ew_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_corp_ofz_dmod15_dw_ew_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="ТЕСТ 001P-01", coupon_pct=15.0, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_corp_ofz_dmod15_dw_ew_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="ТЕСТ 001P-01", coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_ofz_dmod15_lg_fr_fixture(
    *,
    n_days: int = 70,
    last_long_lead: float = 0.80,
    cur_date_only_lead: bool = False,
    n_long_peers: int = 3,
    n_front_peers: int = 3,
    last_yld: float = 15.0,
    last_dur: float = 650.0,
    last_val: float = 80_000_000.0,
    coupon_pct: float | None = 8.5,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    from datetime import date as _date

    base_d = _date(2026, 3, 1)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    ofz_curve: dict[_date, tuple[tuple[str, float, float], ...]] = {}
    target_idx = n_days - 1 if cur_date_only_lead else n_days - 2
    for i in range(n_days):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, 18, 0, tzinfo=UTC)
        is_last = i == n_days - 1
        bars.append(
            BondDailyBar(
                ts=ts,
                open=95.0,
                high=95.4,
                low=94.8,
                close=95.1,
                volume=80_000.0,
                value_rub=last_val if is_last else 80_000_000.0,
                yield_close=last_yld if is_last else 15.0,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))

        tilt = last_long_lead if i == target_idx else (0.06 if (i % 2 == 0) else -0.06)
        pts: list[tuple[str, float, float]] = []
        for j in range(n_front_peers):
            dur_j = 400.0 + 100.0 * j
            prev_y = 15.0 if i < 15 else ofz_curve[base_d + timedelta(days=i - 15)][j][2]
            pts.append((f"SU2620{j}RMFS1", dur_j, prev_y + (0.0 if i < 15 else 0.5 * tilt)))
        for j in range(n_long_peers):
            dur_j = 2000.0 + 150.0 * j
            prev_y = 15.0 if i < 15 else ofz_curve[base_d + timedelta(days=i - 15)][n_front_peers + j][2]
            pts.append((f"SU2624{j}RMFS1", dur_j, prev_y - (0.0 if i < 15 else 0.5 * tilt)))
        ofz_curve[d] = tuple(pts)
    return tuple(bars), tuple(rgbi), ofz_curve


def test_bond_ofz_dmod15_lg_fr_z40_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_dmod15_lg_fr_z40_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_dmod15_lg_fr_z40_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, ofz_curve = _make_ofz_dmod15_lg_fr_fixture(last_long_lead=0.80)
    cands = detect_bond_lab_candidates(
        "SU26207RMFS9",
        "SU26207RMFS9_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26207",
        coupon_pct=8.5,
        duration_days=650.0,
        days_to_maturity=700,
        ofz_curve_by_date=ofz_curve,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite front-end leadership rejected
    b_opp, r_opp, c_opp = _make_ofz_dmod15_lg_fr_fixture(last_long_lead=-0.80)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_opp, rgbi_bars=r_opp, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_opp) is None
    # Strictly causal lag at prev.ts.date() — leadership only on last bar ignored
    b_lag, r_lag, c_lag = _make_ofz_dmod15_lg_fr_fixture(last_long_lead=0.80, cur_date_only_lead=True)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_lag, rgbi_bars=r_lag, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_lag) is None
    # Guards: missing curve, too few front/long peers, wrong board, non-SU26, CNY, dur>1100, low val, RGBI drop/misalign, coupon None
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 26207", coupon_pct=8.5) is None
    b_fl, r_fl, c_fl = _make_ofz_dmod15_lg_fr_fixture(n_long_peers=1)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_fl, rgbi_bars=r_fl, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_fl) is None
    b_ff, r_ff, c_ff = _make_ofz_dmod15_lg_fr_fixture(n_front_peers=1)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_ff, rgbi_bars=r_ff, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_ff) is None
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQCB", bars, rgbi_bars=rgbi, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=ofz_curve) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="ТЕСТ", coupon_pct=8.5, ofz_curve_by_date=ofz_curve) is None
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=8.5, ofz_curve_by_date=ofz_curve) is None
    b_ld, r_ld, c_ld = _make_ofz_dmod15_lg_fr_fixture(last_dur=1300.0)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_ld, rgbi_bars=r_ld, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_ld) is None
    b_lv, r_lv, c_lv = _make_ofz_dmod15_lg_fr_fixture(last_val=30_000_000.0)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_lv, rgbi_bars=r_lv, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_lv) is None
    b_rg, r_rg, c_rg = _make_ofz_dmod15_lg_fr_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_rg, rgbi_bars=r_rg, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_rg) is None
    b_ms, r_ms, c_ms = _make_ofz_dmod15_lg_fr_fixture(shift_last_rgbi_days=1)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_ms, rgbi_bars=r_ms, alias="ОФЗ 26207", coupon_pct=8.5, ofz_curve_by_date=c_ms) is None
    b_nc, r_nc, c_nc = _make_ofz_dmod15_lg_fr_fixture(coupon_pct=None)
    assert fn("SU26207RMFS9", "SU26207RMFS9_TQOB", b_nc, rgbi_bars=r_nc, alias="ОФЗ 26207", coupon_pct=None, ofz_curve_by_date=c_nc) is None


def _make_same_issuer_g4_gap_fixture(
    *,
    n_days: int = 30,
    my_iss: str = "RZD",
    my_g4: float = 2.40,
    sib_g4: float = 2.10,
    include_sib: bool = True,
    cur_date_only_gap: bool = False,
    green_absorb: bool = True,
    last_yld: float = 17.0,
    last_dur: float = 650.0,
    last_val: float = 50_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    from datetime import date as _date

    base_d = _date(2026, 6, 1)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict[_date, dict[str, tuple[str, float]]] = {}
    for i in range(n_days):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, 18, 0, tzinfo=UTC)
        is_last = i == n_days - 1
        bars.append(
            BondDailyBar(
                ts=ts,
                open=98.0 if (not is_last or green_absorb) else 98.4,
                high=98.5,
                low=97.9,
                close=98.4 if (not is_last or green_absorb) else 98.0,
                volume=50_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld if is_last else 17.0,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))

        g_here = my_g4 if (not cur_date_only_gap or is_last) else sib_g4
        pm: dict[str, tuple[str, float]] = {"RU000A10TEST": (my_iss, g_here)}
        if include_sib:
            pm["RU000A10SIB1"] = (my_iss, sib_g4)
            pm["RU000A10OTH1"] = ("GTLK", 4.50)  # different issuer must be ignored
        peer_g4[d] = pm
    return tuple(bars), tuple(rgbi), peer_g4


def test_bond_corp_same_issuer_g4_gap_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_same_issuer_g4_gap_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_same_issuer_g4_gap_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, peer_g4 = _make_same_issuer_g4_gap_fixture(my_g4=2.40, sib_g4=2.10)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-TEST",
        coupon_pct=15.0,
        duration_days=650.0,
        days_to_maturity=700,
        peer_g4_by_date=peer_g4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price

    # Opposite rich bond vs sibling rejected
    b_opp, r_opp, p_opp = _make_same_issuer_g4_gap_fixture(my_g4=1.90, sib_g4=2.10)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_opp, rgbi_bars=r_opp, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_opp) is None
    # Fallback ISIN prefix bucket RU000A10 must NEVER be treated as same issuer
    b_fb, r_fb, p_fb = _make_same_issuer_g4_gap_fixture(my_iss="RU000A10", my_g4=2.40, sib_g4=2.10)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fb, rgbi_bars=r_fb, alias="НЕИЗВ", coupon_pct=15.0, peer_g4_by_date=p_fb) is None
    # Strictly causal lag at prev.ts.date() — gap only on last bar ignored
    b_lag, r_lag, p_lag = _make_same_issuer_g4_gap_fixture(cur_date_only_gap=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_lag) is None
    # Single bond of issuer (no sibling) rejected
    b_ns, r_ns, p_ns = _make_same_issuer_g4_gap_fixture(include_sib=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ns, rgbi_bars=r_ns, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_ns) is None
    # Guards: missing peer_g4, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-TEST", coupon_pct=15.0) is None
    b_red, r_red, p_red = _make_same_issuer_g4_gap_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=peer_g4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД CNY", coupon_pct=15.0, peer_g4_by_date=peer_g4) is None
    b_hy, r_hy, p_hy = _make_same_issuer_g4_gap_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_hy) is None
    b_ld, r_ld, p_ld = _make_same_issuer_g4_gap_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_ld) is None
    b_lv, r_lv, p_lv = _make_same_issuer_g4_gap_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_lv) is None
    b_rg, r_rg, p_rg = _make_same_issuer_g4_gap_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_rg) is None
    b_ms, r_ms, p_ms = _make_same_issuer_g4_gap_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_g4_by_date=p_ms) is None
    b_nc, r_nc, p_nc = _make_same_issuer_g4_gap_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="РЖД 1Р-TEST", coupon_pct=None, peer_g4_by_date=p_nc) is None


def _make_same_issuer_cmom60_disp_fixture(
    *,
    n_days: int = 30,
    my_iss: str = "RZD",
    my_cm: float = -1.20,
    sib_cm: float = 0.20,
    include_sib: bool = True,
    cur_date_only_gap: bool = False,
    green_absorb: bool = True,
    last_yld: float = 17.0,
    last_dur: float = 650.0,
    last_val: float = 50_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    from datetime import date as _date

    base_d = _date(2026, 6, 1)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_cm: dict[_date, dict[str, tuple[str, float]]] = {}
    for i in range(n_days):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, 18, 0, tzinfo=UTC)
        is_last = i == n_days - 1
        bars.append(
            BondDailyBar(
                ts=ts,
                open=98.0 if (not is_last or green_absorb) else 98.4,
                high=98.5,
                low=97.9,
                close=98.4 if (not is_last or green_absorb) else 98.0,
                volume=50_000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld if is_last else 17.0,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))

        cm_here = my_cm if (not cur_date_only_gap or is_last) else sib_cm
        pm: dict[str, tuple[str, float]] = {"RU000A10TEST": (my_iss, cm_here)}
        if include_sib:
            pm["RU000A10SIB1"] = (my_iss, sib_cm)
            pm["RU000A10OTH1"] = ("GTLK", 5.50)  # different issuer must be ignored
        peer_cm[d] = pm
    return tuple(bars), tuple(rgbi), peer_cm


def test_bond_corp_same_issuer_cmom60_disp_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_same_issuer_cmom60_disp_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_same_issuer_cmom60_disp_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Negative tail (laggard) triggers
    bars, rgbi, peer_cm = _make_same_issuer_cmom60_disp_fixture(my_cm=-1.20, sib_cm=0.20)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-TEST",
        coupon_pct=15.0,
        duration_days=650.0,
        days_to_maturity=700,
        peer_cmom60_by_date=peer_cm,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price
    assert "отставание" in hits[0].confluence_reasons_ru[0]

    # Positive tail (leader) also triggers (symmetric dispersion)
    b_lead, r_lead, p_lead = _make_same_issuer_cmom60_disp_fixture(my_cm=1.50, sib_cm=0.20)
    lead_hit = fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lead, rgbi_bars=r_lead, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_lead)
    assert lead_hit is not None and lead_hit.direction == "long"
    assert "лидерство" in lead_hit.confluence_reasons_ru[0]

    # Stagnant center (|gap| < 1.00) rejected
    b_ctr, r_ctr, p_ctr = _make_same_issuer_cmom60_disp_fixture(my_cm=0.70, sib_cm=0.20)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ctr, rgbi_bars=r_ctr, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_ctr) is None
    # Fallback ISIN prefix bucket RU000A10 must NEVER be treated as same issuer
    b_fb, r_fb, p_fb = _make_same_issuer_cmom60_disp_fixture(my_iss="RU000A10", my_cm=-1.20, sib_cm=0.20)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fb, rgbi_bars=r_fb, alias="НЕИЗВ", coupon_pct=15.0, peer_cmom60_by_date=p_fb) is None
    # Strictly causal lag at prev.ts.date() — gap only on last bar ignored
    b_lag, r_lag, p_lag = _make_same_issuer_cmom60_disp_fixture(cur_date_only_gap=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lag, rgbi_bars=r_lag, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_lag) is None
    # Single bond of issuer (no sibling) rejected
    b_ns, r_ns, p_ns = _make_same_issuer_cmom60_disp_fixture(include_sib=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ns, rgbi_bars=r_ns, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_ns) is None
    # Guards: missing peer_cmom60, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-TEST", coupon_pct=15.0) is None
    b_red, r_red, p_red = _make_same_issuer_cmom60_disp_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_red) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=peer_cm) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД CNY", coupon_pct=15.0, peer_cmom60_by_date=peer_cm) is None
    b_hy, r_hy, p_hy = _make_same_issuer_cmom60_disp_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_hy) is None
    b_ld, r_ld, p_ld = _make_same_issuer_cmom60_disp_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_ld) is None
    b_lv, r_lv, p_lv = _make_same_issuer_cmom60_disp_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_lv) is None
    b_rg, r_rg, p_rg = _make_same_issuer_cmom60_disp_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_rg) is None
    b_ms, r_ms, p_ms = _make_same_issuer_cmom60_disp_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="РЖД 1Р-TEST", coupon_pct=15.0, peer_cmom60_by_date=p_ms) is None
    b_nc, r_nc, p_nc = _make_same_issuer_cmom60_disp_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="РЖД 1Р-TEST", coupon_pct=None, peer_cmom60_by_date=p_nc) is None


def _make_tkt_cv20_fixture(
    *,
    n_days: int = 25,
    high_cv: bool = True,
    cur_bar_only_spike: bool = False,
    green_absorb: bool = True,
    zero_trades_count: int = 0,
    last_yld: float = 17.0,
    last_dur: float = 650.0,
    last_val: float = 50_000_000.0,
    coupon_pct: float | None = 15.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...]]:
    from datetime import date as _date

    base_d = _date(2026, 6, 1)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    for i in range(n_days):
        d = base_d + timedelta(days=i)
        ts = datetime(d.year, d.month, d.day, 18, 0, tzinfo=UTC)
        is_last = i == n_days - 1
        # Ticket dispersion across bars[-21:-1]: mix of small odd-lots & huge institutional block
        if is_last and cur_bar_only_spike:
            nt = 1
            val = 500_000_000.0
        elif i < zero_trades_count:
            nt = 0
            val = 50_000_000.0
        elif high_cv and not cur_bar_only_spike and i == n_days - 3:
            nt = 2
            val = 200_000_000.0  # ticket = 100M vs ~500k baseline -> CV >> 1.10
        else:
            nt = 100
            val = last_val if is_last else 50_000_000.0
        bars.append(
            BondDailyBar(
                ts=ts,
                open=98.0 if (not is_last or green_absorb) else 98.4,
                high=98.5,
                low=97.9,
                close=98.4 if (not is_last or green_absorb) else 98.0,
                volume=50_000.0,
                value_rub=val,
                num_trades=nt,
                yield_close=last_yld if is_last else 17.0,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_tkt_cv20_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_tkt_cv20_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_tkt_cv20_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # High CV (mixed blocks + odd-lots) triggers with zero peer/curve dependencies
    bars, rgbi = _make_tkt_cv20_fixture(high_cv=True)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="МГНТ БО 01",
        coupon_pct=15.0,
        duration_days=650.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price
    assert "CV=" in hits[0].confluence_reasons_ru[0]

    # Uniform ticket size (low CV) rejected
    b_lo, r_lo = _make_tkt_cv20_fixture(high_cv=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lo, rgbi_bars=r_lo, alias="МГНТ БО 01", coupon_pct=15.0) is None
    # Strictly causal bars[-21:-1]: spike only on current bar ignored
    b_cur, r_cur = _make_tkt_cv20_fixture(cur_bar_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_cur, rgbi_bars=r_cur, alias="МГНТ БО 01", coupon_pct=15.0) is None
    # Fewer than 12 valid ticket bars in bars[-21:-1] rejected
    b_zt, r_zt = _make_tkt_cv20_fixture(zero_trades_count=15)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_zt, rgbi_bars=r_zt, alias="МГНТ БО 01", coupon_pct=15.0) is None
    # Guards: short bars, non-absorption, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[:20], rgbi_bars=rgbi, alias="МГНТ БО 01", coupon_pct=15.0) is None
    b_red, r_red = _make_tkt_cv20_fixture(green_absorb=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="МГНТ БО 01", coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="МГНТ БО 01", coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="МГНТ CNY", coupon_pct=15.0) is None
    b_hy, r_hy = _make_tkt_cv20_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="МГНТ БО 01", coupon_pct=15.0) is None
    b_ld, r_ld = _make_tkt_cv20_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="МГНТ БО 01", coupon_pct=15.0) is None
    b_lv, r_lv = _make_tkt_cv20_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="МГНТ БО 01", coupon_pct=15.0) is None
    b_rg, r_rg = _make_tkt_cv20_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="МГНТ БО 01", coupon_pct=15.0) is None
    b_ms, r_ms = _make_tkt_cv20_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="МГНТ БО 01", coupon_pct=15.0) is None
    b_nc, r_nc = _make_tkt_cv20_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="МГНТ БО 01", coupon_pct=None) is None


def _make_tkt_dn_disp20_fixture(
    *,
    high_dn_disp: bool = True,
    up_only_spike: bool = False,
    cur_bar_only_spike: bool = False,
    green_last: bool = False,
    few_down_days: bool = False,
    last_yld: float = 17.0,
    last_dur: float = 650.0,
    last_val: float = 50_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    n_days: int = 25,
):
    bars = []
    rgbi = []
    base = datetime(2026, 9, 1, tzinfo=UTC)
    price = 99.0
    for i in range(n_days):
        ts = base + timedelta(days=i)
        is_last = i == n_days - 1
        # Alternate down/up bars in lagged window unless few_down_days requested
        if is_last:
            prev_close = price
            close = price + (0.2 if green_last else -0.2)
            op = prev_close if not green_last else price
            nt = 2 if cur_bar_only_spike else 100
            val = 200_000_000.0 if cur_bar_only_spike else last_val
        elif few_down_days:
            close = price + (0.05 if i != 5 else -0.05)
            op = price
            nt = 2 if i == 5 else 100
            val = 200_000_000.0 if i == 5 else 50_000_000.0
        else:
            is_down = i % 2 == 1
            close = price + (-0.1 if is_down else 0.1)
            op = price
            if high_dn_disp and not up_only_spike and not cur_bar_only_spike and is_down and i == n_days - 4:
                nt = 2
                val = 200_000_000.0  # large institutional block on red day
            elif high_dn_disp and not up_only_spike and not cur_bar_only_spike and is_down and i == n_days - 6:
                nt = 500
                val = 40_000_000.0  # fragmented retail selling on red day -> high SD(ln ticket)
            elif up_only_spike and (not is_down) and i == n_days - 3:
                nt = 2
                val = 200_000_000.0  # spike only on green day must NOT trigger
            elif up_only_spike and (not is_down) and i == n_days - 5:
                nt = 500
                val = 40_000_000.0
            else:
                nt = 100
                val = 50_000_000.0
        price = close
        bars.append(
            BondDailyBar(
                ts=ts,
                open=op,
                high=max(op, close) + 0.1,
                low=min(op, close) - 0.1,
                close=close,
                volume=50_000.0,
                value_rub=val,
                num_trades=nt,
                yield_close=last_yld if is_last else 17.0,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct,
                days_to_maturity=700,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
    return tuple(bars), tuple(rgbi)


def test_bond_corp_tkt_dn_disp20_long_detection_and_guards() -> None:
    sig = "bond_corp_tkt_dn_disp20_long"
    fn = bond_lab_patterns.detect_bond_corp_tkt_dn_disp20_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    # Triggers on red bar too (no absorption candle required) with zero curve/peer deps
    bars, rgbi = _make_tkt_dn_disp20_fixture(high_dn_disp=True, green_last=False)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-54R",
        coupon_pct=15.0,
        duration_days=650.0,
        days_to_maturity=700,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price
    assert "SD(ln чек)=" in hits[0].confluence_reasons_ru[0]

    # Uniform down-day tickets rejected
    b_lo, r_lo = _make_tkt_dn_disp20_fixture(high_dn_disp=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lo, rgbi_bars=r_lo, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    # Dispersion only on green days rejected
    b_up, r_up = _make_tkt_dn_disp20_fixture(high_dn_disp=False, up_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_up, rgbi_bars=r_up, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    # Strictly causal bars[-21:-1]: spike only on current bar ignored
    b_cur, r_cur = _make_tkt_dn_disp20_fixture(high_dn_disp=False, cur_bar_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_cur, rgbi_bars=r_cur, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    # Fewer than 4 down-day ticket observations rejected
    b_fd, r_fd = _make_tkt_dn_disp20_fixture(few_down_days=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_fd, rgbi_bars=r_fd, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    # Guards: short bars, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[:20], rgbi_bars=rgbi, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД CNY", coupon_pct=15.0) is None
    b_hy, r_hy = _make_tkt_dn_disp20_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    b_ld, r_ld = _make_tkt_dn_disp20_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    b_lv, r_lv = _make_tkt_dn_disp20_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    b_rg, r_rg = _make_tkt_dn_disp20_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    b_ms, r_ms = _make_tkt_dn_disp20_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="РЖД 1Р-54R", coupon_pct=15.0) is None
    b_nc, r_nc = _make_tkt_dn_disp20_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="РЖД 1Р-54R", coupon_pct=None) is None


def _make_g4_z_mad60_fixture(
    *,
    high_prev_g4: bool = True,
    cur_bar_only_spike: bool = False,
    green_last: bool = True,
    last_yld: float = 16.5,
    last_dur: float = 650.0,
    last_val: float = 60_000_000.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    coupon_pct: float | None = 15.0,
    n_bars: int = 65,
    missing_peer_days: int = 0,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    start = datetime(2026, 8, 1, tzinfo=UTC)
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    for i in range(n_bars):
        ts = start + timedelta(days=i)
        is_last = i == n_bars - 1
        is_prev = i == n_bars - 2
        if is_last:
            o, h, lo, c = (99.8, 100.3, 99.7, 100.2) if green_last else (100.2, 100.3, 99.9, 99.92)
        else:
            o, h, lo, c = 100.0, 100.2, 99.8, 100.0 + (0.05 if i % 2 == 0 else -0.05)
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=lo,
                close=c,
                volume=1000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld if is_last else 16.5,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct,
                num_trades=100,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        if i >= missing_peer_days:
            # Oscillate around 2.00 +/- 0.10 so MAD is strictly positive
            g_val = 2.00 + (0.10 if i % 2 == 0 else -0.10)
            if is_prev and high_prev_g4:
                g_val = 2.50
            elif is_last and cur_bar_only_spike:
                g_val = 3.20
            peer_g4[ts.date()] = {"RU000A10TEST": ("RZD", g_val)}
    return tuple(bars), tuple(rgbi), peer_g4


def test_bond_corp_g4_z_mad60_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_g4_z_mad60_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_g4_z_mad60_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, pg4 = _make_g4_z_mad60_fixture(high_prev_g4=True, green_last=True)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-54R",
        coupon_pct=15.0,
        duration_days=650.0,
        days_to_maturity=700,
        peer_g4_by_date=pg4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price
    assert "Z_MAD(60)" in hits[0].confluence_reasons_ru[0]

    # Normal lagged G4 rejected
    b_lo, r_lo, p_lo = _make_g4_z_mad60_fixture(high_prev_g4=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lo, rgbi_bars=r_lo, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_lo) is None
    # Strictly causal bars[-61:-1]: spike only on current bar ignored
    b_cur, r_cur, p_cur = _make_g4_z_mad60_fixture(high_prev_g4=False, cur_bar_only_spike=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_cur, rgbi_bars=r_cur, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_cur) is None
    # Non-absorption red candle rejected
    b_red, r_red, p_red = _make_g4_z_mad60_fixture(green_last=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_red) is None
    # Insufficient peer_g4 history (<30 obs) rejected
    b_mp, r_mp, p_mp = _make_g4_z_mad60_fixture(missing_peer_days=40)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_mp, rgbi_bars=r_mp, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_mp) is None
    # Guards: short bars, missing peer_g4, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[:25], rgbi_bars=rgbi, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=None) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД CNY", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    b_hy, r_hy, p_hy = _make_g4_z_mad60_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_hy) is None
    b_ld, r_ld, p_ld = _make_g4_z_mad60_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_ld) is None
    b_lv, r_lv, p_lv = _make_g4_z_mad60_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_lv) is None
    b_rg, r_rg, p_rg = _make_g4_z_mad60_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_rg) is None
    b_ms, r_ms, p_ms = _make_g4_z_mad60_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="РЖД 1Р-54R", coupon_pct=15.0, peer_g4_by_date=p_ms) is None
    b_nc, r_nc, p_nc = _make_g4_z_mad60_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="РЖД 1Р-54R", coupon_pct=None, peer_g4_by_date=p_nc) is None


def _make_g4_aroon_hi60_fixture(
    *,
    peak_offset_from_prev: int = 5,
    cur_bar_only_peak: bool = False,
    green_last: bool = True,
    last_val: float = 55_000_000.0,
    last_yld: float = 16.5,
    last_dur: float = 650.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    missing_peer_days: int = 0,
    coupon_pct: float | None = 15.0,
    out_of_range_peak: bool = False,
) -> tuple[tuple[BondDailyBar, ...], tuple[DailyBar, ...], dict]:
    base_ts = datetime(2026, 9, 1, tzinfo=UTC)
    n_bars = 65
    bars: list[BondDailyBar] = []
    rgbi: list[DailyBar] = []
    peer_g4: dict = {}
    for i in range(n_bars):
        ts = base_ts + timedelta(days=i)
        is_last = i == n_bars - 1
        c = 98.0 + (0.01 * i)
        if is_last:
            o, h, l_, cl = (c - 0.15, c + 0.10, c - 0.20, c + 0.08) if green_last else (c + 0.20, c + 0.22, c - 0.20, c - 0.18)
        else:
            o, h, l_, cl = c - 0.05, c + 0.08, c - 0.08, c
        bars.append(
            BondDailyBar(
                ts=ts,
                open=o,
                high=h,
                low=l_,
                close=cl,
                volume=50000.0,
                value_rub=last_val if is_last else 50_000_000.0,
                yield_close=last_yld if is_last else 16.0,
                duration_days=last_dur if is_last else 650.0,
                coupon_pct=coupon_pct if is_last else 15.0,
                num_trades=100,
            )
        )
        rg = 110.0 * (1.0 + (rgbi_last_drop_pct / 100.0 if is_last else 0.0))
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rgbi.append(DailyBar(ts=rg_ts, open=rg, high=rg + 0.1, low=rg - 0.1, close=rg, volume=0.0))
        if i >= missing_peer_days:
            g_val = 2.00 + 0.002 * i
            if i == (n_bars - 2 - peak_offset_from_prev):
                g_val = 6.20 if out_of_range_peak else 3.10
            elif is_last and cur_bar_only_peak:
                g_val = 4.50
            peer_g4[ts.date()] = {"RU000A10TEST": ("RZD", g_val)}
    return tuple(bars), tuple(rgbi), peer_g4


def test_bond_corp_g4_aroon_hi60_absorb_long_detection_and_guards() -> None:
    sig = "bond_corp_g4_aroon_hi60_absorb_long"
    fn = bond_lab_patterns.detect_bond_corp_g4_aroon_hi60_absorb_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, pg4 = _make_g4_aroon_hi60_fixture(peak_offset_from_prev=5, green_last=True)
    cands = detect_bond_lab_candidates(
        "RU000A10TEST",
        "RU000A10TEST_TQCB",
        bars,
        rgbi_bars=rgbi,
        alias="РЖД 1Р-55R",
        coupon_pct=15.0,
        duration_days=650.0,
        days_to_maturity=700,
        peer_g4_by_date=pg4,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price
    assert "Aroon60" in hits[0].confluence_reasons_ru[0]

    # Stale peak (offset=40 > 0.30*59=17.7) rejected
    b_old, r_old, p_old = _make_g4_aroon_hi60_fixture(peak_offset_from_prev=40)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_old, rgbi_bars=r_old, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_old) is None
    # Strictly causal bars[-61:-1]: peak only on current bar ignored
    b_cur, r_cur, p_cur = _make_g4_aroon_hi60_fixture(peak_offset_from_prev=40, cur_bar_only_peak=True)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_cur, rgbi_bars=r_cur, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_cur) is None
    # Out-of-range spread (>5.5) ignored
    b_oor, r_oor, p_oor = _make_g4_aroon_hi60_fixture(peak_offset_from_prev=5, out_of_range_peak=True)
    # Remove any later peak effect by ensuring old peak at offset=40 stays stale -> test with offset=5 out_of_range & base slope flat
    p_oor_flat = {d: {"RU000A10TEST": ("RZD", 6.20 if d == (datetime(2026, 9, 1, tzinfo=UTC) + timedelta(days=58)).date() else (2.20 if d == (datetime(2026, 9, 1, tzinfo=UTC) + timedelta(days=10)).date() else 2.00))} for d in p_oor}
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_oor, rgbi_bars=r_oor, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_oor_flat) is None
    # Non-absorption red candle rejected
    b_red, r_red, p_red = _make_g4_aroon_hi60_fixture(green_last=False)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_red, rgbi_bars=r_red, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_red) is None
    # Insufficient peer_g4 history (<30 obs) rejected
    b_mp, r_mp, p_mp = _make_g4_aroon_hi60_fixture(missing_peer_days=40)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_mp, rgbi_bars=r_mp, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_mp) is None
    # Guards: short bars, missing peer_g4, wrong board, CNY, HY, dur, low val, RGBI drop/misalign, coupon None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars[:25], rgbi_bars=rgbi, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=None) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", bars, rgbi_bars=rgbi, alias="РЖД CNY", coupon_pct=15.0, peer_g4_by_date=pg4) is None
    b_hy, r_hy, p_hy = _make_g4_aroon_hi60_fixture(last_yld=22.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_hy, rgbi_bars=r_hy, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_hy) is None
    b_ld, r_ld, p_ld = _make_g4_aroon_hi60_fixture(last_dur=1100.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ld, rgbi_bars=r_ld, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_ld) is None
    b_lv, r_lv, p_lv = _make_g4_aroon_hi60_fixture(last_val=30_000_000.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_lv, rgbi_bars=r_lv, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_lv) is None
    b_rg, r_rg, p_rg = _make_g4_aroon_hi60_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_rg, rgbi_bars=r_rg, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_rg) is None
    b_ms, r_ms, p_ms = _make_g4_aroon_hi60_fixture(shift_last_rgbi_days=1)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_ms, rgbi_bars=r_ms, alias="РЖД 1Р-55R", coupon_pct=15.0, peer_g4_by_date=p_ms) is None
    b_nc, r_nc, p_nc = _make_g4_aroon_hi60_fixture(coupon_pct=None)
    assert fn("RU000A10TEST", "RU000A10TEST_TQCB", b_nc, rgbi_bars=r_nc, alias="РЖД 1Р-55R", coupon_pct=None, peer_g4_by_date=p_nc) is None


def _make_ns4_vwas_fixture(
    *,
    prev_bump_yld: float = 0.25,
    cur_bar_only_bump: bool = False,
    last_val: float = 80_000_000.0,
    last_dur: float = 650.0,
    last_yld: float | None = None,
    coupon_pct: float | None = 11.0,
    rgbi_last_drop_pct: float = 0.0,
    shift_last_rgbi_days: int = 0,
    missing_curve_days: int = 0,
    weight_tilt_recent: bool = False,
):
    n = 48
    start = datetime(2026, 9, 1, tzinfo=UTC)
    bars = []
    rgbi = []
    ofz_curve: dict = {}
    # Fixed curve grid with exact NS4 fit (flat 14.0% + 0.0*cpn)
    curve_tks = [
        ("SU26207RMFS9", 300.0, 8.15),
        ("SU26212RMFS9", 450.0, 7.05),
        ("SU26224RMFS4", 700.0, 6.90),
        ("SU26232RMFS7", 900.0, 6.00),
        ("SU26236RMFS8", 1100.0, 5.70),
        ("SU26237RMFS6", 1400.0, 6.70),
        ("SU26242RMFS6", 1700.0, 9.00),
        ("SU26243RMFS4", 2000.0, 9.80),
        ("SU26247RMFS5", 2300.0, 12.25),
        ("SU26248RMFS3", 2600.0, 12.25),
    ]
    ofz_coupons = {tc: cpn for tc, _, cpn in curve_tks}
    ofz_coupons["SU26299RMFS1"] = 11.0

    for i in range(n):
        ts = start + timedelta(days=i)
        dt = ts.date()
        is_last = i == n - 1
        is_prev = i == n - 2
        yld = 14.0
        if is_prev and not cur_bar_only_bump:
            yld = 14.0 + prev_bump_yld
        elif is_last and cur_bar_only_bump:
            yld = 14.0 + prev_bump_yld
        if is_last and last_yld is not None:
            yld = last_yld
        dur = last_dur if is_last else 650.0
        val = last_val if is_last else (900_000_000.0 if (weight_tilt_recent and is_prev) else 60_000_000.0)
        bars.append(
            BondDailyBar(
                ts=ts,
                open=90.0,
                high=90.3,
                low=89.7,
                close=89.9 if is_last else 90.0,  # red bar allowed (NA mode)
                volume=100.0,
                value_rub=val,
                num_trades=120,
                yield_close=yld,
                duration_days=dur,
                coupon_pct=coupon_pct,
            )
        )
        rg_ts = ts + timedelta(days=shift_last_rgbi_days if is_last else 0)
        rg_close = 110.0 * (1.0 + rgbi_last_drop_pct / 100.0) if is_last else 110.0
        rgbi.append(DailyBar(ts=rg_ts, open=rg_close, high=rg_close, low=rg_close, close=rg_close, volume=1.0))
        if i >= missing_curve_days:
            ofz_curve[dt] = tuple((tc, d, 14.0) for tc, d, _ in curve_tks)
    return bars, rgbi, ofz_curve, ofz_coupons


def test_bond_ofz_ns4_vwas_dev20_s1100_long_detection_and_guards() -> None:
    sig = "bond_ofz_ns4_vwas_dev20_s1100_long"
    fn = bond_lab_patterns.detect_bond_ofz_ns4_vwas_dev20_s1100_long
    assert sig in bond_lab_patterns.BOND_LAB_SHADOW_SIGNAL_TYPES
    assert sig in bond_lab_patterns.BOND_SIGNAL_LABELS_RU
    assert fn in bond_lab_patterns.BOND_LAB_DETECTORS

    bars, rgbi, curve, cpns = _make_ns4_vwas_fixture(prev_bump_yld=0.25)
    cands = detect_bond_lab_candidates(
        "SU26299RMFS1",
        "SU26299RMFS1_TQOB",
        bars,
        rgbi_bars=rgbi,
        alias="ОФЗ 26299",
        coupon_pct=11.0,
        duration_days=650.0,
        days_to_maturity=700,
        ofz_curve_by_date=curve,
        ofz_coupons=cpns,
    )
    hits = [c for c in cands if c.signal_type == sig]
    assert len(hits) == 1
    assert hits[0].direction == "long"
    assert hits[0].holding_window_ru == "5–20 торг. дн."
    assert hits[0].confluence_score == 4
    assert hits[0].stop_price < hits[0].entry_mid < hits[0].tp1_price < hits[0].tp2_price
    assert "VWAS" in hits[0].confluence_reasons_ru[0]

    # Below threshold rejected
    b_lo, r_lo, c_lo, p_lo = _make_ns4_vwas_fixture(prev_bump_yld=0.05)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_lo, rgbi_bars=r_lo, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_lo, ofz_coupons=p_lo) is None
    # Strictly causal bars[-21:-1]: bump only on current bar ignored
    b_cur, r_cur, c_cur, p_cur = _make_ns4_vwas_fixture(prev_bump_yld=0.25, cur_bar_only_bump=True)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_cur, rgbi_bars=r_cur, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_cur, ofz_coupons=p_cur) is None
    # Volume weighting tilts VWAS up toward prev bar -> dev shrinks below +0.10 -> rejected
    b_vw, r_vw, c_vw, p_vw = _make_ns4_vwas_fixture(prev_bump_yld=0.15, weight_tilt_recent=True)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_vw, rgbi_bars=r_vw, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_vw, ofz_coupons=p_vw) is None
    # Insufficient curve history (<10 valid obs) rejected
    b_mc, r_mc, c_mc, p_mc = _make_ns4_vwas_fixture(missing_curve_days=42)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_mc, rgbi_bars=r_mc, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_mc, ofz_coupons=p_mc) is None
    # Guards: short bars, missing curve/coupons, wrong board, non-SU26, CNY, dur>1100, low val, RGBI drop/misalign, coupon None
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", bars[:30], rgbi_bars=rgbi, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=curve, ofz_coupons=cpns) is None
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=None, ofz_coupons=cpns) is None
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=curve, ofz_coupons=None) is None
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQCB", bars, rgbi_bars=rgbi, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=curve, ofz_coupons=cpns) is None
    assert fn("RU000A10TEST", "RU000A10TEST_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=curve, ofz_coupons=cpns) is None
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", bars, rgbi_bars=rgbi, alias="ОФЗ CNY", coupon_pct=11.0, ofz_curve_by_date=curve, ofz_coupons=cpns) is None
    b_ld, r_ld, c_ld, p_ld = _make_ns4_vwas_fixture(last_dur=1300.0)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_ld, rgbi_bars=r_ld, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_ld, ofz_coupons=p_ld) is None
    b_lv, r_lv, c_lv, p_lv = _make_ns4_vwas_fixture(last_val=30_000_000.0)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_lv, rgbi_bars=r_lv, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_lv, ofz_coupons=p_lv) is None
    b_rg, r_rg, c_rg, p_rg = _make_ns4_vwas_fixture(rgbi_last_drop_pct=-5.0)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_rg, rgbi_bars=r_rg, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_rg, ofz_coupons=p_rg) is None
    b_ms, r_ms, c_ms, p_ms = _make_ns4_vwas_fixture(shift_last_rgbi_days=1)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_ms, rgbi_bars=r_ms, alias="ОФЗ 26299", coupon_pct=11.0, ofz_curve_by_date=c_ms, ofz_coupons=p_ms) is None
    b_nc, r_nc, c_nc, p_nc = _make_ns4_vwas_fixture(coupon_pct=None)
    assert fn("SU26299RMFS1", "SU26299RMFS1_TQOB", b_nc, rgbi_bars=r_nc, alias="ОФЗ 26299", coupon_pct=None, ofz_curve_by_date=c_nc, ofz_coupons=p_nc) is None





