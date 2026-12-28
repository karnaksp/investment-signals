"""Tests for T-Invest short_enabled_flag checks across domain, Redis cache, SWING and delivery."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from tinvest_signal_engine.adapters.delivery_senders import ConfiguredDeliverySender
from tinvest_signal_engine.adapters.tinvest_shortable import (
    KEY_TINVEST_SHORTABLE_TQBR,
    SHORTABLE_REFRESH_IF_TTL_BELOW,
    SHORTABLE_TTL_SECONDS,
    RedisTInvestShortableStore,
    ensure_tinvest_shortable_snapshot,
)
from tinvest_signal_engine.application.delivery import DeliveryFailure
from tinvest_signal_engine.config import RuntimeSettings
from tinvest_signal_engine.domain.indicators.swing_patterns import DailyBar
from tinvest_signal_engine.domain.reliable_processing import (
    _POLICY_SUPPRESSED_DELIVERY_REASONS,
    DeliveryTask,
)
from tinvest_signal_engine.domain.short_availability import (
    ShortabilitySnapshot,
    extract_class_code,
    is_directional_short_signal,
    is_short_allowed_for_instrument,
)
from tinvest_signal_engine.domain.signal_horizon import SwingCandidate
from tinvest_signal_engine.models import TriggerSignal
from tinvest_signal_engine.services import swing_scanner_service


class _FakeRedis:
    def __init__(self) -> None:
        self.data: dict[str, str] = {}
        self.ttls: dict[str, int] = {}
        self.lists: dict[str, list[str]] = {}

    def get(self, key: str) -> str | None:
        return self.data.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.data[key] = value
        self.ttls[key] = ex if ex is not None else -1

    def ttl(self, key: str) -> int:
        if key not in self.data:
            return -2
        return self.ttls.get(key, -1)

    def lpush(self, key: str, value: str) -> None:
        self.lists.setdefault(key, []).insert(0, value)

    def ltrim(self, key: str, start: int, end: int) -> None:
        if key in self.lists:
            self.lists[key] = self.lists[key][start : end + 1]

    def expire(self, key: str, seconds: int) -> None:
        self.ttls[key] = seconds

    def exists(self, key: str) -> int:
        return 1 if key in self.data else 0

    def delete(self, key: str) -> None:
        self.data.pop(key, None)
        self.ttls.pop(key, None)

    def hget(self, key: str, field: str) -> str | None:
        return None

    def hgetall(self, key: str) -> dict[str, str]:
        return {}


def _settings(monkeypatch: pytest.MonkeyPatch) -> RuntimeSettings:
    for key in (
        "SIGNAL_DELIVERY_ENABLED",
        "SIGNAL_DELIVERY_MIN_QUALITY",
        "SIGNAL_DELIVERY_MAX_PER_HOUR",
        "SIGNAL_DELIVERY_INSTRUMENT_COOLDOWN_SECONDS",
        "SIGNAL_DELIVERY_TYPE_RULES_JSON",
        "SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB",
        "SIGNAL_DELIVERY_NOTIONAL_POLICY_FILE",
        "SIGNAL_DELIVERY_MAX_EVENT_AGE_SECONDS",
        "SIGNAL_MIN_QUALITY_SCORE",
        "SIGNAL_DELIVERY_FORCE_SHADOW_TYPES",
    ):
        monkeypatch.delenv(key, raising=False)
    monkeypatch.setenv("SIGNAL_DELIVERY_DEFAULT_MIN_NOTIONAL_RUB", "0")
    return RuntimeSettings.from_env()


def _make_task(
    *,
    ticker: str,
    class_code: str,
    signal_type: str,
    payload: dict[str, object] | None = None,
) -> DeliveryTask:
    sig = TriggerSignal(
        signal_id=f"sig-{ticker}-{signal_type}",
        detected_at=datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
        instrument_id=f"{ticker}_{class_code}",
        ticker=ticker,
        class_code=class_code,
        alias=ticker.lower(),
        source_event_type="trade",
        signal_type=signal_type,
        severity=2,
        metric_value=10.0,
        baseline_value=1.0,
        z_score=3.5,
        window_seconds=60,
        summary="test signal",
        payload={
            "quality_score": 85,
            "window_notional": 100_000_000.0,
            **(payload or {}),
        },
    )
    return DeliveryTask(
        outbox_id="outbox-1",
        signal_id=sig.signal_id,
        destination_type="telegram",
        payload=sig.to_dict(),
        attempt_count=1,
    )


def test_domain_short_availability_rules() -> None:
    snap = ShortabilitySnapshot(
        shortable_tickers=frozenset({"SBER", "GAZP"}),
        unshortable_tickers=frozenset({"EUTR"}),
    )

    assert extract_class_code("tqbr", "EUTR_TQBR") == "TQBR"
    assert extract_class_code(None, "EUTR_TQBR") == "TQBR"
    assert extract_class_code("", "RIH7_SPBFUT") == "SPBFUT"

    assert is_short_allowed_for_instrument("EUTR", "TQBR", snapshot=snap) is False
    assert is_short_allowed_for_instrument("eutr", None, snapshot=snap, instrument_id="EUTR_TQBR") is False
    assert is_short_allowed_for_instrument("UNLISTED", "TQBR", snapshot=snap) is False
    assert is_short_allowed_for_instrument("SBER", "TQBR", snapshot=snap) is True
    # Futures/derivatives always shortable
    assert is_short_allowed_for_instrument("RIH7", "SPBFUT", snapshot=snap) is True
    assert is_short_allowed_for_instrument("BTCUSDF", "SPBDMFUT", snapshot=snap) is True
    # Fail open on empty/missing snapshot
    assert is_short_allowed_for_instrument("EUTR", "TQBR", snapshot=None) is True
    assert (
        is_short_allowed_for_instrument(
            "EUTR",
            "TQBR",
            snapshot=ShortabilitySnapshot(frozenset(), frozenset()),
        )
        is True
    )


def test_is_directional_short_signal() -> None:
    assert is_directional_short_signal("futures_bull_trap_short") is True
    assert is_directional_short_signal("swing_vcp_breakout_short", direction="short") is True
    assert is_directional_short_signal("custom_setup", {"direction": "short"}) is True
    assert is_directional_short_signal("futures_bear_trap_long") is False
    assert is_directional_short_signal("swing_vcp_breakout_long", direction="long") is False
    # Non-directional anomaly alerts remain allowed even with downward side/direction
    assert is_directional_short_signal("price_jump", {"direction": "short"}) is False
    assert is_directional_short_signal("aggressive_trade_burst", {"side": "sell"}) is False
    assert is_directional_short_signal("volume_spike", {"direction": "short"}) is False


def test_policy_suppressed_reason_registered() -> None:
    assert "short_not_available_in_tinvest" in _POLICY_SUPPRESSED_DELIVERY_REASONS


def test_redis_shortable_store_roundtrip_and_refresh_policy() -> None:
    rc = _FakeRedis()
    store = RedisTInvestShortableStore(rc)
    snap = ShortabilitySnapshot(
        shortable_tickers=frozenset({"SBER"}),
        unshortable_tickers=frozenset({"EUTR"}),
    )

    store.save(snap, updated_at=datetime(2026, 12, 25, 9, 0, tzinfo=UTC))
    loaded = store.load()
    assert loaded == snap
    assert store.ttl() == SHORTABLE_TTL_SECONDS

    calls = 0

    def _fetcher() -> ShortabilitySnapshot:
        nonlocal calls
        calls += 1
        return ShortabilitySnapshot(
            shortable_tickers=frozenset({"SBER", "LKOH"}),
            unshortable_tickers=frozenset({"EUTR"}),
        )

    # Fresh TTL -> uses cache without calling fetcher
    res_cached = ensure_tinvest_shortable_snapshot(rc, fetcher=_fetcher)
    assert res_cached == snap
    assert calls == 0

    # Aging TTL -> refreshes from fetcher
    rc.ttls[KEY_TINVEST_SHORTABLE_TQBR] = SHORTABLE_REFRESH_IF_TTL_BELOW - 10
    res_fresh = ensure_tinvest_shortable_snapshot(rc, fetcher=_fetcher)
    assert res_fresh is not None
    assert "LKOH" in res_fresh.shortable_tickers
    assert calls == 1

    # Refresh failure -> fails open to cached snapshot
    res_fallback = ensure_tinvest_shortable_snapshot(
        rc,
        force_refresh=True,
        fetcher=lambda: None,
    )
    assert res_fallback == res_fresh


def _bars_fixture(n: int = 40) -> list[DailyBar]:
    base = datetime(2026, 11, 1, 10, 0, tzinfo=UTC)
    return [
        DailyBar(
            ts=base + timedelta(days=i),
            open=100.0,
            high=102.0,
            low=98.0,
            close=100.0,
            volume=1000.0,
        )
        for i in range(n)
    ]


def _swing_cand(ticker: str, iid: str, direction: str, signal_type: str) -> SwingCandidate:
    return SwingCandidate(
        ticker=ticker,
        instrument_id=iid,
        signal_type=signal_type,
        direction=direction,
        entry_low=99.0,
        entry_high=101.0,
        entry_mid=100.0,
        stop_price=105.0 if direction == "short" else 95.0,
        tp1_price=97.0 if direction == "short" else 103.0,
        tp2_price=94.0 if direction == "short" else 106.0,
        daily_atr_pct=2.0,
        potential_pct=6.0,
        risk_reward=1.2,
        confluence_score=4,
        confluence_reasons_ru=("test",),
        carry_note_ru="test",
        holding_window_ru="3-7 дн.",
        detected_at=datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
    )


def test_swing_scanner_skips_unshortable_eutr_short_only(monkeypatch: pytest.MonkeyPatch) -> None:
    rc = _FakeRedis()
    rc.set(
        "market:moex:prices",
        json.dumps(
            {
                "EUTR_TQBR": {"price": 100.0},
                "SBER_TQBR": {"price": 270.0},
                "RIH7_SPBFUT": {"price": 86000.0},
            }
        ),
    )

    bars = _bars_fixture(40)
    monkeypatch.setattr(
        swing_scanner_service,
        "_load_daily_bars_map",
        lambda store, universe: {t: bars for t, _, _ in universe},
    )
    monkeypatch.setattr(
        swing_scanner_service,
        "fetch_moex_iss_daily_bars",
        lambda *a, **k: [],
    )
    monkeypatch.setattr(
        swing_scanner_service,
        "_load_positioning_map",
        lambda _rc: {},
    )

    def _fake_detector(ticker: str, iid: str, _bars: Any) -> SwingCandidate | None:
        if ticker == "EUTR":
            return _swing_cand("EUTR", iid, "short", "swing_vcp_breakout_short")
        if ticker == "SBER":
            return _swing_cand("SBER", iid, "short", "swing_vcp_breakout_short")
        if ticker == "RIH7":
            return _swing_cand("RIH7", iid, "short", "swing_vcp_breakout_short")
        return None

    monkeypatch.setattr(
        swing_scanner_service,
        "detect_swing_vcp_breakout",
        _fake_detector,
    )
    monkeypatch.setattr(
        swing_scanner_service,
        "detect_quant_channel_candidates",
        lambda *a, **k: [],
    )
    for name in (
        "detect_swing_volatility_squeeze_breakout",
        "detect_swing_wyckoff_spring_upthrust",
        "detect_swing_double_top_bottom",
        "detect_swing_triangle_breakout",
        "detect_swing_daily_fvg_mss",
        "detect_swing_failed_break_box",
        "detect_swing_nr7_mother_expansion",
    ):
        monkeypatch.setattr(swing_scanner_service, name, lambda *a, **k: None)

    monkeypatch.setattr(
        swing_scanner_service,
        "_resolve_swing_telegram_target",
        lambda: ("tok", "chat", 123),
    )

    sent_tickers: list[str] = []

    def _fake_send(cand: SwingCandidate, **kwargs: Any) -> int:
        sent_tickers.append(cand.ticker)
        return len(sent_tickers) + 100

    monkeypatch.setattr(swing_scanner_service, "_send_swing_alert", _fake_send)

    snap = ShortabilitySnapshot(
        shortable_tickers=frozenset({"SBER"}),
        unshortable_tickers=frozenset({"EUTR"}),
    )
    approved = frozenset({"swing_vcp_breakout_short"})
    result = swing_scanner_service.run_swing_scan_once(
        rc=rc,
        send=True,
        min_confluence=3,
        approved_strategies=approved,
        shortability_snapshot=snap,
        event_catalyst_gate=False,
    )

    assert result["skipped_unshortable"] == 1
    assert "EUTR" not in sent_tickers
    assert "SBER" in sent_tickers
    assert "RIH7" in sent_tickers
    assert result["sent"] == 2


def test_delivery_sender_blocks_unshortable_tqbr_short(monkeypatch: pytest.MonkeyPatch) -> None:
    rc = _FakeRedis()
    RedisTInvestShortableStore(rc).save(
        ShortabilitySnapshot(
            shortable_tickers=frozenset({"SBER"}),
            unshortable_tickers=frozenset({"EUTR"}),
        )
    )
    monkeypatch.setattr(
        "tinvest_signal_engine.services.market_pulse.build_redis_client",
        lambda: rc,
    )

    sender = ConfiguredDeliverySender(_settings(monkeypatch))
    monkeypatch.setattr(sender, "_is_detector_muted_in_cockpit", lambda _st: False)
    monkeypatch.setattr(sender, "_check_pre_entry_alignment", lambda _sig: None)

    # Unshortable TQBR SHORT -> blocked before reaching Telegram
    with pytest.raises(DeliveryFailure, match="short_not_available_in_tinvest"):
        sender.send(_make_task(ticker="EUTR", class_code="TQBR", signal_type="tqbr_bull_trap_short"))

    # Unshortable TQBR LONG -> allowed through shortability gate
    assert (
        sender._is_short_blocked_by_tinvest(
            TriggerSignal.from_dict(
                _make_task(ticker="EUTR", class_code="TQBR", signal_type="tqbr_bear_trap_long").payload
            )
        )
        is False
    )

    # Non-directional anomaly on EUTR -> allowed through shortability gate
    assert (
        sender._is_short_blocked_by_tinvest(
            TriggerSignal.from_dict(
                _make_task(
                    ticker="EUTR",
                    class_code="TQBR",
                    signal_type="price_jump",
                    payload={"direction": "short"},
                ).payload
            )
        )
        is False
    )

    # Futures SHORT -> allowed through shortability gate
    assert (
        sender._is_short_blocked_by_tinvest(
            TriggerSignal.from_dict(
                _make_task(ticker="RIH7", class_code="SPBFUT", signal_type="futures_bull_trap_short").payload
            )
        )
        is False
    )
