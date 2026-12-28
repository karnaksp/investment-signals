"""Tests for SWING lifecycle state machine, ClickHouse durable store, and /swing + /stats integration."""

from __future__ import annotations

import json
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from typing import Any

import httpx
import pytest

from tinvest_signal_engine.adapters.clickhouse_swing_store import ClickHouseSwingStore
from tinvest_signal_engine.adapters.redis_swing_store import (
    KEY_SWING_ACTIVE,
    RedisSwingStore,
)
from tinvest_signal_engine.domain.signal_horizon import ActiveSwingState
from tinvest_signal_engine.domain.swing_lifecycle import (
    aggregate_swing_stats,
    build_swing_outcome_from_state,
    evaluate_active_swing,
    format_swing_stats_block_html,
    format_swing_stats_caption_line,
)
from tinvest_signal_engine.services import shadow_evaluator, swing_scanner_service


class _FakeRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}

    def get(self, key: str) -> str | None:
        return self.kv.get(key)

    def set(self, key: str, value: str, ex: int | None = None) -> None:
        self.kv[key] = value

    def hset(self, key: str, field: str, value: str) -> None:
        self.hashes.setdefault(key, {})[field] = value

    def hget(self, key: str, field: str) -> str | None:
        return self.hashes.get(key, {}).get(field)

    def hdel(self, key: str, field: str) -> None:
        self.hashes.get(key, {}).pop(field, None)

    def hgetall(self, key: str) -> dict[str, str]:
        return dict(self.hashes.get(key, {}))

    def expire(self, key: str, seconds: int) -> None:
        return None


def _base_state(direction: str = "long", *, opened_at: datetime | None = None) -> ActiveSwingState:
    ts = opened_at or datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    if direction == "long":
        return ActiveSwingState(
            ticker="SBER",
            root="SBER",
            signal_type="swing_vcp_breakout_long",
            direction="long",
            entry_mid=100.0,
            stop_price=95.0,
            tp1_price=104.0,
            tp2_price=108.0,
            potential_pct=8.0,
            confluence_score=4,
            opened_at=ts,
            message_id=7001,
            signal_id="swing:SBER:long:1",
            instrument_id="SBER_TQBR",
            peak_price=100.0,
        )
    return ActiveSwingState(
        ticker="MXH7",
        root="MX",
        signal_type="swing_triangle_breakdown_short",
        direction="short",
        entry_mid=100.0,
        stop_price=105.0,
        tp1_price=96.0,
        tp2_price=92.0,
        potential_pct=8.0,
        confluence_score=4,
        opened_at=ts,
        message_id=7002,
        signal_id="swing:MXH7:short:1",
        instrument_id="MXH7_SPBFUT",
        peak_price=100.0,
    )


def test_active_swing_state_backward_compatible_from_dict() -> None:
    legacy = {
        "ticker": "MXH7",
        "root": "MX",
        "signal_type": "swing_triangle_breakdown_short",
        "direction": "short",
        "entry_mid": 223600.0,
        "stop_price": 228645.0,
        "tp1_price": 218757.0,
        "tp2_price": 213511.0,
        "potential_pct": 4.5,
        "confluence_score": 4,
        "opened_at": "2026-12-24T20:15:28.168701+00:00",
        "message_id": 6057,
    }
    st = ActiveSwingState.from_dict(legacy)
    assert st.canonical_signal_id.startswith("swing:MXH7:swing_triangle_breakdown_short:")
    assert st.tp1_notified is False
    assert st.trailing_stop_price == 0.0
    assert st.peak_price == 223600.0
    assert st.mfe_pct == 0.0
    assert st.mae_pct == 0.0


def test_evaluate_active_swing_long_lifecycle() -> None:
    st = _base_state("long")
    t0 = st.opened_at

    # Intermediate tick -> no event, updates MFE/MAE/peak
    st, ev = evaluate_active_swing(st, current_price=101.5, now=t0 + timedelta(hours=2))
    assert ev is None
    assert st.mfe_pct == pytest.approx(1.5, abs=0.01)
    assert st.peak_price == 101.5

    # TP1 hit -> non-terminal, moves stop to breakeven
    st, ev = evaluate_active_swing(st, current_price=104.2, now=t0 + timedelta(hours=6))
    assert ev is not None
    assert ev.kind == "TP1_BREAKEVEN"
    assert ev.is_terminal is False
    assert st.tp1_notified is True
    assert st.trailing_stop_price == 100.0
    assert "TP1" in ev.reply_html and "безубыток" in ev.reply_html

    # Push higher -> ratchets trailing stop above breakeven
    st, ev = evaluate_active_swing(st, current_price=107.0, now=t0 + timedelta(hours=10))
    assert ev is None
    assert st.trailing_stop_price > 100.0

    # Retrace below ratcheted trailing stop -> TRAILING_EXIT
    st_exit, ev = evaluate_active_swing(
        st,
        current_price=st.trailing_stop_price - 0.1,
        now=t0 + timedelta(hours=12),
    )
    assert ev is not None
    assert ev.kind == "TRAILING_EXIT"
    assert ev.is_terminal is True
    assert ev.followup_status == "WORKED_OUT"
    assert "трейлингу" in ev.reply_html


def test_evaluate_active_swing_short_tp2_stop_be_and_expiry() -> None:
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)

    # Direct TP2 hit on short
    _, ev_tp2 = evaluate_active_swing(_base_state("short", opened_at=t0), current_price=91.5, now=t0 + timedelta(hours=20))
    assert ev_tp2 is not None and ev_tp2.kind == "TP2_HIT" and ev_tp2.is_terminal is True
    assert ev_tp2.return_pct == pytest.approx(8.5, abs=0.01)

    # Stop hit before TP1
    _, ev_stop = evaluate_active_swing(_base_state("short", opened_at=t0), current_price=105.5, now=t0 + timedelta(hours=5))
    assert ev_stop is not None and ev_stop.kind == "STOPPED_OUT" and ev_stop.followup_status == "INVALIDATED"

    # Breakeven exit after TP1
    st_be, ev_tp1 = evaluate_active_swing(_base_state("short", opened_at=t0), current_price=96.0, now=t0 + timedelta(hours=4))
    assert ev_tp1 is not None and ev_tp1.kind == "TP1_BREAKEVEN"
    _, ev_be = evaluate_active_swing(st_be, current_price=100.05, now=t0 + timedelta(hours=10))
    assert ev_be is not None and ev_be.kind == "BREAKEVEN_EXIT" and ev_be.is_terminal is True

    # 7-day expiry
    _, ev_exp = evaluate_active_swing(_base_state("short", opened_at=t0), current_price=99.0, now=t0 + timedelta(hours=169))
    assert ev_exp is not None and ev_exp.kind == "EXPIRED" and ev_exp.is_terminal is True
    assert "7 дн." in ev_exp.reply_html


def test_clickhouse_swing_store_and_aggregation(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    monkeypatch.setenv("CLICKHOUSE_HTTP_URL", "http://ch.local:8123")
    monkeypatch.setenv("CLICKHOUSE_DATABASE", "signal_engine")
    monkeypatch.setenv("CLICKHOUSE_USERNAME", "u")
    monkeypatch.setenv("CLICKHOUSE_PASSWORD", "p")

    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    r_open = build_swing_outcome_from_state(_base_state("long", opened_at=t0), status="OPEN", now=t0)
    r_win = build_swing_outcome_from_state(
        _base_state("short", opened_at=t0),
        status="TP2_HIT",
        now=t0 + timedelta(hours=24),
        exit_price=92.0,
        realized_return_pct=8.0,
        holding_hours=24.0,
    )
    r_loss = build_swing_outcome_from_state(
        replace(_base_state("long", opened_at=t0), signal_id="s-loss"),
        status="STOPPED_OUT",
        now=t0 + timedelta(hours=10),
        exit_price=95.0,
        realized_return_pct=-5.0,
        holding_hours=10.0,
    )

    def _fake_post(url: str, *, params: Any, content: bytes, auth: Any, timeout: float, trust_env: bool) -> httpx.Response:
        sql = content.decode("utf-8")
        calls.append(sql)
        if sql.startswith("SELECT "):
            rows = [
                {
                    "signal_id": r.signal_id,
                    "ticker": r.ticker,
                    "instrument_id": r.instrument_id,
                    "signal_type": r.signal_type,
                    "direction": r.direction,
                    "entry_price": r.entry_price,
                    "stop_price": r.stop_price,
                    "tp1_price": r.tp1_price,
                    "tp2_price": r.tp2_price,
                    "potential_pct": r.potential_pct,
                    "confluence_score": r.confluence_score,
                    "opened_at": "2026-12-22 10:00:00.000",
                    "status": r.status,
                    "tp1_hit": 1 if r.tp1_hit else 0,
                    "exit_price": r.exit_price,
                    "realized_return_pct": r.realized_return_pct,
                    "mfe_pct": r.mfe_pct,
                    "mae_pct": r.mae_pct,
                    "holding_hours": r.holding_hours,
                    "closed_at": "2026-12-23 10:00:00.000" if r.closed_at else None,
                    "updated_at": "2026-12-23 10:00:00.000",
                    "message_id": r.message_id,
                }
                for r in (r_open, r_win, r_loss)
            ]
            body = "\n".join(json.dumps(x) for x in rows)
            return httpx.Response(200, text=body, request=httpx.Request("POST", url))
        return httpx.Response(200, text="", request=httpx.Request("POST", url))

    store = ClickHouseSwingStore(post_fn=_fake_post)
    assert store.ensure_table(force=True) is True
    assert store.upsert_outcome(r_win) is True
    assert any("CREATE TABLE IF NOT EXISTS signal_engine.swing_signal_outcomes" in c for c in calls)
    assert any("INSERT INTO signal_engine.swing_signal_outcomes FORMAT JSONEachRow" in c for c in calls)

    summary = store.fetch_summary(days=30)
    assert summary.open_count == 1
    assert summary.closed_count == 2
    assert summary.positive_count == 1
    assert summary.win_rate_pct == 50.0
    assert summary.cum_return_pct == pytest.approx(3.0, abs=0.01)

    block = format_swing_stats_block_html(summary)
    assert "TP2: 1" in block and "Стоп: 1" in block
    cap = format_swing_stats_caption_line(summary)
    assert "SWING (30 дн.)" in cap and "закрыто: 2" in cap

    # Empty summary formatting
    empty_sum = aggregate_swing_stats((), days=7)
    assert format_swing_stats_caption_line(empty_sum) == ""


def test_advance_swing_lifecycles_and_swing_summary_integration(monkeypatch: pytest.MonkeyPatch) -> None:
    rc = _FakeRedis()
    sw_store = RedisSwingStore(rc)
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    sw_store.save_active_swing(_base_state("long", opened_at=t0))
    sw_store.save_active_swing(_base_state("short", opened_at=t0))

    replies: list[tuple[int, str]] = []
    monkeypatch.setattr(
        swing_scanner_service,
        "_resolve_swing_telegram_target",
        lambda: ("tok", "-100", 5367),
    )
    monkeypatch.setattr(
        swing_scanner_service,
        "_send_swing_close_reply",
        lambda text, *, reply_to_message_id, **kw: replies.append((reply_to_message_id, text)),
    )

    upserted: list[str] = []

    class _FakeCH:
        def upsert_outcome(self, rec: Any) -> bool:
            upserted.append(f"{rec.ticker}:{rec.status}")
            return True

        def fetch_summary(self, *, days: int = 30) -> Any:
            return aggregate_swing_stats((), days=days)

    prices = {
        "SBER_TQBR": {"last": 104.5},  # TP1 hit -> stays active with tp1_notified=True
        "MXH7_SPBFUT": {"last": 91.0},  # TP2 hit -> closed & removed from active
    }
    emitted = swing_scanner_service.advance_swing_lifecycles_once(
        rc,
        prices=prices,
        send_replies=True,
        ch_store=_FakeCH(),  # type: ignore[arg-type]
        now=t0 + timedelta(hours=12),
    )
    assert emitted == 2
    assert len(replies) == 2
    assert "SBER:TP1_BREAKEVEN" in upserted
    assert "MXH7:TP2_HIT" in upserted

    # SBER stays active with TP1/BE badge; MXH7 removed
    sber = sw_store.get_active_swing("SBER")
    assert sber is not None and sber.tp1_notified is True and sber.trailing_stop_price == 100.0
    assert sw_store.get_active_swing("MXH7") is None
    assert len(rc.hashes[KEY_SWING_ACTIVE]) == 1

    # /swing summary shows live PnL and BE badge
    rc.set("market:moex:prices", json.dumps({"SBER_TQBR": {"last": 105.0}}))
    html_out = swing_scanner_service.format_active_swings_summary_html(
        rc,
        ch_store=_FakeCH(),  # type: ignore[arg-type]
    )
    assert "SBER" in html_out
    assert "🛡 Б/У" in html_out
    assert "+5.00%" in html_out


def test_check_signal_lifecycles_runs_swing_even_when_intraday_empty(monkeypatch: pytest.MonkeyPatch) -> None:
    rc = _FakeRedis()
    rc.set("market:moex:prices", json.dumps({"SBER_TQBR": {"last": 104.5}}))

    class _EmptyLifecycleStore:
        def __init__(self, _rc: Any) -> None:
            pass

        def list_active_followups(self) -> list[Any]:
            return []

        def list_active(self) -> list[Any]:
            return []

    called: list[bool] = []
    monkeypatch.setattr(shadow_evaluator, "RedisSignalLifecycleStore", _EmptyLifecycleStore)
    monkeypatch.setattr(
        swing_scanner_service,
        "advance_swing_lifecycles_once",
        lambda *a, **k: (called.append(True) or 3),
    )

    sent = shadow_evaluator.check_signal_lifecycles_once(rc)
    assert called == [True]
    assert sent == 3


def test_extract_live_price_never_matches_different_futures_expiration() -> None:
    prices = {
        "GZU7_SPBFUT": {"last": 10014.5, "ticks_60m": 636.0},
        "GZH7_SPBFUT": {"last": 9348.0, "ticks_60m": 2081.0},
        "SRU7_SPBFUT": {"last": 27277.5, "ticks_60m": 654.0},
        "SRH7_SPBFUT": {"last": 28245.5, "ticks_60m": 1464.0},
        "BMG7_SPBFUT": {"last": 88.035, "ticks_60m": 2399.0},
        "BMF7_SPBFUT": {"last": 89.945, "ticks_60m": 3149.0},
    }
    assert swing_scanner_service._extract_live_price(prices, "GZH7") == 9348.0
    assert swing_scanner_service._extract_live_price(prices, "SRH7") == 28245.5
    assert swing_scanner_service._extract_live_price(prices, "BMF7") == 89.945
    # Absent expiration must return 0.0 instead of falling back to another contract month.
    assert swing_scanner_service._extract_live_price(prices, "GZM7") == 0.0
    assert swing_scanner_service._extract_live_price(prices, "SBER") == 0.0


def test_select_swing_universe_prefers_most_liquid_front_contract_by_ticks() -> None:
    prices = {
        "GZU7_SPBFUT": {"last": 10014.5, "ticks_60m": 636.0},
        "GZH7_SPBFUT": {"last": 9348.0, "ticks_60m": 2081.0},
        "GZM7_SPBFUT": {"last": 9663.5, "ticks_60m": 1042.0},
        "BMG7_SPBFUT": {"last": 88.035, "ticks_60m": 2399.0},
        "BMF7_SPBFUT": {"last": 89.945, "ticks_60m": 3149.0},
    }
    universe = swing_scanner_service.select_swing_universe(prices)
    selected = {t for t, _, _ in universe}
    assert "GZH7" in selected and "GZU7" not in selected and "GZM7" not in selected
    assert "BMF7" in selected and "BMG7" not in selected
