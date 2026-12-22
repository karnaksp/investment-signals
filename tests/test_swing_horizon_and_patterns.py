"""Unit tests for the multi-horizon INTRADAY vs SWING signal architecture."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.adapters.redis_swing_store import RedisSwingStore
from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    backtest_swing_bars,
    detect_swing_daily_sfp_reversal,
    detect_swing_positioning_crowding_reversal,
    detect_swing_pullback_trend_continuation,
    detect_swing_relative_value_parity,
    detect_swing_volatility_squeeze_breakout,
)
from tinvest_signal_engine.domain.signal_horizon import (
    ActiveSwingState,
    SignalHorizon,
    classify_signal_horizon,
    compute_swing_confluence_score,
    format_intraday_swing_alignment_badge,
    format_swing_signal_html,
)
from tinvest_signal_engine.domain.signal_lifecycle import (
    SignalFollowupRecord,
    format_signal_debrief_html,
    update_followup_telemetry,
)
from tinvest_signal_engine.services import swing_scanner_service as svc


def _mk_bars(
    rows: list[tuple[float, float, float, float, float]],
    *,
    start: datetime | None = None,
) -> list[DailyBar]:
    t0 = start or datetime(2026, 9, 1, tzinfo=UTC)
    return [
        DailyBar(
            ts=t0 + timedelta(days=i),
            open=o,
            high=h,
            low=lo,
            close=c,
            volume=v,
        )
        for i, (o, h, lo, c, v) in enumerate(rows)
    ]


class _MemRedis:
    def __init__(self) -> None:
        self.kv: dict[str, str] = {}
        self.hashes: dict[str, dict[str, str]] = {}
        self.lists: dict[str, list[str]] = {}

    def get(self, k: str) -> str | None:
        return self.kv.get(k)

    def set(self, k: str, v: str, ex: int | None = None) -> None:
        del ex
        self.kv[k] = v

    def hget(self, k: str, field: str) -> str | None:
        return self.hashes.get(k, {}).get(field)

    def hset(self, k: str, field: str, v: str) -> None:
        self.hashes.setdefault(k, {})[field] = v

    def hdel(self, k: str, *fields: str) -> None:
        h = self.hashes.get(k, {})
        for f in fields:
            h.pop(f, None)

    def hgetall(self, k: str) -> dict[str, str]:
        return dict(self.hashes.get(k, {}))

    def lpush(self, k: str, v: str) -> None:
        self.lists.setdefault(k, []).insert(0, v)

    def ltrim(self, k: str, start: int, end: int) -> None:
        if k in self.lists:
            self.lists[k] = self.lists[k][start : end + 1]

    def lrange(self, k: str, start: int, end: int) -> list[str]:
        return self.lists.get(k, [])[start : end + 1]

    def incr(self, k: str) -> int:
        val = int(self.kv.get(k) or 0) + 1
        self.kv[k] = str(val)
        return val

    def expire(self, _k: str, _ttl: int) -> None:
        return None

    def pipeline(self) -> Any:
        parent = self

        class _Pipe:
            def __init__(self) -> None:
                self._ops: list[Any] = []

            def hset(self, k: str, f: str, v: str) -> None:
                self._ops.append(lambda: parent.hset(k, f, v))

            def incr(self, k: str) -> None:
                self._ops.append(lambda: parent.incr(k))

            def lpush(self, k: str, v: str) -> None:
                self._ops.append(lambda: parent.lpush(k, v))

            def ltrim(self, k: str, a: int, b: int) -> None:
                self._ops.append(lambda: parent.ltrim(k, a, b))

            def expire(self, _k: str, _t: int) -> None:
                return None

            def execute(self) -> None:
                for op in self._ops:
                    op()

        return _Pipe()


def test_horizon_classification_and_swing_card() -> None:
    assert classify_signal_horizon("trapped_aggressor_long") == SignalHorizon.INTRADAY
    assert classify_signal_horizon("swing_daily_sfp_reversal_long") == SignalHorizon.SWING
    assert (
        compute_swing_confluence_score(
            has_structure=True,
            has_volume_confirm=True,
            positioning_aligned=True,
            global_parity_aligned=False,
            clean_calendar=True,
        )
        == 4
    )

    bars: list[tuple[float, float, float, float, float]] = []
    # Wide range early bars, tight compression trailing 5 bars, then high-volume breakout up
    for i in range(18):
        base = 100.0 + (0.2 if i % 2 == 0 else -0.2)
        bars.append((base, base + 4.0, base - 4.0, base + 0.1, 1000.0))
    bars.extend((100.0, 101.2, 99.0, 100.2, 900.0) for _ in range(6))
    bars.append((100.5, 106.0, 100.2, 105.5, 2200.0))

    cand = detect_swing_volatility_squeeze_breakout("SBER", "SBER_TQBR", _mk_bars(bars))
    assert cand is not None
    assert cand.direction == "long"
    assert cand.potential_pct >= 2.0
    assert cand.risk_reward >= 1.5

    card_html = format_swing_signal_html(cand)
    assert "<b>🧭 СВИНГ · SBER · ЛОНГ" in card_html
    assert "Зона входа:" in card_html
    assert "TP1 (безубыток):" in card_html
    assert "TP2:" in card_html


def test_all_other_swing_detectors_and_backtester() -> None:
    # 1. Daily SFP short reversal (overextended rally + sweep above 15d high + upper wick rejection)
    sfp_rows: list[tuple[float, float, float, float, float]] = []
    px = 100.0
    for _ in range(21):
        sfp_rows.append((px, px + 1.8, px - 0.6, px + 1.2, 1000.0))
        px += 1.2
    prev_hi = max(r[1] for r in sfp_rows[-15:])
    sfp_rows.append((px - 0.5, prev_hi + 4.0, px - 1.5, prev_hi - 0.8, 1500.0))
    sfp_cand = detect_swing_daily_sfp_reversal("LKOH", "LKOH_TQBR", _mk_bars(sfp_rows))
    assert sfp_cand is not None
    assert sfp_cand.direction == "short"
    assert sfp_cand.potential_pct >= 2.0

    # 2. Pullback trend continuation long
    pb_rows: list[tuple[float, float, float, float, float]] = []
    p = 100.0
    for i in range(52):
        p += 0.8
        pb_rows.append((p - 0.4, p + 1.2, p - 1.0, p, 1000.0 + (i % 3) * 50))
    # 3-bar gentle pullback toward EMA20
    for _ in range(3):
        p -= 1.2
        pb_rows.append((p + 0.8, p + 1.1, p - 1.5, p, 950.0))
    pb_rows.append((p, p + 5.5, p - 0.5, p + 5.0, 1800.0))
    pb_cand = detect_swing_pullback_trend_continuation("GAZP", "GAZP_TQBR", _mk_bars(pb_rows))
    assert pb_cand is not None
    assert pb_cand.direction == "long"

    # 3. Positioning crowding reversal short
    pos_rows: list[tuple[float, float, float, float, float]] = []
    q = 100.0
    for _ in range(20):
        q += 0.7
        pos_rows.append((q - 0.3, q + 1.0, q - 0.6, q, 1000.0))
    pos_rows.append((q + 0.2, q + 0.5, q - 6.0, q - 5.5, 1600.0))
    pos_cand = detect_swing_positioning_crowding_reversal(
        "CRH7",
        "CRH7_SPBFUT",
        _mk_bars(pos_rows),
        retail_long_pct=80.0,
        juridical_net_sign=-1,
    )
    assert pos_cand is not None
    assert pos_cand.direction == "short"

    # 4. Relative-value parity long turn (target sharply lags benchmark then starts reverting)
    target_rows = [(100.0, 101.0, 99.0, 100.0, 1000.0) for _ in range(20)]
    bench_rows = [(100.0, 101.0, 99.0, 100.0, 1000.0) for _ in range(20)]
    target_rows.append((100.0, 100.2, 91.0, 91.5, 1200.0))
    bench_rows.append((100.0, 100.5, 99.5, 100.0, 1000.0))
    target_rows.append((91.5, 94.0, 91.2, 93.5, 1300.0))
    bench_rows.append((100.0, 100.4, 99.4, 100.0, 1000.0))
    target_rows.append((93.5, 95.0, 93.0, 94.8, 1300.0))
    bench_rows.append((100.0, 100.5, 99.5, 100.0, 1000.0))
    rv_cand = detect_swing_relative_value_parity(
        "PLZL",
        "PLZL_TQBR",
        _mk_bars(target_rows),
        _mk_bars(bench_rows),
        pair_label="PLZL/GL",
    )
    assert rv_cand is not None
    assert rv_cand.direction == "long"

    # 5. Backtester runs causally and returns valid summaries
    bt = backtest_swing_bars(
        {"LKOH": _mk_bars([*sfp_rows, (prev_hi - 1.0, prev_hi, prev_hi - 6.0, prev_hi - 5.0, 1200.0)])}
    )
    assert isinstance(bt, dict)


def test_swing_followup_7d_lifecycle_and_synergy_badge() -> None:
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    rec = SignalFollowupRecord(
        signal_id="sw-1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="swing_daily_sfp_reversal_long",
        direction="long",
        entry_price=270.0,
        chat_id="-1001",
        message_id=9001,
        opened_at=t0,
        entry_regime="SWING",
        stop_price=262.0,
        horizon="SWING",
        tp1_price=275.0,
        tp2_price=282.0,
    )
    # After 26h (>4h intraday freeze, still inside 168h swing window!)
    r1 = update_followup_telemetry(rec, current_price=276.0, now=t0 + timedelta(hours=26))
    assert r1.tp1_hit is True
    assert r1.ret_1d_bps is not None
    assert r1.ret_1d_bps > 0
    assert r1.post_status == "IN_PROGRESS"

    r2 = update_followup_telemetry(r1, current_price=283.0, now=t0 + timedelta(hours=75))
    assert r2.ret_3d_bps is not None
    assert r2.post_status == "WORKED_OUT"

    # After 170h (>168h) stays frozen
    r3 = update_followup_telemetry(r2, current_price=250.0, now=t0 + timedelta(hours=170))
    assert r3 == r2

    html_card = format_signal_debrief_html(r2)
    assert "<b>📍 Статус свинга · SBER (ЛОНГ)</b>" in html_card
    assert "взят ✅" in html_card
    assert "+1 день:" in html_card
    assert "+3 дня:" in html_card

    active = ActiveSwingState(
        ticker="SBER",
        root="SBER",
        signal_type="swing_daily_sfp_reversal_long",
        direction="long",
        entry_mid=270.0,
        stop_price=262.0,
        tp1_price=275.0,
        tp2_price=282.0,
        potential_pct=4.4,
        confluence_score=4,
        opened_at=t0,
    )
    assert "В сторону старшего свинга (ЛОНГ" in format_intraday_swing_alignment_badge("long", active)
    assert "Против старшего свинга (ЛОНГ)" in format_intraday_swing_alignment_badge("short", active)


def test_swing_scanner_never_leaks_without_dedicated_thread(monkeypatch: Any) -> None:
    rc = _MemRedis()
    rc.kv[svc.KEY_MOEX_PRICES] = '{"SBER_TQBR": {"last": 270.0, "volume": 1000000}}'
    monkeypatch.delenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", raising=False)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "main_tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1001")
    monkeypatch.setenv("TELEGRAM_MESSAGE_THREAD_ID", "3476")
    monkeypatch.setattr(
        "tinvest_signal_engine.config.load_secret",
        lambda name, **_kw: {"TELEGRAM_BOT_TOKEN": "main_tok", "TELEGRAM_CHAT_ID": "-1001", "TELEGRAM_MESSAGE_THREAD_ID": "3476"}.get(name),
    )
    assert svc._resolve_swing_telegram_target() == (None, None, None)  # noqa: SLF001

    rows: list[tuple[float, float, float, float, float]] = []
    for i in range(18):
        base = 100.0 + (0.2 if i % 2 == 0 else -0.2)
        rows.append((base, base + 4.0, base - 4.0, base + 0.1, 1000.0))
    rows.extend((100.0, 101.2, 99.0, 100.2, 900.0) for _ in range(6))
    rows.append((100.5, 106.0, 100.2, 105.5, 2200.0))

    monkeypatch.setattr(svc, "fetch_moex_iss_daily_bars", lambda *_a, **_kw: tuple(_mk_bars(rows)))
    res = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
    )
    assert res["topic_configured"] is False
    assert res["sent"] == 0
    assert RedisSwingStore(rc).get_active_swing("SBER") is not None

    # Now configure dedicated topic -> sends ONLY to thread 9999
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "9999")
    sent_calls: list[dict[str, Any]] = []

    class _FakeHttp:
        def post(self, _url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            sent_calls.append(json)
            return SimpleNamespace(status_code=200, json=lambda: {"ok": True, "result": {"message_id": 777}})

        def close(self) -> None:
            return None

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        _FakeHttp,
    )
    res2 = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
    )
    assert res2["topic_configured"] is True
    assert res2["sent"] == 1
    assert sent_calls[0]["message_thread_id"] == 9999
    assert "<b>🧭 СВИНГ" in sent_calls[0]["text"]


def test_swing_target_reads_runtime_secret_file(monkeypatch: Any, tmp_path: Any) -> None:
    secret_file = tmp_path / "swing-telegram-message-thread-id"
    secret_file.write_text("5367\n", encoding="utf-8")
    monkeypatch.delenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", raising=False)
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "main_tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1001")
    monkeypatch.setattr(
        "tinvest_signal_engine.config.load_secret",
        lambda name, **_kw: {"TELEGRAM_BOT_TOKEN": "main_tok", "TELEGRAM_CHAT_ID": "-1001"}.get(name),
    )
    assert svc._resolve_swing_telegram_target(thread_secret_file=secret_file) == (  # noqa: SLF001
        "main_tok",
        "-1001",
        5367,
    )
    # Explicit empty env overrides file and keeps isolation (never falls back to main thread)
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "")
    assert svc._resolve_swing_telegram_target(thread_secret_file=secret_file) == (None, None, None)  # noqa: SLF001


def test_bot_menu_commands_count_preserved() -> None:
    from tinvest_signal_engine.domain.telegram_commands import BOT_MENU_COMMANDS

    assert len(BOT_MENU_COMMANDS) == 71
