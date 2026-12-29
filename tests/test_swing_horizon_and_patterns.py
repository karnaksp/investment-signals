"""Unit tests for the modern non-EMA multi-horizon SWING system, card parity, and topic rules."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from tinvest_signal_engine.adapters.telegram_command_routing import (
    accepts_command_topic,
)
from tinvest_signal_engine.domain.indicators.swing_patterns import (
    DailyBar,
    backtest_swing_bars,
    detect_swing_daily_fvg_mss,
    detect_swing_double_top_bottom,
    detect_swing_failed_break_box,
    detect_swing_nr7_mother_expansion,
    detect_swing_positioning_crowding_reversal,
    detect_swing_relative_value_parity,
    detect_swing_rs_benchmark_breakout,
    detect_swing_triangle_breakout,
    detect_swing_vcp_breakout,
    detect_swing_volatility_squeeze_breakout,
    detect_swing_wyckoff_spring_upthrust,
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
    format_signal_followup_for_copilot,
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


def test_swing_card_matches_intraday_format_and_no_ema_approved() -> None:
    assert classify_signal_horizon("trapped_aggressor_long") == SignalHorizon.INTRADAY
    assert classify_signal_horizon("swing_vcp_breakout_short") == SignalHorizon.SWING
    assert classify_signal_horizon("swing_double_top_breakdown_short") == SignalHorizon.SWING
    assert all("ema" not in s and "pullback_trend_continuation" not in s for s in svc.DEFAULT_APPROVED_SWING_STRATEGIES)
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
    for i in range(18):
        base = 100.0 + (0.2 if i % 2 == 0 else -0.2)
        bars.append((base, base + 4.0, base - 4.0, base + 0.1, 1000.0))
    bars.extend((100.0, 101.2, 99.0, 100.2, 900.0) for _ in range(6))
    bars.append((100.5, 106.0, 100.2, 105.5, 2200.0))

    cand = detect_swing_volatility_squeeze_breakout("SBER", "SBER_TQBR", _mk_bars(bars))
    assert cand is not None
    card_html = format_swing_signal_html(
        cand,
        ticker_terminal_url="https://www.tbank.ru/terminal/?workspace=new_tab&widget_name=CHART_TV&widget_settings=symbolId,SBER",
        instrument_page_url="https://www.tbank.ru/invest/stocks/SBER/",
    )
    blocks = card_html.split("\n\n")
    assert len(blocks) >= 3
    header_lines = blocks[0].splitlines()
    assert header_lines[0] == '<a href="https://www.tbank.ru/terminal/?workspace=new_tab&amp;widget_name=CHART_TV&amp;widget_settings=symbolId,SBER"><b>SBER</b></a> · <b>ЛОНГ · Свинг 2–5 дн.</b>'
    assert "Тип:" not in card_html
    assert header_lines[1].startswith("<b>Терминал:</b>")
    assert blocks[1].startswith("• <b>Суть:</b>")
    assert "карточка инструмента" in card_html
    assert "• <b>Вход:</b>" in card_html
    assert "• <b>Цели:</b> 1-я" in card_html
    assert "стоп в безубыток" in card_html
    assert "• <b>Стоп:</b>" in card_html
    assert "потенциал/риск" in card_html
    assert "• <b>Удержание:</b>" in card_html
    assert "Конфлюэнс:" not in card_html
    assert "EMA20" not in card_html
    assert "TP1 (безубыток)" not in card_html
    assert "1D ATR" not in card_html
    assert "R:R" not in card_html


def test_modern_non_ema_swing_detectors_fire_correctly() -> None:
    # 1. VCP breakout long (10d wide -> 5d tighter -> 5d tight + vol dry-up -> breakout)
    vcp_rows: list[tuple[float, float, float, float, float]] = [(100.0, 102.0, 98.0, 100.0, 1200.0) for _ in range(7)]
    vcp_rows.extend((100.0, 108.0, 94.0, 101.0, 1300.0) for _ in range(10))
    vcp_rows.extend((102.0, 106.0, 98.0, 102.5, 900.0) for _ in range(5))
    vcp_rows.extend((103.0, 104.8, 101.8, 103.5, 500.0) for _ in range(5))
    vcp_rows.append((104.0, 110.0, 103.8, 109.5, 2200.0))
    vcp_c = detect_swing_vcp_breakout("SBER", "SBER_TQBR", _mk_bars(vcp_rows))
    assert vcp_c is not None
    assert vcp_c.direction == "long"

    # 2. Wyckoff Spring long (sweep 20d low on climactic vol + close in upper third)
    wy_rows: list[tuple[float, float, float, float, float]] = [(100.0, 104.0, 98.0, 101.0, 1000.0) for _ in range(23)]
    wy_rows.append((99.0, 103.5, 94.0, 102.8, 1900.0))
    wy_c = detect_swing_wyckoff_spring_upthrust("LKOH", "LKOH_TQBR", _mk_bars(wy_rows))
    assert wy_c is not None
    assert wy_c.direction == "long"

    # 3. Double Bottom (W) breakout long (clean rising lows after pivot 2)
    db_rows: list[tuple[float, float, float, float, float]] = [
        (106, 107, 104, 105, 1000), (105, 106, 103, 104, 1000), (104, 105, 102, 103, 1000),
        (103, 104, 101, 102, 1000), (102, 103, 100, 101, 1000), (101, 102, 99, 100, 1000),
        (100, 101, 95, 97, 1100),  # low 1 at 95
        (97, 101, 97, 100, 1000), (100, 103, 99, 102, 1000), (102, 105, 101, 104, 1000),
        (104, 107, 103, 106, 1000), (106, 108, 104, 105, 1000), (105, 106, 102, 103, 1000),
        (103, 104, 100, 101, 1000), (101, 102, 98, 99, 1000),
        (99, 100, 95.5, 98, 1100),  # low 2 at 95.5
        (98, 101, 98, 100, 1000), (100, 103, 99, 102, 1000), (102, 105, 101, 104, 1000),
        (104, 106, 103, 105, 1000), (105, 107, 104, 106, 1000), (106, 107.2, 104.5, 106.2, 1000),
        (106, 107.3, 104.8, 106.3, 1000), (106, 107.4, 105.0, 106.5, 1000), (106, 107.5, 105.2, 106.7, 1000),
        (106.5, 107.6, 105.5, 107.0, 1000), (106.8, 107.7, 105.8, 107.1, 1000), (107, 107.8, 106.0, 107.2, 1000),
        (107, 107.9, 106.3, 107.5, 1000),
        (107.5, 111.5, 107.0, 111.0, 1800),  # break above neckline 108
    ]
    db_c = detect_swing_double_top_bottom("GAZP", "GAZP_TQBR", _mk_bars(db_rows))
    assert db_c is not None
    assert db_c.direction == "long"

    # 4. Ascending Triangle breakout long (2 flat highs ~109, rising lows 94 -> 97)
    tri_rows: list[tuple[float, float, float, float, float]] = [
        (100, 102, 99, 100, 1000),
        (100, 102, 99, 101, 1000), (101, 103, 100, 102, 1000),
        (102, 103, 98, 99, 1000), (99, 101, 96, 98, 1000), (98, 100, 94, 97, 1000),  # low 1 = 94
        (97, 102, 97, 101, 1000), (101, 105, 100, 104, 1000), (104, 109, 103, 108, 1000),  # high 1 = 109
        (108, 108, 104, 105, 1000), (105, 106, 102, 103, 1000),
        (103, 104, 100, 101, 1000), (101, 102, 98, 99, 1000), (99, 101, 97, 100, 1000),  # low 2 = 97
        (100, 104, 99, 103, 1000), (103, 106, 102, 105, 1000), (105, 109.4, 104, 108, 1000),  # high 2 = 109.4
        (108, 108.5, 105, 106, 1000), (106, 107, 103, 104, 1000),
        (104, 105, 101, 103, 1000), (103, 106, 102, 105, 1000),
        (105, 107, 104, 106, 1000), (106, 107.5, 104.5, 106.5, 1000),
        (106.5, 108.0, 105.0, 107.0, 1000), (107.0, 108.2, 105.5, 107.5, 1000),
        (107.5, 108.4, 106.0, 108.0, 1000), (108.0, 108.6, 106.5, 108.4, 1000),
        (109.0, 113.0, 108.8, 112.5, 1900),
    ]
    tri_c = detect_swing_triangle_breakout("YDEX", "YDEX_TQBR", _mk_bars(tri_rows))
    assert tri_c is not None
    assert tri_c.direction == "long"

    # 5. ICT Daily FVG + BOS retest long
    fvg_rows: list[tuple[float, float, float, float, float]] = [(100.0, 102.0, 99.0, 100.5, 1000.0) for _ in range(20)]
    fvg_rows.append((100.5, 101.5, 100.0, 101.0, 1000.0))  # b1 high=101.5
    fvg_rows.append((101.2, 106.5, 101.0, 106.0, 1800.0))  # b2 displacement BOS > 102
    fvg_rows.append((105.8, 108.0, 104.5, 107.0, 1300.0))  # b3 low=104.5 -> FVG 101.5..104.5
    fvg_rows.append((106.5, 107.0, 105.0, 105.8, 900.0))
    fvg_rows.append((104.0, 106.8, 103.5, 106.2, 1100.0))  # retest inside FVG & bullish close
    fvg_c = detect_swing_daily_fvg_mss("PLZL", "PLZL_TQBR", _mk_bars(fvg_rows))
    assert fvg_c is not None
    assert fvg_c.direction == "long"

    # 6. Failed Breakdown (Turtle Soup 2-bar) long
    fb_rows: list[tuple[float, float, float, float, float]] = [(100.0, 104.0, 98.0, 101.0, 1000.0) for _ in range(22)]
    fb_rows.append((98.5, 99.0, 95.5, 96.5, 1200.0))  # close < 98
    fb_rows.append((96.8, 101.0, 96.5, 100.5, 1700.0))  # close > 98 and > prev.high (99)
    fb_c = detect_swing_failed_break_box("NVTK", "NVTK_TQBR", _mk_bars(fb_rows))
    assert fb_c is not None
    assert fb_c.direction == "long"

    # 7. NR7 Inside-Bar Mother-Bar Expansion long
    nr_rows: list[tuple[float, float, float, float, float]] = [(100.0, 104.0, 96.0, 100.0, 1000.0) for _ in range(20)]
    nr_rows.append((100.0, 105.0, 97.0, 102.0, 1000.0))  # mother 97..105
    nr_rows.append((101.0, 101.8, 100.8, 101.2, 700.0))  # NR7 inside bar
    nr_rows.append((101.5, 107.0, 101.2, 106.5, 1800.0))  # close > 105
    nr_c = detect_swing_nr7_mother_expansion("ROSN", "ROSN_TQBR", _mk_bars(nr_rows))
    assert nr_c is not None
    assert nr_c.direction == "long"

    # 8. RS Leader breakout vs IMOEX
    t_rows = [(100.0, 102.0, 98.0, 100.0, 1000.0) for _ in range(22)]
    b_rows = [(3000.0, 3020.0, 2980.0, 3000.0, 1000.0) for _ in range(22)]
    t_rows.append((100.5, 106.5, 100.0, 106.0, 2000.0))
    b_rows.append((3000.0, 3010.0, 2970.0, 2980.0, 1000.0))
    rs_c = detect_swing_rs_benchmark_breakout("T", "T_TQBR", _mk_bars(t_rows), _mk_bars(b_rows))
    assert rs_c is not None
    assert rs_c.direction == "long"

    # 9. Positioning crowding (no EMA)
    pos_rows = [(100.0, 102.0, 99.0, 101.0, 1000.0) for _ in range(20)]
    pos_rows.append((101.0, 101.5, 95.0, 96.0, 1400.0))
    pos_c = detect_swing_positioning_crowding_reversal(
        "CRH7",
        "CRH7_SPBFUT",
        _mk_bars(pos_rows),
        retail_long_pct=80.0,
        juridical_net_sign=-1,
    )
    assert pos_c is not None
    assert pos_c.direction == "short"

    # 10. Relative-value parity
    rv_t = [(100.0, 101.0, 99.0, 100.0, 1000.0) for _ in range(20)]
    rv_b = [(100.0, 101.0, 99.0, 100.0, 1000.0) for _ in range(20)]
    rv_t.extend([(100.0, 100.2, 91.0, 91.5, 1200.0), (91.5, 94.0, 91.2, 93.5, 1300.0), (93.5, 95.0, 93.0, 94.8, 1300.0)])
    rv_b.extend([(100.0, 100.5, 99.5, 100.0, 1000.0) for _ in range(3)])
    rv_c = detect_swing_relative_value_parity("PLZL", "PLZL_TQBR", _mk_bars(rv_t), _mk_bars(rv_b), pair_label="PLZL/GL")
    assert rv_c is not None
    assert rv_c.direction == "long"

    bt = backtest_swing_bars({"SBER": _mk_bars([*vcp_rows, (109.5, 113.0, 108.0, 112.0, 1500.0)])})
    assert isinstance(bt, dict)


def test_swing_topic_5367_user_interaction_parity_with_3476() -> None:
    for tid in (3476, 5367):
        assert (
            accepts_command_topic(
                chat_id="-1004267529507",
                chat_type="supergroup",
                thread_id=tid,
                configured_chat_id="-1004267529507",
                command_thread_id=3478,
                is_reply_to_bot=True,
                is_mention=False,
            )
            is True
        )
        assert (
            accepts_command_topic(
                chat_id="-1004267529507",
                chat_type="supergroup",
                thread_id=tid,
                configured_chat_id="-1004267529507",
                command_thread_id=3478,
                is_reply_to_bot=False,
                is_mention=True,
            )
            is True
        )
        assert (
            accepts_command_topic(
                chat_id="-1004267529507",
                chat_type="supergroup",
                thread_id=tid,
                configured_chat_id="-1004267529507",
                command_thread_id=3478,
                is_reply_to_bot=False,
                is_mention=False,
            )
            is False
        )


def test_swing_followup_7d_copilot_context_and_synergy_badge() -> None:
    t0 = datetime(2026, 12, 22, 10, 0, tzinfo=UTC)
    rec = SignalFollowupRecord(
        signal_id="sw-1",
        ticker="SBER",
        instrument_id="SBER_TQBR",
        signal_type="swing_vcp_breakout_long",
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
    r1 = update_followup_telemetry(rec, current_price=276.0, now=t0 + timedelta(hours=26))
    assert r1.tp1_hit is True
    assert r1.ret_1d_bps is not None
    assert r1.ret_1d_bps > 0
    assert r1.post_status == "IN_PROGRESS"

    r2 = update_followup_telemetry(r1, current_price=283.0, now=t0 + timedelta(hours=75))
    assert r2.ret_3d_bps is not None
    assert r2.post_status == "WORKED_OUT"

    r3 = update_followup_telemetry(r2, current_price=250.0, now=t0 + timedelta(hours=170))
    assert r3 == r2

    html_card = format_signal_debrief_html(r2)
    assert "<b>📍 Статус свинга · SBER (ЛОНГ)</b>" in html_card
    assert "взят ✅" in html_card

    copilot_ctx = format_signal_followup_for_copilot(r2)
    assert "СВИНГ-сигнала" in copilot_ctx
    assert "TP1: 275 (взят)" in copilot_ctx
    assert "TP2: 282" in copilot_ctx
    assert "+1 день:" in copilot_ctx

    active = ActiveSwingState(
        ticker="SBER",
        root="SBER",
        signal_type="swing_vcp_breakout_long",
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
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "")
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

    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "5367")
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
        event_catalyst_gate=False,
    )
    assert res2["topic_configured"] is True
    assert res2["sent"] == 1
    assert sent_calls[0]["message_thread_id"] == 5367
    assert "tbank.ru/terminal" in sent_calls[0]["text"]
    assert "карточка инструмента" in sent_calls[0]["text"]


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


def test_bot_menu_commands_count_preserved() -> None:
    from tinvest_signal_engine.domain.telegram_commands import BOT_MENU_COMMANDS

    assert len(BOT_MENU_COMMANDS) >= 71


def _squeeze_long_bars() -> list[tuple[float, float, float, float, float]]:
    rows: list[tuple[float, float, float, float, float]] = []
    for i in range(18):
        base = 100.0 + (0.2 if i % 2 == 0 else -0.2)
        rows.append((base, base + 4.0, base - 4.0, base + 0.1, 1000.0))
    rows.extend((100.0, 101.2, 99.0, 100.2, 900.0) for _ in range(6))
    rows.append((100.5, 106.0, 100.2, 105.5, 2200.0))
    return rows


def test_swing_no_daily_cap_and_dry_run_does_not_pollute_active(monkeypatch: Any) -> None:
    import json

    rc = _MemRedis()
    tickers = ("T1", "T2", "T3", "T4", "T5", "T6")
    rc.kv[svc.KEY_MOEX_PRICES] = json.dumps({f"{t}_TQBR": {"last": 105.5, "volume": 1_000_000} for t in tickers})
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "5367")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "main_tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1001")
    monkeypatch.setenv("SWING_MAX_PER_DAY", "4")  # must be ignored!

    rows = _squeeze_long_bars()
    monkeypatch.setattr(svc, "fetch_moex_iss_daily_bars", lambda *_a, **_kw: tuple(_mk_bars(rows)))

    # 1. Dry-run must NOT save ActiveSwingState into Redis
    dry = svc.run_swing_scan_once(
        rc=rc,
        send=False,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
    )
    assert dry["eligible"] == 6
    assert dry["sent"] == 0
    assert svc.RedisSwingStore(rc).list_active_swings() == ()

    # 2. Live send delivers ALL 6 signals (no 4/day cap!)
    sent_calls: list[dict[str, Any]] = []
    next_mid = 1000

    class _FakeHttp:
        def post(self, _url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            nonlocal next_mid
            next_mid += 1
            sent_calls.append(json)
            return SimpleNamespace(status_code=200, json=lambda mid=next_mid: {"ok": True, "result": {"message_id": mid}})

        def close(self) -> None:
            return None

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        _FakeHttp,
    )
    live = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
        event_catalyst_gate=False,
    )
    assert live["sent"] == 6
    assert len(sent_calls) == 6
    assert len(svc.RedisSwingStore(rc).list_active_swings()) == 6


def test_swing_conflict_blocking_reversal_and_realization_clear(monkeypatch: Any) -> None:
    from tinvest_signal_engine.adapters.redis_signal_lifecycle import (
        RedisSignalLifecycleStore,
    )
    from tinvest_signal_engine.domain.signal_horizon import (
        decide_swing_position_action,
        is_active_swing_realized,
    )

    rc = _MemRedis()
    rc.kv[svc.KEY_MOEX_PRICES] = '{"SBER_TQBR": {"last": 105.5, "volume": 1000000}}'
    monkeypatch.setenv("SWING_TELEGRAM_MESSAGE_THREAD_ID", "5367")
    monkeypatch.setenv("TELEGRAM_BOT_TOKEN", "main_tok")
    monkeypatch.setenv("TELEGRAM_CHAT_ID", "-1001")

    rows = _squeeze_long_bars()
    monkeypatch.setattr(svc, "fetch_moex_iss_daily_bars", lambda *_a, **_kw: tuple(_mk_bars(rows)))

    store = svc.RedisSwingStore(rc)
    lstore = RedisSignalLifecycleStore(rc)
    t0 = datetime.now(tz=UTC) - timedelta(hours=2)

    # Active LONG with confluence 3 -> new LONG must be blocked (SKIP_ACTIVE)
    active_long = ActiveSwingState(
        ticker="SBER",
        root="SBER",
        signal_type="swing_vcp_breakout_long",
        direction="long",
        entry_mid=100.0,
        stop_price=95.0,
        tp1_price=104.0,
        tp2_price=110.0,
        potential_pct=10.0,
        confluence_score=3,
        opened_at=t0,
        message_id=501,
    )
    store.save_active_swing(active_long)
    cand_long = detect_swing_volatility_squeeze_breakout("SBER", "SBER_TQBR", _mk_bars(rows))
    assert cand_long is not None
    assert decide_swing_position_action(active_long, cand_long) == "SKIP_ACTIVE"

    sent_calls: list[dict[str, Any]] = []

    class _FakeHttp:
        def post(self, _url: str, *, json: dict[str, Any]) -> Any:  # noqa: A002
            sent_calls.append(json)
            return SimpleNamespace(status_code=200, json=lambda: {"ok": True, "result": {"message_id": 602}})

        def close(self) -> None:
            return None

    monkeypatch.setattr(
        "tinvest_signal_engine.adapters.delivery_senders.telegram_http_client",
        _FakeHttp,
    )
    r_same = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
        event_catalyst_gate=False,
    )
    assert r_same["sent"] == 0
    assert r_same["skipped_active"] == 1
    assert len(sent_calls) == 1
    assert sent_calls[0]["reply_to_message_id"] == 501
    assert "TP1" in sent_calls[0]["text"]
    sent_calls.clear()

    # Active SHORT with higher confluence (4) -> weaker LONG (3) must be SKIP_ACTIVE
    active_strong_short = ActiveSwingState(
        ticker="SBER",
        root="SBER",
        signal_type="swing_vcp_breakout_short",
        direction="short",
        entry_mid=108.0,
        stop_price=113.0,
        tp1_price=103.0,
        tp2_price=98.0,
        potential_pct=9.2,
        confluence_score=4,
        opened_at=t0,
        message_id=502,
    )
    store.save_active_swing(active_strong_short)
    assert decide_swing_position_action(active_strong_short, cand_long) == "SKIP_ACTIVE"

    # Active SHORT with equal confluence (3) -> LONG (3) must REVERSE (close reply + old INVALIDATED + new card)
    active_eq_short = ActiveSwingState(
        ticker="SBER",
        root="SBER",
        signal_type="swing_vcp_breakout_short",
        direction="short",
        entry_mid=107.0,
        stop_price=112.0,
        tp1_price=102.0,
        tp2_price=97.0,
        potential_pct=9.3,
        confluence_score=3,
        opened_at=t0,
        message_id=503,
    )
    store.save_active_swing(active_eq_short)
    lstore.save_followup(
        SignalFollowupRecord(
            signal_id="old-short",
            ticker="SBER",
            instrument_id="SBER_TQBR",
            signal_type="swing_vcp_breakout_short",
            direction="short",
            entry_price=107.0,
            chat_id="-1001",
            message_id=503,
            opened_at=t0,
            horizon="SWING",
            stop_price=112.0,
            tp1_price=102.0,
            tp2_price=97.0,
        )
    )
    r_rev = svc.run_swing_scan_once(
        rc=rc,
        send=True,
        approved_strategies=frozenset({"swing_volatility_squeeze_breakout_long"}),
        event_catalyst_gate=False,
    )
    assert r_rev["reversed"] == 1
    assert r_rev["sent"] == 1
    assert len(sent_calls) == 2
    assert sent_calls[1]["reply_to_message_id"] == 503
    assert "закрыт по развороту" in sent_calls[1]["text"]
    old_f = lstore.load_followup_by_message("-1001", 503)
    assert old_f is not None
    assert old_f.post_status == "INVALIDATED"
    new_active = store.get_active_swing("SBER")
    assert new_active is not None
    assert new_active.direction == "long"
    assert new_active.message_id == 602

    # Price hits TP2 on active LONG -> reconciled & cleared so a new signal can open
    assert is_active_swing_realized(new_active, current_price=new_active.tp2_price + 1.0) == "WORKED_OUT"
    assert is_active_swing_realized(new_active, current_price=new_active.stop_price - 1.0) == "INVALIDATED"
    rc.kv[svc.KEY_MOEX_PRICES] = f'{{"SBER_TQBR": {{"last": {new_active.tp2_price + 1.0}, "volume": 1000000}}}}'
    svc._reconcile_active_swings(store, lstore, {"SBER_TQBR": {"last": new_active.tp2_price + 1.0}}, chat_id="-1001")  # noqa: SLF001
    assert store.get_active_swing("SBER") is None


def test_all_swing_signal_types_render_jargon_free_and_no_duplicates() -> None:
    from tinvest_signal_engine.domain.signal_horizon import (
        SWING_SIGNAL_TYPES,
        SwingCandidate,
        humanize_swing_label_ru,
    )

    banned_tokens = (
        "(без EMA)",
        "Fosback",
        "NVI",
        "PVI",
        "SMA(",
        "EMA",
        "1D ATR",
        "TP1 (безубыток)",
        "R:R",
        "SampEn",
        "Amihud",
        "CLV",
        "FUTOI",
        "Z₆₀",
        "(TQBR",
        "(SPBFUT",
        "(крипто 24/7",
    )
    now = datetime(2026, 12, 28, 7, 0, tzinfo=UTC)

    for sig_type in sorted(SWING_SIGNAL_TYPES):
        direction = "long" if sig_type.endswith("_long") else "short"
        label = humanize_swing_label_ru(sig_type, direction)
        assert label and len(label) <= 60, f"Bad humanized label for {sig_type}: {label!r}"
        for tok in banned_tokens:
            assert tok not in label, f"Jargon {tok!r} leaked into label for {sig_type}: {label!r}"

        cand = SwingCandidate(
            ticker="ETHUSDF" if sig_type == "swing_nvi_pvi_conf_short" else "SBER",
            instrument_id="ETHUSDF_SPBFUT" if sig_type == "swing_nvi_pvi_conf_short" else "SBER_TQBR",
            signal_type=sig_type,
            direction=direction,
            entry_low=1523.58,
            entry_high=1535.82,
            entry_mid=1529.7,
            stop_price=1420.0 if direction == "long" else 1641.72,
            tp1_price=1630.0 if direction == "long" else 1422.16,
            tp2_price=1760.0 if direction == "long" else 1296.7,
            daily_atr_pct=3.5,
            potential_pct=15.2,
            risk_reward=2.1,
            confluence_score=4,
            confluence_reasons_ru=(
                "NVI и PVI (Fosback): оба индекса ниже SMA(30) — выход умных денег и толпы (без EMA)",
                "закрытие бара в нижних 40% диапазона",
            )
            if sig_type == "swing_nvi_pvi_conf_short"
            else ("raw technical note (без EMA)",),
            carry_note_ru="Без маржинального процента; следите за базисом к споту и экспирацией."
            if sig_type == "swing_nvi_pvi_conf_short"
            else "Для лонга с плечом / шорта учитывайте овернайт-комиссию брокера.",
            holding_window_ru="3–10 дн.",
            detected_at=now,
        )
        card = format_swing_signal_html(cand)
        for tok in banned_tokens:
            assert tok not in card, f"Jargon {tok!r} leaked into card for {sig_type}:\n{card}"
        non_empty_lines = [ln.strip() for ln in card.splitlines() if ln.strip()]
        assert len(non_empty_lines) == len(set(non_empty_lines)), f"Duplicate line in {sig_type}:\n{card}"
        if sig_type == "swing_nvi_pvi_conf_short":
            assert "Вечный фьючерс без экспирации" in card
            assert "экспирацией" not in card
            assert "<b>ETH/USDF</b></a> · <b>ШОРТ · Свинг 3–10 дн.</b>" in card


def test_swing_winrate_resolution_refresh_and_card_render() -> None:
    from types import SimpleNamespace

    from tinvest_signal_engine.domain.signal_horizon import (
        SwingCandidate,
        resolve_swing_win_rate_pct,
    )
    from tinvest_signal_engine.domain.swing_shadow_lab import SwingShadowObservation
    from tinvest_signal_engine.services.swing_lab_service import (
        KEY_SWING_WINRATE_STATS,
        refresh_swing_winrate_stats,
    )

    class _FakeRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}

        def get(self, k: str):
            return self.kv.get(k)

        def set(self, k: str, v: str, ex: int | None = None):
            del ex
            self.kv[k] = v

    class _FakeChLab:
        def load_observations(self, *, days: int = 730):
            del days
            return (
                SwingShadowObservation("swing_nvi_pvi_conf_short", "SPBFUT", "ETHUSDF", "2026-12-01", 2.0, True, True, "seed"),
                SwingShadowObservation("swing_nvi_pvi_conf_short", "SPBFUT", "BTCUSDF", "2026-12-02", 1.5, True, True, "seed"),
                SwingShadowObservation("swing_nvi_pvi_conf_short", "TQBR", "SBER", "2026-12-03", -1.0, False, False, "seed"),
            )

    class _FakeOutStore:
        def load_recent_outcomes(self, *, days: int = 180, limit: int = 2000):
            del days, limit
            return (
                SimpleNamespace(signal_type="swing_nvi_pvi_conf_short", instrument_id="ETHUSDF_SPBFUT", status="TP2_HIT", realized_return_pct=6.5),
                SimpleNamespace(signal_type="swing_nvi_pvi_conf_short", instrument_id="ETHUSDF_SPBFUT", status="STOPPED_OUT", realized_return_pct=-4.2),
                SimpleNamespace(signal_type="swing_nvi_pvi_conf_short", instrument_id="ETHUSDF_SPBFUT", status="OPEN", realized_return_pct=0.0),
            )

    rc = _FakeRedis()
    stats = refresh_swing_winrate_stats(rc=rc, ch_store=_FakeChLab(), outcome_store=_FakeOutStore())
    assert KEY_SWING_WINRATE_STATS in rc.kv
    # SPBFUT: 2 shadow wins + 1 live win + 1 live loss = 3/4 = 75.0%
    assert stats["swing_nvi_pvi_conf_short@SPBFUT"] == {"n": 4, "win_rate_pct": 75.0}
    # Overall: 3/5 = 60.0%
    assert stats["swing_nvi_pvi_conf_short"] == {"n": 5, "win_rate_pct": 60.0}

    assert resolve_swing_win_rate_pct(stats, signal_type="swing_nvi_pvi_conf_short", instrument_id="ETHUSDF_SPBFUT", min_class_samples=4) == 75.0
    assert resolve_swing_win_rate_pct(stats, signal_type="swing_nvi_pvi_conf_short", instrument_id="ETHUSDF_SPBFUT", min_class_samples=5) == 60.0

    cand = SwingCandidate(
        ticker="ETHUSDF",
        instrument_id="ETHUSDF_SPBFUT",
        signal_type="swing_nvi_pvi_conf_short",
        direction="short",
        entry_low=1523.58,
        entry_high=1535.82,
        entry_mid=1529.7,
        stop_price=1641.72,
        tp1_price=1422.16,
        tp2_price=1296.7,
        daily_atr_pct=3.5,
        potential_pct=15.2,
        risk_reward=2.1,
        confluence_score=4,
        confluence_reasons_ru=("test",),
        carry_note_ru="",
        holding_window_ru="3–10 дн.",
        detected_at=datetime(2026, 12, 28, 7, 0, tzinfo=UTC),
    )
    rendered = format_swing_signal_html(cand, win_rate_pct=66.2)
    assert "📊 <b>Винрейт:</b> 66%" in rendered
