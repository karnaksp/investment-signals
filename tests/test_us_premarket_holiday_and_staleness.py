"""Regression tests for US market calendar, quote freshness, and frozen-anchor dedup."""

from __future__ import annotations

import json
from datetime import UTC, date, datetime, timedelta
from typing import Any

from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TV_AMERICA_COLUMNS,
    TV_AMERICA_META,
    _parse_tv_scan_rows,
)
from tinvest_signal_engine.application.cross_venue_backtest import (
    ExternalSeriesSpec,
    HistoricalBar,
    classify_us_equity_session,
    run_cross_venue_backtest,
)
from tinvest_signal_engine.config import DetectorSettings
from tinvest_signal_engine.detector_core import SignalDetector
from tinvest_signal_engine.domain.global_venues import (
    CrossVenueComparison,
    ExternalVenueQuote,
    compute_cross_venue_snapshot,
    merge_external_venue_quotes,
)
from tinvest_signal_engine.domain.indicators import FiveMinuteBar
from tinvest_signal_engine.domain.indicators.cross_venue_arbitrage import (
    detect_post_clearing_us_catchup,
    detect_us_cash_open_convergence,
    detect_us_premarket_neo_lead_lag,
)
from tinvest_signal_engine.domain.intraday_checkpoints import evaluate_pre_us_checkpoint
from tinvest_signal_engine.domain.market_regime import (
    EquityRegime,
    FxContourRegime,
    MarketRegimeSnapshot,
    MoexSessionPhase,
)
from tinvest_signal_engine.domain.us_market_calendar import (
    is_us_market_early_close,
    is_us_market_holiday,
    is_us_premarket_quote_fresh,
    is_us_premarket_session_open,
    us_market_early_closes,
    us_market_holidays,
)
from tinvest_signal_engine.models import NormalizedEvent
from tinvest_signal_engine.services.cross_venue_context import CrossVenueContext
from tinvest_signal_engine.services.shadow_evaluator import (
    KEY_SHADOW_COOLDOWN_PREFIX,
    KEY_SHADOW_LIVE_EVENTS,
    _persist_shadow_triggers,
)


def _fresh_nvda_quote(**overrides: Any) -> ExternalVenueQuote:
    base: dict[str, Any] = {
        "venue": "NASDAQ",
        "symbol": "NASDAQ:NVDA",
        "asset_group": "us_equity",
        "local_tickers": ("NVDAperpA",),
        "label_ru": "NVIDIA (US)",
        "price": 140.0,
        "official_close": 141.83,
        "premarket_price": 140.0,  # -1.29%
        "postmarket_price": 140.86,
        "vwap": 141.76,
        "change_5m_pct": -0.65,
        "captured_at": "2026-12-22T10:29:30+00:00",
        "premarket_time": "2026-12-22T09:00:00+00:00",  # 04:00 EST
        "postmarket_time": "2026-12-21T21:00:00+00:00",  # prior day post
        "regular_time": "2026-12-21T14:30:00+00:00",  # prior day open
        "premarket_volume": 250_000.0,
        "premarket_change_pct": -1.29,
        "update_mode": "delayed_streaming_900",
    }
    base.update(overrides)
    return ExternalVenueQuote(**base)


def test_us_market_holidays_and_early_closes_2026_2027() -> None:
    assert us_market_holidays(2026) == frozenset(
        {
            date(2026, 1, 1),
            date(2026, 1, 19),
            date(2026, 2, 16),
            date(2026, 4, 3),  # Good Friday
            date(2026, 5, 25),
            date(2026, 6, 19),
            date(2026, 7, 3),  # July 4 observed
            date(2026, 9, 7),
            date(2026, 11, 26),
            date(2026, 12, 25),  # Christmas Day
        }
    )
    assert us_market_early_closes(2026) == frozenset(
        {
            date(2026, 11, 27),  # Black Friday
            date(2026, 12, 24),  # Christmas Eve (Thu)
        }
    )
    assert us_market_holidays(2027) == frozenset(
        {
            date(2027, 1, 1),
            date(2027, 1, 18),
            date(2027, 2, 15),
            date(2027, 3, 26),  # Good Friday
            date(2027, 5, 31),
            date(2027, 6, 18),  # Juneteenth observed
            date(2027, 7, 5),  # July 4 observed
            date(2027, 9, 6),
            date(2027, 11, 25),
            date(2027, 12, 24),  # Christmas observed (Fri)
        }
    )
    assert us_market_early_closes(2027) == frozenset({date(2027, 11, 26)})
    # NYSE Rule 7.2: Saturday Jan 1, 2022 does NOT close Friday Dec 31, 2021.
    assert date(2021, 12, 31) not in us_market_holidays(2021)
    assert is_us_market_holiday(date(2026, 12, 25)) is True
    assert is_us_market_early_close(date(2026, 12, 24)) is True


def test_christmas_2026_12_25_live_tv_payload_is_blocked() -> None:
    assert len(TV_AMERICA_COLUMNS) == 15
    # Exact payload structure observed on 2026-12-25 from scanner.tradingview.com/america/scan
    payload = {
        "data": [
            {
                "s": "NASDAQ:NVDA",
                "d": [
                    141.83,  # close (Dec 24 early close)
                    0.724,  # change
                    140.0,  # premarket_close (Dec 24 residual!)
                    140.86,  # postmarket_close (Dec 24 post close)
                    116821175,  # volume
                    141.759,  # VWAP
                    47.39,  # RSI
                    0.056,  # change|1
                    0.085,  # change|5
                    1798102800,  # premarket_time: 2026-12-24T09:00:00+00:00
                    1798135200,  # postmarket_time: 2026-12-24T18:00:00+00:00
                    1798122600,  # time: 2026-12-24T14:30:00+00:00
                    3103537,  # premarket_volume
                    -0.575,  # premarket_change
                    "delayed_streaming_900",  # update_mode
                ],
            }
        ]
    }
    quotes = _parse_tv_scan_rows(
        payload,
        meta_map=TV_AMERICA_META,
        include_ext_hours=True,
        captured_at="2026-12-25T08:00:15+00:00",
    )
    assert len(quotes) == 1
    q = quotes[0]
    assert q.premarket_time == "2026-12-24T09:00:00+00:00"
    assert q.postmarket_time == "2026-12-24T18:00:00+00:00"
    assert q.regular_time == "2026-12-24T14:30:00+00:00"
    assert q.premarket_volume == 3_103_537.0
    assert q.premarket_change_pct == -0.575
    assert q.update_mode == "delayed_streaming_900"

    moex_prices = {
        "NVDAperpA_SPBDMFUT": {"last": 140.65, "change_pct": -0.23, "change_5m_pct": 0.0}
    }
    # All 3 production incident timestamps on Friday 2026-12-25 (Christmas Day)
    for ts_iso in (
        "2026-12-25T08:00:18+00:00",
        "2026-12-25T09:10:38+00:00",
        "2026-12-25T10:25:07+00:00",
        "2026-12-25T12:47:07+00:00",
    ):
        ts = datetime.fromisoformat(ts_iso)
        q_now = ExternalVenueQuote(**{**q.to_dict(), "captured_at": ts_iso})  # type: ignore[arg-type]
        assert detect_us_premarket_neo_lead_lag((q_now,), moex_prices, now_utc=ts) == []

    # Also blocked in cash open convergence, post-clearing catchup, and 16:15 MSK pre-US checkpoint
    t_open = datetime(2026, 12, 25, 13, 40, tzinfo=UTC)
    comp = CrossVenueComparison(
        asset_group="us_equity",
        label_ru="NVIDIA (US)",
        venue="NASDAQ",
        external_symbol="NASDAQ:NVDA",
        local_ticker="NVDAperpA",
        external_price=140.86,
        local_price=138.0,
        basis_bps=-203.0,
        anchor_price=140.86,
        anchor_label="US Post",
        obi_top5=None,
        tape_buy_ratio_pct=None,
        funding_rate_bps=None,
        vwap=141.76,
        note_ru="",
    )
    assert detect_us_cash_open_convergence((q,), (comp,), now_utc=t_open) == []
    t_clr = datetime(2026, 12, 25, 16, 2, tzinfo=UTC)
    q_clr = ExternalVenueQuote(
        **{**q.to_dict(), "change_5m_pct": 0.9, "captured_at": t_clr.isoformat()}  # type: ignore[arg-type]
    )
    assert detect_post_clearing_us_catchup((q_clr,), moex_prices, now_utc=t_clr) == []
    snap = MarketRegimeSnapshot(
        captured_at=datetime(2026, 12, 25, 13, 15, tzinfo=UTC),
        session_phase=MoexSessionPhase.MAIN_ACTIVE,
        equity_regime=EquityRegime.RANGE,
        fx_contour_regime=FxContourRegime.FX_NEUTRAL,
        imoex_change_pct=0.05,
        rub_change_pct=0.05,
    )
    q_huge_pm = ExternalVenueQuote(
        **{**q.to_dict(), "premarket_price": 135.0, "captured_at": snap.captured_at.isoformat()}  # type: ignore[arg-type]
    )
    assert evaluate_pre_us_checkpoint(snap, external_quotes=(q_huge_pm,), today_date_iso="2026-12-25") is None

    # Early-close day 2026-12-24: premarket/regular before 13:00 ET is open, post after 17:00 ET is closed
    assert classify_us_equity_session(datetime(2026, 12, 24, 17, 55, tzinfo=UTC)) == "regular"
    assert classify_us_equity_session(datetime(2026, 12, 24, 18, 5, tzinfo=UTC)) == "post"
    assert classify_us_equity_session(datetime(2026, 12, 24, 22, 5, tzinfo=UTC)) == "closed"
    assert classify_us_equity_session(datetime(2026, 12, 25, 10, 0, tzinfo=UTC)) == "closed"


def test_premarket_dst_window_and_staleness_guards() -> None:
    moex_prices = {"NVDAperpA_SPBDMFUT": {"last": 141.5, "change_pct": -0.23}}

    # Winter EST: 11:30 MSK (08:30 UTC) = 03:30 EST -> US premarket NOT open yet!
    t_winter_preopen = datetime(2026, 12, 22, 8, 30, tzinfo=UTC)
    assert is_us_premarket_session_open(t_winter_preopen) is False
    q_preopen = _fresh_nvda_quote(captured_at=t_winter_preopen.isoformat())
    assert detect_us_premarket_neo_lead_lag((q_preopen,), moex_prices, now_utc=t_winter_preopen) == []

    # Winter EST: 12:05 MSK (09:05 UTC) = 04:05 EST -> open!
    t_winter_open = datetime(2026, 12, 22, 9, 5, tzinfo=UTC)
    assert is_us_premarket_session_open(t_winter_open) is True
    q_open = _fresh_nvda_quote(captured_at=t_winter_open.isoformat())
    assert len(detect_us_premarket_neo_lead_lag((q_open,), moex_prices, now_utc=t_winter_open)) == 1

    # Summer EDT: 11:05 MSK (08:05 UTC) = 04:05 EDT -> open!
    t_summer_open = datetime(2026, 7, 7, 8, 5, tzinfo=UTC)
    assert is_us_premarket_session_open(t_summer_open) is True

    # Active weekday premarket (2026-12-22 10:30 UTC = 05:30 EST) staleness checks
    t_active = datetime(2026, 12, 22, 10, 30, tzinfo=UTC)
    assert is_us_premarket_quote_fresh(_fresh_nvda_quote(), t_active) is True
    # Missing premarket_time -> fail closed
    assert is_us_premarket_quote_fresh(_fresh_nvda_quote(premarket_time=""), t_active) is False
    # Prior NY date premarket_time -> rejected
    assert (
        is_us_premarket_quote_fresh(
            _fresh_nvda_quote(premarket_time="2026-12-21T09:00:00+00:00"), t_active
        )
        is False
    )
    # premarket_time <= regular_time -> rejected (regular session newer than premarket)
    assert (
        is_us_premarket_quote_fresh(
            _fresh_nvda_quote(
                premarket_time="2026-12-22T09:00:00+00:00",
                regular_time="2026-12-22T14:30:00+00:00",
            ),
            t_active,
        )
        is False
    )
    # premarket_time <= postmarket_time -> rejected
    assert (
        is_us_premarket_quote_fresh(
            _fresh_nvda_quote(postmarket_time="2026-12-22T09:05:00+00:00"), t_active
        )
        is False
    )
    # Zero premarket volume -> rejected
    assert is_us_premarket_quote_fresh(_fresh_nvda_quote(premarket_volume=0.0), t_active) is False
    # Stale local poll (captured_at > 600s ago) -> rejected
    assert (
        is_us_premarket_quote_fresh(
            _fresh_nvda_quote(captured_at="2026-12-22T10:15:00+00:00"), t_active
        )
        is False
    )
    # Older than 6h session start -> rejected
    assert (
        is_us_premarket_quote_fresh(
            _fresh_nvda_quote(premarket_time="2026-12-22T04:00:00+00:00"), t_active
        )
        is False
    )

    # Snapshot fallback skips stale premarket_price when regular_time is newer and no postmarket_price
    q_stale_pre = _fresh_nvda_quote(
        postmarket_price=None,
        premarket_price=140.0,
        official_close=141.83,
        premarket_time="2026-12-24T09:00:00+00:00",
        regular_time="2026-12-24T14:30:00+00:00",
    )
    snap = compute_cross_venue_snapshot((q_stale_pre,), moex_prices)
    assert snap.comparisons[0].anchor_label == "US Close"
    assert snap.comparisons[0].anchor_price == 141.83

    # Legacy JSON without new fields deserializes cleanly, and merge preserves slow fields
    legacy_dict = q_stale_pre.to_dict()
    for k in (
        "premarket_time",
        "postmarket_time",
        "regular_time",
        "premarket_volume",
        "premarket_change_pct",
        "update_mode",
    ):
        legacy_dict.pop(k, None)
    restored = ExternalVenueQuote.from_dict(legacy_dict)
    assert restored.premarket_time == ""
    assert restored.premarket_volume is None
    merged = merge_external_venue_quotes((q_stale_pre,), (restored,))
    assert merged[0].premarket_time == "2026-12-24T09:00:00+00:00"
    assert merged[0].premarket_volume == 250_000.0


def test_frozen_reference_dedup_detector_shadow_and_backtest() -> None:
    # 1. SignalDetector: blocks repeat past 3600s cooldown on identical anchor_price, allows after change or next day
    cur_quote: list[ExternalVenueQuote] = []

    def _provider(now_utc: datetime, *, weekend: bool = False) -> CrossVenueContext:
        del now_utc, weekend
        return CrossVenueContext(
            quotes=tuple(cur_quote),
            basis_stats={},
            moex_prices={"NVDAPERPA_SPBDMFUT": {"last": 141.5, "change_pct": -0.23}},
        )

    cfg = DetectorSettings()
    det = SignalDetector(cfg, cross_venue_context_provider=_provider)
    st = det.instrument_states["NVDAperpA_SPBDMFUT"]

    def _emit_at(ts: datetime, pm_px: float, pm_time: str, reg_time: str) -> Any:
        cur_quote.clear()
        cur_quote.append(
            _fresh_nvda_quote(
                price=pm_px,
                premarket_price=pm_px,
                premarket_time=pm_time,
                regular_time=reg_time,
                captured_at=ts.isoformat(),
            )
        )
        st.five_minute_bars.append(
            FiveMinuteBar(ts, 141.4, 141.6, 141.3, 141.5, 100.0, 1_500_000.0, 20.0, 30)
        )
        ev = NormalizedEvent(
            event_id=f"ev-{ts.isoformat()}",
            event_type="trade",
            source_time=ts,
            received_at=ts,
            instrument_id="NVDAperpA_SPBDMFUT",
            figi="FIGI-NVDA",
            uid="uid-nvda",
            ticker="NVDAperpA",
            class_code="SPBDMFUT",
            alias="nvda",
            lot=1,
            payload={},
        )
        return det._candidate_cross_venue_arbitrage(ev, st, cfg, source_event_type="trade")  # noqa: SLF001

    t1 = datetime(2026, 12, 22, 9, 30, tzinfo=UTC)  # 04:30 EST
    t2 = t1 + timedelta(minutes=70)  # past 3600s cooldown, same frozen 140.0
    t3 = t2 + timedelta(minutes=70)  # past 3600s cooldown, anchor moved to 139.5
    t4 = datetime(2026, 12, 23, 9, 30, tzinfo=UTC)  # next NY day, same 139.5

    assert _emit_at(t1, 140.0, "2026-12-22T09:00:00+00:00", "2026-12-21T14:30:00+00:00") is not None
    assert _emit_at(t2, 140.0, "2026-12-22T09:00:00+00:00", "2026-12-21T14:30:00+00:00") is None
    assert _emit_at(t3, 139.5, "2026-12-22T09:00:00+00:00", "2026-12-21T14:30:00+00:00") is not None
    assert _emit_at(t4, 139.5, "2026-12-23T09:00:00+00:00", "2026-12-22T14:30:00+00:00") is not None

    # 2. shadow_evaluator._persist_shadow_triggers: blocks frozen anchor even after Redis cooldown expires
    class _MemRedis:
        def __init__(self) -> None:
            self.kv: dict[str, str] = {}
            self.lists: dict[str, list[str]] = {}

        def get(self, key: str) -> str | None:
            return self.kv.get(key)

        def set(self, key: str, value: str, ex: int | None = None, *, nx: bool = False) -> bool:
            del ex
            if nx and key in self.kv:
                return False
            self.kv[key] = value
            return True

        def pipeline(self) -> Any:
            return _MemPipe(self)

    class _MemPipe:
        def __init__(self, p: _MemRedis) -> None:
            self._p = p
            self._ops: list[tuple[str, tuple[Any, ...]]] = []

        def lpush(self, key: str, value: str) -> None:
            self._ops.append(("lpush", (key, value)))

        def ltrim(self, key: str, start: int, end: int) -> None:
            self._ops.append(("ltrim", (key, start, end)))

        def expire(self, key: str, ttl: int) -> None:
            del key, ttl

        def execute(self) -> None:
            for op, args in self._ops:
                if op == "lpush":
                    self._p.lists.setdefault(args[0], []).insert(0, args[1])
                elif op == "ltrim":
                    self._p.lists[args[0]] = self._p.lists.get(args[0], [])[args[1] : args[2] + 1]

    rc = _MemRedis()
    trig = {
        "at": t1.isoformat(),
        "signal_type": "us_premarket_neo_lead_lag_short",
        "ticker": "NVDAperpA",
        "entry_price": 141.5,
        "detail": "frozen",
        "external_symbol": "NASDAQ:NVDA",
        "anchor_price": 140.0,
    }
    assert _persist_shadow_triggers(rc, [dict(trig)], policy_state={}, manual_overrides={}) == 1
    # Simulate cooldown expiry (> 3600s) with same frozen anchor_price
    rc.kv.pop(f"{KEY_SHADOW_COOLDOWN_PREFIX}us_premarket_neo_lead_lag_short:NVDAperpA", None)
    assert _persist_shadow_triggers(rc, [{**trig, "at": t2.isoformat()}], policy_state={}, manual_overrides={}) == 0
    # Changed anchor_price fires again
    assert (
        _persist_shadow_triggers(
            rc,
            [{**trig, "at": t3.isoformat(), "anchor_price": 139.5}],
            policy_state={},
            manual_overrides={},
        )
        == 1
    )
    assert len(json.loads(json.dumps(rc.lists[KEY_SHADOW_LIVE_EVENTS]))) == 2

    # 3. Backtest: frozen premarket price emits once even past 3600s cooldown, and 2026-12-25 emits 0 times
    prev_reg = datetime(2026, 12, 21, 21, 0, tzinfo=UTC)
    nvda_bars = [
        HistoricalBar(available_at=prev_reg, close=141.83, session="regular"),
        HistoricalBar(available_at=datetime(2026, 12, 22, 9, 30, tzinfo=UTC), close=140.0, session="pre"),
    ]
    local_bars = {
        "NVDAPERPA_SPBDMFUT": [
            HistoricalBar(available_at=datetime(2026, 12, 22, 9, 0, tzinfo=UTC), close=141.83),
            HistoricalBar(available_at=datetime(2026, 12, 22, 9, 30, tzinfo=UTC), close=141.5),
            HistoricalBar(available_at=datetime(2026, 12, 22, 10, 40, tzinfo=UTC), close=141.4),
            HistoricalBar(available_at=datetime(2026, 12, 25, 8, 0, tzinfo=UTC), close=140.65),
            HistoricalBar(available_at=datetime(2026, 12, 25, 9, 10, tzinfo=UTC), close=140.56),
        ]
    }
    specs = {
        "NVDA": ExternalSeriesSpec(
            symbol="NASDAQ:NVDA",
            venue="NASDAQ",
            asset_group="us_equity",
            label_ru="NVIDIA (US)",
            local_tickers=("NVDAperpA",),
            kind="us_equity",
        )
    }
    bt = run_cross_venue_backtest(
        local_bars=local_bars,
        external_bars={"NVDA": nvda_bars},
        external_specs=specs,
        start_utc=datetime(2026, 12, 22, 9, 30, tzinfo=UTC),
        end_utc=datetime(2026, 12, 25, 10, 30, tzinfo=UTC),
        step_minutes=70,
        cooldown_seconds=3600,
    )
    pm_trigs = [tr for tr in bt.triggers if tr.signal_type == "us_premarket_neo_lead_lag_short"]
    assert len(pm_trigs) == 1
    assert pm_trigs[0].at == datetime(2026, 12, 22, 9, 30, tzinfo=UTC)
