"""Tests for global venues OI/ΔOI, session-aware economic centers, and Copilot wiring."""

from __future__ import annotations

from datetime import UTC, datetime
from unittest.mock import MagicMock

from tinvest_signal_engine.adapters.gemini_trader import GeminiTraderCopilotAdapter
from tinvest_signal_engine.adapters.redis_global_venues import (
    KEY_GLOBAL_OI_BASELINE,
    RedisGlobalVenueStore,
)
from tinvest_signal_engine.adapters.tradingview_scanner_adapter import (
    TV_GLOBAL_META,
    _parse_tv_scan_rows,
)
from tinvest_signal_engine.domain.global_venues import (
    ExternalOrderbookSummary,
    ExternalTapeSummary,
    ExternalVenueQuote,
    format_external_venues_badge_ru,
    format_global_venue_context_for_copilot,
    resolve_active_global_center_ru,
)
from tinvest_signal_engine.domain.trader_copilot import (
    MarketContextSnapshot,
    TraderDeskQuery,
)
from tinvest_signal_engine.services.global_venues_service import _apply_oi_deltas


def test_resolve_active_global_center_ru_by_moscow_hour() -> None:
    # 08:30 MSK = 05:30 UTC -> ASIA
    code_a, lbl_a, prio_a = resolve_active_global_center_ru(
        datetime(2026, 12, 30, 5, 30, tzinfo=UTC)
    )
    assert code_a == "ASIA"
    assert "SHFE" in lbl_a and "TOCOM" in lbl_a
    assert prio_a[0] == "SHFE"
    assert prio_a[1] == "TOCOM"

    # 12:00 MSK = 09:00 UTC -> EUROPE
    code_e, lbl_e, prio_e = resolve_active_global_center_ru(
        datetime(2026, 12, 30, 9, 0, tzinfo=UTC)
    )
    assert code_e == "EUROPE"
    assert "ICE" in lbl_e and "LME" in lbl_e
    assert prio_e[0] == "ICEEUR"

    # 17:00 MSK = 14:00 UTC -> US
    code_u, lbl_u, prio_u = resolve_active_global_center_ru(
        datetime(2026, 12, 30, 14, 0, tzinfo=UTC)
    )
    assert code_u == "US"
    assert "COMEX" in lbl_u and "NYMEX" in lbl_u
    assert prio_u[0] == "COMEX"


def test_parse_tv_scan_rows_extracts_oi_and_relative_volume() -> None:
    payload = {
        "data": [
            {
                "s": "SHFE:AU1!",
                "d": [764.14, -1.53, 196040, 766.87, 45.2, 0.1, -0.2, 142202, 0.83],
            },
            {
                "s": "TOCOM:TGD1!",
                "d": [18992.0, 0.45, 7681, 18950.0, 52.0, 0.05, 0.12, 2246, 1.35],
            },
            {
                "s": "ICEEUR:BRN1!",
                "d": [86.46, -0.83, 12683, 86.48, 48.0, -0.02, -0.1, 548423, 1.12],
            },
            {
                "s": "COMEX:GC1!",
                "d": [3574.7, 0.29, 17021, 3563.9, 55.1, 0.03, 0.08, 264675, 0.18],
            },
        ]
    }
    rows = _parse_tv_scan_rows(
        payload,
        meta_map=TV_GLOBAL_META,
        include_ext_hours=False,
        captured_at="2026-12-30T05:30:00+00:00",
    )
    by_sym = {q.symbol: q for q in rows}
    assert by_sym["SHFE:AU1!"].open_interest_contracts == 142202
    assert by_sym["SHFE:AU1!"].relative_volume_10d == 0.83
    assert by_sym["TOCOM:TGD1!"].venue == "TOCOM"
    assert by_sym["TOCOM:TGD1!"].open_interest_contracts == 2246
    assert by_sym["ICEEUR:BRN1!"].open_interest_contracts == 548423
    assert by_sym["COMEX:GC1!"].open_interest_contracts == 264675


def _gold_quotes() -> tuple[ExternalVenueQuote, ...]:
    return (
        ExternalVenueQuote(
            venue="COMEX",
            symbol="COMEX:GC1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото COMEX",
            price=3574.7,
            change_pct=0.29,
            volume_24h=17021,
            open_interest_contracts=264675,
            open_interest_delta=1500,
        ),
        ExternalVenueQuote(
            venue="SHFE",
            symbol="SHFE:AU1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото SHFE",
            price=764.14,
            change_pct=-1.53,
            volume_24h=196040,
            open_interest_contracts=142202,
            open_interest_delta=-2400,
            relative_volume_10d=0.83,
        ),
        ExternalVenueQuote(
            venue="TOCOM",
            symbol="TOCOM:TGD1!",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото TOCOM",
            price=18992.0,
            change_pct=-0.80,
            volume_24h=7681,
            open_interest_contracts=2246,
            open_interest_delta=120,
        ),
        ExternalVenueQuote(
            venue="OKX",
            symbol="XAU-USDT-SWAP",
            asset_group="metals",
            local_tickers=("GD", "PLZL"),
            label_ru="Золото perp OKX",
            price=3566.0,
            change_pct=-0.35,
            funding_rate_bps=2.5,
            open_interest_usd=152_167_861.0,
            orderbook=ExternalOrderbookSummary(3565.9, 3566.1, 0.56, 100000, 80000, 0.11, 200000, 180000, 0.05),
            tape=ExternalTapeSummary(40, 90000, 35000, 55000, 72.0, 15000, 60.0),
        ),
    )


def test_session_aware_external_venues_badge_and_copilot_context() -> None:
    quotes = _gold_quotes()
    asia_ts = datetime(2026, 12, 30, 5, 30, tzinfo=UTC)  # 08:30 MSK
    us_ts = datetime(2026, 12, 30, 14, 0, tzinfo=UTC)  # 17:00 MSK

    asia_badge = format_external_venues_badge_ru("GDH7", quotes, now_utc=asia_ts)
    assert asia_badge.index("SHFE AU1!") < asia_badge.index("TOCOM TGD1!") < asia_badge.index("OKX XAU")
    assert "OI 142.2k (Δ-2.4k)" in asia_badge
    assert "покупки 72%" in asia_badge

    us_badge = format_external_venues_badge_ru("GDH7", quotes, now_utc=us_ts)
    assert us_badge.index("COMEX GC1!") < us_badge.index("OKX XAU")
    assert "OI 264.7k (Δ+1.5k)" in us_badge

    copilot_ctx = format_global_venue_context_for_copilot(
        quotes,
        {"GDH7_SPBFUT": {"last": 3600.0, "change_pct": -0.5}},
        ticker="GDH7",
        now_utc=asia_ts,
    )
    assert "Ведущий мировой центр сейчас: Азия (Китай SHFE · Япония TOCOM/OSE · 24/7 OKX)" in copilot_ctx
    assert "OI на MOEX вторичен" in copilot_ctx
    assert "SHFE:AU1!" in copilot_ctx
    assert "TOCOM:TGD1!" in copilot_ctx
    assert "XAU-USDT-SWAP" in copilot_ctx
    assert "дельта=$+55.0k" in copilot_ctx
    assert "OI 142.2k (Δ-2.4k)" in copilot_ctx


def test_apply_oi_deltas_tracks_daily_baseline() -> None:
    store_mem: dict[str, str] = {}

    class _FakeRedis:
        def get(self, k: str) -> bytes | None:
            v = store_mem.get(k)
            return v.encode("utf-8") if v is not None else None

        def set(self, k: str, v: str, ex: int | None = None) -> None:
            del ex
            store_mem[k] = v

    store = RedisGlobalVenueStore(_FakeRedis())
    now = datetime(2026, 12, 30, 5, 30, tzinfo=UTC)
    q0 = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="SHFE AU",
        price=764.0,
        open_interest_contracts=140000.0,
    )
    first = _apply_oi_deltas((q0,), store, now_utc=now)
    assert first[0].open_interest_delta == 0.0
    assert KEY_GLOBAL_OI_BASELINE in store_mem

    q1 = ExternalVenueQuote(
        venue="SHFE",
        symbol="SHFE:AU1!",
        asset_group="metals",
        local_tickers=("GD",),
        label_ru="SHFE AU",
        price=765.0,
        open_interest_contracts=142500.0,
    )
    second = _apply_oi_deltas((q1,), store, now_utc=now)
    assert second[0].open_interest_delta == 2500.0


def test_gemini_trader_includes_global_venues_summary_in_prompt() -> None:
    captured_payloads: list[dict] = []

    class _FakeResp:
        status_code = 200

        def json(self) -> dict:
            return {
                "candidates": [
                    {
                        "content": {
                            "parts": [
                                {
                                    "text": '{"direct_answer":"SHFE OI 142.2k","market_stance":"NEUTRAL","thesis_title":"Золото","microstructure_analysis":"","news_drivers_analysis":"","key_levels":[],"actionable_setup":"","risk_factors":[],"news_catalysts":[]}'
                                }
                            ]
                        }
                    }
                ]
            }

    fake_client = MagicMock()

    def _post(url, json=None, **_kwargs):
        del url
        captured_payloads.append(json or {})
        return _FakeResp()

    fake_client.post.side_effect = _post
    adapter = GeminiTraderCopilotAdapter(api_key="test", client=fake_client)
    ctx = MarketContextSnapshot(
        ticker="GDH7",
        last_price=3570.0,
        global_venues_summary="Ведущий мировой центр сейчас: Азия (Китай SHFE)\n• SHFE SHFE:AU1!=764.1 OI 142.2k",
    )
    adapter.consult_trader(
        TraderDeskQuery(query_text="какой сейчас открытый интерес и дельта по золоту?", ticker="GDH7"),
        market_context=ctx,
    )
    assert captured_payloads
    prompt_str = str(captured_payloads[0])
    assert "МИРОВЫЕ ПЛОЩАДКИ (OI / ΔOI / ПОТОК ПО ТЕКУЩЕМУ ЦЕНТРУ)" in prompt_str
    assert "SHFE:AU1!=764.1 OI 142.2k" in prompt_str
    assert "Азия (Китай SHFE, Япония TOCOM/OSE, 24/7 OKX XAU/XAG)" in prompt_str
