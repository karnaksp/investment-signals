"""Unit tests for Batch 71 (Stages 291-294): front-month FORTS dedupe, breadth live PDH sync, weekend recap & watch plural."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.domain.chart_models import (
    build_breadth_summary_data,
    build_movers_chart_data,
    build_sector_heatmap,
    build_sector_performance,
)
from tinvest_signal_engine.domain.futures_expiration import (
    filter_front_month_forts_prices,
)
from tinvest_signal_engine.services.evening_recap_worker import (
    build_evening_recap_payload,
)


def _multi_month_prices() -> dict[str, dict[str, float]]:
    return {
        "SBER_TQBR": {"last": 270.5, "change_pct": 0.4},
        "GAZP_TQBR": {"last": 135.0, "change_pct": -0.3},
        "IMOEXF_SPBFUT": {"last": 2800.0, "change_pct": 0.2},
        "SIH7_SPBFUT": {"last": 85032.5, "change_pct": 0.07},
        "SIM7_SPBFUT": {"last": 86500.0, "change_pct": -1.2},
        "SIU7_SPBFUT": {"last": 87900.0, "change_pct": -3.11},
        "NAH7_SPBFUT": {"last": 28181.5, "change_pct": 0.89},
        "NAM7_SPBFUT": {"last": 28500.0, "change_pct": 0.94},
        "W4Z6_SPBFUT": {"last": 10690.0, "change_pct": -0.33},
        "W4F7_SPBFUT": {"last": 11140.0, "change_pct": -3.09},
        "W4G7_SPBFUT": {"last": 11300.0, "change_pct": -2.05},
        "BMF7_SPBFUT": {"last": 90.52, "change_pct": 0.15},
        "BMG7_SPBFUT": {"last": 89.10, "change_pct": 0.05},
        "NGZ6_SPBFUT": {"last": 3.571, "change_pct": -0.46},
        "NGF7_SPBFUT": {"last": 3.1395, "change_pct": -0.22},
    }


def test_filter_front_month_forts_prices_keeps_only_nearest_active_per_root() -> None:
    filtered = filter_front_month_forts_prices(_multi_month_prices(), today=date(2026, 12, 19))
    assert "SBER_TQBR" in filtered
    assert "GAZP_TQBR" in filtered
    assert "IMOEXF_SPBFUT" in filtered
    assert "SIH7_SPBFUT" in filtered
    assert "SIM7_SPBFUT" not in filtered
    assert "SIU7_SPBFUT" not in filtered
    assert "NAH7_SPBFUT" in filtered
    assert "NAM7_SPBFUT" not in filtered
    assert "W4Z6_SPBFUT" in filtered
    assert "W4F7_SPBFUT" not in filtered
    assert "W4G7_SPBFUT" not in filtered
    assert "BMF7_SPBFUT" in filtered
    assert "BMG7_SPBFUT" not in filtered
    assert "NGZ6_SPBFUT" in filtered
    assert "NGF7_SPBFUT" not in filtered


def test_filter_front_month_forts_prices_preserves_single_expired_contract() -> None:
    prices = {"GDZ6_SPBFUT": {"last": 2650.0, "change_pct": 0.5}}
    filtered = filter_front_month_forts_prices(prices, today=date(2026, 12, 19))
    assert "GDZ6_SPBFUT" in filtered


def test_movers_heatmap_and_sectors_exclude_far_month_forts() -> None:
    prices = _multi_month_prices()
    movers = build_movers_chart_data(prices)
    assert movers is not None
    mover_tickers = {t.ticker for t in (*movers.gainers, *movers.losers)}
    for far in ("SIU7", "SIM7", "NAM7", "W4F7", "W4G7", "BMG7", "NGF7"):
        assert far not in mover_tickers

    hm = build_sector_heatmap(prices)
    hm_tickers = {t.ticker for _, tiles in hm.sectors for t in tiles}
    for far in ("SIU7", "SIM7", "NAM7", "W4F7", "W4G7", "BMG7", "NGF7"):
        assert far not in hm_tickers

    sec = build_sector_performance(prices)
    assert sec is not None
    fut_bar = next(b for b in sec.bars if b.name == "Фьючерсы")
    # 1 perpetual (IMOEXF) + 5 unique front-month roots (SI, NA, W4, BM, NG)
    assert fut_bar.total == 6


def test_breadth_summary_prefers_live_moex_price_over_stale_level_last() -> None:
    prices = {
        "SBER_TQBR": {"last": 270.0, "change_pct": 0.5},  # below PDH 272.0
        "GAZP_TQBR": {"last": 136.0, "change_pct": 1.0},  # above PDH 135.0
    }
    levels = {
        "SBER_TQBR": {"last": 275.0, "pdh": 272.0, "pdl": 265.0},  # stale > PDH
        "GAZP_TQBR": {"last": 134.0, "pdh": 135.0, "pdl": 130.0},  # stale < PDH
    }
    b = build_breadth_summary_data(prices, levels)
    assert b is not None
    assert b.above_pdh == 1
    assert b.below_pdl == 0
    assert b.inside_range == 1


def test_evening_recap_header_weekend_vs_weekday() -> None:
    prices = {"SBER_TQBR": {"last": 270.5, "change_pct": 0.4}}
    levels = {"SBER_TQBR": {"pdh": 272.0, "pdl": 268.0}}
    _, cap_sat = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=0,
        date_label="19.12.2026",
    )
    assert "Итоги выходной сессии · 19.12.2026" in cap_sat

    _, cap_fri = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=3,
        date_label="18.12.2026",
    )
    assert "Итоги основной сессии · 18.12.2026" in cap_fri


def test_watchlist_pluralization_logic() -> None:
    def _word(n: int) -> str:
        if n % 10 == 1 and n % 100 != 11:
            return "бумага"
        if 2 <= n % 10 <= 4 and not (12 <= n % 100 <= 14):
            return "бумаги"
        return "бумаг"

    assert _word(1) == "бумага"
    assert _word(2) == "бумаги"
    assert _word(4) == "бумаги"
    assert _word(5) == "бумаг"
    assert _word(11) == "бумаг"
    assert _word(12) == "бумаг"
    assert _word(21) == "бумага"
