"""Unit tests for Batch 70 (Stages 287-290): parity front-month, unified lookups, MOEX names & rollover pairs."""

from __future__ import annotations

from datetime import datetime, timezone

from tinvest_signal_engine.adapters.visual_cards import render_watchlist_board_png
from tinvest_signal_engine.domain.chart_models import (
    build_parity_chart_data,
    resolve_ticker_name_ru,
)
from tinvest_signal_engine.domain.indicators.moex_relative_value import (
    CROSS_ASSET_CATCHUP_PAIRS,
    ENERGY_FX_EXPORTER_PAIRS,
)
from tinvest_signal_engine.domain.key_levels import compute_global_moex_parity
from tinvest_signal_engine.domain.market_regime import GlobalQuote
from tinvest_signal_engine.domain.trader_notes import _lookup_note_quote


def _sample_quotes() -> list[GlobalQuote]:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    return [
        GlobalQuote(symbol="GC=F", label_ru="Золото", price=2650.0, change_pct=1.2, captured_at=now),
        GlobalQuote(symbol="SI=F", label_ru="Серебро", price=30.5, change_pct=0.8, captured_at=now),
        GlobalQuote(symbol="PL=F", label_ru="Платина", price=950.0, change_pct=0.3, captured_at=now),
        GlobalQuote(symbol="PA=F", label_ru="Палладий", price=920.0, change_pct=-0.2, captured_at=now),
        GlobalQuote(symbol="BZ=F", label_ru="Brent", price=90.5, change_pct=1.5, captured_at=now),
        GlobalQuote(symbol="NG=F", label_ru="Газ HH", price=3.55, change_pct=2.0, captured_at=now),
    ]


def _sample_moex_prices() -> dict[str, dict[str, float]]:
    return {
        "GDH7_SPBFUT": {"last": 3747.15, "change_pct": 0.5, "change_5m_pct": 0.1},
        "SVH7_SPBFUT": {"last": 44.045, "change_pct": 0.2, "change_5m_pct": 0.0},
        "PTH7_SPBFUT": {"last": 1347.05, "change_pct": 0.1, "change_5m_pct": 0.0},
        "PDH7_SPBFUT": {"last": 945.875, "change_pct": -0.1, "change_5m_pct": 0.0},
        "BMF7_SPBFUT": {"last": 90.52, "change_pct": 0.15, "change_5m_pct": 0.0},
        "BMG7_SPBFUT": {"last": 89.10, "change_pct": 0.10, "change_5m_pct": 0.0},
        "NGF7_SPBFUT": {"last": 3.1395, "change_pct": -0.22, "change_5m_pct": 0.0},
        "NGZ6_SPBFUT": {"last": 3.571, "change_pct": -0.46, "change_5m_pct": 0.0},
        "SIH7_SPBFUT": {"last": 85031.0, "change_pct": 0.4, "change_5m_pct": 0.0},
        "YDEX_TQBR": {"last": 3169.0, "change_pct": 1.1, "change_5m_pct": 0.2},
        "SBER_TQBR": {"last": 270.39, "change_pct": 0.7, "change_5m_pct": 0.1},
    }


def test_compute_global_moex_parity_resolves_brent_and_front_ng() -> None:
    rows = {r.label_ru: r for r in compute_global_moex_parity(_sample_quotes(), _sample_moex_prices())}
    assert rows["Brent"].moex_ticker == "BMF7"
    assert rows["Brent"].moex_price == 90.52
    assert rows["Brent"].lag_bps == 135.0
    assert rows["Газ HH"].moex_ticker == "NGZ6"
    assert rows["Газ HH"].moex_price == 3.571
    assert rows["Газ HH"].lag_bps == 246.0


def test_compute_global_moex_parity_expired_mock_fallback() -> None:
    now = datetime(2026, 12, 19, 12, 0, tzinfo=timezone.utc)
    quotes = [GlobalQuote(symbol="GC=F", label_ru="Золото", price=2650.0, change_pct=1.0, captured_at=now)]
    prices = {"GDZ6_SPBFUT": {"last": 2640.0, "change_pct": 0.4}}
    rows = compute_global_moex_parity(quotes, prices)
    assert len(rows) == 1
    assert rows[0].moex_ticker == "GDZ6"
    assert rows[0].moex_price == 2640.0


def test_build_parity_chart_data_picks_bmf7_and_ngz6() -> None:
    data = build_parity_chart_data(_sample_quotes(), _sample_moex_prices())
    assert data is not None
    by_label = {item.label_ru: item for item in data.items}
    assert by_label["Нефть Brent"].moex_ticker == "BMF7"
    assert by_label["Природный газ"].moex_ticker == "NGZ6"
    assert round(by_label["Природный газ"].moex_pct, 2) == -0.46


def test_watchlist_png_and_note_quote_resolve_aliases() -> None:
    prices = _sample_moex_prices()
    levels = {"BMF7_SPBFUT": {"pdh": 90.0, "pdl": 88.0}}
    png = render_watchlist_board_png(
        ["SBER", "BR", "GOLD", "Si", "NG", "YNDX"],
        moex_prices=prices,
        moex_levels=levels,
        updated_label="12:00 МСК",
    )
    assert png[:8] == b"\x89PNG\r\n\x1a\n"
    assert len(png) > 10_000

    assert _lookup_note_quote("BR нефть вверх", prices) == (90.52, 0.15)
    assert _lookup_note_quote("GOLD жду пробой", prices) == (3747.15, 0.5)
    assert _lookup_note_quote("Si лонг", prices) == (85031.0, 0.4)
    assert _lookup_note_quote("NG шорт", prices) == (3.571, -0.46)
    assert _lookup_note_quote("YNDX идея", prices) == (3169.0, 1.1)


def test_resolve_ticker_name_ru_covers_live_roots_and_aliases() -> None:
    expected = {
        "EUH7_SPBFUT": "Евро / Рубль",
        "RIH7_SPBFUT": "Индекс РТС",
        "NAH7_SPBFUT": "Индекс Nasdaq 100",
        "W4Z6_SPBFUT": "Пшеница (индекс СРТ)",
        "IMOEXF": "Индекс Мосбиржи (вечный)",
        "USDRUBF": "Доллар / Рубль (вечный)",
        "CNYRUBF": "Юань / Рубль (вечный)",
        "EURRUBF": "Евро / Рубль (вечный)",
        "GLDRUBF": "Золото / Рубль (вечный)",
        "YNDX": "Яндекс",
        "GOLD": "Фьючерс на золото",
    }
    for tkr, want in expected.items():
        assert resolve_ticker_name_ru(tkr) == want


def test_moex_relative_value_includes_jan_2027_rollover_pairs() -> None:
    for pair in (
        ("BMG7_SPBFUT", "LKOH_TQBR"),
        ("BMG7_SPBFUT", "ROSN_TQBR"),
        ("BMG7_SPBFUT", "TATN_TQBR"),
        ("NGF7_SPBFUT", "GAZP_TQBR"),
    ):
        assert pair in CROSS_ASSET_CATCHUP_PAIRS
    for pair in (
        ("BMG7_SPBFUT", "LKOH_TQBR"),
        ("BMG7_SPBFUT", "ROSN_TQBR"),
        ("BMG7_SPBFUT", "TATN_TQBR"),
        ("NGF7_SPBFUT", "NVTK_TQBR"),
    ):
        assert pair in ENERGY_FX_EXPORTER_PAIRS
