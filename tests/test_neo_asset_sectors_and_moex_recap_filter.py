"""Tests for neo-asset/crypto sector classification and MOEX session filtering."""

from __future__ import annotations

from datetime import UTC, datetime

from tinvest_signal_engine.domain.chart_models import (
    build_breadth_summary_data,
    build_movers_chart_data,
    build_sector_heatmap,
    build_sector_performance,
    format_movers_command_html,
    format_sector_detail_html,
    is_crypto_instrument,
    is_neo_or_crypto_instrument,
    resolve_ticker_industry_ru,
    resolve_ticker_name_ru,
)
from tinvest_signal_engine.domain.portfolio_stress import SECTOR_BETA_MAP
from tinvest_signal_engine.domain.pretrade_checklist import _classify_position_sector
from tinvest_signal_engine.services.evening_recap_worker import (
    _truncate_headline_words,
    build_evening_recap_payload,
)

EXPECTED_INDUSTRIES: dict[str, str] = {
    "ANTPERPA": "ИИ и технологии",
    "NBISPERPA": "ИИ и технологии",
    "NVDAPERPA": "Полупроводники и ИИ",
    "AMDPERPA": "Полупроводники и ИИ",
    "INTCPERPA": "Полупроводники и ИИ",
    "MUPERPA": "Полупроводники и ИИ",
    "AAPLPERPA": "Бигтех США",
    "AMZNPERPA": "Бигтех США",
    "GOOGLPERPA": "Бигтех США",
    "NFLXPERPA": "Бигтех США",
    "TSLAPERPA": "Электромобили и ИИ",
    "COINPERPA": "Финтех и крипто США",
    "MSTRPERPA": "Финтех и крипто США",
    "HOODPERPA": "Финтех и крипто США",
    "BTCUSDPERPA": "Криптовалюта",
    "ETHUSDPERPA": "Криптовалюта",
    "SOLUSDPERPA": "Криптовалюта",
    "XRPUSDPERPA": "Криптовалюта",
    "TRXUSDPERPA": "Криптовалюта",
}


def test_all_live_neo_assets_have_accurate_russian_industries_and_names() -> None:
    for ticker, expected in EXPECTED_INDUSTRIES.items():
        got = resolve_ticker_industry_ru(ticker, "SPBDMFUT")
        assert got == expected
        assert got != "Энергетика и пром."
        assert _classify_position_sector(ticker) == expected
        assert _classify_position_sector(f"{ticker}_SPBDMFUT") == expected
        assert resolve_ticker_name_ru(ticker) != ""
        assert got in SECTOR_BETA_MAP


def test_crypto_and_unknown_neo_fallbacks_never_hit_industry() -> None:
    assert resolve_ticker_industry_ru("BTCUSDF", "SPBFUT") == "Криптовалюта"
    assert resolve_ticker_industry_ru("BTCUSDF_SPBFUT") == "Криптовалюта"
    assert _classify_position_sector("BTCUSDF") == "Криптовалюта"
    assert resolve_ticker_industry_ru("NEWCO", "SPBDMFUT") == "Неоактивы США"
    assert resolve_ticker_industry_ru("FOOPERPA") == "Неоактивы США"
    assert _classify_position_sector("FOOPERPA") == "Неоактивы США"
    assert _classify_position_sector("UNKNOWN_MOEX") == "Энергетика и пром."
    assert is_crypto_instrument("BTCUSDPERPA_SPBDMFUT") is True
    assert is_crypto_instrument("BTCUSDF_SPBFUT") is True
    assert is_crypto_instrument("SBER_TQBR") is False
    assert is_neo_or_crypto_instrument("ANTPERPA_SPBDMFUT") is True
    assert is_neo_or_crypto_instrument("GDH7_SPBFUT") is False
    assert is_neo_or_crypto_instrument("EUTR_TQBR") is False


def test_moex_views_and_recap_exclude_neo_assets_and_crypto() -> None:
    prices = {
        "HYDR_TQBR": {"last": 0.55, "change_pct": 6.4, "change_5m_pct": 0.8},
        "OZON_TQBR": {"last": 3500.0, "change_pct": 5.4, "change_5m_pct": 0.5},
        "EUTR_TQBR": {"last": 120.0, "change_pct": -10.7, "change_5m_pct": -1.2},
        "SBER_TQBR": {"last": 270.0, "change_pct": 1.1, "change_5m_pct": 0.2},
        "GDH7_SPBFUT": {"last": 3700.0, "change_pct": 0.4, "change_5m_pct": 0.1},
        "ANTPERPA_SPBDMFUT": {"last": 100.0, "change_pct": -5.3, "change_5m_pct": -2.5},
        "INTCPERPA_SPBDMFUT": {"last": 25.0, "change_pct": -3.2, "change_5m_pct": -1.8},
        "BTCUSDPERPA_SPBDMFUT": {"last": 95000.0, "change_pct": 9.9, "change_5m_pct": 3.0},
        "BTCUSDF_SPBFUT": {"last": 95100.0, "change_pct": 8.5, "change_5m_pct": 2.1},
    }
    levels = {
        "SBER_TQBR": {"pdh": 272.0, "pdl": 266.0},
        "GDH7_SPBFUT": {"pdh": 3750.0, "pdl": 3690.0},
        "ANTPERPA_SPBDMFUT": {"pdh": 110.0, "pdl": 99.0},
        "BTCUSDF_SPBFUT": {"pdh": 96000.0, "pdl": 90000.0},
    }

    hm = build_sector_heatmap(prices, session_label="Итоги дня MOEX")
    assert hm.total_instruments == 5
    ind_tiles = dict(hm.sectors).get("Энергетика и пром.", ())
    ind_tickers = {t.ticker for t in ind_tiles}
    assert ind_tickers == {"HYDR", "EUTR"}
    all_hm_tickers = {t.ticker for _, tiles in hm.sectors for t in tiles}
    assert "ANTPERPA" not in all_hm_tickers
    assert "INTCPERPA" not in all_hm_tickers
    assert "BTCUSDPERPA" not in all_hm_tickers
    assert "BTCUSDF" not in all_hm_tickers

    ind_html = format_sector_detail_html(prices, levels, "ind")
    assert "EUTR" in ind_html
    assert "HYDR" in ind_html
    assert "ANTPERPA" not in ind_html
    assert "INTCPERPA" not in ind_html
    assert "BTCUSDPERPA" not in ind_html

    fut_html = format_sector_detail_html(prices, levels, "fut")
    assert "GDH7" in fut_html
    assert "BTCUSDF" not in fut_html

    movers_html = format_movers_command_html(prices)
    assert "ANTPERPA" not in movers_html
    assert "INTCPERPA" not in movers_html
    assert "BTCUSDPERPA" not in movers_html
    assert "BTCUSDF" not in movers_html

    sec_perf = build_sector_performance(prices)
    assert sec_perf is not None
    assert sec_perf.total_instruments == 5

    movers_chart = build_movers_chart_data(prices)
    assert movers_chart is not None
    assert movers_chart.total_instruments == 5
    chart_tickers = {t.ticker for t in (*movers_chart.gainers, *movers_chart.losers)}
    assert "ANTPERPA" not in chart_tickers
    assert "BTCUSDPERPA" not in chart_tickers

    breadth = build_breadth_summary_data(prices, levels)
    assert breadth is not None
    assert breadth.total == 5
    assert breadth.levels_total == 2

    _png, caption = build_evening_recap_payload(
        prices=prices,
        levels=levels,
        news_titles=[],
        delivered_today=10,
        date_label="22.12.2026",
        now=datetime(2026, 12, 22, 16, 0, tzinfo=UTC),
    )
    assert "(5 инстр.)" in caption
    assert "ANTPERPA" not in caption
    assert "INTCPERPA" not in caption
    assert "BTCUSDPERPA" not in caption
    assert "BTCUSDF" not in caption
    assert "EUTR (-10.7%)" in caption


def test_recap_truncates_headlines_on_word_boundary() -> None:
    headline = (
        "Сбер за 11м2026 увеличил число сделок проектного финансирования "
        "жилищного строительства на 19% г/г и на 8% к 2025 году"
    )
    truncated = _truncate_headline_words(headline, 110)
    assert len(truncated) <= 110
    assert truncated.endswith("...")
    assert not truncated.endswith("к 2...")
    assert not truncated.endswith("к...")

    _png, caption = build_evening_recap_payload(
        prices={"SBER_TQBR": {"last": 270.0, "change_pct": 1.0}},
        levels={},
        news_titles=[headline],
        delivered_today=1,
        date_label="22.12.2026",
        now=datetime(2026, 12, 22, 16, 0, tzinfo=UTC),
    )
    assert "..." in caption
    assert "к 2 (" not in caption
