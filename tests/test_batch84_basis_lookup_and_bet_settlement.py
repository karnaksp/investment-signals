"""Batch 84 tests: /basis Brent+Gas term structure & GK root, _find_moex_entry, /bet settlement hardening."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.domain.moex_analytics_views import (
    compute_basis_rows,
    format_basis_command_html,
    format_pairs_command_html,
)
from tinvest_signal_engine.services.visual_card_service import _find_moex_entry


def test_compute_basis_rows_supports_gk_root_and_brent_gas_term_structure() -> None:
    prices = {
        "GKH7_SPBFUT": {"last": 1220.0, "change_pct": 0.5},
        "GMKN_TQBR": {"last": 120.0, "change_pct": 0.4},
        "BMF7_SPBFUT": {"last": 90.0, "change_pct": 0.2},
        "BMG7_SPBFUT": {"last": 91.5, "change_pct": 0.1},
        "NGZ6_SPBFUT": {"last": 3.55, "change_pct": -0.2},
        "NGF7_SPBFUT": {"last": 3.70, "change_pct": 0.0},
    }
    rows = compute_basis_rows(prices, today=date(2026, 12, 19))
    labels = {r.label: r for r in rows}

    assert "Норникель (фьюч vs акция)" in labels
    assert labels["Норникель (фьюч vs акция)"].front_ticker == "GKH7"

    assert "Нефть Brent (календ.)" in labels
    assert labels["Нефть Brent (календ.)"].ref_ticker == "BMF7"
    assert labels["Нефть Brent (календ.)"].front_ticker == "BMG7"

    assert "Газ NG (календ.)" in labels
    assert labels["Газ NG (календ.)"].ref_ticker == "NGZ6"
    assert labels["Газ NG (календ.)"].front_ticker == "NGF7"


def test_basis_and_pairs_html_zero_safe_formatting() -> None:
    prices = {
        "SIH7_SPBFUT": {"last": 85000.0, "change_pct": -0.001},
        "CRH7_SPBFUT": {"last": 12.6, "change_pct": 0.0},
        "SBER_TQBR": {"last": 300.0, "change_pct": -0.001},
        "SBERP_TQBR": {"last": 299.0, "change_pct": 0.001},
    }
    basis_html = format_basis_command_html(prices)
    pairs_html = format_pairs_command_html(prices)
    assert "-0.00%" not in basis_html
    assert "-0 б.п." not in basis_html
    assert "0.00%" in basis_html
    assert "-0.00%" not in pairs_html
    assert "-0 б.п." not in pairs_html
    assert "0 б.п." in pairs_html


def test_find_moex_entry_delegates_to_lookup_moex_record() -> None:
    mapping = {
        "BMF7_SPBFUT": {"last": 90.5},
        "YDEX_TQBR": {"last": 4050.0},
        "X5_TQBR": {"last": 2900.0},
        "HEAD_TQBR": {"last": 3600.0},
        "GDH7_SPBFUT": {"last": 2890.0},
        "NGF7_SPBFUT": {"last": 4.0},
        "NGZ6_SPBFUT": {"last": 3.6},
    }
    assert _find_moex_entry(mapping, "BR")[0] == "BMF7"
    assert _find_moex_entry(mapping, "YNDX")[0] == "YDEX"
    assert _find_moex_entry(mapping, "FIVE")[0] == "X5"
    assert _find_moex_entry(mapping, "HHRU")[0] == "HEAD"
    assert _find_moex_entry(mapping, "GOLD")[0] == "GDH7"
    assert _find_moex_entry(mapping, "NG")[0] == "NGZ6"

