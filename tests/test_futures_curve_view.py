"""Tests for MOEX FORTS term-structure curve analyzer."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.domain.futures_curve_view import (
    build_futures_curves,
    format_futures_curves_overview_html,
    normalize_curve_root,
    parse_forts_contract,
    resolve_futures_curve,
)


def test_parse_forts_contract_rejects_equities() -> None:
    assert parse_forts_contract("EUTR_TQBR", ref_date=date(2026, 12, 19)) is None
    assert parse_forts_contract("SBER_TQBR", ref_date=date(2026, 12, 19)) is None
    parsed = parse_forts_contract("CRH7_SPBFUT", ref_date=date(2026, 12, 19))
    assert parsed is not None
    assert parsed[0] == "CR"
    assert parsed[1] == "CRH7"
    assert parsed[2] == date(2027, 3, 18)


def test_build_contango_and_backwardation_curves() -> None:
    prices = {
        "CRH7_SPBFUT": {"last": 12.66},
        "CRM7_SPBFUT": {"last": 12.87},
        "CRU7_SPBFUT": {"last": 13.08},
        "BMF7_SPBFUT": {"last": 90.53},
        "BMG7_SPBFUT": {"last": 88.38},
        "BMH7_SPBFUT": {"last": 86.36},
        "EUTR_TQBR": {"last": 2.57},
        "NGZ6_SPBFUT": {"last": 3.57},  # only 1 if alone
    }
    curves = build_futures_curves(prices, today=date(2026, 12, 19))
    by_root = {c.root: c for c in curves}
    assert set(by_root) == {"CR", "BM"}

    cr = by_root["CR"]
    assert cr.structure_label_ru == "Контанго"
    assert cr.total_curve_pct > 3.0
    assert cr.implied_annual_carry_pct > 5.0
    assert [p.contract for p in cr.points] == ["CRH7", "CRM7", "CRU7"]

    bm = by_root["BM"]
    assert bm.structure_label_ru == "Бэквордация"
    assert bm.total_curve_pct < -4.0
    assert bm.implied_annual_carry_pct < 0.0

    overview = format_futures_curves_overview_html(curves)
    assert "CR" in overview
    assert "BM" in overview


def test_normalize_curve_root_aliases() -> None:
    assert normalize_curve_root("usd") == "SI"
    assert normalize_curve_root("brent") == "BM"
    assert normalize_curve_root("cny") == "CR"


def test_stage243_resolve_curve_brent_fallback_and_skip_expired_z6() -> None:
    prices = {
        "BMF7_SPBFUT": {"last": 90.52},
        "BMG7_SPBFUT": {"last": 88.38},
        "BMH7_SPBFUT": {"last": 86.40},
        "MXZ6_SPBFUT": {"last": 220000.0},
        "MXH7_SPBFUT": {"last": 223138.0},
        "MXM7_SPBFUT": {"last": 227700.0},
    }
    curves = build_futures_curves(prices, today=date(2026, 12, 19))
    bm = resolve_futures_curve(curves, "BR")
    assert bm is not None
    assert bm.root == "BM"
    mx = resolve_futures_curve(curves, "MX")
    assert mx is not None
    assert [p.contract for p in mx.points] == ["MXH7", "MXM7"]

    # Prefer native BR if present
    prices_with_br = dict(prices)
    prices_with_br["BRF7_SPBFUT"] = {"last": 91.0}
    prices_with_br["BRG7_SPBFUT"] = {"last": 89.0}
    curves_br = build_futures_curves(prices_with_br, today=date(2026, 12, 19))
    native_br = resolve_futures_curve(curves_br, "BR")
    assert native_br is not None
    assert native_br.root == "BR"
