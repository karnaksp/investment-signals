"""Unit tests for Stage 5 MOEX /basis, /pairs, and grouped /shadow readiness report."""

from __future__ import annotations

from datetime import date

from tinvest_signal_engine.domain.moex_analytics_views import (
    _find_prefix,
    compute_basis_rows,
    compute_dual_class_pairs,
    format_basis_command_html,
    format_pairs_command_html,
)
from tinvest_signal_engine.domain.telegram_commands import format_shadow_command_html


def test_basis_and_pairs_formatting() -> None:
    prices = {
        "SBER_TQBR": {"last": 300.0, "change_pct": 1.0},
        "SBERP_TQBR": {"last": 298.0, "change_pct": 0.4},
        "SRH7_SPBFUT": {"last": 30450.0, "change_pct": 1.5},
        "SIH7_SPBFUT": {"last": 92500.0, "change_pct": 0.6},
        "CRH7_SPBFUT": {"last": 12.6, "change_pct": 0.1},
        "TATN_TQBR": {"last": 680.0, "change_pct": 0.5},
        "TATNP_TQBR": {"last": 665.0, "change_pct": 1.3},
    }
    b_rows = compute_basis_rows(prices)
    assert any(r.front_ticker == "SRH7" and r.basis_bps > 100 for r in b_rows)
    b_html = format_basis_command_html(prices)
    assert "SRH7" in b_html
    assert "б.п." in b_html

    p_rows = compute_dual_class_pairs(prices)
    assert len(p_rows) == 2
    p_html = format_pairs_command_html(prices)
    assert "SBER/SBERP" in p_html
    assert "TATN/TATNP" in p_html


def test_shadow_command_groups_candidates_and_shadow() -> None:
    out = format_shadow_command_html(
        [
            {"signal_type": "evening_thin_dislocation_short", "n": 462, "positive_rate_pct": 49.4, "avg_return_bps": 25.9, "gate_status": "CANDIDATE"},
            {"signal_type": "clearing_trap_rebound_long", "n": 49, "positive_rate_pct": 24.5, "avg_return_bps": -21.7, "gate_status": "SHADOW"},
        ]
    )
    assert "READY_FOR_REVIEW" in out
    assert "evening_thin_dislocation_short" in out
    assert "clearing_trap_rebound_long" in out
    assert "после вашего подтверждения" in out


def test_stage184_basis_calendar_carry_chronological_order() -> None:
    prices = {
        "SIM7_SPBFUT": {"last": 86500.0},
        "SIH7_SPBFUT": {"last": 85000.0},
        "SIZ6_SPBFUT": {"last": 84000.0},
        "CRM7_SPBFUT": {"last": 12.90},
        "CRH7_SPBFUT": {"last": 12.60},
        "MXM7_SPBFUT": {"last": 280000.0},
        "MXH7_SPBFUT": {"last": 275000.0},
        "GLM7_SPBFUT": {"last": 10200.0},
        "GLH7_SPBFUT": {"last": 10400.0},
    }
    rows = {r.label: r for r in compute_basis_rows(prices, today=date(2026, 12, 10))}
    si = rows["USD/RUB (календ. кэри)"]
    assert si.ref_ticker == "SIZ6"
    assert si.front_ticker == "SIH7"
    assert si.basis_bps > 100
    assert rows["Юань CNY (календ. кэри)"].ref_ticker == "CRH7"
    assert rows["Индекс IMOEX (календ.)"].basis_bps > 0
    gl = rows["Золото ₽ (календ. кэри)"]
    assert gl.basis_bps < 0
    assert gl.note == "бэквордация"


def test_stage243_find_prefix_chronological_and_decade_rollover() -> None:
    prices = {
        "SRH7_SPBFUT": {"last": 28000.0},
        "SRZ6_SPBFUT": {"last": 27500.0},
        "SBER_TQBR": {"last": 270.0},
    }
    # Before Dec 2026 expiry: Z6 must beat H7 chronologically (even though 'H' < 'Z')
    pre = _find_prefix(prices, "SR", today=date(2026, 12, 10))
    assert pre is not None
    assert pre[0] == "SRZ6"
    rows_pre = {r.label: r for r in compute_basis_rows(prices, today=date(2026, 12, 10))}
    assert rows_pre["Сбер (фьюч vs акция)"].front_ticker == "SRZ6"

    # After Dec 2026 expiry: expired Z6 must be skipped, H7 selected
    post = _find_prefix(prices, "SR", today=date(2026, 12, 19))
    assert post is not None
    assert post[0] == "SRH7"
    rows_post = {r.label: r for r in compute_basis_rows(prices, today=date(2026, 12, 19))}
    assert rows_post["Сбер (фьюч vs акция)"].front_ticker == "SRH7"

    # Decade rollover: Z9 (Dec 2029) must beat H0 (Mar 2030)
    rollover_prices = {
        "SIH0_SPBFUT": {"last": 95000.0},
        "SIZ9_SPBFUT": {"last": 93000.0},
    }
    r_front = _find_prefix(rollover_prices, "SI", today=date(2029, 11, 15))
    assert r_front is not None
    assert r_front[0] == "SIZ9"
    r_rows = {r.label: r for r in compute_basis_rows(rollover_prices, today=date(2029, 11, 15))}
    assert r_rows["USD/RUB (календ. кэри)"].ref_ticker == "SIZ9"
    assert r_rows["USD/RUB (календ. кэри)"].front_ticker == "SIH0"
