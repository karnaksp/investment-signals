"""Unit tests for Stage 5 MOEX /basis, /pairs, and grouped /shadow readiness report."""

from __future__ import annotations

from tinvest_signal_engine.domain.moex_analytics_views import (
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
    assert "SRH7" in b_html and "б.п." in b_html

    p_rows = compute_dual_class_pairs(prices)
    assert len(p_rows) == 2
    p_html = format_pairs_command_html(prices)
    assert "SBER/SBERP" in p_html and "TATN/TATNP" in p_html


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
