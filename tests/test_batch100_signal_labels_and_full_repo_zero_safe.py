"""Batch 100 (Century Milestone): complete Russian signal labels & 100% repo-wide zero-safe signed float guard."""

from __future__ import annotations

import ast
import re
from pathlib import Path

import pytest

from tinvest_signal_engine.adapters.commodity_positions_report import (
    _fmt_signed_float,
    render_commodity_positions_html,
)
from tinvest_signal_engine.adapters.daily_positions_report import _change
from tinvest_signal_engine.domain.channel_performance import display_signal_label
from tinvest_signal_engine.domain.futures_curve import (
    SIGNAL_TYPES as CURVE_SIGNAL_TYPES,
)
from tinvest_signal_engine.domain.recent_signals_view import signal_type_label_ru
from tinvest_signal_engine.services.shadow_evaluator import _fmt_signed_bps_0

_CYRILLIC_RE = re.compile(r"[\u0400-\u04ff]")
_SIGNED_FLOAT_FMT_RE = re.compile(r"\{[^}]*:\+[.,0-9]*f\}")

_EXPECTED_RU_TYPES: tuple[str, ...] = (
    "sweep_high",
    "sweep_low",
    "pdh_sweep_long",
    "pdl_sweep_short",
    "impulse_shelf_long",
    "impulse_shelf_short",
    "fvg_retest_long",
    "fvg_retest_short",
    "clearing_trap_rebound_long",
    "clearing_trap_rebound_short",
    "clearing_momentum_long",
    "clearing_momentum_short",
    "morning_open_gap_play_long",
    "morning_open_gap_play_short",
    "morning_gap_continuation_long",
    "morning_gap_continuation_short",
    "evening_thin_dislocation_long",
    "evening_thin_dislocation_short",
    "gold_miner_catchup_long",
    "gold_miner_catchup_short",
    "energy_fx_exporter_catchup_long",
    "energy_fx_exporter_catchup_short",
    "contour_premium_dislocation_long",
    "contour_premium_dislocation_short",
    "global_commodity_lead_moex_lag_long",
    "global_commodity_lead_moex_lag_short",
    "spot_perp_basis_dislocation_long",
    "spot_perp_basis_dislocation_short",
    "perpetual_funding_extreme_long",
    "perpetual_funding_extreme_short",
    "sector_leader_follower_lag_long",
    "sector_leader_follower_lag_short",
    "cross_asset_catchup_long",
    "cross_asset_catchup_short",
    "microstructure_combo_long",
    "microstructure_combo_short",
    "price_volume_range_combo_long",
    "price_volume_range_combo_short",
    "volume_spike",
    "trade_rate_spike",
    "candle_range_spike",
    "orderbook_imbalance",
    "obi_dynamics",
    "liquidity_vacuum",
    "spread_widening",
    "orderbook_spoofing_ask_pull",
    "orderbook_spoofing_bid_pull",
    "price_near_limit_band",
    *CURVE_SIGNAL_TYPES,
)


@pytest.mark.parametrize("sig_type", _EXPECTED_RU_TYPES)
def test_signal_type_localized_in_both_views(sig_type: str) -> None:
    perf_label = display_signal_label(sig_type)
    feed_label = signal_type_label_ru(sig_type)

    assert _CYRILLIC_RE.search(perf_label), f"display_signal_label({sig_type!r}) not Russian: {perf_label!r}"
    assert perf_label not in {"Сигнал вверх", "Сигнал вниз"}, f"generic fallback for {sig_type!r}"
    assert _CYRILLIC_RE.search(feed_label), f"signal_type_label_ru({sig_type!r}) not Russian: {feed_label!r}"
    assert feed_label != sig_type.replace("_", " ").capitalize()


def test_display_signal_label_normalizes_case_and_whitespace() -> None:
    assert display_signal_label("  SWEEP_HIGH  ") == "Снятие стопов сверху"


def test_zero_safe_formatters_positions_and_shadow() -> None:
    assert _fmt_signed_float(-0.01, 1) == "0.0"
    assert _fmt_signed_float(-0.001, 2) == "0.00"
    assert _fmt_signed_float(1.23, 1) == "+1.2"

    payload = {
        "trading_day": "2026-12-18",
        "previous_day": "2026-12-17",
        "source_url": "https://example.com/shfe",
        "products": [],
        "weekly_markets": [
            {
                "commodity": "gold",
                "source": "CFTC",
                "source_url": "https://example.com/cftc",
                "trading_day": "2026-12-15",
                "previous_day": "2026-12-08",
                "open_interest": 100_000,
                "groups": [
                    {
                        "category": "managed_money",
                        "longs": 9_999,
                        "shorts": 5_000,
                        "previous_longs": 10_000,
                        "previous_shorts": 5_000,
                    },
                    {
                        "category": "producers_merchants",
                        "longs": 12_000,
                        "shorts": 20_000,
                        "previous_longs": 12_000,
                        "previous_shorts": 20_000,
                    },
                ],
            }
        ],
        "unavailable_sources": [],
    }
    html_out = render_commodity_positions_html(payload)
    assert "Δнетто 0,0% ОИ" in html_out
    assert "−0,0%" not in html_out

    changed = _change(-1, 100_000)
    assert "0.00%" in changed
    assert "−0.00%" not in changed
    assert "+0.00%" not in changed

    assert _fmt_signed_bps_0(-0.1) == "0"
    assert _fmt_signed_bps_0(0.0) == "0"
    assert _fmt_signed_bps_0(14.6) == "+15"
    assert _fmt_signed_bps_0(-14.6) == "-15"


def test_repo_wide_zero_safe_signed_float_ast_guard() -> None:
    violations: list[str] = []
    for folder in ("domain", "services", "adapters"):
        for path in sorted(Path(f"src/tinvest_signal_engine/{folder}").glob("*.py")):
            src = path.read_text(encoding="utf-8")
            lines = src.splitlines()
            tree = ast.parse(src, filename=str(path))
            func_spans: list[tuple[int, int, str, bool]] = []
            for node in ast.walk(tree):
                if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
                    start = node.lineno
                    end = getattr(node, "end_lineno", start)
                    body = "\n".join(lines[start - 1 : end])
                    is_helper = node.name.startswith(("_fmt", "_signed")) or "abs(" in body
                    func_spans.append((start, end, node.name, is_helper))

            for lineno, line in enumerate(lines, 1):
                if not _SIGNED_FLOAT_FMT_RE.search(line):
                    continue
                if "abs(" in line:
                    continue
                enclosing = [s for s in func_spans if s[0] <= lineno <= s[1]]
                if enclosing:
                    # Pick innermost enclosing function
                    _, _, fname, is_helper = min(enclosing, key=lambda s: s[1] - s[0])
                    if is_helper:
                        continue
                    violations.append(f"{path}:{lineno} ({fname}): {line.strip()[:100]}")
                else:
                    violations.append(f"{path}:{lineno} (<module>): {line.strip()[:100]}")

    assert not violations, "Unguarded raw signed float format(s) found:\n" + "\n".join(violations)
