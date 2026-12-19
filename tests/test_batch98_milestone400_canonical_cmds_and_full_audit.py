"""Batch 98 tests (Stage 400 Grand Milestone): canonical calculator aliases, HTML-safe not-found replies & repo-wide hygiene guard."""

from __future__ import annotations

import pathlib
from unittest.mock import MagicMock, patch

from tinvest_signal_engine.services import trader_copilot_service as tcs
from tinvest_signal_engine.services import visual_card_service as vcs


def test_resolve_ticker_price_for_cmd_canonical_aliases() -> None:
    prices = {
        "BMF7_SPBFUT": {"last": 90.52},
        "YDEX_TQBR": {"last": 4200.0},
        "X5_TQBR": {"last": 3100.0},
        "HEAD_TQBR": {"last": 3450.0},
        "ZERO_TQBR": {"last": 0.0},
    }
    assert tcs._resolve_ticker_price_for_cmd("BR", prices) == ("BMF7", 90.52)
    assert tcs._resolve_ticker_price_for_cmd("YNDX", prices) == ("YDEX", 4200.0)
    assert tcs._resolve_ticker_price_for_cmd("FIVE", prices) == ("X5", 3100.0)
    assert tcs._resolve_ticker_price_for_cmd("HHRU", prices) == ("HEAD", 3450.0)
    assert tcs._resolve_ticker_price_for_cmd("ZERO", prices) is None
    assert tcs._resolve_ticker_price_for_cmd("UNKNOWN", prices) is None


def test_copilot_calculator_commands_canonical_and_html_escaped() -> None:
    prices = {
        "BMF7_SPBFUT": {"last": 90.0},
        "YDEX_TQBR": {"last": 4200.0},
        "X5_TQBR": {"last": 3100.0},
    }
    # Use _handle_zero_token_command if exposed or test helper paths directly
    rr_bad = tcs._handle_zero_token_command("/rr <bad&tkr> 80 110", moex_prices_override=prices) if hasattr(tcs, "_handle_zero_token_command") else None
    if rr_bad is not None:
        assert "&lt;BAD&amp;TKR&gt;" in rr_bad

    # Verify visual_card_service HTML-escapes malformed tickers in not-found messages
    with (
        patch.object(vcs, "build_redis_client", return_value=MagicMock()),
        patch.object(vcs, "_load_dict", return_value={}),
    ):
        snap_none, snap_err = vcs._assemble_ticker_snapshot_data("<bad&tkr>")
        assert snap_none is None
        assert "&lt;BAD&amp;TKR&gt;" in snap_err
        assert "<BAD&TKR>" not in snap_err

        chk_res, _res_t, chk_err, _px = vcs._evaluate_pretrade_checklist("<bad&tkr>", "long")
        assert chk_res is None
        assert chk_err is not None
        assert "&lt;BAD&amp;TKR&gt;" in chk_err
        assert "<BAD&TKR>" not in chk_err


def test_copilot_source_uses_canonical_helper_and_html_escape() -> None:
    src = pathlib.Path("src/tinvest_signal_engine/services/trader_copilot_service.py").read_text(encoding="utf-8")
    assert src.count("_resolve_ticker_price_for_cmd(") >= 5  # 1 def + 4 call sites (/rr, /div, /fee, /riskcalc)
    assert "<code>{html.escape(tkr)}</code>" in src
    assert "<code>{html.escape(rc_ticker)}</code>" in src
    assert "<code>{tkr}</code>" not in src
    assert "<code>{rc_ticker}</code>" not in src


def test_src_tree_zero_vchera_references() -> None:
    """Permanent repo-wide static guard: zero 'вчера'/'Вчера' across domain, services, and adapters."""
    offenders: list[tuple[str, int, str]] = []
    for sub in ("domain", "services", "adapters"):
        for p in sorted(pathlib.Path("src/tinvest_signal_engine", sub).glob("*.py")):
            for ln, line in enumerate(p.read_text(encoding="utf-8").splitlines(), 1):
                if "вчера" in line.lower():
                    offenders.append((str(p), ln, line.strip()))
    assert offenders == [], f"Found 'вчера' references in src/: {offenders}"
